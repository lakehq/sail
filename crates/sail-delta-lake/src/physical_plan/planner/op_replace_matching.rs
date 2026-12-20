// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{Column, DataFusionError, Result, ToDFSchema, plan_err};
use datafusion::functions_aggregate::bool_and_or::bool_or_udaf;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::{
    can_hash, conjunction, find_valid_equijoin_key_pair, split_conjunction_owned,
};
use datafusion::logical_expr::{
    Expr, ExprSchemable, Operator, ScalarUDF, WindowFrame, WindowFunctionDefinition, lit, when,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, Literal};
use datafusion::physical_expr::{LexRequirement, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::windows::{WindowAggExec, create_window_expr};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{DFSchema, JoinType, NullEquality, ScalarValue, Statistics};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::datasource::{
    OPERATION_COLUMN, PhysicalSinkMode, RowLevelOperationType,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::schema::nullable_query_field;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec, share_ctes};

use super::context::PlannerContext;
use super::utils::{build_log_replay_pipeline, cast_expr_for_union, prepare_delta_writer_input};
use crate::datasource::{DeltaScanConfig, PATH_COLUMN, RowTrackingScanColumns, df_logical_schema};
use crate::physical_plan::{
    DeltaCommitExec, DeltaScanByAddsExec, DeltaWriterExec, DeltaWriterExecOptions,
};
use crate::spec::{DeltaOperation, SaveMode, WriteOverwriteScope};

const MATCHED: &str = "__sail_replace_matched";
const ROW_NUM: &str = "__sail_replace_row";
const TOUCHED: &str = "__sail_replace_touched";

pub(crate) enum ReplaceCriteria {
    Using {
        columns: Vec<String>,
        history_columns: String,
        source_keys: Vec<FieldRef>,
    },
    On(Box<ExprWithSource>),
}

/// Evaluate the source once, mark matching target rows, then retain only
/// files with a match. A NULL path identifies an incoming row.
pub(crate) async fn build_replace_plan(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    input_schema: SchemaRef,
    criteria: ReplaceCriteria,
    case_sensitive: bool,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(snapshot) = ctx.table_snapshot() else {
        let operation = match criteria {
            ReplaceCriteria::Using { .. } => "REPLACE USING",
            ReplaceCriteria::On(_) => "REPLACE ON",
        };
        return plan_err!("{operation} requires an existing Delta table");
    };
    crate::transaction::PROTOCOL
        .check_append_only(snapshot)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let table_schema = snapshot
        .input_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut keys = Vec::new();
    let overwrite_scope = match &criteria {
        ReplaceCriteria::Using {
            columns,
            history_columns,
            ..
        } => {
            for key in columns {
                let Some(field) = table_schema.fields().iter().find(|f| {
                    f.name() == key
                        || (!case_sensitive && spark_case_insensitive_name_eq(f.name(), key))
                }) else {
                    return plan_err!(
                        "[UNRESOLVED_INSERT_REPLACE_USING_COLUMN] Column `{key}` cannot be resolved in table"
                    );
                };
                if !keys.contains(field.name()) {
                    keys.push(field.name().clone());
                }
            }
            if keys.is_empty() {
                return plan_err!("REPLACE USING requires at least one key");
            }
            WriteOverwriteScope::ReplaceUsing {
                columns: history_columns.clone(),
                touched_files: Default::default(),
            }
        }
        ReplaceCriteria::On(condition) => WriteOverwriteScope::ReplaceOn {
            condition: condition
                .source
                .clone()
                .unwrap_or_else(|| condition.expr.to_string()),
            touched_files: Default::default(),
        },
    };
    let conflicts = |name: &str| {
        input_schema
            .fields()
            .iter()
            .chain(table_schema.fields())
            .any(|field| {
                field.name() == name
                    || (!case_sensitive && spark_case_insensitive_name_eq(field.name(), name))
            })
    };
    for name in [PATH_COLUMN, OPERATION_COLUMN] {
        if conflicts(name) {
            return plan_err!("Delta replacement conflicts with internal column '{name}'");
        }
    }
    let window_name = |base: &str| {
        let mut name = base.to_owned();
        while conflicts(&name) {
            name.push('_');
        }
        name
    };
    let matched_name = window_name(MATCHED);
    let row_num_name = window_name(ROW_NUM);
    let touched_name = window_name(TOUCHED);

    let mode = PhysicalSinkMode::OverwriteIf {
        condition: None,
        source: None,
    };
    let operation = DeltaOperation::Write {
        mode: SaveMode::Overwrite,
        partition_by: Some(ctx.partition_columns().to_vec()),
        predicate: None,
        overwrite_scope: Some(overwrite_scope),
    };
    let change_data = crate::change_data_feed::enabled(snapshot.metadata());
    let write_context = ctx.prepare_write_context_for_snapshot(
        Some(snapshot),
        &input_schema,
        &mode,
        Some(operation),
        change_data,
    )?;
    let tracking =
        RowTrackingScanColumns::rewrite_columns_for_write(snapshot, input_schema.fields())?;
    let mut scan_config = DeltaScanConfig {
        file_column_name: Some(PATH_COLUMN.to_string()),
        ..Default::default()
    };
    let scan_schema = df_logical_schema(
        snapshot,
        &scan_config.file_column_name,
        &None,
        &None,
        &None,
        Some(table_schema.clone()),
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let scan_schema = scan_config.enable_row_tracking(snapshot, &scan_schema, &tracking);
    let old = Arc::new(DeltaScanByAddsExec::new(
        build_log_replay_pipeline(ctx, snapshot).await?,
        ctx.table_url().clone(),
        snapshot.metadata().id().to_string(),
        snapshot.version(),
        table_schema,
        scan_schema,
        scan_config,
        None,
        None,
        None,
        snapshot.load_config().catalog_managed_commits.clone(),
    ));
    // New fields added by mergeSchema are null in rows copied from older files.
    let target = write_context.final_schema_ref()?;
    let mut metadata = vec![Arc::new(Field::new(PATH_COLUMN, DataType::Utf8, true))];
    if let Some((id, version)) = &tracking {
        metadata
            .extend([id, version].map(|name| Arc::new(Field::new(name, DataType::Int64, true))));
    }
    let timezone = sail_common_datafusion::session::time_zone::session_time_zone(
        ctx.session().config_options(),
    );
    let config_options = ctx.session().config().options();
    let align = |schema: SchemaRef, source: bool| -> Result<_> {
        let mut projection = Vec::with_capacity(target.fields().len() + metadata.len());
        for field in target.fields().iter().chain(&metadata) {
            let is_metadata = metadata.iter().any(|m| m.name() == field.name());
            let matched =
                if is_metadata {
                    schema
                        .fields()
                        .iter()
                        .enumerate()
                        .find(|(_, f)| f.name() == field.name())
                } else {
                    schema
                        .fields()
                        .iter()
                        .enumerate()
                        .find(|(_, f)| f.name() == field.name())
                        .or_else(|| {
                            schema.fields().iter().enumerate().find(|(_, f)| {
                                spark_case_insensitive_name_eq(f.name(), field.name())
                            })
                        })
                };
            let expr = if let Some((index, from)) = matched {
                cast_expr_for_union(
                    Arc::new(PhysicalColumn::new(from.name(), index)),
                    from.data_type(),
                    field.data_type(),
                    schema.as_ref(),
                    timezone,
                    config_options,
                )?
            } else if is_metadata || ctx.options().merge_schema {
                Arc::new(Literal::new(ScalarValue::try_from(field.data_type())?))
            } else {
                return plan_err!("Missing Delta replacement column '{}'", field.name());
            };
            projection.push((expr, field.name().clone()));
        }
        if source {
            for (index, field) in schema
                .fields()
                .iter()
                .enumerate()
                .skip(input_schema.fields().len())
            {
                projection.push((
                    Arc::new(PhysicalColumn::new(field.name(), index)),
                    field.name().clone(),
                ));
            }
        }
        Ok(projection)
    };
    let source = Arc::new(ProjectionExec::try_new(
        align(input.schema(), true)?,
        input,
    )?);
    let target_projection = align(old.schema(), false)?;
    let is_source = Expr::Column(Column::from_name(PATH_COLUMN)).is_null();
    let matched = Expr::Column(Column::from_name(&matched_name));
    let rows = match criteria {
        ReplaceCriteria::On(condition) => mark_predicate_matches(
            ctx,
            source,
            old,
            target_projection,
            condition.expr,
            &matched_name,
            &touched_name,
        )?,
        ReplaceCriteria::Using { source_keys, .. } => {
            let old = Arc::new(ProjectionExec::try_new(target_projection, old)?);
            let rows = UnionExec::try_new(vec![source, old])?;
            // Window partitioning groups NULL values. Ordinary SQL equality does not.
            let valid_source = keys.iter().fold(is_source.clone(), |expr, name| {
                expr.and(Expr::Column(Column::from_name(name)).is_not_null())
            });
            // Struct equality uses field positions. For by-name writes, restore the
            // incoming field order for matching without changing the stored payload.
            let mut comparisons = Vec::new();
            for source in source_keys {
                let Some(key) = keys.iter().find(|k| {
                    *k == source.name()
                        || (!case_sensitive && spark_case_insensitive_name_eq(k, source.name()))
                }) else {
                    continue;
                };
                let field = target.field_with_name(key)?;
                if struct_order_differs(source.data_type(), field.data_type()) {
                    let comparison_type = nullable_query_field(field).data_type().clone();
                    let original = datafusion::logical_expr::cast(
                        Expr::Column(Column::from_name(key)),
                        nullable_query_field(&source).data_type().clone(),
                    );
                    let value = ScalarUDF::from(StructRename::new(comparison_type.clone()))
                        .call(vec![original]);
                    comparisons.push((key.clone(), value, comparison_type));
                }
            }
            let rows = mark_matched_groups(
                ctx,
                rows,
                &keys,
                &comparisons,
                valid_source,
                &matched_name,
                &row_num_name,
            )?;
            keys.push(row_num_name);
            mark_touched_files(ctx, rows, &keys, matched.clone(), &touched_name)?
        }
    };
    let schema = rows.schema().to_dfschema()?;
    let keep = ctx.session().create_physical_expr(
        is_source
            .clone()
            .or(Expr::Column(Column::from_name(touched_name))),
        &schema,
    )?;
    let rows = Arc::new(FilterExec::try_new(keep, rows)?);
    let tag = when(is_source, lit(RowLevelOperationType::Insert.as_i32()))
        .when(matched, lit(RowLevelOperationType::MatchedDelete.as_i32()))
        .otherwise(lit(RowLevelOperationType::Copy.as_i32()))?;
    let mut projection = target
        .fields()
        .iter()
        .chain(&metadata)
        .enumerate()
        .map(|(index, field)| {
            (
                Arc::new(PhysicalColumn::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    projection.push((
        ctx.session().create_physical_expr(tag, &schema)?,
        OPERATION_COLUMN.to_string(),
    ));
    let rows = Arc::new(ProjectionExec::try_new(projection, rows)?);
    let rows = prepare_delta_writer_input(rows, ctx.partition_columns(), sort_order)?;

    let mut options = DeltaWriterExecOptions::try_from(ctx.options().clone())?
        .with_generation_expressions(ctx.generation_expressions().clone())
        .with_identity_columns(ctx.identity_columns().clone());
    options.change_data_row_tags = change_data;
    options.replace_matching = true;
    options.materialized_row_tracking_columns = tracking;
    let writer = Arc::new(DeltaWriterExec::new(
        rows.clone(),
        ctx.table_url().clone(),
        options,
        ctx.metadata_configuration().clone(),
        ctx.partition_columns().to_vec(),
        mode.clone(),
        true,
        rows.schema(),
        write_context.clone(),
    )?);
    Ok(Arc::new(
        DeltaCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            ctx.table_url().clone(),
            ctx.partition_columns().to_vec(),
            true,
            input_schema,
            mode,
            ctx.options().user_metadata.clone(),
            write_context.commit_context,
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output),
    ))
}

// Compare names only. A change in nullability or a widened leaf type
// does not change the order of the matching key.
fn struct_order_differs(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.iter().zip(right).any(|(l, r)| {
                l.name() != r.name() || struct_order_differs(l.data_type(), r.data_type())
            })
        }
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        ) => struct_order_differs(l.data_type(), r.data_type()),
        _ => false,
    }
}

fn mark_matched_groups(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    keys: &[String],
    source_keys: &[(String, Expr, DataType)],
    predicate: Expr,
    matched_name: &str,
    row_num_name: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let df_schema = schema.clone().to_dfschema()?;
    let partition_keys = keys
        .iter()
        .map(|key| {
            let mut expr = Expr::Column(Column::from_name(key));
            if let Some((_, source, comparison_type)) =
                source_keys.iter().find(|(name, _, _)| name == key)
            {
                let target_expr = if schema.field_with_name(key)?.data_type() == comparison_type {
                    expr
                } else {
                    datafusion::logical_expr::cast(expr, comparison_type.clone())
                };
                expr = when(
                    Expr::Column(Column::from_name(PATH_COLUMN)).is_null(),
                    source.clone(),
                )
                .otherwise(target_expr)?;
            }
            // Spark equality folds signed zero and NaN payloads. Only normalize
            // partition keys so the source and copied rows keep their values.
            if NormalizeFloatKeys::has_float(schema.field_with_name(key)?.data_type()) {
                expr = ScalarUDF::from(NormalizeFloatKeys::nan_and_zero()).call(vec![expr]);
            }
            ctx.session().create_physical_expr(expr, &df_schema)
        })
        .collect::<Result<Vec<_>>>()?;
    let predicate = ctx.session().create_physical_expr(predicate, &df_schema)?;
    let matched_expr = create_window_expr(
        &WindowFunctionDefinition::AggregateUDF(bool_or_udaf()),
        matched_name.to_string(),
        &[predicate],
        &partition_keys,
        &[],
        Arc::new(WindowFrame::new(None)),
        schema.clone(),
        false,
        false,
        None,
    )?;
    let row_num_expr = create_window_expr(
        &WindowFunctionDefinition::WindowUDF(row_number_udwf()),
        row_num_name.to_string(),
        &[],
        &partition_keys,
        &[],
        Arc::new(WindowFrame::new(None)),
        schema,
        false,
        false,
        None,
    )?;
    Ok(Arc::new(WindowAggExec::try_new(
        vec![matched_expr, row_num_expr],
        input,
        true,
    )?))
}

fn mark_touched_files(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    keys: &[String],
    predicate: Expr,
    touched_name: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let df_schema = schema.clone().to_dfschema()?;
    let is_source = Expr::Column(Column::from_name(PATH_COLUMN)).is_null();
    // Target rows group strictly by their non-null file path, while source rows
    // (NULL path) shard by their key values and per-key row number so distributed
    // writes do not funnel all incoming rows through a single partition.
    let mut partition_keys = Vec::with_capacity(keys.len() + 2);
    partition_keys.push(
        ctx.session()
            .create_physical_expr(Expr::Column(Column::from_name(PATH_COLUMN)), &df_schema)?,
    );
    for col_name in keys {
        let null_lit = lit(ScalarValue::try_from(
            schema.field_with_name(col_name)?.data_type(),
        )?);
        let shard_expr = when(is_source.clone(), Expr::Column(Column::from_name(col_name)))
            .otherwise(null_lit)?;
        partition_keys.push(ctx.session().create_physical_expr(shard_expr, &df_schema)?);
    }
    let predicate = ctx.session().create_physical_expr(predicate, &df_schema)?;
    let expr = create_window_expr(
        &WindowFunctionDefinition::AggregateUDF(bool_or_udaf()),
        touched_name.to_string(),
        &[predicate],
        &partition_keys,
        &[],
        Arc::new(WindowFrame::new(None)),
        schema,
        false,
        false,
        None,
    )?;
    Ok(Arc::new(WindowAggExec::try_new(vec![expr], input, true)?))
}

/// The mark join implements EXISTS, including the empty-source case. Sharing
/// its build side with the insert branch also preserves non-deterministic input.
fn mark_predicate_matches(
    ctx: &PlannerContext<'_>,
    source: Arc<dyn ExecutionPlan>,
    target: Arc<dyn ExecutionPlan>,
    mut target_projection: Vec<(Arc<dyn PhysicalExpr>, String)>,
    condition: Expr,
    matched_name: &str,
    touched_name: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = source.schema();
    // Session CTE identifiers count up from zero. Reserve a separate ID
    // so an input query with its own CTEs keeps independent readers.
    let cte = Arc::new(
        SharedCte::new(
            usize::MAX,
            "replace_on_source".to_string(),
            source.output_partitioning().clone(),
        )
        .with_plan(source.clone()),
    );
    let scan = Arc::new(SharedCteScanExec::new(
        cte.clone(),
        schema.clone(),
        &Statistics::new_unknown(&schema),
        None,
    ));
    // Match against the original target schema. In particular a struct may
    // gain fields when aligned to the evolved schema for the writer.
    let mark = target.schema().fields().len();
    let join = predicate_mark_join(ctx.session(), scan.clone(), target, condition)?;
    let write_columns = target_projection.len();
    target_projection.push((
        Arc::new(PhysicalColumn::new(join.schema().field(mark).name(), mark)),
        matched_name.to_string(),
    ));
    let targets = mark_touched_files(
        ctx,
        Arc::new(ProjectionExec::try_new(target_projection, join)?),
        &[],
        Expr::Column(Column::from_name(matched_name)),
        touched_name,
    )?;
    let mut inserts = schema
        .fields()
        .iter()
        .take(write_columns)
        .enumerate()
        .map(|(i, field)| {
            (
                Arc::new(PhysicalColumn::new(field.name(), i)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            )
        })
        .collect::<Vec<_>>();
    for name in [matched_name, touched_name] {
        inserts.push((
            Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
            name.to_string(),
        ));
    }
    let inserts = Arc::new(ProjectionExec::try_new(inserts, scan)?);
    share_ctes(
        UnionExec::try_new(vec![inserts, targets])?,
        vec![(cte, source)],
    )
}

fn predicate_mark_join(
    session: &dyn Session,
    source: Arc<dyn ExecutionPlan>,
    target: Arc<dyn ExecutionPlan>,
    condition: Expr,
) -> Result<Arc<dyn ExecutionPlan>> {
    let left = DFSchema::try_from_qualified_schema("source", &source.schema())?;
    let right = DFSchema::try_from_qualified_schema("target", &target.schema())?;
    let schema = Arc::new(left.join(&right)?);
    // The condition lives outside the logical plan, so fold statement-time
    // functions with the same execution clock as the source query.
    let context = SimplifyContext::builder()
        .with_schema(schema.clone())
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context);
    let condition = simplifier.simplify(simplifier.coerce(condition, &schema)?)?;

    // A hash join has a single NULL policy. Keep comparisons with a different
    // policy in the filter alongside all other non-key conjuncts.
    let mut keys = Vec::new();
    let mut null_equality = None;
    let mut residual = Vec::new();
    for expr in split_conjunction_owned(condition) {
        if let Expr::BinaryExpr(binary) = &expr
            && let Some(policy) = match binary.op {
                Operator::Eq => Some(NullEquality::NullEqualsNothing),
                Operator::IsNotDistinctFrom => Some(NullEquality::NullEqualsNull),
                _ => None,
            }
            && null_equality.is_none_or(|current| current == policy)
            && let Some((l, r)) =
                find_valid_equijoin_key_pair(&binary.left, &binary.right, &left, &right)?
            && can_hash(&l.get_type(&left)?)
            && can_hash(&r.get_type(&right)?)
        {
            keys.push((
                session.create_physical_expr(l, &left)?,
                session.create_physical_expr(r, &right)?,
            ));
            null_equality = Some(policy);
        } else {
            residual.push(expr);
        }
    }
    let filter = conjunction(residual)
        .map(|expr| predicate_filter(session, &left, &right, expr))
        .transpose()?;
    if let Some(policy) = null_equality {
        Ok(Arc::new(HashJoinExec::try_new(
            source,
            target,
            keys,
            filter,
            &JoinType::RightMark,
            None,
            PartitionMode::CollectLeft,
            policy,
            false,
        )?))
    } else {
        Ok(Arc::new(NestedLoopJoinExec::try_new(
            source,
            target,
            filter,
            &JoinType::RightMark,
            None,
        )?))
    }
}

fn predicate_filter(
    session: &dyn Session,
    left: &DFSchema,
    right: &DFSchema,
    condition: Expr,
) -> Result<JoinFilter> {
    // Join filters operate on an intermediate batch of referenced columns.
    let refs = condition.column_refs();
    let mut fields = Vec::new();
    let mut indices = [Vec::new(), Vec::new()];
    for (schema, columns) in [left, right].into_iter().zip(&mut indices) {
        for (index, (qualifier, field)) in schema.iter().enumerate() {
            if refs.contains(&Column::from((qualifier, field))) {
                fields.push((qualifier.cloned(), field.clone()));
                columns.push(index);
            }
        }
    }
    let [left, right] = indices;
    let schema = DFSchema::new_with_metadata(fields, std::collections::HashMap::new())?;
    Ok(JoinFilter::new(
        session.create_physical_expr(condition, &schema)?,
        JoinFilter::build_column_indices(left, right),
        schema.inner().clone(),
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::{SessionContext, col};
    use datafusion_common::internal_datafusion_err;

    use super::*;

    #[test]
    fn predicate_mark_join_extracts_keys_and_keeps_residuals() -> Result<()> {
        let session = SessionContext::new().state();
        let input = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("v", DataType::Int32, true),
        ]))));
        let join = |expr| predicate_mark_join(&session, input.clone(), input.clone(), expr);
        let key = col("target.k").eq(col("source.k"));
        let residual = col("target.v").lt(col("source.v"));
        let plan = join(key.clone())?;
        let hash = plan
            .downcast_ref::<HashJoinExec>()
            .ok_or_else(|| internal_datafusion_err!("expected a hash join"))?;
        assert_eq!(hash.join_type(), &JoinType::RightMark);
        assert_eq!(hash.null_equality(), NullEquality::NullEqualsNothing);
        assert_eq!(hash.on().len(), 1);
        assert!(hash.filter().is_none());

        let second_key = (col("source.v") + lit(1)).eq(col("target.v"));
        let plan = join(key.and(second_key).and(residual.clone()))?;
        let hash = plan
            .downcast_ref::<HashJoinExec>()
            .ok_or_else(|| internal_datafusion_err!("expected a hash join"))?;
        assert_eq!(hash.on().len(), 2);
        assert_eq!(hash.filter().map(|f| f.column_indices().len()), Some(2));

        let plan = join(residual)?;
        assert!(plan.is::<NestedLoopJoinExec>());
        Ok(())
    }
}
