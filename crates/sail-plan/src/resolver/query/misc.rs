// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, GenericListViewArray, LargeListArray, ListArray, MapArray,
    RecordBatch, StructArray, new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::MemTable;
use datafusion_common::{DFSchema, DFSchemaRef, ParamValues, ScalarValue};
use datafusion_expr::{EmptyRelation, Expr, Extension, LogicalPlan, UNNAMED_TABLE};
use log::warn;
use sail_common::spec;
use sail_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, normalize_record_batch_timestamps_to_utc, read_record_batches,
};
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_logical_plan::range::RangeNode;
use sail_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};
use sail_logical_plan::session_timestamp::{
    coerce_and_simplify_with_session_timezone, contains_temporal_or_interval_type,
};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves a query plan that produces an empty relation.
    /// When `produce_one_row` is true, it can be used for literal projection with no input.
    pub(super) fn resolve_query_empty(&self, produce_one_row: bool) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row,
            schema: DFSchemaRef::new(DFSchema::empty()),
        }))
    }

    pub(super) async fn resolve_query_range(
        &self,
        range: spec::Range,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Range {
            start,
            end,
            step,
            num_partitions,
        } = range;
        let start = start.unwrap_or(0);
        // TODO: use parallelism in Spark configuration as the default
        let num_partitions = num_partitions.unwrap_or(1);
        if num_partitions < 1 {
            return Err(PlanError::invalid(format!(
                "invalid number of partitions: {num_partitions}"
            )));
        }
        let alias = state.register_field_name("id");
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(RangeNode::try_new(alias, start, end, step, num_partitions)?),
        }))
    }

    pub(super) async fn resolve_query_with_parameters(
        &self,
        input: spec::QueryPlan,
        positional: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = Arc::new(DFSchema::empty());
        // Evaluate named arguments eagerly so that IDENTIFIER(:col) expressions
        // inside the query body can substitute their placeholder values at plan-resolution
        // time (before `with_param_values` is applied to the resolved plan).
        let named_params = {
            let mut params = HashMap::new();
            for (name, arg) in named {
                let expr = self.resolve_expression(arg, &schema, state).await?;
                let param = self
                    .evaluate_constant_expr(expr, &schema)
                    .map_err(|e| PlanError::invalid(e.to_string()))?;
                params.insert(name, param);
            }
            params
        };
        // Evaluate positional arguments eagerly for the same reason.
        let positional_params = {
            let mut params = vec![];
            for arg in positional {
                let expr = self.resolve_expression(arg, &schema, state).await?;
                let param = self
                    .evaluate_constant_expr(expr, &schema)
                    .map_err(|e| PlanError::invalid(e.to_string()))?;
                params.push(param);
            }
            params
        };
        // Enter a scope that makes both named and positional parameter values
        // available for IDENTIFIER clause evaluation inside the query body.
        let mut scope =
            state.enter_param_values_scope(named_params.clone(), positional_params.clone());
        let state = scope.state();
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        // Binding the parameters rewrites the plan, including the first references.
        let input = Self::scan_shared_cte_references(input, state)?;
        let input = if !positional_params.is_empty() {
            input.with_param_values(ParamValues::from(positional_params))?
        } else {
            input
        };
        if !named_params.is_empty() {
            Ok(input.with_param_values(ParamValues::from(named_params))?)
        } else {
            Ok(input)
        }
    }

    pub(super) async fn resolve_query_local_relation(
        &self,
        data: Option<Vec<u8>>,
        schema: Option<spec::Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let batches = if let Some(data) = data {
            read_record_batches(&data)?
                .into_iter()
                .map(|b| Ok(normalize_record_batch_timestamps_to_utc(&b)?))
                .collect::<PlanResult<Vec<_>>>()?
        } else {
            vec![]
        };
        let (schema, batches) = if let Some(spec_schema) = schema {
            let spec_fields = spec_schema.fields.clone();
            let target_schema = Arc::new(self.resolve_schema(spec_schema, state)?);
            let batches = if let Some(first_batch) = batches.first() {
                let mut column_arrays: Vec<Vec<ArrayRef>> = (0..first_batch.num_columns())
                    .map(|col_idx| {
                        batches
                            .iter()
                            .map(|b| Arc::clone(b.column(col_idx)))
                            .collect()
                    })
                    .collect();
                let source_schema = first_batch.schema();
                let num_cols = target_schema
                    .fields()
                    .len()
                    .min(source_schema.fields().len());
                let mut session_opt = None;
                for col_idx in 0..num_cols {
                    let src_field = source_schema.field(col_idx);
                    let dst_field = target_schema.field(col_idx);
                    let Some(spec_field) = spec_fields.get(col_idx) else {
                        continue;
                    };
                    if src_field.data_type() == dst_field.data_type()
                        || is_variant_storage_field(src_field)
                        || is_variant_storage_field(dst_field)
                        || matches!(
                            spec_field.data_type,
                            spec::DataType::UserDefined { .. }
                                | spec::DataType::Variant
                                | spec::DataType::Geometry { .. }
                                | spec::DataType::Geography { .. }
                        )
                        || (!contains_temporal_or_interval_type(src_field.data_type())
                            && !contains_temporal_or_interval_type(dst_field.data_type()))
                    {
                        continue;
                    }
                    let aligned_first = align_local_relation_struct_names(
                        first_batch.column(col_idx),
                        dst_field.data_type(),
                    )?;
                    let aligned_src_field =
                        Field::new("__sail_local_col", aligned_first.data_type().clone(), true)
                            .with_metadata(src_field.metadata().clone());
                    let one_col_arrow = Arc::new(Schema::new(vec![aligned_src_field]));
                    let mut col_state = PlanResolverState::new();
                    let registered_id = col_state.register_field_name("__sail_local_col");
                    let one_col_df = Arc::new(DFSchema::try_from(Schema::new(vec![
                        Field::new(&registered_id, aligned_first.data_type().clone(), true)
                            .with_metadata(src_field.metadata().clone()),
                    ]))?);
                    let cast_spec = spec::Expr::Cast {
                        expr: Box::new(spec::Expr::UnresolvedAttribute {
                            name: spec::ObjectName::bare("__sail_local_col"),
                            plan_id: None,
                            is_metadata_column: false,
                        }),
                        cast_to_type: spec_field.data_type.clone(),
                        naming: spec::CastNaming::Cast,
                        is_try: false,
                    };
                    let resolved_cast = self
                        .resolve_expression(cast_spec, &one_col_df, &mut col_state)
                        .await?;
                    let analyzed_cast = self.analyze_standalone_expr(resolved_cast, &one_col_df)?;
                    let session = match &session_opt {
                        Some(s) => s,
                        None => session_opt.insert(self.effective_session_state()?),
                    };
                    let simplified_cast = coerce_and_simplify_with_session_timezone(
                        analyzed_cast,
                        &one_col_df,
                        session,
                    )?;
                    let eval_df = Arc::new(DFSchema::try_from(Arc::clone(&one_col_arrow))?);
                    let phys_expr = session.create_physical_expr(
                        rewrite_single_column_ref(
                            simplified_cast,
                            &registered_id,
                            "__sail_local_col",
                        )?,
                        &eval_df,
                    )?;
                    if let Some(cols_for_idx) = column_arrays.get_mut(col_idx) {
                        for (batch_idx, col_arr) in cols_for_idx.iter_mut().enumerate() {
                            let num_rows = batches.get(batch_idx).map_or(0, RecordBatch::num_rows);
                            if num_rows == 0 {
                                *col_arr = new_empty_array(dst_field.data_type());
                            } else {
                                let aligned = align_local_relation_struct_names(
                                    col_arr,
                                    dst_field.data_type(),
                                )?;
                                let one_col_batch = RecordBatch::try_new(
                                    Arc::clone(&one_col_arrow),
                                    vec![aligned],
                                )?;
                                *col_arr =
                                    phys_expr.evaluate(&one_col_batch)?.into_array(num_rows)?;
                            }
                        }
                    }
                }
                batches
                    .iter()
                    .enumerate()
                    .map(|(batch_idx, orig_batch)| {
                        let cols: Vec<ArrayRef> = column_arrays
                            .iter()
                            .filter_map(|per_batch| per_batch.get(batch_idx).cloned())
                            .collect();
                        let updated_fields: Vec<Arc<Field>> = orig_batch
                            .schema()
                            .fields()
                            .iter()
                            .zip(cols.iter())
                            .map(|(f, arr)| {
                                Arc::new(
                                    f.as_ref()
                                        .clone()
                                        .with_data_type(arr.data_type().clone())
                                        .with_nullable(f.is_nullable() || arr.null_count() > 0),
                                )
                            })
                            .collect();
                        let interim_schema = Arc::new(Schema::new_with_metadata(
                            updated_fields,
                            orig_batch.schema().metadata().clone(),
                        ));
                        let interim = if cols.is_empty() {
                            RecordBatch::try_new_with_options(
                                interim_schema,
                                cols,
                                &datafusion::arrow::record_batch::RecordBatchOptions::new()
                                    .with_row_count(Some(orig_batch.num_rows())),
                            )?
                        } else {
                            RecordBatch::try_new(interim_schema, cols)?
                        };
                        Ok(cast_record_batch_positionally(
                            interim,
                            Arc::clone(&target_schema),
                        )?)
                    })
                    .collect::<PlanResult<Vec<_>>>()?
            } else {
                vec![]
            };
            (target_schema, batches)
        } else if let [batch, ..] = batches.as_slice() {
            (batch.schema(), batches)
        } else {
            return Err(PlanError::invalid("missing schema for local relation"));
        };
        let table_provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        self.resolve_table_provider_with_rename(
            table_provider,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            state,
        )
    }

    pub(super) async fn resolve_query_hint(
        &self,
        input: spec::QueryPlan,
        name: String,
        parameters: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;

        let is_range = name.eq_ignore_ascii_case("REPARTITION_BY_RANGE");
        if is_range || name.eq_ignore_ascii_case("REPARTITION") {
            let mut parameters = parameters.into_iter().peekable();
            let num_partitions = if parameters.peek().is_some_and(is_partition_count_literal) {
                let parameter = parameters
                    .next()
                    .ok_or_else(|| PlanError::internal("missing hint parameter"))?;
                Some(
                    self.resolve_hint_partition_count(&name, &[parameter], input.schema(), state)
                        .await?,
                )
            } else {
                None
            };
            let columns = parameters
                .map(|parameter| match parameter {
                    spec::Expr::UnresolvedAttribute { .. } => Ok(parameter),
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(name) }) => {
                        let name = sail_sql_analyzer::expression::from_ast_object_name(
                            sail_sql_analyzer::parser::parse_object_name(&name)
                                .map_err(|e| PlanError::analysis(e.to_string()))?,
                        )?;
                        Ok(spec::Expr::UnresolvedAttribute {
                            name,
                            plan_id: None,
                            is_metadata_column: false,
                        })
                    }
                    _ => Err(PlanError::analysis(format!(
                        "{} hint parameters must be column names after the optional partition count",
                        name.to_ascii_uppercase()
                    ))),
                })
                .collect::<PlanResult<Vec<_>>>()?;
            // The range hint sorts each column ascending, like Spark.
            let columns = if is_range {
                columns
                    .into_iter()
                    .map(|column| {
                        spec::Expr::SortOrder(spec::SortOrder {
                            child: Box::new(column),
                            direction: spec::SortDirection::Ascending,
                            null_ordering: spec::NullOrdering::Unspecified,
                        })
                    })
                    .collect()
            } else {
                columns
            };
            let num_partitions = Some(num_partitions.unwrap_or(self.config.shuffle_partitions));
            if !columns.is_empty() {
                return self
                    .resolve_repartition_by_expression(input, columns, num_partitions, state)
                    .await;
            }
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    num_partitions,
                    ExplicitRepartitionKind::RoundRobin,
                )),
            }));
        }

        let repartition_kind = if name.eq_ignore_ascii_case("COALESCE") {
            Some(ExplicitRepartitionKind::Coalesce)
        } else {
            None
        };

        if let Some(repartition_kind) = repartition_kind {
            let num_partitions = self
                .resolve_hint_partition_count(&name, &parameters, input.schema(), state)
                .await?;
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    Some(num_partitions),
                    repartition_kind,
                )),
            }));
        }

        warn!("Hint operation is not yet supported and is a no-op");
        Ok(input)
    }

    async fn resolve_hint_partition_count(
        &self,
        hint_name: &str,
        parameters: &[spec::Expr],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<usize> {
        let hint_name = hint_name.to_uppercase();
        let [parameter] = parameters else {
            return Err(PlanError::analysis(format!(
                "{hint_name} hint requires exactly one partition count"
            )));
        };

        let expr = self
            .resolve_expression(parameter.clone(), schema, state)
            .await?;
        let value = literal_partition_count(&hint_name, &expr)?;
        if value < 1 {
            return Err(PlanError::invalid(format!(
                "{hint_name} hint requires at least one partition"
            )));
        }
        Ok(value)
    }

    pub(super) async fn resolve_query_collect_metrics(
        &self,
        _input: spec::QueryPlan,
        _name: String,
        _metrics: Vec<spec::Expr>,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("collect metrics"))
    }

    pub(super) async fn resolve_query_parse(
        &self,
        _parse: spec::Parse,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("parse"))
    }

    pub(super) async fn resolve_query_with_watermark(
        &self,
        _watermark: spec::WithWatermark,
        _state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        Err(PlanError::todo("with watermark"))
    }
}

fn is_partition_count_literal(expr: &spec::Expr) -> bool {
    // SQL signs are represented as unary functions before expression resolution.
    let expr = if let spec::Expr::UnresolvedFunction(function) = expr
        && matches!(function.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
        && let [argument] = function.arguments.as_slice()
    {
        argument
    } else {
        expr
    };
    // Sail also recognizes Int64 counts; Spark only recognizes Int8/Int16/Int32.
    matches!(
        expr,
        spec::Expr::Literal(
            spec::Literal::Int8 { .. }
                | spec::Literal::Int16 { .. }
                | spec::Literal::Int32 { .. }
                | spec::Literal::Int64 { .. }
        )
    )
}

// Int64 hint counts are a Sail extension: plans use usize and worker messages use u64.
// Accepting the type does not guarantee that an arbitrarily large count is executable.
fn literal_partition_count(hint_name: &str, expr: &Expr) -> PlanResult<usize> {
    match expr {
        Expr::Literal(ScalarValue::Int8(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int16(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int32(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int64(Some(value)), _metadata) => usize::try_from(*value)
            .map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint partition count is out of range"))
            }),
        _ => Err(PlanError::analysis(format!(
            "{hint_name} hint partition count must be an integer"
        ))),
    }
}

fn rewrite_single_column_ref(expr: Expr, from_name: &str, to_name: &str) -> PlanResult<Expr> {
    use datafusion_common::Column;
    use datafusion_common::tree_node::{Transformed, TreeNode};
    Ok(expr
        .transform_up(|node| match node {
            Expr::Column(col) if col.name == from_name => Ok(Transformed::yes(Expr::Column(
                Column::new_unqualified(to_name),
            ))),
            other => Ok(Transformed::no(other)),
        })?
        .data)
}

fn align_local_relation_struct_names(
    array: &ArrayRef,
    target_type: &DataType,
) -> PlanResult<ArrayRef> {
    match (array.data_type(), target_type) {
        (DataType::Struct(src_fields), DataType::Struct(dst_fields))
            if src_fields.len() == dst_fields.len() =>
        {
            let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() else {
                return Ok(Arc::clone(array));
            };
            let mut new_fields = Vec::with_capacity(src_fields.len());
            let mut new_cols = Vec::with_capacity(src_fields.len());
            for ((src_f, dst_f), col) in src_fields
                .iter()
                .zip(dst_fields.iter())
                .zip(struct_arr.columns())
            {
                let aligned_col = align_local_relation_struct_names(col, dst_f.data_type())?;
                new_fields.push(Arc::new(
                    Field::new(
                        dst_f.name(),
                        aligned_col.data_type().clone(),
                        src_f.is_nullable(),
                    )
                    .with_metadata(src_f.metadata().clone()),
                ));
                new_cols.push(aligned_col);
            }
            Ok(Arc::new(StructArray::try_new(
                new_fields.into(),
                new_cols,
                struct_arr.nulls().cloned(),
            )?))
        }
        (DataType::List(src_item), DataType::List(dst_item)) => {
            let Some(list_arr) = array.as_any().downcast_ref::<ListArray>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_vals =
                align_local_relation_struct_names(list_arr.values(), dst_item.data_type())?;
            let new_item = Arc::new(
                src_item
                    .as_ref()
                    .clone()
                    .with_data_type(aligned_vals.data_type().clone()),
            );
            Ok(Arc::new(ListArray::try_new(
                new_item,
                list_arr.offsets().clone(),
                aligned_vals,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::LargeList(src_item), DataType::LargeList(dst_item)) => {
            let Some(list_arr) = array.as_any().downcast_ref::<LargeListArray>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_vals =
                align_local_relation_struct_names(list_arr.values(), dst_item.data_type())?;
            let new_item = Arc::new(
                src_item
                    .as_ref()
                    .clone()
                    .with_data_type(aligned_vals.data_type().clone()),
            );
            Ok(Arc::new(LargeListArray::try_new(
                new_item,
                list_arr.offsets().clone(),
                aligned_vals,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::FixedSizeList(src_item, size), DataType::FixedSizeList(dst_item, _)) => {
            let Some(list_arr) = array.as_any().downcast_ref::<FixedSizeListArray>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_vals =
                align_local_relation_struct_names(list_arr.values(), dst_item.data_type())?;
            let new_item = Arc::new(
                src_item
                    .as_ref()
                    .clone()
                    .with_data_type(aligned_vals.data_type().clone()),
            );
            Ok(Arc::new(FixedSizeListArray::try_new(
                new_item,
                *size,
                aligned_vals,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::ListView(src_item), DataType::ListView(dst_item)) => {
            let Some(list_arr) = array.as_any().downcast_ref::<GenericListViewArray<i32>>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_vals =
                align_local_relation_struct_names(list_arr.values(), dst_item.data_type())?;
            let new_item = Arc::new(
                src_item
                    .as_ref()
                    .clone()
                    .with_data_type(aligned_vals.data_type().clone()),
            );
            Ok(Arc::new(GenericListViewArray::<i32>::try_new(
                new_item,
                list_arr.offsets().clone(),
                list_arr.sizes().clone(),
                aligned_vals,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::LargeListView(src_item), DataType::LargeListView(dst_item)) => {
            let Some(list_arr) = array.as_any().downcast_ref::<GenericListViewArray<i64>>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_vals =
                align_local_relation_struct_names(list_arr.values(), dst_item.data_type())?;
            let new_item = Arc::new(
                src_item
                    .as_ref()
                    .clone()
                    .with_data_type(aligned_vals.data_type().clone()),
            );
            Ok(Arc::new(GenericListViewArray::<i64>::try_new(
                new_item,
                list_arr.offsets().clone(),
                list_arr.sizes().clone(),
                aligned_vals,
                list_arr.nulls().cloned(),
            )?))
        }
        (DataType::Map(src_entries, sorted), DataType::Map(dst_entries, _)) => {
            let Some(map_arr) = array.as_any().downcast_ref::<MapArray>() else {
                return Ok(Arc::clone(array));
            };
            let aligned_entries = align_local_relation_struct_names(
                &(Arc::new(map_arr.entries().clone()) as ArrayRef),
                dst_entries.data_type(),
            )?;
            let Some(entries_struct) = aligned_entries.as_any().downcast_ref::<StructArray>()
            else {
                return Ok(Arc::clone(array));
            };
            let new_entries_field = Arc::new(
                src_entries
                    .as_ref()
                    .clone()
                    .with_data_type(entries_struct.data_type().clone()),
            );
            Ok(Arc::new(MapArray::try_new(
                new_entries_field,
                map_arr.offsets().clone(),
                entries_struct.clone(),
                map_arr.nulls().cloned(),
                *sorted,
            )?))
        }
        _ => Ok(Arc::clone(array)),
    }
}
