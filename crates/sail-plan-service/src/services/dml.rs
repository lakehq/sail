// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::DataType;
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::spec;
use sail_common_datafusion::catalog::{LakehouseOperation, TableKind};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, DeltaCheckConstraintExpr, DeltaConstraintViolation, MergeAssignment,
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
    OptionLayer, RowLevelTarget, SourceInfo, UpdateAssignment,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{LakeRelationResolution, LakeRelationWrite};
use sail_common_datafusion::lakesource::{
    LakeSource, PhysicalDeleteRequest, PhysicalMergeRequest, PhysicalTruncateRequest,
    PhysicalUpdateRequest,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::{build_datafusion_expression, build_datafusion_filter_expression};
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder};
use sail_plan_core::graph::{
    CommandEffect, CommandId, Deferred, PlanGraph, PlanRoot, RelationKind, SelectItem,
};

use crate::compile::{analyze_spec, compile_spec};
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};

struct ResolvedRowLevelTarget {
    lake_source: Arc<dyn LakeSource>,
    source_info: SourceInfo,
    target: RowLevelTarget,
    schema: Arc<arrow_schema::Schema>,
    live_properties: Vec<(String, String)>,
}

pub(crate) async fn resolve_delete(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    table: &spec::ObjectName,
    table_alias: Option<&spec::Identifier>,
    condition: Option<&spec::ExprWithSource>,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let resolved = resolve_row_level_target(context, config, table).await?;
    let df_condition = match condition {
        Some(cond) => {
            let expr = resolve_row_level_expr(
                context,
                config,
                Arc::clone(&kernels),
                &cond.expr,
                &resolved.schema,
                table_alias.map(AsRef::as_ref),
                table.parts().last().map(AsRef::as_ref),
            )
            .await?;
            if expr.is_volatile() {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in DELETE conditions"
                        .to_string(),
                ));
            }
            Some(ExprWithSource::new(expr, cond.source.clone()))
        }
        None => None,
    };
    let output_schema = if resolved.target.format.eq_ignore_ascii_case("delta") {
        affected_rows_schema()
    } else {
        Arc::new(arrow_schema::Schema::empty())
    };
    let request = PhysicalDeleteRequest {
        source_info: resolved.source_info,
        target: resolved.target,
        table_alias: table_alias.map(|id| id.as_ref().to_string()),
        condition: df_condition,
        case_sensitive: config.case_sensitive,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalDeleteBuilder {
        lake_source: resolved.lake_source,
        request,
        empty_output: false,
    });
    Ok((output_schema, CommandEffect::DataPublication, builder))
}

pub(crate) async fn resolve_update(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    table: &spec::ObjectName,
    table_alias: Option<&spec::Identifier>,
    assignments: &[(spec::ObjectName, spec::Expr)],
    condition: Option<&spec::ExprWithSource>,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let resolved = resolve_row_level_target(context, config, table).await?;
    let alias_str = table_alias.map(AsRef::as_ref);
    let table_leaf = table.parts().last().map(AsRef::as_ref);
    let df_condition = match condition {
        Some(cond) => {
            let expr = resolve_row_level_expr(
                context,
                config,
                Arc::clone(&kernels),
                &cond.expr,
                &resolved.schema,
                alias_str,
                table_leaf,
            )
            .await?;
            if expr.is_volatile() {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in UPDATE conditions"
                        .to_string(),
                ));
            }
            Some(ExprWithSource::new(expr, cond.source.clone()))
        }
        None => None,
    };

    let parsed_target_identifier: Vec<String> = table
        .parts()
        .iter()
        .map(|part| part.as_ref().to_string())
        .collect();
    let normalized_assignments = normalize_update_assignments(
        assignments,
        alias_str,
        &resolved.target.table_name,
        &parsed_target_identifier,
        &resolved.schema,
        config.case_sensitive,
    )?;

    let mut resolved_assignments = Vec::with_capacity(normalized_assignments.len());
    for (target_col, effective_expr) in normalized_assignments {
        let val = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &effective_expr,
            &resolved.schema,
            alias_str,
            table_leaf,
        )
        .await?;
        resolved_assignments.push(UpdateAssignment {
            column: target_col,
            value: val,
        });
    }

    let (generated_column_exprs, check_constraint_exprs) =
        if resolved.target.format.eq_ignore_ascii_case("delta") {
            let gen_exprs = resolve_delta_generated_column_exprs(
                context,
                config,
                Arc::clone(&kernels),
                &resolved.schema,
            )
            .await?;
            let raw_constraints = delta_constraints_from_schema_and_properties(
                resolved.schema.fields().iter().map(|f| f.as_ref()),
                &resolved.live_properties,
            )?;
            let check_exprs = resolve_delta_check_constraints(
                context,
                config,
                Arc::clone(&kernels),
                raw_constraints,
                &resolved.schema,
                &resolved.target.partition_by,
            )
            .await?;
            (gen_exprs, check_exprs)
        } else {
            (Vec::new(), Vec::new())
        };

    let output_schema = if resolved.target.format.eq_ignore_ascii_case("delta") {
        affected_rows_schema()
    } else {
        Arc::new(arrow_schema::Schema::empty())
    };
    let request = PhysicalUpdateRequest {
        source_info: resolved.source_info,
        target: resolved.target,
        table_alias: table_alias.map(|id| id.as_ref().to_string()),
        assignments: resolved_assignments,
        condition: df_condition,
        case_sensitive: config.case_sensitive,
        generated_column_exprs,
        check_constraint_exprs,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalUpdateBuilder {
        lake_source: resolved.lake_source,
        request,
    });
    Ok((output_schema, CommandEffect::DataPublication, builder))
}

fn rebuild_update_struct_spec(
    original: spec::Expr,
    data_type: &arrow_schema::DataType,
    assignments: &[(Vec<String>, spec::Expr)],
) -> PlanServiceResult<spec::Expr> {
    if assignments.is_empty() {
        return Ok(original);
    }
    if let Some((_, value)) = assignments.iter().find(|(path, _)| path.is_empty()) {
        if matches!(value, spec::Expr::Literal(spec::Literal::Null)) {
            return Ok(spec::Expr::Cast {
                expr: Box::new(value.clone()),
                cast_to_type: arrow_to_spec_type(data_type)?,
                naming: spec::CastNaming::Cast,
                is_try: false,
            });
        }
        return Ok(value.clone());
    }
    let arrow_schema::DataType::Struct(fields) = data_type else {
        return Err(PlanServiceError::InvalidInput(
            "nested UPDATE assignment requires a struct".to_string(),
        ));
    };
    let mut args = Vec::with_capacity(fields.len() * 2);
    for field in fields.iter() {
        args.push(spec::Expr::Literal(spec::Literal::Utf8 {
            value: Some(field.name().clone()),
        }));
        let child = spec::Expr::UnresolvedExtractValue {
            child: Box::new(original.clone()),
            extraction: Box::new(spec::Expr::Literal(spec::Literal::Utf8 {
                value: Some(field.name().clone()),
            })),
        };
        let child_assignments: Vec<(Vec<String>, spec::Expr)> = assignments
            .iter()
            .filter(|(path, _)| path.first() == Some(field.name()))
            .map(|(path, value)| (path[1..].to_vec(), value.clone()))
            .collect();
        let rebuilt_child =
            rebuild_update_struct_spec(child, field.data_type(), &child_assignments)?;
        args.push(rebuilt_child);
    }
    Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
        function_name: spec::ObjectName::bare("named_struct"),
        arguments: args,
        named_arguments: Vec::new(),
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
        ignore_nulls: None,
        filter: None,
        order_by: None,
    }))
}

fn normalize_update_assignments(
    assignments: &[(spec::ObjectName, spec::Expr)],
    target_alias: Option<&str>,
    target_identifier: &[String],
    parsed_target_identifier: &[String],
    schema: &Arc<arrow_schema::Schema>,
    case_sensitive: bool,
) -> PlanServiceResult<Vec<(String, spec::Expr)>> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut paths: Vec<Vec<String>> = Vec::new();
    type GroupedUpdateAssignment = (String, usize, Vec<(Vec<String>, spec::Expr)>);
    let mut grouped: Vec<GroupedUpdateAssignment> = Vec::new();

    for (column, value) in assignments {
        let mut parts: Vec<String> = column
            .parts()
            .iter()
            .map(|part| part.as_ref().to_string())
            .collect();
        let has_alias_qualifier =
            parts.len() > 1 && target_alias.is_some_and(|alias| names_equal(alias, &parts[0]));
        if has_alias_qualifier {
            parts.remove(0);
        } else if let Some(root_position) = parts
            .iter()
            .position(|part| field_names.iter().any(|name| names_equal(name, part)))
            && root_position > 0
        {
            let qualifier = &parts[..root_position];
            let matches_suffix = |ident: &[String]| {
                qualifier.len() <= ident.len()
                    && qualifier
                        .iter()
                        .zip(&ident[ident.len() - qualifier.len()..])
                        .all(|(left, right)| names_equal(left, right))
            };
            let qualifier_matches_target =
                matches_suffix(target_identifier) || matches_suffix(parsed_target_identifier);
            if qualifier_matches_target {
                parts.drain(..root_position);
            }
        }
        let Some(root_index) = parts
            .first()
            .and_then(|root| field_names.iter().position(|name| names_equal(name, root)))
        else {
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve UPDATE target column `{}`",
                parts.join(".")
            )));
        };
        let root_field = schema.field(root_index);
        let root_name = root_field.name().clone();
        let mut canonical_path = vec![root_name.clone()];
        let mut data_type = root_field.data_type().clone();
        for requested in &parts[1..] {
            let arrow_schema::DataType::Struct(fields) = &data_type else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot update nested field `{}` because `{}` is not a struct",
                    parts.join("."),
                    canonical_path.join(".")
                )));
            };
            let Some(field) = fields
                .iter()
                .find(|field| names_equal(field.name(), requested))
            else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot resolve UPDATE target field `{}`",
                    parts.join(".")
                )));
            };
            canonical_path.push(field.name().clone());
            data_type = field.data_type().clone();
        }
        if paths.iter().any(|existing| existing == &canonical_path) {
            return Err(PlanServiceError::InvalidInput(format!(
                "UPDATE assigns column '{}' more than once",
                canonical_path.join(".")
            )));
        }
        if paths.iter().any(|existing| {
            canonical_path.starts_with(existing) || existing.starts_with(&canonical_path)
        }) {
            return Err(PlanServiceError::InvalidInput(format!(
                "UPDATE assigns overlapping target path '{}' more than once",
                canonical_path.join(".")
            )));
        }
        paths.push(canonical_path.clone());

        let effective_value = if canonical_path.len() == 1
            && is_default_column_assignment(value, &[schema.as_ref()], case_sensitive)
        {
            resolve_default_column_spec_expr(root_field, DefaultColumnContext::Update)?
        } else {
            value.clone()
        };

        if let Some((_, _, list)) = grouped.iter_mut().find(|(root, _, _)| root == &root_name) {
            list.push((canonical_path[1..].to_vec(), effective_value));
        } else {
            grouped.push((
                root_name,
                root_index,
                vec![(canonical_path[1..].to_vec(), effective_value)],
            ));
        }
    }

    let mut out = Vec::with_capacity(grouped.len());
    for (column, root_index, col_assignments) in grouped {
        if col_assignments.len() == 1 && col_assignments[0].0.is_empty() {
            out.push((column, col_assignments[0].1.clone()));
        } else {
            let original = spec::Expr::UnresolvedAttribute {
                name: spec::ObjectName::bare(column.clone()),
                plan_id: None,
                is_metadata_column: false,
            };
            let rebuilt = rebuild_update_struct_spec(
                original,
                schema.field(root_index).data_type(),
                &col_assignments,
            )?;
            out.push((column, rebuilt));
        }
    }
    Ok(out)
}

pub(crate) async fn resolve_truncate_lake_table(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    table: &spec::ObjectName,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let resolved = resolve_row_level_target(context, config, table).await?;
    let output_schema = Arc::new(arrow_schema::Schema::empty());
    if partition.is_empty() {
        let request = PhysicalTruncateRequest {
            source_info: resolved.source_info,
            target: resolved.target,
        };
        let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalTruncateBuilder {
            lake_source: resolved.lake_source,
            request,
        });
        return Ok((output_schema, CommandEffect::DataPublication, builder));
    }
    let table_name = resolved.target.table_name.join(".");
    let partition_by = if resolved.target.format.eq_ignore_ascii_case("delta") {
        sail_common_datafusion::catalog::identity_partition_fields(&resolved.target.partition_by)
    } else {
        let metadata = resolved
            .lake_source
            .infer_metadata(
                &context.state(),
                SourceInfo {
                    paths: vec![resolved.target.location.clone()],
                    lakehouse_table: resolved.target.lakehouse_table.clone(),
                    schema: None,
                    constraints: Default::default(),
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: resolved.target.options.clone(),
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                },
            )
            .await?;
        metadata.partition_by.unwrap_or_default()
    };
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
        )));
    }
    let matches_col = |left: &str, right: &str| {
        left == right
            || (!config.case_sensitive
                && sail_common::utils::string::spark_case_insensitive_name_eq(left, right))
    };
    let mut seen = std::collections::HashSet::new();
    let mut predicates: Vec<datafusion_expr::Expr> = Vec::with_capacity(partition.len());
    for (ident, value_opt) in partition {
        let req_name = ident.as_ref();
        let mut matched_fields = partition_by
            .iter()
            .filter(|f| matches_col(&f.column, req_name));
        let Some(part_field) = matched_fields.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "`{req_name}` is not a valid partition column in table `{table_name}`."
            )));
        };
        if matched_fields.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{req_name}`"
            )));
        }
        if !seen.insert(part_field.column.as_str()) {
            return Err(PlanServiceError::InvalidInput(format!(
                "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                part_field.column
            )));
        }
        if !matches!(
            part_field.transform.unwrap_or_default(),
            sail_common_datafusion::catalog::PartitionTransform::Identity
        ) {
            return Err(PlanServiceError::Unsupported(format!(
                "TRUNCATE TABLE PARTITION is only supported on identity partition columns, but `{}` uses transform {:?}",
                part_field.column, part_field.transform
            )));
        }
        let Some(value_expr) = value_opt else {
            return Err(PlanServiceError::InvalidInput(format!(
                "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                part_field.column
            )));
        };
        let target_parts: Vec<spec::Identifier> = part_field
            .column
            .split('.')
            .map(spec::Identifier::from)
            .collect();
        let col_spec = spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::from(target_parts),
            plan_id: None,
            is_metadata_column: false,
        };
        let cmp_spec = if matches!(value_expr, spec::Expr::Literal(spec::Literal::Null)) {
            spec::Expr::IsNull(Box::new(col_spec))
        } else {
            spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("="),
                arguments: vec![col_spec, value_expr.clone()],
                named_arguments: Vec::new(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            })
        };
        let pred = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &cmp_spec,
            &resolved.schema,
            None,
            table.parts().last().map(AsRef::as_ref),
        )
        .await?;
        predicates.push(pred);
    }
    let combined = predicates
        .into_iter()
        .reduce(datafusion_expr::Expr::and)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(
                "TRUNCATE TABLE PARTITION requires at least one partition column".to_string(),
            )
        })?;
    let request = PhysicalDeleteRequest {
        source_info: resolved.source_info,
        target: resolved.target,
        table_alias: None,
        condition: Some(ExprWithSource::new(combined, None)),
        case_sensitive: config.case_sensitive,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalDeleteBuilder {
        lake_source: resolved.lake_source,
        request,
        empty_output: true,
    });
    Ok((output_schema, CommandEffect::DataPublication, builder))
}

struct PhysicalDeleteBuilder {
    lake_source: Arc<dyn LakeSource>,
    request: PhysicalDeleteRequest,
    empty_output: bool,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalDeleteBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let plan = self
            .lake_source
            .plan_physical_delete(state, self.request.clone())
            .await?;
        let plan =
            crate::execute::optimize_required_physical_plan(plan, state.config_options().as_ref())?;
        if self.empty_output {
            Ok(wrap_empty_barrier(plan))
        } else {
            Ok(plan)
        }
    }
}

struct PhysicalUpdateBuilder {
    lake_source: Arc<dyn LakeSource>,
    request: PhysicalUpdateRequest,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalUpdateBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let plan = self
            .lake_source
            .plan_physical_update(state, self.request.clone())
            .await?;
        Ok(crate::execute::optimize_required_physical_plan(
            plan,
            state.config_options().as_ref(),
        )?)
    }
}

struct PhysicalTruncateBuilder {
    lake_source: Arc<dyn LakeSource>,
    request: PhysicalTruncateRequest,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalTruncateBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let plan = self
            .lake_source
            .plan_physical_truncate(state, self.request.clone())
            .await?;
        let plan =
            crate::execute::optimize_required_physical_plan(plan, state.config_options().as_ref())?;
        Ok(wrap_empty_barrier(plan))
    }
}

fn wrap_empty_barrier(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let empty: Arc<dyn ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
        Arc::new(arrow_schema::Schema::empty()),
    ));
    Arc::new(sail_physical_plan::barrier::BarrierExec::new(
        vec![plan],
        empty,
    ))
}

#[derive(Clone, Copy)]
enum DefaultColumnContext {
    Update,
    MergeUpdate,
    MergeInsert,
}

fn is_default_column_assignment(
    expr: &spec::Expr,
    scope_schemas: &[&arrow_schema::Schema],
    case_sensitive: bool,
) -> bool {
    if matches!(expr, spec::Expr::DefaultColumnValue) {
        return true;
    }
    let spec::Expr::UnresolvedAttribute {
        name,
        plan_id: None,
        is_metadata_column: false,
    } = expr
    else {
        return false;
    };
    let [part] = name.parts() else {
        return false;
    };
    if !part.as_ref().eq_ignore_ascii_case("DEFAULT") {
        return false;
    }
    let shadowed_by_column = scope_schemas.iter().any(|schema| {
        schema.fields().iter().any(|f| {
            if case_sensitive {
                f.name() == part.as_ref()
            } else {
                f.name().eq_ignore_ascii_case(part.as_ref())
            }
        })
    });
    !shadowed_by_column
}

fn resolve_default_column_spec_expr(
    target_field: &arrow_schema::Field,
    ctx: DefaultColumnContext,
) -> PlanServiceResult<spec::Expr> {
    let features =
        sail_common_datafusion::column_features::ColumnFeatures::from_field(target_field);
    if features.identity().is_some() {
        return match ctx {
            DefaultColumnContext::MergeUpdate => Err(PlanServiceError::InvalidInput(format!(
                "MERGE UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
            DefaultColumnContext::MergeInsert => Err(PlanServiceError::Unsupported(
                "MERGE DEFAULT for an identity column is not supported; omit the column"
                    .to_string(),
            )),
            DefaultColumnContext::Update => Err(PlanServiceError::InvalidInput(format!(
                "UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
        };
    }
    if let Some(default_sql) = features.current_default() {
        let ast = sail_sql_analyzer::parser::parse_expression(&default_sql).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to parse DEFAULT expression '{default_sql}' for column '{}': {e}",
                target_field.name()
            ))
        })?;
        let expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to analyze DEFAULT expression '{default_sql}' for column '{}': {e}",
                target_field.name()
            ))
        })?;
        Ok(expr)
    } else if !target_field.is_nullable() {
        Err(PlanServiceError::InvalidInput(format!(
            "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Column '{}' is not nullable and has no default value",
            target_field.name()
        )))
    } else {
        Ok(spec::Expr::Literal(spec::Literal::Null))
    }
}

fn affected_rows_schema() -> Arc<arrow_schema::Schema> {
    Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "num_affected_rows",
        DataType::Int64,
        false,
    )]))
}

async fn resolve_row_level_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
) -> PlanServiceResult<ResolvedRowLevelTarget> {
    let registry = context.extension::<DataSourceRegistry>()?;
    if let [format_part, path_part] = table.parts() {
        let format = format_part.as_ref().to_ascii_lowercase();
        if let Ok(lake_source) = registry.get_lake_source(&format) {
            let location = path_part.as_ref().to_string();
            let probe_info = SourceInfo {
                paths: vec![location.clone()],
                lakehouse_table: None,
                schema: None,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![],
                read_case_sensitive: config.case_sensitive,
                snapshot_pins: None,
            };
            let metadata = lake_source
                .infer_metadata(&context.state(), probe_info)
                .await?;
            let source_info = SourceInfo {
                paths: vec![location.clone()],
                lakehouse_table: None,
                schema: Some(metadata.schema.as_ref().clone()),
                constraints: Default::default(),
                partition_by: metadata
                    .partition_by
                    .clone()
                    .map(|fields| fields.into_iter().map(|f| f.column).collect())
                    .unwrap_or_default(),
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::TablePropertyList {
                    items: metadata.properties.clone(),
                }],
                read_case_sensitive: config.case_sensitive,
                snapshot_pins: None,
            };
            let target = RowLevelTarget {
                table_name: table.clone().into(),
                format,
                location,
                partition_by: source_info.partition_by.clone(),
                options: source_info.options.clone(),
                lakehouse_table: None,
            };
            return Ok(ResolvedRowLevelTarget {
                lake_source,
                source_info,
                target,
                schema: metadata.schema,
                live_properties: metadata.properties,
            });
        }
    }

    let manager = context.extension::<CatalogManager>()?;
    let table_parts: Vec<String> = table.clone().into();
    let fqn = manager.resolve_fully_qualified_object_name(&table_parts)?;
    let ((status, resolved), effective_fqn, lake_relation_options) = match manager
        .get_lakehouse_table(
            &fqn,
            ResolveLakehouseTableRequest {
                catalog_table: fqn.clone(),
                operation: LakehouseOperation::Write,
                requested_format: None,
                options: Vec::new(),
            },
        )
        .await
    {
        Ok(found) => (found, fqn, Vec::new()),
        Err(
            error @ (CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::InvalidNamespace(_)),
        ) => {
            let Some((candidate_name, base_parts)) = table_parts.split_last() else {
                return Err(error.into());
            };
            if base_parts.is_empty() {
                return Err(error.into());
            }
            let base_fqn = manager.resolve_fully_qualified_object_name(base_parts)?;
            let base_lookup = match manager
                .get_lakehouse_table(
                    &base_fqn,
                    ResolveLakehouseTableRequest {
                        catalog_table: base_fqn.clone(),
                        operation: LakehouseOperation::Write,
                        requested_format: None,
                        options: Vec::new(),
                    },
                )
                .await
            {
                Ok(found) => found,
                Err(
                    CatalogError::NotFound(_, _)
                    | CatalogError::NotSupported(_)
                    | CatalogError::InvalidNamespace(_)
                    | CatalogError::InvalidArgument(_),
                ) => return Err(error.into()),
                Err(base_error) => return Err(base_error.into()),
            };
            let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                return Err(error.into());
            };
            let Some(lake_source) = registry.get_lake_source_if_supported(format.as_str())? else {
                return Err(error.into());
            };
            let Some(relation_provider) = lake_source.relation_provider() else {
                return Err(error.into());
            };
            match relation_provider.resolve_relation(candidate_name) {
                LakeRelationResolution::Unrecognized => return Err(error.into()),
                LakeRelationResolution::Unsupported { reason } => {
                    return Err(PlanServiceError::Unsupported(reason));
                }
                LakeRelationResolution::Supported(relation) => match relation.write() {
                    LakeRelationWrite::Disallowed { reason } => {
                        return Err(PlanServiceError::InvalidInput(reason.clone()));
                    }
                    LakeRelationWrite::Options(opts) => (base_lookup, base_fqn, opts.clone()),
                },
            }
        }
        Err(error) => return Err(error.into()),
    };
    let TableKind::Table {
        columns,
        location,
        format,
        partition_by,
        sort_by,
        bucket_by,
        properties,
        ..
    } = status.kind
    else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Target '{}' is not a table",
            table_parts.join(".")
        )));
    };
    let format = format.to_ascii_lowercase();
    let lake_source = registry.get_lake_source(&format)?;
    let location = location.ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("Table '{}' has no location", table_parts.join(".")))
    })?;
    let catalog_table = resolved.execution.catalog_table.clone();
    let lakehouse_table = begin_table_access_and_install_credentials(
        context,
        &catalog_table,
        None,
        resolved.execution,
        TableAccessPurpose::DataWrite,
        resolved.initial_credentials,
    )
    .await?;
    let catalog_schema = Arc::new(arrow_schema::Schema::new(
        columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
    ));
    let partition_cols: Vec<String> = partition_by.into_iter().map(|p| p.column).collect();
    let catalog_properties = properties.clone();
    let mut options = vec![OptionLayer::TablePropertyList { items: properties }];
    if !lake_relation_options.is_empty() {
        options.push(OptionLayer::OptionList {
            items: lake_relation_options,
        });
    }
    let probe_info = SourceInfo {
        paths: vec![location.clone()],
        lakehouse_table: Some(lakehouse_table.clone()),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: options.clone(),
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let (schema, live_properties, effective_partition_cols) = match lake_source
        .infer_metadata(&context.state(), probe_info)
        .await
    {
        Ok(metadata) => {
            let parts = metadata
                .partition_by
                .map(|fields| fields.into_iter().map(|f| f.column).collect::<Vec<_>>())
                .filter(|v| !v.is_empty())
                .unwrap_or(partition_cols);
            (metadata.schema, metadata.properties, parts)
        }
        Err(_) => (catalog_schema, catalog_properties, partition_cols),
    };
    let source_info = SourceInfo {
        paths: vec![location.clone()],
        lakehouse_table: Some(lakehouse_table.clone()),
        schema: None,
        constraints: Default::default(),
        partition_by: effective_partition_cols.clone(),
        bucket_by: bucket_by.map(Into::into),
        sort_order: sort_by.into_iter().map(Into::into).collect(),
        options: options.clone(),
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let target = RowLevelTarget {
        table_name: effective_fqn,
        format,
        location,
        partition_by: effective_partition_cols,
        options,
        lakehouse_table: Some(lakehouse_table),
    };
    Ok(ResolvedRowLevelTarget {
        lake_source,
        source_info,
        target,
        schema,
        live_properties,
    })
}

pub(crate) async fn resolve_row_level_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: &spec::Expr,
    schema: &Arc<arrow_schema::Schema>,
    table_alias: Option<&str>,
    table_name: Option<&str>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let spec_fields: Vec<spec::Field> = schema
        .fields()
        .iter()
        .map(|f| {
            Ok(spec::Field {
                name: f.name().clone(),
                data_type: arrow_to_spec_type(f.data_type())?,
                nullable: f.is_nullable(),
                metadata: f
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            })
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;
    let mut input_plan = spec::QueryPlan::new(spec::QueryNode::LocalRelation {
        data: None,
        schema: Some(spec::Schema {
            fields: spec_fields.into(),
        }),
    });
    if let Some(alias) = table_alias.or(table_name) {
        input_plan = spec::QueryPlan::new(spec::QueryNode::SubqueryAlias {
            input: Box::new(input_plan),
            alias: spec::Identifier::from(alias),
            qualifier: Vec::new(),
        });
    }
    let proj_query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
        input: Some(Box::new(input_plan)),
        expressions: vec![expr.clone()],
    }));
    let compiled = Box::pin(compile_spec(
        context,
        config,
        Arc::clone(&kernels),
        &proj_query,
    ))
    .await?;
    let graph = compiled.admitted.graph();
    let PlanRoot::Relation(root) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid row-level expression".to_string(),
        ));
    };
    let Some(rel) = graph.relation(root) else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid row-level expression".to_string(),
        ));
    };
    let RelationKind::Project(proj) = &rel.kind else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid row-level expression".to_string(),
        ));
    };
    let Some(SelectItem::Expression { expression, .. }) = proj.items.first() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid row-level expression".to_string(),
        ));
    };
    let input_rel = graph.relation(proj.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("Missing row-level expression input".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &input_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "Unresolved row-level expression schema".to_string(),
        ));
    };
    if let Some(expr) = build_datafusion_expression(graph, *expression, schema, kernels.as_ref())? {
        return Ok(expr);
    }
    build_datafusion_filter_expression(graph, *expression, schema.as_ref(), Some(rel_schema))?
        .ok_or_else(|| {
            PlanServiceError::Unsupported(
                "row-level expression cannot be lowered to DataFusion expression".to_string(),
            )
        })
}

fn arrow_to_spec_type(dt: &DataType) -> PlanServiceResult<spec::DataType> {
    match dt {
        DataType::Null => Ok(spec::DataType::Null),
        DataType::Boolean => Ok(spec::DataType::Boolean),
        DataType::Int8 => Ok(spec::DataType::Int8),
        DataType::Int16 => Ok(spec::DataType::Int16),
        DataType::Int32 => Ok(spec::DataType::Int32),
        DataType::Int64 => Ok(spec::DataType::Int64),
        DataType::UInt8 => Ok(spec::DataType::UInt8),
        DataType::UInt16 => Ok(spec::DataType::UInt16),
        DataType::UInt32 => Ok(spec::DataType::UInt32),
        DataType::UInt64 => Ok(spec::DataType::UInt64),
        DataType::Float16 => Ok(spec::DataType::Float16),
        DataType::Float32 => Ok(spec::DataType::Float32),
        DataType::Float64 => Ok(spec::DataType::Float64),
        DataType::Decimal128(precision, scale) => Ok(spec::DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal256(precision, scale) => Ok(spec::DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(spec::DataType::Utf8),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            Ok(spec::DataType::Binary)
        }
        DataType::FixedSizeBinary(size) => Ok(spec::DataType::FixedSizeBinary { size: *size }),
        DataType::Date32 => Ok(spec::DataType::Date32),
        DataType::Date64 => Ok(spec::DataType::Date64),
        DataType::Timestamp(unit, tz) => Ok(spec::DataType::Timestamp {
            time_unit: match unit {
                arrow_schema::TimeUnit::Second => spec::TimeUnit::Second,
                arrow_schema::TimeUnit::Millisecond => spec::TimeUnit::Millisecond,
                arrow_schema::TimeUnit::Microsecond => spec::TimeUnit::Microsecond,
                arrow_schema::TimeUnit::Nanosecond => spec::TimeUnit::Nanosecond,
            },
            timestamp_type: if tz.is_some() {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            },
        }),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            Ok(spec::DataType::List {
                data_type: Box::new(arrow_to_spec_type(f.data_type())?),
                nullable: f.is_nullable(),
            })
        }
        DataType::Map(entries, keys_sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Ok(spec::DataType::Utf8);
            };
            if fields.len() != 2 {
                return Ok(spec::DataType::Utf8);
            }
            Ok(spec::DataType::Map {
                key_type: Box::new(arrow_to_spec_type(fields[0].data_type())?),
                value_type: Box::new(arrow_to_spec_type(fields[1].data_type())?),
                value_type_nullable: fields[1].is_nullable(),
                keys_sorted: *keys_sorted,
            })
        }
        DataType::Struct(fields) => Ok(spec::DataType::Struct {
            fields: fields
                .iter()
                .map(|f| {
                    Ok(spec::Field {
                        name: f.name().clone(),
                        data_type: arrow_to_spec_type(f.data_type())?,
                        nullable: f.is_nullable(),
                        metadata: f
                            .metadata()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    })
                })
                .collect::<PlanServiceResult<Vec<_>>>()?
                .into(),
        }),
        _ => Ok(spec::DataType::Utf8),
    }
}

pub(crate) async fn resolve_merge(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    merge: &spec::MergeInto,
    _graph_snapshot: &PlanGraph,
    _command_id: CommandId,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let resolved = resolve_row_level_target(context, config, &merge.target).await?;
    let target_alias = merge
        .target_alias
        .as_ref()
        .map(|id| id.as_ref().to_string());
    let target_leaf = merge.target.parts().last().map(|p| p.as_ref().to_string());

    let (source_schema, source_alias, source_plan_id, source_table_plan) = match &merge.source {
        spec::MergeSource::Query { input, alias } => {
            let query_plan = spec::Plan::Query((**input).clone());
            let (analyzed, _) = Box::pin(analyze_spec(
                context,
                config,
                Arc::clone(&kernels),
                &query_plan,
            ))
            .await?;
            let g = analyzed.graph();
            let PlanRoot::Relation(root) = g.root() else {
                return Err(PlanServiceError::InvalidInput(
                    "MERGE source query did not analyze to relation".to_string(),
                ));
            };
            let rel = g.relation(root).ok_or_else(|| {
                PlanServiceError::InvalidInput("MERGE source query relation missing".to_string())
            })?;
            let Deferred::Ready(rel_schema) = &rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "MERGE source query schema not ready".to_string(),
                ));
            };
            let arrow_schema = Arc::new(relation_schema_to_arrow(
                g.symbols(),
                g.data_types(),
                rel_schema,
            )?);
            let extracted_alias = alias.as_ref().map(|a| a.as_ref().to_string()).or_else(|| {
                if let spec::QueryNode::SubqueryAlias { alias: inner, .. } = &input.node {
                    Some(inner.as_ref().to_string())
                } else {
                    None
                }
            });
            let inner_plan_id =
                if let spec::QueryNode::SubqueryAlias { input: inner, .. } = &input.node {
                    inner.plan_id
                } else {
                    None
                };
            let src_plan_id = input.plan_id.or(inner_plan_id);
            (arrow_schema, extracted_alias, src_plan_id, None)
        }
        spec::MergeSource::Table { name, alias } => {
            let read_plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Read {
                read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                    name: name.clone(),
                    temporal: None,
                    sample: None,
                    options: Vec::new(),
                })),
                is_streaming: false,
            }));
            let (analyzed, _) = Box::pin(analyze_spec(
                context,
                config,
                Arc::clone(&kernels),
                &read_plan,
            ))
            .await?;
            let g = analyzed.graph();
            let PlanRoot::Relation(root) = g.root() else {
                return Err(PlanServiceError::InvalidInput(
                    "MERGE source table did not analyze to relation".to_string(),
                ));
            };
            let rel = g.relation(root).ok_or_else(|| {
                PlanServiceError::InvalidInput("MERGE source table relation missing".to_string())
            })?;
            let Deferred::Ready(rel_schema) = &rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "MERGE source table schema not ready".to_string(),
                ));
            };
            let arrow_schema = Arc::new(relation_schema_to_arrow(
                g.symbols(),
                g.data_types(),
                rel_schema,
            )?);
            let src_alias = alias
                .as_ref()
                .map(|a| a.as_ref().to_string())
                .or_else(|| name.parts().last().map(|p| p.as_ref().to_string()));
            (arrow_schema, src_alias, None, Some(read_plan))
        }
    };

    let source_column_aliases: Vec<(String, String)> = source_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            (
                f.name().clone(),
                format!("__sail_merge_src_{i}_{}", f.name()),
            )
        })
        .collect();

    let on_expr = resolve_merge_expr(
        context,
        config,
        Arc::clone(&kernels),
        &merge.on_condition.expr,
        &resolved.schema,
        &source_schema,
        &source_column_aliases,
        target_alias.as_deref().or(target_leaf.as_deref()),
        source_alias.as_deref(),
        source_plan_id,
    )
    .await?;
    if on_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }

    let target_col_names: std::collections::HashSet<String> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let source_col_names: std::collections::HashSet<String> = source_column_aliases
        .iter()
        .map(|(_, alias)| alias.clone())
        .collect();
    let (join_key_pairs, residual_predicates, target_only_predicates) =
        split_merge_on_predicates(&on_expr, &target_col_names, &source_col_names);

    let is_iceberg = resolved.target.format.eq_ignore_ascii_case("iceberg");
    let with_schema_evolution = merge.with_schema_evolution
        && (!is_iceberg
            || table_property_bool(
                &resolved.target.options,
                "write.spark.auto-schema-evolution.enabled",
            )
            .unwrap_or(true));

    let evolved_target_schema = if with_schema_evolution {
        let mut fields = resolved.schema.fields().to_vec();
        let names_match = |a: &str, b: &str| {
            if config.case_sensitive {
                a == b
            } else {
                a.eq_ignore_ascii_case(b)
            }
        };
        let has_star = merge.clauses.iter().any(|clause| {
            matches!(
                clause,
                spec::MergeClause::Matched(spec::MergeMatchedClause {
                    action: spec::MergeMatchedAction::UpdateAll,
                    ..
                }) | spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                    action: spec::MergeNotMatchedByTargetAction::InsertAll,
                    ..
                })
            )
        });
        if has_star {
            for src_field in source_schema.fields() {
                if !fields
                    .iter()
                    .any(|f| names_match(f.name(), src_field.name()))
                {
                    fields.push(Arc::new(src_field.as_ref().clone().with_nullable(true)));
                }
            }
        }
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            resolved.schema.metadata().clone(),
        ))
    } else {
        Arc::clone(&resolved.schema)
    };

    let mut matched_clauses = Vec::new();
    let mut not_matched_by_source_clauses = Vec::new();
    let mut not_matched_by_target_clauses = Vec::new();

    for clause in &merge.clauses {
        match clause {
            spec::MergeClause::Matched(c) => {
                let cond = match &c.condition {
                    Some(cond) => {
                        let resolved_cond = resolve_merge_expr(
                            context,
                            config,
                            Arc::clone(&kernels),
                            &cond.expr,
                            &evolved_target_schema,
                            &source_schema,
                            &source_column_aliases,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                            source_alias.as_deref(),
                            source_plan_id,
                        )
                        .await?;
                        if resolved_cond.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(resolved_cond, cond.source.clone()))
                    }
                    None => None,
                };
                let action = match &c.action {
                    spec::MergeMatchedAction::Delete => MergeMatchedAction::Delete,
                    spec::MergeMatchedAction::UpdateAll => MergeMatchedAction::UpdateAll,
                    spec::MergeMatchedAction::UpdateSet(assignments) => {
                        let mut seen_cols = std::collections::HashSet::new();
                        let mut resolved_asgn = Vec::with_capacity(assignments.len());
                        for (col_name, val_expr) in assignments {
                            let target_col = match_merge_target_column(
                                col_name,
                                &evolved_target_schema,
                                config.case_sensitive,
                                with_schema_evolution,
                            )?;
                            let dup_key = if config.case_sensitive {
                                target_col.clone()
                            } else {
                                target_col.to_ascii_lowercase()
                            };
                            if !seen_cols.insert(dup_key) {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "MERGE assigns target column `{target_col}` more than once"
                                )));
                            }
                            let effective_expr = if is_default_column_assignment(
                                val_expr,
                                &[evolved_target_schema.as_ref(), source_schema.as_ref()],
                                config.case_sensitive,
                            ) {
                                let field = evolved_target_schema
                                    .field_with_name(&target_col)
                                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                                resolve_default_column_spec_expr(
                                    field,
                                    DefaultColumnContext::MergeUpdate,
                                )?
                            } else {
                                val_expr.clone()
                            };
                            let val = resolve_merge_expr(
                                context,
                                config,
                                Arc::clone(&kernels),
                                &effective_expr,
                                &evolved_target_schema,
                                &source_schema,
                                &source_column_aliases,
                                target_alias.as_deref().or(target_leaf.as_deref()),
                                source_alias.as_deref(),
                                source_plan_id,
                            )
                            .await?;
                            resolved_asgn.push(MergeAssignment {
                                column: target_col,
                                value: val,
                            });
                        }
                        MergeMatchedAction::UpdateSet(resolved_asgn)
                    }
                };
                matched_clauses.push(MergeMatchedClause {
                    condition: cond,
                    action,
                });
            }
            spec::MergeClause::NotMatchedBySource(c) => {
                let cond = match &c.condition {
                    Some(cond) => {
                        let resolved_cond = resolve_row_level_expr(
                            context,
                            config,
                            Arc::clone(&kernels),
                            &cond.expr,
                            &evolved_target_schema,
                            target_alias.as_deref(),
                            target_leaf.as_deref(),
                        )
                        .await?;
                        if resolved_cond.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(resolved_cond, cond.source.clone()))
                    }
                    None => None,
                };
                let action = match &c.action {
                    spec::MergeNotMatchedBySourceAction::Delete => {
                        MergeNotMatchedBySourceAction::Delete
                    }
                    spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                        let mut seen_cols = std::collections::HashSet::new();
                        let mut resolved_asgn = Vec::with_capacity(assignments.len());
                        for (col_name, val_expr) in assignments {
                            let target_col = match_merge_target_column(
                                col_name,
                                &evolved_target_schema,
                                config.case_sensitive,
                                with_schema_evolution,
                            )?;
                            let dup_key = if config.case_sensitive {
                                target_col.clone()
                            } else {
                                target_col.to_ascii_lowercase()
                            };
                            if !seen_cols.insert(dup_key) {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "MERGE assigns target column `{target_col}` more than once"
                                )));
                            }
                            let effective_expr = if is_default_column_assignment(
                                val_expr,
                                &[evolved_target_schema.as_ref()],
                                config.case_sensitive,
                            ) {
                                let field = evolved_target_schema
                                    .field_with_name(&target_col)
                                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                                resolve_default_column_spec_expr(
                                    field,
                                    DefaultColumnContext::MergeUpdate,
                                )?
                            } else {
                                val_expr.clone()
                            };
                            let val = resolve_row_level_expr(
                                context,
                                config,
                                Arc::clone(&kernels),
                                &effective_expr,
                                &evolved_target_schema,
                                target_alias.as_deref(),
                                target_leaf.as_deref(),
                            )
                            .await?;
                            resolved_asgn.push(MergeAssignment {
                                column: target_col,
                                value: val,
                            });
                        }
                        MergeNotMatchedBySourceAction::UpdateSet(resolved_asgn)
                    }
                };
                not_matched_by_source_clauses.push(MergeNotMatchedBySourceClause {
                    condition: cond,
                    action,
                });
            }
            spec::MergeClause::NotMatchedByTarget(c) => {
                let cond = match &c.condition {
                    Some(cond) => {
                        let resolved_cond = resolve_merge_source_only_expr(
                            context,
                            config,
                            Arc::clone(&kernels),
                            &cond.expr,
                            &source_schema,
                            &source_column_aliases,
                            source_alias.as_deref(),
                            source_plan_id,
                        )
                        .await?;
                        if resolved_cond.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(resolved_cond, cond.source.clone()))
                    }
                    None => None,
                };
                let action = match &c.action {
                    spec::MergeNotMatchedByTargetAction::InsertAll => {
                        MergeNotMatchedByTargetAction::InsertAll
                    }
                    spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values } => {
                        let mut seen_cols = std::collections::HashSet::new();
                        let mut cols = Vec::with_capacity(columns.len());
                        for col_name in columns {
                            let target_col = match_merge_target_column(
                                col_name,
                                &resolved.schema,
                                config.case_sensitive,
                                with_schema_evolution,
                            )?;
                            let dup_key = if config.case_sensitive {
                                target_col.clone()
                            } else {
                                target_col.to_ascii_lowercase()
                            };
                            if !seen_cols.insert(dup_key) {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "MERGE assigns target column `{target_col}` more than once"
                                )));
                            }
                            cols.push(target_col);
                        }
                        let mut vals = Vec::with_capacity(values.len());
                        for (col_idx, v) in values.iter().enumerate() {
                            let effective_expr = if is_default_column_assignment(
                                v,
                                &[source_schema.as_ref()],
                                config.case_sensitive,
                            ) {
                                let target_col = &cols[col_idx];
                                let field = resolved
                                    .schema
                                    .field_with_name(target_col)
                                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                                resolve_default_column_spec_expr(
                                    field,
                                    DefaultColumnContext::MergeInsert,
                                )?
                            } else {
                                v.clone()
                            };
                            vals.push(
                                resolve_merge_source_only_expr(
                                    context,
                                    config,
                                    Arc::clone(&kernels),
                                    &effective_expr,
                                    &source_schema,
                                    &source_column_aliases,
                                    source_alias.as_deref(),
                                    source_plan_id,
                                )
                                .await?,
                            );
                        }
                        MergeNotMatchedByTargetAction::InsertColumns {
                            columns: cols,
                            values: vals,
                        }
                    }
                };
                not_matched_by_target_clauses.push(MergeNotMatchedByTargetClause {
                    condition: cond,
                    action,
                });
            }
        }
    }

    let (generated_column_exprs, default_column_exprs, check_constraint_exprs) =
        if resolved.target.format.eq_ignore_ascii_case("delta") {
            let gen_exprs = resolve_delta_generated_column_exprs(
                context,
                config,
                Arc::clone(&kernels),
                &resolved.schema,
            )
            .await?;
            let def_exprs = resolve_delta_default_column_exprs(
                context,
                config,
                Arc::clone(&kernels),
                &resolved.schema,
            )
            .await?;
            let raw_constraints = delta_constraints_from_schema_and_properties(
                resolved.schema.fields().iter().map(|f| f.as_ref()),
                &resolved.live_properties,
            )?;
            let check_exprs = resolve_delta_check_constraints(
                context,
                config,
                Arc::clone(&kernels),
                raw_constraints,
                &resolved.schema,
                &resolved.target.partition_by,
            )
            .await?;
            (gen_exprs, def_exprs, check_exprs)
        } else {
            (Vec::new(), Vec::new(), Vec::new())
        };

    let output_schema = if resolved.target.format.eq_ignore_ascii_case("delta") {
        CommandOutput::MergeRows.schema()
    } else {
        Arc::new(arrow_schema::Schema::empty())
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalMergeBuilder {
        context: context.clone(),
        config: config.clone(),
        kernels,
        lake_source: resolved.lake_source,
        target_source_info: resolved.source_info,
        target: resolved.target,
        target_alias,
        source_alias,
        source_table_plan,
        with_schema_evolution,
        source_column_aliases,
        on_condition: ExprWithSource::new(on_expr, merge.on_condition.source.clone()),
        matched_clauses,
        not_matched_by_source_clauses,
        not_matched_by_target_clauses,
        join_key_pairs,
        residual_predicates,
        target_only_predicates,
        generated_column_exprs,
        default_column_exprs,
        check_constraint_exprs,
    });
    Ok((output_schema, CommandEffect::DataPublication, builder))
}

struct PhysicalMergeBuilder {
    context: SessionContext,
    config: ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    lake_source: Arc<dyn LakeSource>,
    target_source_info: SourceInfo,
    target: RowLevelTarget,
    target_alias: Option<String>,
    source_alias: Option<String>,
    source_table_plan: Option<spec::Plan>,
    with_schema_evolution: bool,
    source_column_aliases: Vec<(String, String)>,
    on_condition: ExprWithSource,
    matched_clauses: Vec<MergeMatchedClause>,
    not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    join_key_pairs: Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>,
    residual_predicates: Vec<datafusion_expr::Expr>,
    target_only_predicates: Vec<datafusion_expr::Expr>,
    generated_column_exprs: Vec<(String, datafusion_expr::Expr)>,
    default_column_exprs: Vec<(String, datafusion_expr::Expr)>,
    check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalMergeBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let raw_source = if let Some(input) = inputs.into_iter().next() {
            input
        } else if let Some(plan) = &self.source_table_plan {
            let compiled = Box::pin(compile_spec(
                &self.context,
                &self.config,
                Arc::clone(&self.kernels),
                plan,
            ))
            .await
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
            let source_plan = build_execution_plan(&compiled.admitted, state).await?;
            crate::execute::optimize_physical_plan(source_plan, state)?
        } else {
            return Err(PlanBackendError::Admission(
                "MERGE source plan is missing".to_string(),
            ));
        };
        let src_schema = raw_source.schema();
        let alias_exprs: Vec<ProjectionExpr> = src_schema
            .fields()
            .iter()
            .enumerate()
            .zip(self.source_column_aliases.iter())
            .map(|((idx, field), (_, alias))| {
                ProjectionExpr::new(
                    Arc::new(PhysicalColumn::new(field.name(), idx)),
                    alias.clone(),
                )
            })
            .collect();
        let aliased_source: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(alias_exprs, raw_source)?);
        let request = PhysicalMergeRequest {
            target_source_info: self.target_source_info.clone(),
            target: self.target.clone(),
            target_alias: self.target_alias.clone(),
            source_alias: self.source_alias.clone(),
            source_plan: aliased_source,
            with_schema_evolution: self.with_schema_evolution,
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::from(
                sail_common_datafusion::utils::datetime::resolve_spark_timezone(
                    &self.config.session_timezone,
                )
                .as_ref(),
            ),
            source_column_aliases: self.source_column_aliases.clone(),
            on_condition: self.on_condition.clone(),
            matched_clauses: self.matched_clauses.clone(),
            not_matched_by_source_clauses: self.not_matched_by_source_clauses.clone(),
            not_matched_by_target_clauses: self.not_matched_by_target_clauses.clone(),
            join_key_pairs: self.join_key_pairs.clone(),
            residual_predicates: self.residual_predicates.clone(),
            target_only_predicates: self.target_only_predicates.clone(),
            generated_column_exprs: self.generated_column_exprs.clone(),
            default_column_exprs: self.default_column_exprs.clone(),
            check_constraint_exprs: self.check_constraint_exprs.clone(),
        };
        let plan = self.lake_source.plan_physical_merge(state, request).await?;
        Ok(crate::execute::optimize_required_physical_plan(
            plan,
            state.config_options().as_ref(),
        )?)
    }
}

fn match_merge_target_column(
    col_name: &spec::ObjectName,
    schema: &arrow_schema::Schema,
    case_sensitive: bool,
    with_schema_evolution: bool,
) -> PlanServiceResult<String> {
    let leaf =
        col_name.parts().last().map(AsRef::as_ref).ok_or_else(|| {
            PlanServiceError::InvalidInput("empty MERGE target column".to_string())
        })?;
    if let Some(found) = schema
        .fields()
        .iter()
        .find(|f| {
            if case_sensitive {
                f.name() == leaf
            } else {
                f.name().eq_ignore_ascii_case(leaf)
            }
        })
        .map(|f| f.name().clone())
    {
        return Ok(found);
    }
    if with_schema_evolution {
        return Ok(leaf.to_string());
    }
    Err(PlanServiceError::InvalidInput(format!(
        "MERGE target column '{leaf}' not found"
    )))
}

async fn resolve_merge_source_only_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: &spec::Expr,
    source_schema: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let fields: Vec<spec::Field> = source_schema
        .fields()
        .iter()
        .map(|f| {
            Ok(spec::Field {
                name: f.name().clone(),
                data_type: arrow_to_spec_type(f.data_type())?,
                nullable: f.is_nullable(),
                metadata: f
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            })
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;
    let mut source_rel = spec::QueryPlan {
        node: spec::QueryNode::LocalRelation {
            data: None,
            schema: Some(spec::Schema {
                fields: fields.into(),
            }),
        },
        plan_id: source_plan_id,
    };
    if let Some(alias) = source_alias {
        source_rel = spec::QueryPlan {
            node: spec::QueryNode::SubqueryAlias {
                input: Box::new(source_rel),
                alias: spec::Identifier::from(alias),
                qualifier: Vec::new(),
            },
            plan_id: source_plan_id,
        };
    }
    let proj_query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
        input: Some(Box::new(source_rel)),
        expressions: vec![expr.clone()],
    }));
    let mut no_prune_config = config.clone();
    no_prune_config.enable_projection_pruning = false;
    let compiled = Box::pin(compile_spec(
        context,
        &no_prune_config,
        Arc::clone(&kernels),
        &proj_query,
    ))
    .await?;
    let graph = compiled.admitted.graph();
    let PlanRoot::Relation(root) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE source expression".to_string(),
        ));
    };
    let Some(rel) = graph.relation(root) else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE source expression".to_string(),
        ));
    };
    let RelationKind::Project(proj) = &rel.kind else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE source expression".to_string(),
        ));
    };
    let Some(SelectItem::Expression { expression, .. }) = proj.items.first() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE source expression".to_string(),
        ));
    };
    let input_rel = graph.relation(proj.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("Missing MERGE source expression input".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &input_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "Unresolved MERGE source expression schema".to_string(),
        ));
    };
    let aliased_fields: Vec<Arc<arrow_schema::Field>> = source_schema
        .fields()
        .iter()
        .zip(source_column_aliases.iter())
        .map(|(field, (_, alias))| Arc::new(field.as_ref().clone().with_name(alias.clone())))
        .collect();
    let aliased_schema = Arc::new(arrow_schema::Schema::new(aliased_fields));
    if let Some(expr) =
        build_datafusion_expression(graph, *expression, &aliased_schema, kernels.as_ref())?
    {
        return Ok(expr);
    }
    build_datafusion_filter_expression(
        graph,
        *expression,
        aliased_schema.as_ref(),
        Some(rel_schema),
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "MERGE source expression cannot be lowered to DataFusion expression".to_string(),
        )
    })
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn resolve_merge_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: &spec::Expr,
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let to_spec_fields = |schema: &arrow_schema::Schema| -> PlanServiceResult<Vec<spec::Field>> {
        schema
            .fields()
            .iter()
            .map(|f| {
                Ok(spec::Field {
                    name: f.name().clone(),
                    data_type: arrow_to_spec_type(f.data_type())?,
                    nullable: f.is_nullable(),
                    metadata: f
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                })
            })
            .collect()
    };
    let mut target_rel = spec::QueryPlan::new(spec::QueryNode::LocalRelation {
        data: None,
        schema: Some(spec::Schema {
            fields: to_spec_fields(target_schema)?.into(),
        }),
    });
    if let Some(alias) = target_alias {
        target_rel = spec::QueryPlan::new(spec::QueryNode::SubqueryAlias {
            input: Box::new(target_rel),
            alias: spec::Identifier::from(alias),
            qualifier: Vec::new(),
        });
    }
    let mut source_rel = spec::QueryPlan {
        node: spec::QueryNode::LocalRelation {
            data: None,
            schema: Some(spec::Schema {
                fields: to_spec_fields(source_schema)?.into(),
            }),
        },
        plan_id: source_plan_id,
    };
    if let Some(alias) = source_alias {
        source_rel = spec::QueryPlan {
            node: spec::QueryNode::SubqueryAlias {
                input: Box::new(source_rel),
                alias: spec::Identifier::from(alias),
                qualifier: Vec::new(),
            },
            plan_id: source_plan_id,
        };
    }
    let joined = spec::QueryPlan::new(spec::QueryNode::Join(spec::Join {
        left: Box::new(target_rel),
        right: Box::new(source_rel),
        join_type: spec::JoinType::Cross,
        join_criteria: None,
        join_data_type: None,
    }));
    let proj_query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
        input: Some(Box::new(joined)),
        expressions: vec![expr.clone()],
    }));
    let compiled = Box::pin(compile_spec(
        context,
        config,
        Arc::clone(&kernels),
        &proj_query,
    ))
    .await?;
    let graph = compiled.admitted.graph();
    let PlanRoot::Relation(root) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE expression".to_string(),
        ));
    };
    let Some(rel) = graph.relation(root) else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE expression".to_string(),
        ));
    };
    let RelationKind::Project(proj) = &rel.kind else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE expression".to_string(),
        ));
    };
    let Some(SelectItem::Expression { expression, .. }) = proj.items.first() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid MERGE expression".to_string(),
        ));
    };
    let input_rel = graph.relation(proj.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("Missing MERGE expression input".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &input_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "Unresolved MERGE expression schema".to_string(),
        ));
    };
    let mut combined_fields: Vec<Arc<arrow_schema::Field>> =
        target_schema.fields().iter().cloned().collect();
    for (field, (_, alias)) in source_schema
        .fields()
        .iter()
        .zip(source_column_aliases.iter())
    {
        combined_fields.push(Arc::new(field.as_ref().clone().with_name(alias.clone())));
    }
    let combined_schema = Arc::new(arrow_schema::Schema::new(combined_fields));
    if let Some(expr) =
        build_datafusion_expression(graph, *expression, &combined_schema, kernels.as_ref())?
    {
        return Ok(expr);
    }
    build_datafusion_filter_expression(
        graph,
        *expression,
        combined_schema.as_ref(),
        Some(rel_schema),
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "MERGE expression cannot be lowered to DataFusion expression".to_string(),
        )
    })
}

fn split_merge_on_predicates(
    expr: &datafusion_expr::Expr,
    target_cols: &std::collections::HashSet<String>,
    source_cols: &std::collections::HashSet<String>,
) -> (
    Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>,
    Vec<datafusion_expr::Expr>,
    Vec<datafusion_expr::Expr>,
) {
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(expr, &mut conjuncts);
    let mut join_keys = Vec::new();
    let mut residuals = Vec::new();
    let mut target_only = Vec::new();
    for c in conjuncts {
        if let datafusion_expr::Expr::BinaryExpr(bin) = &c
            && bin.op == datafusion_expr::Operator::Eq
        {
            let l_cols = expr_column_names(&bin.left);
            let r_cols = expr_column_names(&bin.right);
            let l_target = !l_cols.is_empty() && l_cols.iter().all(|n| target_cols.contains(n));
            let r_source = !r_cols.is_empty() && r_cols.iter().all(|n| source_cols.contains(n));
            let l_source = !l_cols.is_empty() && l_cols.iter().all(|n| source_cols.contains(n));
            let r_target = !r_cols.is_empty() && r_cols.iter().all(|n| target_cols.contains(n));
            if l_target && r_source {
                join_keys.push((*bin.left.clone(), *bin.right.clone()));
                continue;
            }
            if l_source && r_target {
                join_keys.push((*bin.right.clone(), *bin.left.clone()));
                continue;
            }
        }
        let cols = expr_column_names(&c);
        if !cols.is_empty() && cols.iter().all(|n| target_cols.contains(n)) {
            target_only.push(c.clone());
        }
        residuals.push(c);
    }
    (join_keys, residuals, target_only)
}

fn collect_and_conjuncts(expr: &datafusion_expr::Expr, out: &mut Vec<datafusion_expr::Expr>) {
    if let datafusion_expr::Expr::BinaryExpr(bin) = expr
        && bin.op == datafusion_expr::Operator::And
    {
        collect_and_conjuncts(&bin.left, out);
        collect_and_conjuncts(&bin.right, out);
    } else {
        out.push(expr.clone());
    }
}

fn expr_column_names(expr: &datafusion_expr::Expr) -> Vec<String> {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut names = Vec::new();
    let _ = expr.apply(|node| {
        if let datafusion_expr::Expr::Column(col) = node {
            names.push(col.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    names
}

fn table_property_bool(
    options: &[sail_common_datafusion::datasource::OptionLayer],
    key: &str,
) -> Option<bool> {
    let mut value: Option<&str> = None;
    for layer in options {
        if let sail_common_datafusion::datasource::OptionLayer::TablePropertyList { items }
        | sail_common_datafusion::datasource::OptionLayer::OptionList { items } = layer
        {
            for (k, v) in items {
                if k.eq_ignore_ascii_case(key) {
                    value = Some(v.as_str());
                }
            }
        }
    }
    value.and_then(|v| {
        if v.eq_ignore_ascii_case("true") {
            Some(true)
        } else if v.eq_ignore_ascii_case("false") {
            Some(false)
        } else {
            None
        }
    })
}

const DELTA_CHECK_CONSTRAINT_PREFIX: &str = "delta.constraints.";
const DELTA_INVARIANTS_METADATA_KEY: &str = "delta.invariants";
const SPARK_METADATA_JSON_KEY: &str = "spark.metadata";

#[derive(Clone, Debug)]
pub(crate) struct DeltaCheckConstraint {
    pub name: String,
    pub expression: String,
    pub violation: DeltaConstraintViolation,
}

pub(crate) fn delta_constraint_names_equal(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

pub(crate) fn strip_delta_check_constraint_prefix(key: &str) -> Option<&str> {
    if key.len() <= DELTA_CHECK_CONSTRAINT_PREFIX.len() {
        return None;
    }
    let prefix = key.get(..DELTA_CHECK_CONSTRAINT_PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(DELTA_CHECK_CONSTRAINT_PREFIX) {
        return None;
    }
    let name = key.get(DELTA_CHECK_CONSTRAINT_PREFIX.len()..)?;
    (!name.is_empty()).then_some(name)
}

pub(crate) fn delta_check_constraints_from_properties(
    properties: &[(String, String)],
) -> Vec<DeltaCheckConstraint> {
    let mut constraints = Vec::new();
    for (key, value) in properties {
        let Some(name) = strip_delta_check_constraint_prefix(key) else {
            continue;
        };
        if let Some(existing) = constraints
            .iter_mut()
            .find(|c: &&mut DeltaCheckConstraint| delta_constraint_names_equal(&c.name, name))
        {
            existing.name = name.to_string();
            existing.expression = value.clone();
            existing.violation = DeltaConstraintViolation::Check;
        } else {
            constraints.push(DeltaCheckConstraint {
                name: name.to_string(),
                expression: value.clone(),
                violation: DeltaConstraintViolation::Check,
            });
        }
    }
    constraints.sort_by_key(|c| c.name.to_lowercase());
    constraints
}

pub(crate) fn delta_constraints_from_schema_and_properties<'a>(
    fields: impl IntoIterator<Item = &'a arrow_schema::Field>,
    properties: &[(String, String)],
) -> PlanServiceResult<Vec<DeltaCheckConstraint>> {
    let mut constraints = Vec::new();
    for field in fields {
        collect_field_delta_constraints(field, &[], &mut constraints)?;
    }
    constraints.extend(delta_check_constraints_from_properties(properties));
    constraints.sort_by_key(|c| {
        let tier = match c.violation {
            DeltaConstraintViolation::NotNull { .. } => 0u8,
            DeltaConstraintViolation::Invariant { .. } => 1u8,
            DeltaConstraintViolation::Check => 2u8,
            DeltaConstraintViolation::ReplaceWhere => 3u8,
        };
        (tier, c.name.to_lowercase())
    });
    Ok(constraints)
}

fn quote_delta_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn collect_field_delta_constraints(
    field: &arrow_schema::Field,
    ancestors: &[(&str, bool)],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanServiceResult<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push((field.name().as_str(), field.is_nullable()));
    let display_path = path
        .iter()
        .map(|(segment, _)| *segment)
        .collect::<Vec<_>>()
        .join(".");
    let quoted_sql_path = path
        .iter()
        .map(|(segment, _)| quote_delta_identifier(segment))
        .collect::<Vec<_>>()
        .join(".");

    if !field.is_nullable() {
        let mut null_guards = Vec::new();
        for idx in 0..ancestors.len() {
            if ancestors[idx].1 {
                let prefix = ancestors[..=idx]
                    .iter()
                    .map(|(segment, _)| quote_delta_identifier(segment))
                    .collect::<Vec<_>>()
                    .join(".");
                null_guards.push(format!("{prefix} IS NULL"));
            }
        }
        let expression = if null_guards.is_empty() {
            format!("{quoted_sql_path} IS NOT NULL")
        } else {
            format!(
                "({}) OR {quoted_sql_path} IS NOT NULL",
                null_guards.join(" OR ")
            )
        };
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} not null"),
            expression,
            violation: DeltaConstraintViolation::NotNull {
                column: display_path.clone(),
            },
        });
    }
    if let Some(inv_sql) = delta_invariant_expression(field, &display_path)? {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} invariant"),
            expression: inv_sql,
            violation: DeltaConstraintViolation::Invariant {
                column: display_path.clone(),
            },
        });
    }
    if !sail_common_datafusion::variant::is_variant_storage_field(field)
        && let DataType::Struct(children) = field.data_type()
    {
        for child in children {
            collect_field_delta_constraints(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

fn extract_raw_delta_invariant_metadata(
    field: &arrow_schema::Field,
    display_path: &str,
) -> PlanServiceResult<Option<String>> {
    if let Some(raw) = field.metadata().get(DELTA_INVARIANTS_METADATA_KEY) {
        return Ok(Some(raw.clone()));
    }
    let Some(spark_json) = field.metadata().get(SPARK_METADATA_JSON_KEY) else {
        return Ok(None);
    };
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(spark_json)
    else {
        return Ok(None);
    };
    let Some(value) = map.get(DELTA_INVARIANTS_METADATA_KEY) else {
        return Ok(None);
    };
    match value {
        serde_json::Value::String(raw) => Ok(Some(raw.clone())),
        other => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {other}"
        ))),
    }
}

fn delta_invariant_expression(
    field: &arrow_schema::Field,
    display_path: &str,
) -> PlanServiceResult<Option<String>> {
    let Some(raw) = extract_raw_delta_invariant_metadata(field, display_path)? else {
        return Ok(None);
    };
    let unrecognized = || {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {raw}"
        ))
    };
    let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|_| unrecognized())?;
    let serde_json::Value::Object(outer) = parsed else {
        return Err(unrecognized());
    };
    if outer.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::Object(inner)) = outer.get("expression") else {
        return Err(unrecognized());
    };
    if inner.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::String(sql)) = inner.get("expression") else {
        return Err(unrecognized());
    };
    if sql.trim().is_empty() {
        return Err(unrecognized());
    }
    Ok(Some(sql.clone()))
}

fn find_unsupported_check_spec_expr(expr: &spec::Expr) -> Option<&'static str> {
    match expr {
        spec::Expr::Between { .. } => Some("BETWEEN"),
        spec::Expr::SimilarTo { .. } => Some("SIMILAR TO"),
        spec::Expr::UnresolvedFunction(f) => f
            .arguments
            .iter()
            .find_map(find_unsupported_check_spec_expr),
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => find_unsupported_check_spec_expr(expr),
        spec::Expr::InList { expr, list, .. } => find_unsupported_check_spec_expr(expr)
            .or_else(|| list.iter().find_map(find_unsupported_check_spec_expr)),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            find_unsupported_check_spec_expr(child)
                .or_else(|| find_unsupported_check_spec_expr(extraction))
        }
        spec::Expr::LambdaFunction { function, .. } => find_unsupported_check_spec_expr(function),
        _ => None,
    }
}

fn make_field_nullable(field: &arrow_schema::Field) -> arrow_schema::Field {
    let dt = match field.data_type() {
        DataType::Struct(children) => DataType::Struct(
            children
                .iter()
                .map(|c| Arc::new(make_field_nullable(c.as_ref())))
                .collect(),
        ),
        other => other.clone(),
    };
    field.clone().with_data_type(dt).with_nullable(true)
}

fn make_schema_nullable(schema: &arrow_schema::Schema) -> Arc<arrow_schema::Schema> {
    let fields: Vec<Arc<arrow_schema::Field>> = schema
        .fields()
        .iter()
        .map(|f| Arc::new(make_field_nullable(f.as_ref())))
        .collect();
    Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

pub(crate) async fn resolve_delta_check_expression(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    name: &str,
    source: &str,
    expression: &spec::Expr,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    use datafusion_common::tree_node::TreeNode;
    use datafusion_expr::{Expr, ExprSchemable};
    use sail_python_udf::udf::pyspark_udf::PySparkUDF;

    if let Some(kind) = find_unsupported_check_spec_expr(expression) {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use {kind}"
        )));
    }
    let nullable_schema = make_schema_nullable(schema.as_ref());
    let mut check_config = config.clone();
    check_config.enable_predicate_simplification = false;
    let expr = resolve_row_level_expr(
        context,
        &check_config,
        kernels,
        expression,
        &nullable_schema,
        None,
        None,
    )
    .await
    .map_err(|err| {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: {err}"
        ))
    })?;
    let df_schema = datafusion_common::DFSchema::try_from(nullable_schema.as_ref().clone())?;
    let data_type = expr.get_type(&df_schema)?;
    if data_type != DataType::Boolean {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_BOOLEAN_CHECK_CONSTRAINT] Delta CHECK constraint `{name}` expression `{source}` must evaluate to BOOLEAN, got {data_type}"
        )));
    }
    if expr.exists(|node| {
        Ok(matches!(node, Expr::ScalarFunction(call) if call.func.inner().is::<PySparkUDF>()))
    })? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a user-defined function"
        )));
    }
    if expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
        )));
    }
    if expr.exists(|node| Ok(matches!(node, Expr::AggregateFunction(_))))? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use an aggregate"
        )));
    }
    if expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::WindowFunction(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ))
    })? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows or subqueries"
        )));
    }
    Ok(expr)
}

pub(crate) async fn resolve_delta_check_constraints(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    constraints: Vec<DeltaCheckConstraint>,
    schema: &Arc<arrow_schema::Schema>,
    partition_columns: &[String],
) -> PlanServiceResult<Vec<DeltaCheckConstraintExpr>> {
    let mut out = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let ast =
            sail_sql_analyzer::parser::parse_expression(&constraint.expression).map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to parse Delta CHECK constraint `{}` expression `{}`: {e}",
                    constraint.name, constraint.expression
                ))
            })?;
        let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to analyze Delta CHECK constraint `{}` expression `{}`: {e}",
                constraint.name, constraint.expression
            ))
        })?;
        let expr = resolve_delta_check_expression(
            context,
            config,
            Arc::clone(&kernels),
            &constraint.name,
            &constraint.expression,
            &spec_expr,
            schema,
        )
        .await?;
        let expr = rewrite_expr_for_string_partition_normalization(
            expr,
            schema.as_ref(),
            partition_columns,
            config.case_sensitive,
        )?;
        out.push(DeltaCheckConstraintExpr {
            name: constraint.name,
            expression: constraint.expression,
            expr,
            violation: constraint.violation,
        });
    }
    Ok(out)
}

fn rewrite_expr_for_string_partition_normalization(
    expr: datafusion_expr::Expr,
    schema: &arrow_schema::Schema,
    partition_columns: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<datafusion_expr::Expr> {
    use datafusion_common::ScalarValue;
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::{Expr, lit, when};

    if partition_columns.is_empty() {
        return Ok(expr);
    }
    let transformed = expr.transform_up(|node| {
        let Expr::Column(ref column) = node else {
            return Ok(Transformed::no(node));
        };
        let Ok(index) = schema.index_of(&column.name) else {
            return Ok(Transformed::no(node));
        };
        let field = schema.field(index);
        let empty_lit = match field.data_type() {
            DataType::Utf8 => lit(ScalarValue::Utf8(Some(String::new()))),
            DataType::LargeUtf8 => lit(ScalarValue::LargeUtf8(Some(String::new()))),
            DataType::Utf8View => lit(ScalarValue::Utf8View(Some(String::new()))),
            _ => return Ok(Transformed::no(node)),
        };
        let is_partition = partition_columns.iter().any(|part| {
            if case_sensitive {
                part == field.name()
            } else {
                part.eq_ignore_ascii_case(field.name())
            }
        });
        if !is_partition {
            return Ok(Transformed::no(node));
        }
        let null_lit = lit(ScalarValue::try_from(field.data_type())?);
        let normalized = when(node.clone().eq(empty_lit), null_lit).otherwise(node)?;
        Ok(Transformed::yes(normalized))
    })?;
    Ok(transformed.data)
}

pub(crate) async fn resolve_delta_generated_column_exprs(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<Vec<(String, datafusion_expr::Expr)>> {
    let mut out = Vec::new();
    for field in schema.fields() {
        let Some(gen_sql) =
            sail_common_datafusion::column_features::ColumnFeatures::from_field(field)
                .generation_expression()
        else {
            continue;
        };
        let ast = sail_sql_analyzer::parser::parse_expression(&gen_sql).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to parse generation expression `{gen_sql}`: {e}"
            ))
        })?;
        let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to analyze generation expression `{gen_sql}`: {e}"
            ))
        })?;
        let resolved = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &spec_expr,
            schema,
            None,
            None,
        )
        .await?;
        out.push((field.name().clone(), resolved));
    }
    Ok(out)
}

pub(crate) async fn resolve_delta_default_column_exprs(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<Vec<(String, datafusion_expr::Expr)>> {
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut out = Vec::new();
    for field in schema.fields() {
        let Some(default_sql) =
            sail_common_datafusion::column_features::ColumnFeatures::from_field(field)
                .current_default()
        else {
            continue;
        };
        let ast = sail_sql_analyzer::parser::parse_expression(&default_sql).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to parse DEFAULT expression `{default_sql}`: {e}"
            ))
        })?;
        let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to analyze DEFAULT expression `{default_sql}`: {e}"
            ))
        })?;
        let resolved = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &spec_expr,
            &empty_schema,
            None,
            None,
        )
        .await?;
        out.push((field.name().clone(), resolved));
    }
    Ok(out)
}

pub(crate) async fn apply_delta_check_constraints_physical(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    input: Arc<dyn ExecutionPlan>,
    constraints: &[DeltaCheckConstraintExpr],
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    use datafusion_expr::{Expr, lit, when};

    if constraints.is_empty() {
        return Ok(input);
    }
    const CONSTRAINT_VALID: i8 = 1;
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut validation = lit(CONSTRAINT_VALID);
    for constraint in constraints.iter().rev() {
        let message = match &constraint.violation {
            DeltaConstraintViolation::Check => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {} ({}) violated.",
                constraint.name, constraint.expression
            ),
            DeltaConstraintViolation::NotNull { column } => format!(
                "[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: {column}"
            ),
            DeltaConstraintViolation::ReplaceWhere => format!(
                "[DELTA_REPLACE_WHERE_MISMATCH] Written data does not conform to partial table overwrite condition or constraint '{}'.",
                constraint.expression
            ),
            DeltaConstraintViolation::Invariant { column } => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {column} ({}) violated.",
                constraint.expression
            ),
        };
        let raise_spec = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare("raise_error"),
            arguments: vec![spec::Expr::Literal(spec::Literal::Utf8 {
                value: Some(message),
            })],
            named_arguments: Vec::new(),
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        });
        let raise_expr = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &raise_spec,
            &empty_schema,
            None,
            None,
        )
        .await
        .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))?;
        validation = when(Expr::IsTrue(Box::new(constraint.expr.clone())), validation)
            .otherwise(raise_expr)?;
    }
    let predicate_expr = validation.eq(lit(CONSTRAINT_VALID));
    let df_schema = datafusion_common::DFSchema::try_from(input.schema().as_ref().clone())?;
    let phys_predicate = state.create_physical_expr(predicate_expr, &df_schema)?;
    Ok(Arc::new(
        datafusion::physical_plan::filter::FilterExec::try_new(phys_predicate, input)?,
    ))
}
