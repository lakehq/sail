// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion_expr::{
    Expr, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder, Subquery, lit,
};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::spec;
use sail_common_datafusion::catalog::{LakehouseOperation, TableKind};
use sail_common_datafusion::column_features::ColumnFeatures;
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
use sail_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_value, evolve_row_level_field, evolved_new_field,
    rebuild_row_level_struct,
};
use sail_plan_backend::arrow::{
    field_to_arrow, relation_schema_to_arrow, require_symbol, schema_from_arrow,
    typed_value_to_scalar,
};
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::{
    build_datafusion_expression, build_datafusion_expression_for_schema,
    build_datafusion_filter_expression,
};
use sail_plan_backend::registry::{
    AggregateFunctionKernelContext, FunctionKernels, PinnedPlanBuilder, PinnedScanProvider,
    ResourceRegistry, build_binding_key,
};
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, Command, CommandEffect, CommandId, CommandKind, Deferred,
    DmlCommand, DmlExprScope, ExpressionId, ExpressionKind, FunctionKind, JoinKind, LocalRelation,
    Origin, PlanGraph, PlanIdScope, PlanRoot, Relation, RelationId, RelationKind, RelationSchema,
    ScopedDmlExpr, SelectItem, SetOpKind, SubqueryAlias, SymbolTable, UnaryOperator,
};

use crate::compile::{
    analyze_graph_with_operation, analyze_spec, compile_graph_with_operation, compile_spec,
};
use crate::config::{ServicePlanConfig, StoreAssignmentPolicy};
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate_expr_into_graph;
use crate::operation::PlanningOperation;

pub(crate) fn spec_expr_has_subquery(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::ScalarSubquery { .. }
        | spec::Expr::Exists { .. }
        | spec::Expr::InSubquery { .. }
        | spec::Expr::Subquery { .. } => true,
        spec::Expr::UnresolvedFunction(f) => {
            f.arguments.iter().any(spec_expr_has_subquery)
                || f.named_arguments
                    .iter()
                    .any(|(_, e)| spec_expr_has_subquery(e))
                || f.filter.as_deref().is_some_and(spec_expr_has_subquery)
                || f.order_by
                    .as_deref()
                    .is_some_and(|obs| obs.iter().any(|o| spec_expr_has_subquery(&o.child)))
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => spec_expr_has_subquery(expr),
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right } => {
            spec_expr_has_subquery(left) || spec_expr_has_subquery(right)
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            spec_expr_has_subquery(expr)
                || spec_expr_has_subquery(low)
                || spec_expr_has_subquery(high)
        }
        spec::Expr::InList { expr, list, .. } => {
            spec_expr_has_subquery(expr) || list.iter().any(spec_expr_has_subquery)
        }
        spec::Expr::SimilarTo { expr, pattern, .. } => {
            spec_expr_has_subquery(expr) || spec_expr_has_subquery(pattern)
        }
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec_expr_has_subquery(child) || spec_expr_has_subquery(extraction)
        }
        spec::Expr::UpdateFields {
            struct_expression,
            value_expression,
            ..
        } => {
            spec_expr_has_subquery(struct_expression)
                || value_expression
                    .as_deref()
                    .is_some_and(spec_expr_has_subquery)
        }
        spec::Expr::LambdaFunction { function, .. } => spec_expr_has_subquery(function),
        spec::Expr::Window {
            window_function,
            window,
        } => {
            spec_expr_has_subquery(window_function)
                || match window {
                    spec::Window::Unnamed {
                        cluster_by,
                        partition_by,
                        order_by,
                        ..
                    } => {
                        cluster_by.iter().any(spec_expr_has_subquery)
                            || partition_by.iter().any(spec_expr_has_subquery)
                            || order_by.iter().any(|o| spec_expr_has_subquery(&o.child))
                    }
                    spec::Window::Named(_) => false,
                }
        }
        _ => false,
    }
}

pub(crate) fn spec_expr_is_nondeterministic(
    kernels: &dyn FunctionKernels,
    expr: &spec::Expr,
) -> bool {
    match expr {
        spec::Expr::UnresolvedFunction(f) => {
            let parts: Vec<String> = f
                .function_name
                .parts()
                .iter()
                .map(|p| p.as_ref().to_string())
                .collect();
            if kernels
                .discover_function(parts.as_slice(), f.is_internal)
                .is_some_and(|d| {
                    d.stability == sail_plan_backend::registry::FunctionStability::Volatile
                })
            {
                return true;
            }
            f.arguments
                .iter()
                .any(|e| spec_expr_is_nondeterministic(kernels, e))
                || f.named_arguments
                    .iter()
                    .any(|(_, e)| spec_expr_is_nondeterministic(kernels, e))
                || f.filter
                    .as_deref()
                    .is_some_and(|e| spec_expr_is_nondeterministic(kernels, e))
                || f.order_by.as_deref().is_some_and(|obs| {
                    obs.iter()
                        .any(|o| spec_expr_is_nondeterministic(kernels, &o.child))
                })
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr)
        | spec::Expr::Table { expr }
        | spec::Expr::IdentifierClause { expr } => spec_expr_is_nondeterministic(kernels, expr),
        spec::Expr::NamedArgument { value, .. } => spec_expr_is_nondeterministic(kernels, value),
        spec::Expr::SortOrder(s) => spec_expr_is_nondeterministic(kernels, &s.child),
        spec::Expr::LambdaFunction { function, .. } => {
            spec_expr_is_nondeterministic(kernels, function)
        }
        spec::Expr::Window {
            window_function, ..
        } => spec_expr_is_nondeterministic(kernels, window_function),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec_expr_is_nondeterministic(kernels, child)
                || spec_expr_is_nondeterministic(kernels, extraction)
        }
        spec::Expr::UpdateFields {
            struct_expression,
            value_expression,
            ..
        } => {
            spec_expr_is_nondeterministic(kernels, struct_expression)
                || value_expression
                    .as_deref()
                    .is_some_and(|e| spec_expr_is_nondeterministic(kernels, e))
        }
        spec::Expr::CallFunction { arguments, .. }
        | spec::Expr::Rollup(arguments)
        | spec::Expr::Cube(arguments) => arguments
            .iter()
            .any(|e| spec_expr_is_nondeterministic(kernels, e)),
        spec::Expr::GroupingSets(sets) => sets
            .iter()
            .any(|s| s.iter().any(|e| spec_expr_is_nondeterministic(kernels, e))),
        spec::Expr::InList { expr, list, .. } => {
            spec_expr_is_nondeterministic(kernels, expr)
                || list
                    .iter()
                    .any(|e| spec_expr_is_nondeterministic(kernels, e))
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            spec_expr_is_nondeterministic(kernels, expr)
                || spec_expr_is_nondeterministic(kernels, low)
                || spec_expr_is_nondeterministic(kernels, high)
        }
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right } => {
            spec_expr_is_nondeterministic(kernels, left)
                || spec_expr_is_nondeterministic(kernels, right)
        }
        spec::Expr::SimilarTo { expr, pattern, .. } => {
            spec_expr_is_nondeterministic(kernels, expr)
                || spec_expr_is_nondeterministic(kernels, pattern)
        }
        spec::Expr::InSubquery { expr, .. } => spec_expr_is_nondeterministic(kernels, expr),
        spec::Expr::Subquery {
            in_subquery_values, ..
        } => in_subquery_values
            .iter()
            .any(|e| spec_expr_is_nondeterministic(kernels, e)),
        _ => false,
    }
}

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
            if spec_expr_is_nondeterministic(kernels.as_ref(), &cond.expr) {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in DELETE conditions"
                        .to_string(),
                ));
            }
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
    if config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
        return Err(PlanServiceError::InvalidInput(
            "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                .to_string(),
        ));
    }
    let resolved = resolve_row_level_target(context, config, table).await?;
    let alias_str = table_alias.map(AsRef::as_ref);
    let table_leaf = table.parts().last().map(AsRef::as_ref);
    let df_condition = match condition {
        Some(cond) => {
            if spec_expr_is_nondeterministic(kernels.as_ref(), &cond.expr) {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in UPDATE conditions"
                        .to_string(),
                ));
            }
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

    let target_df_schema = DFSchema::try_from(resolved.schema.as_ref().clone())?;
    let mut resolved_assignments = Vec::with_capacity(normalized_assignments.len());
    for (target_col, effective_expr) in normalized_assignments {
        let mut val = resolve_row_level_expr(
            context,
            config,
            Arc::clone(&kernels),
            &effective_expr,
            &resolved.schema,
            alias_str,
            table_leaf,
        )
        .await?;
        if let Some(target_field) = resolved.schema.fields().iter().find(|f| {
            if config.case_sensitive {
                f.name() == &target_col
            } else {
                f.name().eq_ignore_ascii_case(&target_col)
            }
        }) && let Ok(val_type) = val.get_type(&target_df_schema)
        {
            match (val_type, target_field.data_type()) {
                (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None)) => {
                    let local =
                        sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_ntz(
                            val,
                            &config.session_timezone,
                            false,
                        );
                    val = if *unit == arrow_schema::TimeUnit::Microsecond {
                        local
                    } else {
                        datafusion_expr::cast(local, target_field.data_type().clone())
                    };
                }
                (
                    DataType::Timestamp(_, None),
                    DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)),
                ) => {
                    let tz: Arc<str> = Arc::from(config.session_timezone.as_str());
                    val =
                        sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz(
                            val, &tz, false,
                        );
                }
                _ => {}
            }
        }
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
        let (col_expr, leaf_field) = resolve_lakehouse_truncate_partition_column(
            resolved.schema.as_ref(),
            &part_field.column,
            config.case_sensitive,
        )?;
        let scalar = crate::services::command::resolve_truncate_partition_scalar(
            context,
            config,
            Arc::clone(&kernels),
            value_expr,
            leaf_field.as_ref(),
            false,
        )
        .await?;
        let pred = if scalar.is_null() {
            col_expr.is_null()
        } else {
            col_expr.eq(datafusion_expr::lit(scalar))
        };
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

fn resolve_lakehouse_truncate_partition_column(
    schema: &arrow_schema::Schema,
    column_name: &str,
    case_sensitive: bool,
) -> PlanServiceResult<(datafusion_expr::Expr, Arc<arrow_schema::Field>)> {
    let matches_col = |left: &str, right: &str| {
        left == right
            || (!case_sensitive
                && sail_common::utils::string::spark_case_insensitive_name_eq(left, right))
    };
    let mut top_matches = schema
        .fields()
        .iter()
        .filter(|f| matches_col(f.name(), column_name));
    if let Some(field) = top_matches.next() {
        if top_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{column_name}`"
            )));
        }
        return Ok((
            datafusion_expr::col(datafusion_common::Column::new_unqualified(field.name())),
            Arc::clone(field),
        ));
    }
    let mut segments = column_name.split('.');
    let Some(root_name) = segments.next() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    };
    let rest: Vec<&str> = segments.collect();
    if rest.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    }
    let mut root_matches = schema
        .fields()
        .iter()
        .filter(|f| matches_col(f.name(), root_name));
    let Some(root_field) = root_matches.next() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    };
    if root_matches.next().is_some() {
        return Err(PlanServiceError::InvalidInput(format!(
            "ambiguous partition column `{column_name}`"
        )));
    }
    let mut expr = datafusion_expr::col(datafusion_common::Column::new_unqualified(
        root_field.name(),
    ));
    let mut current_field = Arc::clone(root_field);
    for segment in rest {
        let DataType::Struct(children) = current_field.data_type() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        let mut child_matches = children.iter().filter(|c| matches_col(c.name(), segment));
        let Some(child) = child_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        if child_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{column_name}`"
            )));
        }
        expr = datafusion::functions::core::get_field()
            .call(vec![expr, datafusion_expr::lit(child.name().clone())]);
        current_field = Arc::clone(child);
    }
    Ok((expr, current_field))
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
    if let Ok(Some(default_val)) = features.current_default_value() {
        return crate::compile::scalar_value_to_spec_expr(&default_val);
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
    let manager = context.extension::<CatalogManager>()?;
    let table_parts: Vec<String> = table.clone().into();
    let exists_in_catalog = manager.get_table(&table_parts).await.is_ok();
    if !exists_in_catalog && let [format_part, path_part] = table.parts() {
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
            let merged_schema = merge_catalog_default_metadata(
                &metadata.schema,
                &catalog_schema,
                config.case_sensitive,
            );
            (merged_schema, metadata.properties, parts)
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

/// Adds a ready-schema relation directly to `graph` (with optional qualifier alias and Spark
/// Connect `plan_id` scope) for native DML expression resolution without fabricating synthetic
/// `spec::QueryNode::LocalRelation`, `Project`, or `Cross Join` plans (D17).
fn add_dml_schema_relation(
    graph: &mut PlanGraph,
    schema: &arrow_schema::Schema,
    binding_label: &str,
    alias: Option<&str>,
    plan_id: Option<i64>,
) -> PlanServiceResult<RelationId> {
    let mut tmp_symbols = SymbolTable::new();
    let mut tmp_types = Vec::new();
    let portable_schema = schema_from_arrow(&mut tmp_symbols, &mut tmp_types, schema)?;
    let mut imported_types = Vec::with_capacity(tmp_types.len());
    let mut sym_map = Vec::with_capacity(tmp_symbols.len());
    for i in 0..tmp_symbols.len() {
        let s = tmp_symbols
            .get(sail_plan_core::graph::SymbolId(i as u32))
            .unwrap_or("");
        sym_map.push(graph.intern_symbol(s).map_err(PlanBackendError::from)?);
    }
    for dt in &tmp_types {
        let mapped = remap_dml_data_type(dt, &sym_map, &imported_types);
        imported_types.push(
            graph
                .add_data_type(mapped)
                .map_err(PlanBackendError::from)?,
        );
    }
    let fields: Vec<sail_plan_core::graph::Field> = portable_schema
        .fields
        .iter()
        .map(|f| remap_dml_field(f, &sym_map, &imported_types))
        .collect();
    let attributes = graph
        .allocate_attributes(fields.as_slice())
        .map_err(PlanBackendError::from)?;
    let rel_schema = RelationSchema::new(attributes);
    let site = graph.allocate_site_id().map_err(PlanBackendError::from)?;
    let binding_id = graph
        .intern_symbol(binding_label)
        .map_err(PlanBackendError::from)?;
    let mut rel = graph
        .add_relation_detached(Relation {
            kind: RelationKind::LocalRelation(LocalRelation { site, binding_id }),
            schema: Deferred::Ready(rel_schema),
            origin: Origin::none(),
        })
        .map_err(PlanBackendError::from)?;
    if let Some(alias_name) = alias {
        let alias_sym = graph
            .intern_symbol(alias_name)
            .map_err(PlanBackendError::from)?;
        rel = graph
            .add_relation_detached(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: rel,
                    alias: alias_sym,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
    }
    if let Some(pid) = plan_id {
        rel = graph
            .add_relation_detached(Relation::new(
                RelationKind::PlanIdScope(PlanIdScope {
                    input: rel,
                    plan_id: pid,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
    }
    Ok(rel)
}

fn remap_dml_field(
    field: &sail_plan_core::graph::Field,
    sym_map: &[sail_plan_core::graph::SymbolId],
    type_map: &[sail_plan_core::graph::DataTypeId],
) -> sail_plan_core::graph::Field {
    sail_plan_core::graph::Field {
        name: sym_map[field.name.0 as usize],
        data_type: type_map[field.data_type.0 as usize],
        nullable: field.nullable,
        metadata: sail_plan_core::graph::Metadata {
            entries: field
                .metadata
                .entries
                .iter()
                .map(|e| sail_plan_core::graph::MetadataEntry {
                    key: sym_map[e.key.0 as usize],
                    value: sym_map[e.value.0 as usize],
                })
                .collect(),
        },
    }
}

fn remap_dml_data_type(
    dt: &sail_plan_core::graph::DataType,
    sym_map: &[sail_plan_core::graph::SymbolId],
    type_map: &[sail_plan_core::graph::DataTypeId],
) -> sail_plan_core::graph::DataType {
    use sail_plan_core::graph::{DataType as CoreDt, TimestampZone, UnionField};
    match dt {
        CoreDt::Null => CoreDt::Null,
        CoreDt::Boolean => CoreDt::Boolean,
        CoreDt::Int8 => CoreDt::Int8,
        CoreDt::Int16 => CoreDt::Int16,
        CoreDt::Int32 => CoreDt::Int32,
        CoreDt::Int64 => CoreDt::Int64,
        CoreDt::UInt8 => CoreDt::UInt8,
        CoreDt::UInt16 => CoreDt::UInt16,
        CoreDt::UInt32 => CoreDt::UInt32,
        CoreDt::UInt64 => CoreDt::UInt64,
        CoreDt::Float16 => CoreDt::Float16,
        CoreDt::Float32 => CoreDt::Float32,
        CoreDt::Float64 => CoreDt::Float64,
        CoreDt::Decimal128 { precision, scale } => CoreDt::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        CoreDt::Decimal256 { precision, scale } => CoreDt::Decimal256 {
            precision: *precision,
            scale: *scale,
        },
        CoreDt::Utf8 => CoreDt::Utf8,
        CoreDt::LargeUtf8 => CoreDt::LargeUtf8,
        CoreDt::Utf8View => CoreDt::Utf8View,
        CoreDt::Binary => CoreDt::Binary,
        CoreDt::LargeBinary => CoreDt::LargeBinary,
        CoreDt::BinaryView => CoreDt::BinaryView,
        CoreDt::FixedSizeBinary { size } => CoreDt::FixedSizeBinary { size: *size },
        CoreDt::Date32 => CoreDt::Date32,
        CoreDt::Date64 => CoreDt::Date64,
        CoreDt::Time32 { unit } => CoreDt::Time32 { unit: *unit },
        CoreDt::Time64 { unit } => CoreDt::Time64 { unit: *unit },
        CoreDt::Timestamp { unit, zone } => CoreDt::Timestamp {
            unit: *unit,
            zone: match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => TimestampZone::Named(sym_map[sym.0 as usize]),
            },
        },
        CoreDt::Duration { unit } => CoreDt::Duration { unit: *unit },
        CoreDt::Interval { unit } => CoreDt::Interval { unit: *unit },
        CoreDt::List { item } => CoreDt::List {
            item: remap_dml_field(item, sym_map, type_map),
        },
        CoreDt::LargeList { item } => CoreDt::LargeList {
            item: remap_dml_field(item, sym_map, type_map),
        },
        CoreDt::FixedSizeList { item, length } => CoreDt::FixedSizeList {
            item: remap_dml_field(item, sym_map, type_map),
            length: *length,
        },
        CoreDt::Struct { fields } => CoreDt::Struct {
            fields: fields
                .iter()
                .map(|f| remap_dml_field(f, sym_map, type_map))
                .collect(),
        },
        CoreDt::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => CoreDt::Map {
            entry_name: sym_map[entry_name.0 as usize],
            key: remap_dml_field(key, sym_map, type_map),
            value: remap_dml_field(value, sym_map, type_map),
            keys_sorted: *keys_sorted,
        },
        CoreDt::Dictionary { key, value } => CoreDt::Dictionary {
            key: type_map[key.0 as usize],
            value: type_map[value.0 as usize],
        },
        CoreDt::Union { fields, mode } => CoreDt::Union {
            fields: fields
                .iter()
                .map(|u| UnionField {
                    tag: u.tag,
                    field: remap_dml_field(&u.field, sym_map, type_map),
                })
                .collect(),
            mode: *mode,
        },
    }
}

fn extract_scoped_dml_result(
    graph: &PlanGraph,
    label: &str,
) -> PlanServiceResult<(ExpressionId, RelationId, Option<RelationId>)> {
    let PlanRoot::Command(cmd_id) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(format!("Invalid {label}")));
    };
    let Some(cmd) = graph.command(cmd_id) else {
        return Err(PlanServiceError::InvalidInput(format!("Invalid {label}")));
    };
    let CommandKind::Dml(DmlCommand::ScopedExpressions {
        target,
        source,
        items,
    }) = &cmd.kind
    else {
        return Err(PlanServiceError::InvalidInput(format!("Invalid {label}")));
    };
    let Some(item) = items.first() else {
        return Err(PlanServiceError::InvalidInput(format!("Invalid {label}")));
    };
    Ok((item.expression, *target, *source))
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
    let mut op = PlanningOperation::new(context, config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let target = add_dml_schema_relation(
        &mut graph,
        schema.as_ref(),
        "__sail_dml_target",
        table_alias.or(table_name),
        None,
    )?;
    let (mut graph, origins, expr_id) =
        translate_expr_into_graph(graph, OriginMap::new(), &mut op.catalog_state, expr, None)?;
    let cmd_id = graph
        .add_command(Command::new(
            CommandKind::Dml(DmlCommand::ScopedExpressions {
                target,
                source: None,
                items: vec![ScopedDmlExpr {
                    expression: expr_id,
                    scope: DmlExprScope::Target,
                }],
            }),
            Origin::none(),
        ))
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
    graph
        .set_command_root(cmd_id)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;

    if spec_expr_has_subquery(expr) {
        let analyzed = Box::pin(analyze_graph_with_operation(&mut op, graph)).await?;
        let graph = analyzed.graph();
        let (resolved_expr, target_rel, _) =
            extract_scoped_dml_result(graph, "row-level expression")?;
        let input_rel = graph.relation(target_rel).ok_or_else(|| {
            PlanServiceError::InvalidInput("Missing row-level expression input".to_string())
        })?;
        let Deferred::Ready(rel_schema) = &input_rel.schema else {
            return Err(PlanServiceError::InvalidInput(
                "Unresolved row-level expression schema".to_string(),
            ));
        };
        let outer_qualifier = table_alias.or(table_name).map(str::to_string);
        let mut outer_map: HashMap<AttributeId, (Field, Option<String>)> = HashMap::new();
        for (idx, col) in rel_schema.attributes.iter().enumerate() {
            if let Some(field) = schema.fields().get(idx) {
                outer_map.insert(col.id, (field.as_ref().clone(), outer_qualifier.clone()));
            }
        }
        let mut used_outer_refs = Vec::new();
        let lowered = lower_analyzed_expr_with_subqueries(
            context,
            graph,
            resolved_expr,
            schema,
            Some(rel_schema),
            &outer_map,
            &op.registry,
            kernels.as_ref(),
            &mut used_outer_refs,
        )?;
        return Ok(lowered);
    }

    let compiled = Box::pin(compile_graph_with_operation(op, origins, graph)).await?;
    let graph = compiled.graph();
    let (resolved_expr, target_rel, _) = extract_scoped_dml_result(graph, "row-level expression")?;
    let input_rel = graph.relation(target_rel).ok_or_else(|| {
        PlanServiceError::InvalidInput("Missing row-level expression input".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &input_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "Unresolved row-level expression schema".to_string(),
        ));
    };
    if let Some(expr) = build_datafusion_expression(
        graph,
        resolved_expr,
        schema,
        kernels.as_ref(),
        compiled.lease(),
    )? {
        return Ok(expr);
    }
    build_datafusion_filter_expression(graph, resolved_expr, schema.as_ref(), Some(rel_schema))?
        .ok_or_else(|| {
            PlanServiceError::Unsupported(
                "row-level expression cannot be lowered to DataFusion expression".to_string(),
            )
        })
}

struct PinnedScanTableProvider {
    context: SessionContext,
    provider: Arc<dyn PinnedScanProvider>,
}

impl std::fmt::Debug for PinnedScanTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedScanTableProvider")
            .field("schema", &self.provider.schema())
            .finish()
    }
}

#[async_trait]
impl TableProvider for PinnedScanTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let state = self.context.state();
        self.provider
            .scan(&state, projection, filters)
            .await
            .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))
    }
}

struct LocalExecTableProvider {
    plan: Arc<dyn ExecutionPlan>,
}

impl std::fmt::Debug for LocalExecTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalExecTableProvider")
            .field("schema", &self.plan.schema())
            .finish()
    }
}

#[async_trait]
impl TableProvider for LocalExecTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(indices) = projection {
            let schema = self.plan.schema();
            let exprs = indices
                .iter()
                .map(|&idx| {
                    let field = schema.field(idx);
                    ProjectionExpr {
                        expr: Arc::new(PhysicalColumn::new(field.name(), idx)),
                        alias: field.name().clone(),
                    }
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(ProjectionExec::try_new(
                exprs,
                Arc::clone(&self.plan),
            )?))
        } else {
            Ok(Arc::clone(&self.plan))
        }
    }
}

fn graph_expr_has_subquery(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(node) = graph.expression(expr_id) else {
        return false;
    };
    match &node.kind {
        ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. } => true,
        ExpressionKind::Unary { expression, .. } => graph_expr_has_subquery(graph, *expression),
        ExpressionKind::Binary { left, right, .. } => {
            graph_expr_has_subquery(graph, *left) || graph_expr_has_subquery(graph, *right)
        }
        ExpressionKind::Cast(c) => graph_expr_has_subquery(graph, c.expression),
        ExpressionKind::Case(c) => {
            c.operand.is_some_and(|e| graph_expr_has_subquery(graph, e))
                || c.when_then.iter().any(|(w, t)| {
                    graph_expr_has_subquery(graph, *w) || graph_expr_has_subquery(graph, *t)
                })
                || c.else_expr
                    .is_some_and(|e| graph_expr_has_subquery(graph, e))
        }
        ExpressionKind::InList(in_list) => {
            graph_expr_has_subquery(graph, in_list.expression)
                || in_list
                    .list
                    .iter()
                    .any(|e| graph_expr_has_subquery(graph, *e))
        }
        ExpressionKind::Like(like) => {
            graph_expr_has_subquery(graph, like.expression)
                || graph_expr_has_subquery(graph, like.pattern)
        }
        ExpressionKind::GetStructField(g) => graph_expr_has_subquery(graph, g.expression),
        ExpressionKind::ExtractValue { child, extraction } => {
            graph_expr_has_subquery(graph, *child) || graph_expr_has_subquery(graph, *extraction)
        }
        ExpressionKind::Alias(a) => graph_expr_has_subquery(graph, a.expression),
        ExpressionKind::FunctionCall(call) => {
            call.arguments
                .iter()
                .any(|a| graph_expr_has_subquery(graph, a.expression))
                || call
                    .filter
                    .is_some_and(|e| graph_expr_has_subquery(graph, e))
        }
        _ => false,
    }
}

fn lower_leaf_expr_with_outer_refs(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    rel_schema: Option<&RelationSchema>,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    let mut fields: Vec<FieldRef> = input_schema.fields().iter().cloned().collect();
    let mut sentinel_map: HashMap<String, (Field, Option<String>)> = HashMap::new();
    for (attr_id, (field, qualifier)) in outer_map {
        let sentinel = format!("__sail_outer_{}", attr_id.0);
        fields.push(Arc::new(Field::new(
            sentinel.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        )));
        sentinel_map.insert(sentinel, (field.clone(), qualifier.clone()));
    }
    let extended_schema = Arc::new(arrow_schema::Schema::new(fields));
    let raw = build_datafusion_expression_for_schema(
        graph,
        expr_id,
        &extended_schema,
        rel_schema,
        kernels,
        registry,
    )?
    .or(build_datafusion_filter_expression(
        graph,
        expr_id,
        extended_schema.as_ref(),
        rel_schema,
    )?)
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "row-level expression cannot be lowered to DataFusion expression".to_string(),
        )
    })?;
    let transformed = raw
        .transform(|e| {
            if let Expr::Column(col) = &e
                && let Some((field, qualifier)) = sentinel_map.get(col.name())
            {
                let outer_col = match qualifier {
                    Some(q) => Column::new(Some(TableReference::bare(q.clone())), field.name()),
                    None => Column::new_unqualified(field.name()),
                };
                let outer_expr = Expr::OuterReferenceColumn(Arc::new(field.clone()), outer_col);
                if !used_outer_refs.contains(&outer_expr) {
                    used_outer_refs.push(outer_expr.clone());
                }
                return Ok(Transformed::yes(outer_expr));
            }
            Ok(Transformed::no(e))
        })?
        .data;
    Ok(transformed)
}

#[expect(clippy::too_many_arguments)]
fn lower_analyzed_expr_with_subqueries(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    rel_schema: Option<&RelationSchema>,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    if !graph_expr_has_subquery(graph, expr_id) {
        return lower_leaf_expr_with_outer_refs(
            graph,
            expr_id,
            input_schema,
            rel_schema,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        );
    }
    let node = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing expression node in row-level subquery".to_string())
    })?;
    match &node.kind {
        ExpressionKind::ScalarSubquery { subquery } => {
            let mut sub_outer_refs = Vec::new();
            let sub_plan = lower_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns: sub_outer_refs,
                spans: Default::default(),
            }))
        }
        ExpressionKind::Exists { subquery, negated } => {
            let mut sub_outer_refs = Vec::new();
            let sub_plan = lower_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::Exists(datafusion_expr::expr::Exists {
                subquery: Subquery {
                    subquery: Arc::new(sub_plan),
                    outer_ref_columns: sub_outer_refs,
                    spans: Default::default(),
                },
                negated: *negated,
            }))
        }
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => {
            let lhs = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                *expression,
                input_schema,
                rel_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let mut sub_outer_refs = Vec::new();
            let sub_plan = lower_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::InSubquery(datafusion_expr::expr::InSubquery {
                expr: Box::new(lhs),
                subquery: Subquery {
                    subquery: Arc::new(sub_plan),
                    outer_ref_columns: sub_outer_refs,
                    spans: Default::default(),
                },
                negated: *negated,
            }))
        }
        ExpressionKind::Unary {
            operator,
            expression,
        } => {
            let inner = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                *expression,
                input_schema,
                rel_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            match operator {
                UnaryOperator::Not => Ok(Expr::Not(Box::new(inner))),
                UnaryOperator::Negate => Ok(Expr::Negative(Box::new(inner))),
                UnaryOperator::IsNull | UnaryOperator::IsUnknown => {
                    Ok(Expr::IsNull(Box::new(inner)))
                }
                UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                    Ok(Expr::IsNotNull(Box::new(inner)))
                }
                UnaryOperator::IsTrue => Ok(Expr::IsTrue(Box::new(inner))),
                UnaryOperator::IsNotTrue => Ok(Expr::IsNotTrue(Box::new(inner))),
                UnaryOperator::IsFalse => Ok(Expr::IsFalse(Box::new(inner))),
                UnaryOperator::IsNotFalse => Ok(Expr::IsNotFalse(Box::new(inner))),
                _ => Err(PlanServiceError::Unsupported(format!(
                    "unsupported unary operator over row-level subquery: {operator:?}"
                ))),
            }
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let l = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                *left,
                input_schema,
                rel_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let r = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                *right,
                input_schema,
                rel_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let op = match operator {
                BinaryOperator::And => datafusion_expr::Operator::And,
                BinaryOperator::Or => datafusion_expr::Operator::Or,
                BinaryOperator::Equal => datafusion_expr::Operator::Eq,
                BinaryOperator::NotEqual => datafusion_expr::Operator::NotEq,
                BinaryOperator::IsNotDistinctFrom => datafusion_expr::Operator::IsNotDistinctFrom,
                BinaryOperator::IsDistinctFrom => datafusion_expr::Operator::IsDistinctFrom,
                BinaryOperator::LessThan => datafusion_expr::Operator::Lt,
                BinaryOperator::LessThanOrEqual => datafusion_expr::Operator::LtEq,
                BinaryOperator::GreaterThan => datafusion_expr::Operator::Gt,
                BinaryOperator::GreaterThanOrEqual => datafusion_expr::Operator::GtEq,
                BinaryOperator::Add => datafusion_expr::Operator::Plus,
                BinaryOperator::Subtract => datafusion_expr::Operator::Minus,
                BinaryOperator::Multiply => datafusion_expr::Operator::Multiply,
                BinaryOperator::Divide => datafusion_expr::Operator::Divide,
                BinaryOperator::Modulo => datafusion_expr::Operator::Modulo,
                _ => {
                    return Err(PlanServiceError::Unsupported(format!(
                        "unsupported binary operator over row-level subquery: {operator:?}"
                    )));
                }
            };
            Ok(Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(l),
                op,
                Box::new(r),
            )))
        }
        ExpressionKind::Cast(cast_expr) => {
            let inner = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                cast_expr.expression,
                input_schema,
                rel_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved cast type over row-level subquery".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), ret_field)?;
            if cast_expr.is_try {
                Ok(Expr::TryCast(datafusion_expr::TryCast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            }
        }
        ExpressionKind::Case(case_expr) => {
            let operand = match case_expr.operand {
                Some(op) => Some(Box::new(lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    op,
                    input_schema,
                    rel_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            let mut when_then = Vec::with_capacity(case_expr.when_then.len());
            for &(cond_id, res_id) in &case_expr.when_then {
                let w = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    cond_id,
                    input_schema,
                    rel_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let t = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    res_id,
                    input_schema,
                    rel_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                when_then.push((Box::new(w), Box::new(t)));
            }
            let else_expr = match case_expr.else_expr {
                Some(el) => Some(Box::new(lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    el,
                    input_schema,
                    rel_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            Ok(Expr::Case(datafusion_expr::Case::new(
                operand, when_then, else_expr,
            )))
        }
        ExpressionKind::Alias(a) => lower_analyzed_expr_with_subqueries(
            context,
            graph,
            a.expression,
            input_schema,
            rel_schema,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
        _ => Err(PlanServiceError::Unsupported(
            "unsupported expression wrapping row-level subquery".to_string(),
        )),
    }
}

fn rel_schema_internal_arrow(
    graph: &PlanGraph,
    rel_schema: &RelationSchema,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let mut fields = Vec::with_capacity(rel_schema.attributes.len());
    for col in &rel_schema.attributes {
        let f = field_to_arrow(graph.symbols(), graph.data_types(), &col.field)?;
        fields.push(Arc::new(f.with_name(format!("#{}", col.id.0))));
    }
    Ok(Arc::new(arrow_schema::Schema::new(fields)))
}

fn lower_subquery_relation(
    context: &SessionContext,
    graph: &PlanGraph,
    rel_id: RelationId,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<LogicalPlan> {
    let rel = graph.relation(rel_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing subquery relation node".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "unresolved subquery relation schema".to_string(),
        ));
    };
    match &rel.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(source_id) = scan.source else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved scan source in row-level subquery".to_string(),
                ));
            };
            let Deferred::Ready(snapshot_id) = scan.snapshot else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved scan snapshot in row-level subquery".to_string(),
                ));
            };
            let key = build_binding_key(graph, source_id, snapshot_id)?;
            let pinned = registry.source(&key).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing pinned provider for {}:{}",
                    key.format, key.identifier
                ))
            })?;
            let provider = Arc::new(PinnedScanTableProvider {
                context: context.clone(),
                provider: Arc::clone(&pinned.provider),
            });
            let scan_name = format!("__subq_scan_{}", rel_id.0);
            let plan =
                LogicalPlanBuilder::scan(scan_name, provider_as_source(provider), None)?.build()?;
            let scan_schema = plan.schema().inner();
            let proj_exprs: Vec<Expr> = rel_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_name = scan_schema.field(i).name();
                    Expr::Column(Column::new_unqualified(src_name)).alias(format!("#{}", col.id.0))
                })
                .collect();
            Ok(LogicalPlanBuilder::from(plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::LocalRelation(local) => {
            let binding_id = require_symbol(graph.symbols(), local.binding_id)?;
            let exec = registry.local_relation(&binding_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing local relation '{binding_id}' in row-level subquery"
                ))
            })?;
            let provider = Arc::new(LocalExecTableProvider {
                plan: Arc::clone(exec),
            });
            let plan = LogicalPlanBuilder::scan(
                format!("__subq_local_{}", rel_id.0),
                provider_as_source(provider),
                None,
            )?
            .build()?;
            let local_schema = plan.schema().inner();
            let proj_exprs: Vec<Expr> = rel_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_name = local_schema.field(i).name();
                    Expr::Column(Column::new_unqualified(src_name)).alias(format!("#{}", col.id.0))
                })
                .collect();
            Ok(LogicalPlanBuilder::from(plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Empty(empty) => Ok(LogicalPlanBuilder::empty(empty.produce_one_row).build()?),
        RelationKind::Values(values) => {
            let empty_schema = Arc::new(arrow_schema::Schema::empty());
            let mut rows = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                let mut exprs = Vec::with_capacity(row.len());
                for &expr_id in row {
                    exprs.push(lower_analyzed_expr_with_subqueries(
                        context,
                        graph,
                        expr_id,
                        &empty_schema,
                        None,
                        outer_map,
                        registry,
                        kernels,
                        used_outer_refs,
                    )?);
                }
                rows.push(exprs);
            }
            let plan = LogicalPlanBuilder::values(rows)?.build()?;
            let val_schema = plan.schema().inner();
            let proj_exprs: Vec<Expr> = rel_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_name = val_schema.field(i).name();
                    let target_field =
                        field_to_arrow(graph.symbols(), graph.data_types(), &col.field)?;
                    let mut e = Expr::Column(Column::new_unqualified(src_name));
                    if val_schema.field(i).data_type() != target_field.data_type() {
                        e = Expr::Cast(datafusion_expr::Cast::new(
                            Box::new(e),
                            target_field.data_type().clone(),
                        ));
                    }
                    Ok(e.alias(format!("#{}", col.id.0)))
                })
                .collect::<PlanServiceResult<Vec<_>>>()?;
            Ok(LogicalPlanBuilder::from(plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Range(range) => {
            let mut rows = Vec::new();
            if range.step > 0 {
                let mut cur = range.start;
                while cur < range.end {
                    rows.push(vec![lit(cur)]);
                    cur = cur.saturating_add(range.step);
                }
            } else if range.step < 0 {
                let mut cur = range.start;
                while cur > range.end {
                    rows.push(vec![lit(cur)]);
                    cur = cur.saturating_add(range.step);
                }
            }
            let col_name = rel_schema
                .attributes
                .first()
                .map(|c| format!("#{}", c.id.0))
                .unwrap_or_else(|| "id".to_string());
            if rows.is_empty() {
                let empty = LogicalPlanBuilder::empty(false).build()?;
                let proj = vec![
                    Expr::Cast(datafusion_expr::Cast::new(
                        Box::new(lit(ScalarValue::Int64(None))),
                        DataType::Int64,
                    ))
                    .alias(col_name),
                ];
                return Ok(LogicalPlanBuilder::from(empty).project(proj)?.build()?);
            }
            let plan = LogicalPlanBuilder::values(rows)?.build()?;
            let src_name = plan.schema().inner().field(0).name().clone();
            Ok(LogicalPlanBuilder::from(plan)
                .project([Expr::Column(Column::new_unqualified(src_name)).alias(col_name)])?
                .build()?)
        }
        RelationKind::Project(proj) => {
            let child = lower_subquery_relation(
                context,
                graph,
                proj.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_rel = graph.relation(proj.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing project input in subquery".to_string())
            })?;
            let Deferred::Ready(child_rel_schema) = &child_rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved project input schema in subquery".to_string(),
                ));
            };
            let child_arrow = rel_schema_internal_arrow(graph, child_rel_schema)?;
            let mut exprs = Vec::with_capacity(proj.items.len());
            for (idx, item) in proj.items.iter().enumerate() {
                let SelectItem::Expression { expression, .. } = item else {
                    return Err(PlanServiceError::Unsupported(
                        "wildcard item in row-level subquery projection".to_string(),
                    ));
                };
                let lowered = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    *expression,
                    &child_arrow,
                    Some(child_rel_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let alias = rel_schema
                    .attributes
                    .get(idx)
                    .map(|c| format!("#{}", c.id.0))
                    .unwrap_or_else(|| format!("__proj_{idx}"));
                exprs.push(lowered.alias(alias));
            }
            Ok(LogicalPlanBuilder::from(child).project(exprs)?.build()?)
        }
        RelationKind::Filter(filter) => {
            let child = lower_subquery_relation(
                context,
                graph,
                filter.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_rel = graph.relation(filter.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing filter input in subquery".to_string())
            })?;
            let Deferred::Ready(child_rel_schema) = &child_rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved filter input schema in subquery".to_string(),
                ));
            };
            let child_arrow = rel_schema_internal_arrow(graph, child_rel_schema)?;
            let pred = lower_analyzed_expr_with_subqueries(
                context,
                graph,
                filter.predicate,
                &child_arrow,
                Some(child_rel_schema),
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            Ok(LogicalPlanBuilder::from(child).filter(pred)?.build()?)
        }
        RelationKind::Aggregate(agg) => {
            let child = lower_subquery_relation(
                context,
                graph,
                agg.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_rel = graph.relation(agg.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing aggregate input in subquery".to_string())
            })?;
            let Deferred::Ready(child_rel_schema) = &child_rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate input schema in subquery".to_string(),
                ));
            };
            let child_arrow = rel_schema_internal_arrow(graph, child_rel_schema)?;
            let mut group_exprs = Vec::with_capacity(agg.grouping.len());
            for (i, &g_id) in agg.grouping.iter().enumerate() {
                let expr = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    g_id,
                    &child_arrow,
                    Some(child_rel_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                group_exprs.push(expr.alias(format!("__grp_{i}")));
            }
            let mut aggr_exprs: Vec<Expr> = Vec::new();
            let mut post_exprs: Vec<Expr> = Vec::new();
            if agg.with_grouping_expressions {
                for i in 0..agg.grouping.len() {
                    post_exprs.push(Expr::Column(Column::new_unqualified(format!("__grp_{i}"))));
                }
            }
            for &expr_id in &agg.aggregates {
                let post = lower_agg_output_expr(
                    context,
                    graph,
                    expr_id,
                    &agg.grouping,
                    &child_arrow,
                    child_rel_schema,
                    outer_map,
                    registry,
                    kernels,
                    &mut aggr_exprs,
                    used_outer_refs,
                )?;
                post_exprs.push(post);
            }
            let agg_plan = LogicalPlanBuilder::from(child)
                .aggregate(group_exprs, aggr_exprs)?
                .build()?;
            let proj_exprs: Vec<Expr> = post_exprs
                .into_iter()
                .enumerate()
                .map(|(i, expr)| {
                    let alias = rel_schema
                        .attributes
                        .get(i)
                        .map(|c| format!("#{}", c.id.0))
                        .unwrap_or_else(|| format!("__agg_out_{i}"));
                    expr.alias(alias)
                })
                .collect();
            Ok(LogicalPlanBuilder::from(agg_plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Distinct(distinct) => {
            let child = lower_subquery_relation(
                context,
                graph,
                distinct.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            Ok(LogicalPlanBuilder::from(child).distinct()?.build()?)
        }
        RelationKind::Limit(limit) => {
            let child = lower_subquery_relation(
                context,
                graph,
                limit.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let skip = limit.resolved_skip.unwrap_or(0) as usize;
            let fetch = limit.resolved_fetch.map(|n| n as usize);
            Ok(LogicalPlanBuilder::from(child)
                .limit(skip, fetch)?
                .build()?)
        }
        RelationKind::Sort(sort) => {
            let child = lower_subquery_relation(
                context,
                graph,
                sort.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_rel = graph.relation(sort.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing sort input in subquery".to_string())
            })?;
            let Deferred::Ready(child_rel_schema) = &child_rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved sort input schema in subquery".to_string(),
                ));
            };
            let child_arrow = rel_schema_internal_arrow(graph, child_rel_schema)?;
            let mut sort_exprs = Vec::with_capacity(sort.order.len());
            for item in &sort.order {
                let expr = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    item.expression,
                    &child_arrow,
                    Some(child_rel_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                sort_exprs.push(datafusion_expr::SortExpr::new(
                    expr,
                    item.ascending,
                    item.nulls_first,
                ));
            }
            let mut builder = LogicalPlanBuilder::from(child).sort(sort_exprs)?;
            if let Some(fetch) = sort.fetch {
                builder = builder.limit(0, Some(fetch as usize))?;
            }
            Ok(builder.build()?)
        }
        RelationKind::Join(join) => {
            let left = lower_subquery_relation(
                context,
                graph,
                join.left,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let right = lower_subquery_relation(
                context,
                graph,
                join.right,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let left_rel = graph.relation(join.left).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing left join input in subquery".to_string())
            })?;
            let right_rel = graph.relation(join.right).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing right join input in subquery".to_string())
            })?;
            let (Deferred::Ready(left_schema), Deferred::Ready(right_schema)) =
                (&left_rel.schema, &right_rel.schema)
            else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved join input schema in subquery".to_string(),
                ));
            };
            let mut combined_attrs = left_schema.attributes.clone();
            combined_attrs.extend(right_schema.attributes.clone());
            let combined_rel_schema = RelationSchema {
                attributes: combined_attrs,
                metadata: sail_plan_core::graph::Metadata {
                    entries: Vec::new(),
                },
            };
            let combined_arrow = rel_schema_internal_arrow(graph, &combined_rel_schema)?;
            let join_type = match join.kind {
                JoinKind::Inner | JoinKind::Cross => JoinType::Inner,
                JoinKind::LeftOuter => JoinType::Left,
                JoinKind::RightOuter => JoinType::Right,
                JoinKind::FullOuter => JoinType::Full,
                JoinKind::LeftSemi => JoinType::LeftSemi,
                JoinKind::RightSemi => JoinType::RightSemi,
                JoinKind::LeftAnti => JoinType::LeftAnti,
                JoinKind::RightAnti => JoinType::RightAnti,
                JoinKind::LeftMark => JoinType::LeftMark,
                JoinKind::RightMark => JoinType::RightMark,
            };
            let filter_expr = match &join.condition {
                Deferred::Ready(cond) => {
                    let mut parts = Vec::new();
                    for pair in &cond.equi_keys {
                        let l = lower_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            pair.left,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?;
                        let r = lower_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            pair.right,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?;
                        let op = if pair.null_safe {
                            datafusion_expr::Operator::IsNotDistinctFrom
                        } else {
                            datafusion_expr::Operator::Eq
                        };
                        parts.push(Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                            Box::new(l),
                            op,
                            Box::new(r),
                        )));
                    }
                    if let Some(f_id) = cond.filter {
                        parts.push(lower_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            f_id,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?);
                    }
                    parts.into_iter().reduce(|a, b| a.and(b))
                }
                _ => None,
            };
            let plan = if matches!(join.kind, JoinKind::Cross) && filter_expr.is_none() {
                LogicalPlanBuilder::from(left).cross_join(right)?.build()?
            } else {
                LogicalPlanBuilder::from(left)
                    .join_on(
                        right,
                        join_type,
                        filter_expr.into_iter().collect::<Vec<_>>(),
                    )?
                    .build()?
            };
            Ok(plan)
        }
        RelationKind::SetOperation(set_op) => {
            let left = lower_subquery_relation(
                context,
                graph,
                set_op.left,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let right = lower_subquery_relation(
                context,
                graph,
                set_op.right,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let align = |plan: LogicalPlan| -> PlanServiceResult<LogicalPlan> {
                let in_schema = plan.schema().inner();
                let exprs: Vec<Expr> = rel_schema
                    .attributes
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        let src = in_schema.field(i).name();
                        Expr::Column(Column::new_unqualified(src)).alias(format!("#{}", col.id.0))
                    })
                    .collect();
                Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
            };
            let left = align(left)?;
            let right = align(right)?;
            match set_op.kind {
                SetOpKind::Union => {
                    let b = LogicalPlanBuilder::from(left);
                    let plan = if set_op.is_all {
                        b.union(right)?.build()?
                    } else {
                        b.union_distinct(right)?.build()?
                    };
                    Ok(plan)
                }
                SetOpKind::Intersect => {
                    Ok(LogicalPlanBuilder::intersect(left, right, !set_op.is_all)?)
                }
                SetOpKind::Except => Ok(LogicalPlanBuilder::except(left, right, !set_op.is_all)?),
            }
        }
        RelationKind::SubqueryAlias(sa) => lower_subquery_relation(
            context,
            graph,
            sa.input,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
        other => Err(PlanServiceError::Unsupported(format!(
            "unsupported relation in row-level subquery: {other:?}"
        ))),
    }
}

#[expect(clippy::too_many_arguments)]
fn lower_agg_output_expr(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    grouping: &[ExpressionId],
    child_arrow: &Arc<arrow_schema::Schema>,
    child_rel_schema: &RelationSchema,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    aggr_exprs: &mut Vec<Expr>,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    if let Some(pos) = grouping.iter().position(|&g| g == expr_id) {
        return Ok(Expr::Column(Column::new_unqualified(format!(
            "__grp_{pos}"
        ))));
    }
    let node = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing aggregate output expression".to_string())
    })?;
    match &node.kind {
        ExpressionKind::Alias(a) => lower_agg_output_expr(
            context,
            graph,
            a.expression,
            grouping,
            child_arrow,
            child_rel_schema,
            outer_map,
            registry,
            kernels,
            aggr_exprs,
            used_outer_refs,
        ),
        ExpressionKind::Cast(c) => {
            let inner = lower_agg_output_expr(
                context,
                graph,
                c.expression,
                grouping,
                child_arrow,
                child_rel_schema,
                outer_map,
                registry,
                kernels,
                aggr_exprs,
                used_outer_refs,
            )?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate cast type".to_string(),
                ));
            };
            let target_field = field_to_arrow(graph.symbols(), graph.data_types(), ret_field)?;
            if c.is_try {
                Ok(Expr::TryCast(datafusion_expr::TryCast::new(
                    Box::new(inner),
                    target_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(inner),
                    target_field.data_type().clone(),
                )))
            }
        }
        ExpressionKind::FunctionCall(call)
            if matches!(
                &call.function,
                Deferred::Ready(func_id)
                    if graph
                        .function(*func_id)
                        .is_some_and(|def| def.kind == FunctionKind::Aggregate)
            ) =>
        {
            let Deferred::Ready(func_id) = &call.function else {
                unreachable!()
            };
            let definition = graph.function(*func_id).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing aggregate function definition".to_string())
            })?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate return field".to_string(),
                ));
            };
            let ret_arrow = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                ret_field,
            )?);
            let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
            let mut df_args = Vec::with_capacity(call.arguments.len());
            let mut phys_args = Vec::with_capacity(call.arguments.len());
            let mut arg_fields = Vec::with_capacity(call.arguments.len());
            let mut arg_constants = Vec::with_capacity(call.arguments.len());
            let mut arg_names = Vec::with_capacity(call.arguments.len());
            for arg in &call.arguments {
                let df_arg = lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    arg.expression,
                    child_arrow,
                    Some(child_rel_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let arg_node = graph.expression(arg.expression).ok_or_else(|| {
                    PlanServiceError::InvalidInput("missing aggregate arg".to_string())
                })?;
                let Deferred::Ready(arg_field) = &arg_node.field else {
                    return Err(PlanServiceError::InvalidInput(
                        "unresolved aggregate arg field".to_string(),
                    ));
                };
                let arg_arrow = field_to_arrow(graph.symbols(), graph.data_types(), arg_field)?;
                let dummy_phys: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                    Arc::new(datafusion::physical_expr::expressions::Literal::new(
                        ScalarValue::try_from(arg_arrow.data_type())?,
                    ));
                let constant = match &arg_node.kind {
                    ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                    _ => None,
                };
                arg_names.push(arg_arrow.name().clone());
                arg_fields.push(Arc::new(arg_arrow));
                arg_constants.push(constant);
                phys_args.push(dummy_phys);
                df_args.push(df_arg);
            }
            let session_timezone = graph.context().semantic.session_timezone.clone();
            let bound_function = sail_plan_backend::registry::parse_leased_udaf_id(&primitive_name)
                .and_then(|id| registry.bound_function(id).cloned());
            let agg_ctx = AggregateFunctionKernelContext {
                input_schema: Arc::clone(child_arrow),
                argument_expressions: phys_args,
                argument_fields: arg_fields,
                argument_constants: arg_constants,
                argument_names: arg_names,
                return_field: ret_arrow,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: None,
                order_by: vec![],
                ansi_mode: graph.context().semantic.ansi_mode,
                session_timezone,
                policy_options: sail_plan_backend::registry::FunctionPolicyOptions::from_semantic(
                    &graph.context().semantic,
                ),
                bound_function,
            };
            let kernel = kernels.build_aggregate_kernel(
                &primitive_name,
                definition.primitive.version,
                definition,
                &agg_ctx,
            )?;
            let Some(agg_phys) = kernel.aggregate else {
                return Err(PlanServiceError::Unsupported(
                    "constant-folded aggregate in row-level subquery".to_string(),
                ));
            };
            let df_filter = match call.filter {
                Some(f_id) => Some(Box::new(lower_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    f_id,
                    child_arrow,
                    Some(child_rel_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            let udf = Arc::new(agg_phys.fun().clone());
            let alias = format!("__agg_{}", aggr_exprs.len());
            let df_agg =
                Expr::AggregateFunction(datafusion_expr::expr::AggregateFunction::new_udf(
                    udf,
                    df_args,
                    call.is_distinct,
                    df_filter,
                    vec![],
                    None,
                ))
                .alias(alias.clone());
            aggr_exprs.push(df_agg);
            Ok(Expr::Column(Column::new_unqualified(alias)))
        }
        ExpressionKind::Literal(val) => {
            let scalar = typed_value_to_scalar(graph, *val)?;
            Ok(lit(scalar))
        }
        _ => lower_analyzed_expr_with_subqueries(
            context,
            graph,
            expr_id,
            child_arrow,
            Some(child_rel_schema),
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
    }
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
    _command_id: CommandId,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    if config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
        return Err(PlanServiceError::InvalidInput(
            "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                .to_string(),
        ));
    }
    validate_merge_clause_order(&merge.clauses)?;
    let resolved = resolve_row_level_target(context, config, &merge.target).await?;
    let target_alias = merge
        .target_alias
        .as_ref()
        .map(|id| id.as_ref().to_string());
    let target_leaf = merge.target.parts().last().map(|p| p.as_ref().to_string());
    let parsed_target_identifier: Vec<String> = merge
        .target
        .parts()
        .iter()
        .map(|p| p.as_ref().to_string())
        .collect();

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
    let aliased_source_fields: Vec<Arc<Field>> = source_schema
        .fields()
        .iter()
        .zip(source_column_aliases.iter())
        .map(|(f, (_, alias))| Arc::new(f.as_ref().clone().with_name(alias.clone())))
        .collect();
    let aliased_source_df_schema =
        DFSchema::try_from(arrow_schema::Schema::new(aliased_source_fields.clone()))?;
    let original_target_df_schema = DFSchema::try_from(resolved.schema.as_ref().clone())?;
    let mut combined_orig_fields: Vec<Arc<Field>> =
        resolved.schema.fields().iter().cloned().collect();
    combined_orig_fields.extend(aliased_source_fields);
    let combined_orig_df_schema =
        DFSchema::try_from(arrow_schema::Schema::new(combined_orig_fields))?;

    let is_iceberg = resolved.target.format.eq_ignore_ascii_case("iceberg");
    let with_schema_evolution = merge.with_schema_evolution
        && (!is_iceberg
            || table_property_bool(
                &resolved.target.options,
                "write.spark.auto-schema-evolution.enabled",
            )
            .unwrap_or(true));
    let iceberg_evolution = is_iceberg && with_schema_evolution;

    let original_target_names: Vec<String> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let source_names: Vec<String> = source_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let mut write_fields: Vec<Field> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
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

    if iceberg_evolution {
        collect_merge_changes(
            context,
            config,
            Arc::clone(&kernels),
            &merge.clauses,
            &mut write_fields,
            &resolved.schema,
            &source_schema,
            &aliased_source_df_schema,
            &source_column_aliases,
            &original_target_names,
            &source_names,
            target_alias.as_deref(),
            target_leaf.as_deref(),
            &resolved.target.table_name,
            &parsed_target_identifier,
            source_alias.as_deref(),
            source_plan_id,
        )
        .await?;
        for index in [MergePathIndex::Canonical, MergePathIndex::Short] {
            let mut paths = HashSet::new();
            for field in &write_fields {
                validate_merge_field_paths(
                    field.data_type(),
                    field.name(),
                    &mut paths,
                    index,
                    config.case_sensitive,
                )?;
            }
        }
    } else if has_star {
        resolve_merge_star_fields(
            &mut write_fields,
            &source_schema,
            &source_names,
            with_schema_evolution,
            None,
            config,
        )?;
    }

    let resolved_tz =
        sail_common_datafusion::utils::datetime::resolve_spark_timezone(&config.session_timezone);
    let tz_label = sail_common_datafusion::utils::datetime::arrow_timezone_label(&resolved_tz);
    let (evolved_target_schema, target_bindings) = build_merge_read_target(
        &resolved.schema,
        &write_fields,
        config.case_sensitive,
        &tz_label,
    )?;

    if iceberg_evolution {
        validate_initial_merge_reads(
            context,
            config,
            Arc::clone(&kernels),
            &merge.on_condition.expr,
            &merge.clauses,
            &resolved.schema,
            &source_schema,
            &evolved_target_schema,
            &source_column_aliases,
            target_alias.as_deref(),
            target_leaf.as_deref(),
            source_alias.as_deref(),
            source_plan_id,
        )
        .await?;
    }

    if spec_expr_is_nondeterministic(kernels.as_ref(), &merge.on_condition.expr) {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }
    if spec_expr_contains_default(&merge.on_condition.expr) {
        return Err(PlanServiceError::InvalidInput(
            "DEFAULT is not allowed in a MERGE search condition".to_string(),
        ));
    }
    let effective_source_alias = source_alias.as_deref().unwrap_or("__sail_merge_source_rel");
    let disambiguated_on = disambiguate_merge_spec_expr(
        &merge.on_condition.expr,
        &resolved.schema,
        &source_schema,
        &evolved_target_schema,
        target_alias.as_deref().or(target_leaf.as_deref()),
        effective_source_alias,
        config.case_sensitive,
    )?;
    let on_expr = resolve_merge_expr(
        context,
        config,
        Arc::clone(&kernels),
        &disambiguated_on,
        &evolved_target_schema,
        &source_schema,
        &source_column_aliases,
        target_alias.as_deref().or(target_leaf.as_deref()),
        Some(effective_source_alias),
        source_plan_id,
    )
    .await?;
    let on_expr = bind_merge_expression(on_expr, &target_bindings)?;
    if on_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }

    let target_col_names: HashSet<String> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let source_col_names: HashSet<String> = source_column_aliases
        .iter()
        .map(|(_, alias)| alias.clone())
        .collect();
    let (join_key_pairs, residual_predicates, target_only_predicates) =
        split_merge_on_predicates(&on_expr, &target_col_names, &source_col_names);

    let evolved_target_names: Vec<String> = evolved_target_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut matched_clauses = Vec::new();
    let mut not_matched_by_source_clauses = Vec::new();
    let mut not_matched_by_target_clauses = Vec::new();

    for clause in &merge.clauses {
        match clause {
            spec::MergeClause::Matched(c) => {
                let cond = match &c.condition {
                    Some(cond) => {
                        if spec_expr_is_nondeterministic(kernels.as_ref(), &cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        if spec_expr_contains_default(&cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let disambig = disambiguate_merge_spec_expr(
                            &cond.expr,
                            &resolved.schema,
                            &source_schema,
                            &evolved_target_schema,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                            effective_source_alias,
                            config.case_sensitive,
                        )?;
                        let resolved_cond = resolve_merge_expr(
                            context,
                            config,
                            Arc::clone(&kernels),
                            &disambig,
                            &evolved_target_schema,
                            &source_schema,
                            &source_column_aliases,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                            Some(effective_source_alias),
                            source_plan_id,
                        )
                        .await?;
                        let resolved_cond = bind_merge_expression(resolved_cond, &target_bindings)?;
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
                        let resolved_asgn = resolve_merge_update_assignments(
                            context,
                            config,
                            Arc::clone(&kernels),
                            assignments,
                            &resolved.schema,
                            &evolved_target_schema,
                            Some((
                                &source_schema,
                                &source_column_aliases,
                                effective_source_alias,
                                source_plan_id,
                            )),
                            &write_fields,
                            &evolved_target_names,
                            &target_bindings,
                            target_alias.as_deref(),
                            target_leaf.as_deref(),
                            &resolved.target.table_name,
                            &parsed_target_identifier,
                            iceberg_evolution,
                            with_schema_evolution,
                        )
                        .await?;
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
                        if spec_expr_is_nondeterministic(kernels.as_ref(), &cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        if spec_expr_contains_default(&cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let disambig = disambiguate_target_only_merge_spec_expr(
                            &cond.expr,
                            &resolved.schema,
                            &evolved_target_schema,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                            config.case_sensitive,
                        )?;
                        let resolved_cond = resolve_row_level_expr(
                            context,
                            config,
                            Arc::clone(&kernels),
                            &disambig,
                            &evolved_target_schema,
                            target_alias.as_deref(),
                            target_leaf.as_deref(),
                        )
                        .await?;
                        let resolved_cond = bind_merge_expression(resolved_cond, &target_bindings)?;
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
                        let resolved_asgn = resolve_merge_update_assignments(
                            context,
                            config,
                            Arc::clone(&kernels),
                            assignments,
                            &resolved.schema,
                            &evolved_target_schema,
                            None,
                            &write_fields,
                            &evolved_target_names,
                            &target_bindings,
                            target_alias.as_deref(),
                            target_leaf.as_deref(),
                            &resolved.target.table_name,
                            &parsed_target_identifier,
                            iceberg_evolution,
                            with_schema_evolution,
                        )
                        .await?;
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
                        if spec_expr_is_nondeterministic(kernels.as_ref(), &cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        if spec_expr_contains_default(&cond.expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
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
                        if columns.len() != values.len() {
                            return Err(PlanServiceError::InvalidInput(
                                "MERGE INSERT column and value counts do not match".to_string(),
                            ));
                        }
                        let mut seen_cols = HashSet::new();
                        let mut cols = Vec::with_capacity(columns.len());
                        for col_name in columns {
                            let target_col = resolve_merge_insert_target_column(
                                col_name,
                                &evolved_target_schema,
                                target_alias.as_deref(),
                                &resolved.target.table_name,
                                &parsed_target_identifier,
                                config.case_sensitive,
                                !iceberg_evolution && with_schema_evolution,
                            )?;
                            let dup_key = merge_name_key(&target_col, config.case_sensitive);
                            if !seen_cols.insert(dup_key) {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "Multiple assignments for MERGE target column `{target_col}`"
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
                                if let Ok(field) = evolved_target_schema.field_with_name(target_col)
                                {
                                    resolve_default_column_spec_expr(
                                        field,
                                        DefaultColumnContext::MergeInsert,
                                    )?
                                } else {
                                    spec::Expr::Literal(spec::Literal::Null)
                                }
                            } else if spec_expr_contains_unshadowed_default(
                                v,
                                &[source_schema.as_ref()],
                                config.case_sensitive,
                            ) {
                                return Err(PlanServiceError::InvalidInput(
                                    "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                                        .to_string(),
                                ));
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

    let default_column_exprs =
        resolve_merge_default_column_exprs(context, config, Arc::clone(&kernels), &resolved.schema)
            .await?;

    if iceberg_evolution {
        for clause in &not_matched_by_target_clauses {
            let supplied: &[String] = match &clause.action {
                MergeNotMatchedByTargetAction::InsertAll => &source_names,
                MergeNotMatchedByTargetAction::InsertColumns { columns, .. } => columns,
            };
            for field in resolved.schema.fields() {
                let name = field.name();
                if (!field.is_nullable()
                    || ColumnFeatures::from_field(field).is_not_null_constraint())
                    && !supplied
                        .iter()
                        .any(|col| merge_names_equal(col, name, config.case_sensitive))
                    && !default_column_exprs
                        .iter()
                        .any(|(col, _)| merge_names_equal(col, name, config.case_sensitive))
                {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS] MERGE INSERT omits required column `{name}` without a default value."
                    )));
                }
            }
        }
    }

    validate_and_align_explicit_merge_assignment_types(
        &mut matched_clauses,
        &mut not_matched_by_source_clauses,
        &mut not_matched_by_target_clauses,
        &combined_orig_df_schema,
        &original_target_df_schema,
        &aliased_source_df_schema,
        &resolved.schema,
        iceberg_evolution.then_some(write_fields.as_slice()),
        !iceberg_evolution && with_schema_evolution,
        config,
        &tz_label,
    )?;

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
        CommandOutput::MergeRows.schema()
    } else {
        Arc::new(arrow_schema::Schema::empty())
    };
    let explicit_write_fields = if iceberg_evolution || (has_star && with_schema_evolution) {
        Some(arrow_schema::Fields::from(write_fields))
    } else {
        None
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
        write_fields: explicit_write_fields,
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
    write_fields: Option<arrow_schema::Fields>,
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
            let source_plan =
                build_execution_plan(&compiled.plan, compiled.lease(), compiled.kernels(), state)
                    .await?;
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
            merge_nested_type_coercion: self.config.merge_nested_type_coercion,
            write_fields: self.write_fields.clone(),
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

fn merge_names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        left == right
    } else {
        left.eq_ignore_ascii_case(right)
    }
}

fn merge_name_key(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_string()
    } else {
        name.to_ascii_lowercase()
    }
}

fn validate_merge_clause_order(clauses: &[spec::MergeClause]) -> PlanServiceResult<()> {
    let mut matched_unconditional = false;
    let mut not_matched_by_source_unconditional = false;
    let mut not_matched_by_target_unconditional = false;

    for clause in clauses {
        match clause {
            spec::MergeClause::Matched(clause) => {
                if matched_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION] When there are more than one MATCHED clauses in a MERGE statement, only the last MATCHED clause can omit the condition.".to_string(),
                    ));
                }
                matched_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedBySource(clause) => {
                if not_matched_by_source_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition.".to_string(),
                    ));
                }
                not_matched_by_source_unconditional = clause.condition.is_none();
            }
            spec::MergeClause::NotMatchedByTarget(clause) => {
                if not_matched_by_target_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED [BY TARGET] clauses in a MERGE statement, only the last NOT MATCHED [BY TARGET] clause can omit the condition.".to_string(),
                    ));
                }
                not_matched_by_target_unconditional = clause.condition.is_none();
            }
        }
    }
    Ok(())
}

fn merge_catalog_default_metadata(
    inferred: &Arc<arrow_schema::Schema>,
    catalog: &Arc<arrow_schema::Schema>,
    case_sensitive: bool,
) -> Arc<arrow_schema::Schema> {
    let mut changed = false;
    let fields: Vec<Arc<arrow_schema::Field>> = inferred
        .fields()
        .iter()
        .map(|field| {
            let features =
                sail_common_datafusion::column_features::ColumnFeatures::from_field(field);
            if features.current_default().is_some() {
                return Arc::clone(field);
            }
            let catalog_field = catalog.fields().iter().find(|cf| {
                if case_sensitive {
                    cf.name() == field.name()
                } else {
                    cf.name().eq_ignore_ascii_case(field.name())
                }
            });
            let Some(cf) = catalog_field else {
                return Arc::clone(field);
            };
            let cf_features =
                sail_common_datafusion::column_features::ColumnFeatures::from_field(cf);
            if cf_features.current_default().is_none() {
                return Arc::clone(field);
            }
            let mut merged_meta: HashMap<String, String> = field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (k, v) in cf.metadata() {
                merged_meta.entry(k.clone()).or_insert_with(|| v.clone());
            }
            changed = true;
            Arc::new(field.as_ref().clone().with_metadata(merged_meta))
        })
        .collect();
    if changed {
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            inferred.metadata().clone(),
        ))
    } else {
        Arc::clone(inferred)
    }
}

fn spec_expr_contains_unshadowed_default(
    expr: &spec::Expr,
    scope_schemas: &[&arrow_schema::Schema],
    case_sensitive: bool,
) -> bool {
    if is_default_column_assignment(expr, scope_schemas, case_sensitive) {
        return true;
    }
    match expr {
        spec::Expr::UnresolvedFunction(f) => {
            f.arguments
                .iter()
                .any(|e| spec_expr_contains_unshadowed_default(e, scope_schemas, case_sensitive))
                || f.named_arguments.iter().any(|(_, e)| {
                    spec_expr_contains_unshadowed_default(e, scope_schemas, case_sensitive)
                })
                || f.filter.as_deref().is_some_and(|e| {
                    spec_expr_contains_unshadowed_default(e, scope_schemas, case_sensitive)
                })
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => {
            spec_expr_contains_unshadowed_default(expr, scope_schemas, case_sensitive)
        }
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec_expr_contains_unshadowed_default(child, scope_schemas, case_sensitive)
                || spec_expr_contains_unshadowed_default(extraction, scope_schemas, case_sensitive)
        }
        spec::Expr::InList { expr, list, .. } => {
            spec_expr_contains_unshadowed_default(expr, scope_schemas, case_sensitive)
                || list.iter().any(|e| {
                    spec_expr_contains_unshadowed_default(e, scope_schemas, case_sensitive)
                })
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            spec_expr_contains_unshadowed_default(expr, scope_schemas, case_sensitive)
                || spec_expr_contains_unshadowed_default(low, scope_schemas, case_sensitive)
                || spec_expr_contains_unshadowed_default(high, scope_schemas, case_sensitive)
        }
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right } => {
            spec_expr_contains_unshadowed_default(left, scope_schemas, case_sensitive)
                || spec_expr_contains_unshadowed_default(right, scope_schemas, case_sensitive)
        }
        spec::Expr::LambdaFunction { function, .. } => {
            spec_expr_contains_unshadowed_default(function, scope_schemas, case_sensitive)
        }
        _ => false,
    }
}

fn spec_expr_contains_default(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::DefaultColumnValue => true,
        spec::Expr::UnresolvedFunction(f) => {
            f.arguments.iter().any(spec_expr_contains_default)
                || f.named_arguments
                    .iter()
                    .any(|(_, e)| spec_expr_contains_default(e))
                || f.filter.as_deref().is_some_and(spec_expr_contains_default)
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => spec_expr_contains_default(expr),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec_expr_contains_default(child) || spec_expr_contains_default(extraction)
        }
        spec::Expr::InList { expr, list, .. } => {
            spec_expr_contains_default(expr) || list.iter().any(spec_expr_contains_default)
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            spec_expr_contains_default(expr)
                || spec_expr_contains_default(low)
                || spec_expr_contains_default(high)
        }
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right } => {
            spec_expr_contains_default(left) || spec_expr_contains_default(right)
        }
        spec::Expr::LambdaFunction { function, .. } => spec_expr_contains_default(function),
        _ => false,
    }
}

fn merge_target_path<'a>(
    column: &'a spec::ObjectName,
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    case_sensitive: bool,
) -> &'a [spec::Identifier] {
    let parts = column.parts();
    if let Some(alias) = target_alias {
        if parts.len() > 1 && merge_names_equal(parts[0].as_ref(), alias, case_sensitive) {
            return &parts[1..];
        }
    } else {
        for ident in [target_table_name, parsed_target_identifier] {
            for len in (1..=ident.len().min(parts.len().saturating_sub(1))).rev() {
                let suffix = &ident[ident.len() - len..];
                if parts[..len]
                    .iter()
                    .zip(suffix)
                    .all(|(a, b)| merge_names_equal(a.as_ref(), b, case_sensitive))
                {
                    return &parts[len..];
                }
            }
        }
    }
    parts
}

fn merge_update_target(
    column: &spec::ObjectName,
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    target_names: &[String],
    original_schema: &arrow_schema::Schema,
    evolved: Option<&[Field]>,
    case_sensitive: bool,
) -> PlanServiceResult<(String, Vec<String>, bool)> {
    let mut parts = merge_target_path(
        column,
        target_alias,
        target_table_name,
        parsed_target_identifier,
        case_sensitive,
    );
    let original_root = |part: &spec::Identifier| {
        original_schema
            .fields()
            .iter()
            .any(|f| merge_names_equal(f.name(), part.as_ref(), case_sensitive))
    };
    if parts.len() < column.parts().len()
        && !parts.first().is_some_and(original_root)
        && column.parts().first().is_some_and(original_root)
    {
        parts = column.parts();
    }
    let [root, children @ ..] = parts else {
        return Err(PlanServiceError::InvalidInput(
            "Empty MERGE assignment target".to_string(),
        ));
    };
    let Some(idx) = target_names
        .iter()
        .position(|n| merge_names_equal(n, root.as_ref(), case_sensitive))
    else {
        if children.is_empty() {
            return Ok((root.as_ref().to_string(), Vec::new(), false));
        }
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot resolve MERGE target column `{}`",
            parts
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>()
                .join(".")
        )));
    };
    let canonical_root = target_names[idx].clone();
    let mut path = Vec::with_capacity(children.len());
    let mut data_type = evolved
        .and_then(|fields| fields.get(idx))
        .map_or_else(|| original_schema.field(idx).data_type(), Field::data_type);
    for (i, part) in children.iter().enumerate() {
        let DataType::Struct(fields) = data_type else {
            return Err(PlanServiceError::InvalidInput(
                "Nested MERGE assignment requires a struct".to_string(),
            ));
        };
        if let Some(field) = fields
            .iter()
            .find(|f| merge_names_equal(f.name(), part.as_ref(), case_sensitive))
        {
            path.push(field.name().clone());
            data_type = field.data_type();
        } else if evolved.is_none() && i + 1 == children.len() {
            path.push(part.as_ref().to_string());
        } else {
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve nested MERGE target field `{}`",
                parts
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<_>>()
                    .join(".")
            )));
        }
    }
    Ok((canonical_root, path, true))
}

fn resolve_merge_insert_target_column(
    column: &spec::ObjectName,
    target_schema: &arrow_schema::Schema,
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    case_sensitive: bool,
    allow_unresolved_evolution: bool,
) -> PlanServiceResult<String> {
    let parts = merge_target_path(
        column,
        target_alias,
        target_table_name,
        parsed_target_identifier,
        case_sensitive,
    );
    let [col_part] = parts else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot resolve MERGE target column `{}`",
            parts
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>()
                .join(".")
        )));
    };
    if let Some(found) = target_schema
        .fields()
        .iter()
        .find(|f| merge_names_equal(f.name(), col_part.as_ref(), case_sensitive))
    {
        return Ok(found.name().clone());
    }
    if allow_unresolved_evolution {
        return Ok(col_part.as_ref().to_string());
    }
    Err(PlanServiceError::InvalidInput(format!(
        "Cannot resolve MERGE target column `{}`",
        col_part.as_ref()
    )))
}

#[derive(Clone, Copy)]
enum MergePathIndex {
    Source,
    Canonical,
    Short,
}

#[derive(Clone, Copy)]
enum MergeAssignmentKind {
    Star { update: bool, insert: bool },
    Explicit,
}

#[derive(Clone, Copy)]
struct MergeEvolutionAssignment {
    kind: MergeAssignmentKind,
    allow_missing_fields: bool,
}

fn is_merge_schema_proposal_expr(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::UnresolvedAttribute { .. } => true,
        spec::Expr::UnresolvedExtractValue { child, .. } => is_merge_schema_proposal_expr(child),
        _ => false,
    }
}

fn extract_spec_requested_path(expr: &spec::Expr) -> Option<Vec<String>> {
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => Some(
            name.parts()
                .iter()
                .map(|p| p.as_ref().to_string())
                .collect(),
        ),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            let spec::Expr::Literal(spec::Literal::Utf8 { value: Some(part) }) =
                extraction.as_ref()
            else {
                return None;
            };
            let mut base = extract_spec_requested_path(child)?;
            base.push(part.clone());
            Some(base)
        }
        _ => None,
    }
}

fn preserve_logical_type_metadata(source: &Field) -> HashMap<String, String> {
    source
        .metadata()
        .iter()
        .filter(|(key, _)| {
            matches!(
                key.as_str(),
                "ARROW:extension:name"
                    | "ARROW:extension:metadata"
                    | spec::SAIL_SPARK_UDT_METADATA_KEY
            )
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn merge_nested_type<'a>(
    field: &'a Field,
    path: &[String],
    case_sensitive: bool,
) -> Option<&'a DataType> {
    path.iter().try_fold(field.data_type(), |data_type, part| {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        fields
            .iter()
            .find(|child| merge_names_equal(child.name(), part, case_sensitive))
            .map(|child| child.data_type())
    })
}

fn validate_merge_added_names(
    original: &DataType,
    current: &DataType,
    candidate: &DataType,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let (DataType::Struct(old), DataType::Struct(fields), DataType::Struct(incoming)) =
        (original, current, candidate)
    else {
        return Ok(());
    };
    for child in incoming {
        let Some(existing) = fields
            .iter()
            .find(|f| merge_names_equal(f.name(), child.name(), case_sensitive))
        else {
            continue;
        };
        if let Some((_, initial)) = old.find(existing.name()) {
            validate_merge_added_names(
                initial.data_type(),
                existing.data_type(),
                child.data_type(),
                case_sensitive,
            )?;
        } else if existing.name() != child.name() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE fields `{}` and `{}`",
                existing.name(),
                child.name()
            )));
        }
    }
    Ok(())
}

fn validate_merge_field_paths(
    data_type: &DataType,
    path: &str,
    seen: &mut HashSet<String>,
    index: MergePathIndex,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    if matches!(index, MergePathIndex::Canonical)
        && matches!(data_type, DataType::Int8 | DataType::Int16)
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot add Iceberg MERGE column `{path}` with type {data_type}. Cast the source field to INT"
        )));
    }
    if !seen.insert(merge_name_key(path, case_sensitive)) {
        return Err(PlanServiceError::InvalidInput(format!(
            "Ambiguous source column `{path}` for MERGE schema evolution"
        )));
    }
    let data_type = if matches!(index, MergePathIndex::Short) {
        list_element_field(data_type)
            .map(|f| f.data_type())
            .or_else(|| map_fields(data_type).map(|(_, value)| value.data_type()))
            .filter(|ty| matches!(ty, DataType::Struct(_)))
            .unwrap_or(data_type)
    } else {
        data_type
    };
    if let DataType::Struct(fields) = data_type {
        for field in fields {
            validate_merge_field_paths(
                field.data_type(),
                &format!("{path}.{}", field.name()),
                seen,
                index,
                case_sensitive,
            )?;
        }
    } else if let Some(element) = list_element_field(data_type) {
        validate_merge_field_paths(
            element.data_type(),
            &format!("{path}.element"),
            seen,
            index,
            case_sensitive,
        )?;
    } else if let Some((key, value)) = map_fields(data_type) {
        validate_merge_field_paths(
            key.data_type(),
            &format!("{path}.key"),
            seen,
            index,
            case_sensitive,
        )?;
        validate_merge_field_paths(
            value.data_type(),
            &format!("{path}.value"),
            seen,
            index,
            case_sensitive,
        )?;
    }
    Ok(())
}

fn resolve_merge_star_fields(
    fields: &mut Vec<Field>,
    source_schema: &arrow_schema::Schema,
    source_names: &[String],
    with_schema_evolution: bool,
    evolution: Option<(&arrow_schema::Schema, MergeAssignmentKind)>,
    config: &ServicePlanConfig,
) -> PlanServiceResult<()> {
    let (original, star_kind) = evolution.unzip();
    let widen_types = original.is_some();
    if widen_types {
        let mut seen = HashSet::with_capacity(source_names.len());
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            validate_merge_field_paths(
                field.data_type(),
                name,
                &mut seen,
                MergePathIndex::Source,
                config.case_sensitive,
            )?;
        }
    }
    for (index, target_field) in fields.iter_mut().enumerate() {
        let Some(source_index) = source_names.iter().position(|source_name| {
            merge_names_equal(source_name, target_field.name(), config.case_sensitive)
        }) else {
            if with_schema_evolution
                || ColumnFeatures::from_field(target_field)
                    .generation_expression()
                    .is_some()
                || ColumnFeatures::from_field(target_field)
                    .identity()
                    .is_some()
            {
                continue;
            }
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve source column `{}` for MERGE * action without schema evolution",
                target_field.name()
            )));
        };
        let source_field = source_schema.field(source_index);
        if original.is_some_and(|schema| index >= schema.fields().len())
            && &source_names[source_index] != target_field.name()
        {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE field `{}`",
                target_field.name()
            )));
        }
        if with_schema_evolution
            && (!widen_types || &source_names[source_index] == target_field.name())
        {
            if let Some(initial) = original.and_then(|schema| schema.fields().get(index)) {
                validate_merge_added_names(
                    initial.data_type(),
                    target_field.data_type(),
                    source_field.data_type(),
                    config.case_sensitive,
                )?;
            }
            *target_field = evolve_row_level_field(
                target_field,
                source_field,
                config.case_sensitive,
                widen_types,
            )?;
        }
        validate_store_assignment_type_with_evolution(
            source_field.data_type(),
            target_field.data_type(),
            target_field.name(),
            config,
            star_kind.map(|kind| MergeEvolutionAssignment {
                kind,
                allow_missing_fields: config.merge_nested_type_coercion,
            }),
        )?;
    }
    if with_schema_evolution {
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            if !fields
                .iter()
                .any(|target| merge_names_equal(target.name(), name, config.case_sensitive))
            {
                let added = if widen_types {
                    evolved_new_field(field)
                } else {
                    field.as_ref().clone().with_nullable(true)
                };
                fields.push(added.with_name(name));
            }
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn collect_merge_changes(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    clauses: &[spec::MergeClause],
    fields: &mut Vec<Field>,
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    aliased_source_df_schema: &DFSchema,
    source_column_aliases: &[(String, String)],
    target_names: &[String],
    source_names: &[String],
    target_alias: Option<&str>,
    target_leaf: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<()> {
    let mut ordered: Vec<&spec::MergeClause> = clauses.iter().collect();
    ordered.sort_by_key(|clause| match clause {
        spec::MergeClause::Matched(_) => 0u8,
        spec::MergeClause::NotMatchedByTarget(_) => 1u8,
        spec::MergeClause::NotMatchedBySource(_) => 2u8,
    });
    let has_insert_star = ordered.iter().any(|clause| {
        matches!(
            clause,
            spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                action: spec::MergeNotMatchedByTargetAction::InsertAll,
                ..
            })
        )
    });
    let mut expanded_star = false;
    for clause in ordered {
        let (assignments, is_insert): (Vec<(&spec::ObjectName, &spec::Expr)>, bool) = match clause {
            spec::MergeClause::Matched(spec::MergeMatchedClause {
                action: spec::MergeMatchedAction::UpdateSet(assignments),
                ..
            }) => (assignments.iter().map(|(k, v)| (k, v)).collect(), false),
            spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                action: spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values },
                ..
            }) => (columns.iter().zip(values.iter()).collect(), true),
            spec::MergeClause::Matched(spec::MergeMatchedClause {
                action: spec::MergeMatchedAction::UpdateAll,
                ..
            })
            | spec::MergeClause::NotMatchedByTarget(spec::MergeNotMatchedByTargetClause {
                action: spec::MergeNotMatchedByTargetAction::InsertAll,
                ..
            }) if !expanded_star => {
                let star_kind = MergeAssignmentKind::Star {
                    update: matches!(clause, spec::MergeClause::Matched(_)),
                    insert: has_insert_star,
                };
                resolve_merge_star_fields(
                    fields,
                    source_schema,
                    source_names,
                    true,
                    Some((target_schema.as_ref(), star_kind)),
                    config,
                )?;
                expanded_star = true;
                continue;
            }
            _ => continue,
        };

        for (key, value) in assignments {
            let (column, path, _) = merge_update_target(
                key,
                target_alias,
                target_table_name,
                parsed_target_identifier,
                target_names,
                target_schema,
                None,
                config.case_sensitive,
            )?;
            let target_exists = target_schema
                .fields()
                .iter()
                .find(|f| merge_names_equal(f.name(), &column, config.case_sensitive))
                .and_then(|f| merge_nested_type(f, &path, config.case_sensitive))
                .is_some();
            let reference = match value {
                spec::Expr::Alias { expr, .. } => expr.as_ref(),
                _ => value,
            };
            if target_exists && !is_merge_schema_proposal_expr(reference) {
                continue;
            }
            let scope_schemas: Vec<&arrow_schema::Schema> = if is_insert {
                vec![source_schema.as_ref()]
            } else {
                vec![target_schema.as_ref(), source_schema.as_ref()]
            };
            if is_default_column_assignment(value, &scope_schemas, config.case_sensitive) {
                if !target_exists {
                    let full_name = std::iter::once(column.as_str())
                        .chain(path.iter().map(String::as_str))
                        .collect::<Vec<_>>()
                        .join(".");
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot resolve MERGE target column `{full_name}`"
                    )));
                }
                continue;
            }
            if spec_expr_contains_unshadowed_default(value, &scope_schemas, config.case_sensitive) {
                return Err(PlanServiceError::InvalidInput(
                    "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                        .to_string(),
                ));
            }
            let resolved_value = if is_insert {
                resolve_merge_source_only_expr(
                    context,
                    config,
                    Arc::clone(&kernels),
                    value,
                    source_schema,
                    source_column_aliases,
                    source_alias,
                    source_plan_id,
                )
                .await
            } else {
                resolve_merge_expr(
                    context,
                    config,
                    Arc::clone(&kernels),
                    value,
                    target_schema,
                    source_schema,
                    source_column_aliases,
                    target_alias.or(target_leaf),
                    source_alias,
                    source_plan_id,
                )
                .await
            };
            let resolved_value = match resolved_value {
                Ok(v) => v,
                Err(_) if target_exists => continue,
                Err(err) => return Err(err),
            };
            let requested = extract_spec_requested_path(reference);
            evolve_merge_assignment(
                fields,
                &column,
                &path,
                &resolved_value,
                key.parts(),
                requested.as_deref(),
                target_schema,
                source_schema,
                aliased_source_df_schema,
                source_column_aliases,
                config.case_sensitive,
            )?;
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn evolve_merge_assignment(
    fields: &mut Vec<Field>,
    column: &str,
    path: &[String],
    value: &datafusion_expr::Expr,
    requested_key: &[spec::Identifier],
    requested: Option<&[String]>,
    target_schema: &arrow_schema::Schema,
    source_schema: &arrow_schema::Schema,
    aliased_source_df_schema: &DFSchema,
    source_column_aliases: &[(String, String)],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let original_field = target_schema
        .fields()
        .iter()
        .find(|f| merge_names_equal(f.name(), column, case_sensitive));
    let target_type = original_field.and_then(|f| merge_nested_type(f, path, case_sensitive));
    let mut requested_key_iter = requested_key.iter().rev();
    let mut requested_iter = requested.unwrap_or_default().iter().rev();
    let mut exact_target = true;
    let value = match value {
        datafusion_expr::Expr::Alias(alias) if !path.is_empty() => alias.expr.as_ref(),
        _ => value,
    };
    let source = path.iter().rev().try_fold(value, |source, part| {
        let datafusion_expr::Expr::ScalarFunction(function) = source else {
            return None;
        };
        let [
            child,
            datafusion_expr::Expr::Literal(ScalarValue::Utf8(Some(name)), _),
        ] = function.args.as_slice()
        else {
            return None;
        };
        let key = requested_key_iter.next()?.as_ref();
        exact_target &= key == part;
        let req_part = requested_iter.next().map_or(name.as_str(), String::as_str);
        (function.func.inner().is::<GetFieldFunc>()
            && req_part == key
            && merge_names_equal(name, part, case_sensitive))
        .then_some(child)
    });
    let root = requested_key_iter.next().map_or(column, |p| p.as_ref());
    exact_target &= root == column;
    let source_index = match source {
        Some(datafusion_expr::Expr::Column(src_col)) => source_column_aliases
            .iter()
            .enumerate()
            .find_map(|(idx, (orig_name, alias))| {
                (alias == &src_col.name
                    && merge_names_equal(orig_name, column, case_sensitive)
                    && requested_iter
                        .next()
                        .map_or(orig_name.as_str(), String::as_str)
                        == root)
                    .then_some(idx)
            }),
        _ => None,
    };
    let Some(source_index) = source_index else {
        if target_type.is_none() {
            let name = std::iter::once(column)
                .chain(path.iter().map(String::as_str))
                .collect::<Vec<_>>()
                .join(".");
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{name}`"
            )));
        }
        return Ok(());
    };
    let data_type = value.get_type(aliased_source_df_schema)?;
    validate_merge_field_paths(
        &data_type,
        column,
        &mut HashSet::new(),
        MergePathIndex::Source,
        case_sensitive,
    )?;
    let source_leaf = path
        .iter()
        .try_fold(source_schema.field(source_index), |field, part| {
            let DataType::Struct(children) = field.data_type() else {
                return None;
            };
            children
                .iter()
                .find(|child| merge_names_equal(child.name(), part, case_sensitive))
                .map(Arc::as_ref)
        });
    let leaf_metadata = source_leaf
        .map(preserve_logical_type_metadata)
        .unwrap_or_default();
    let candidate = if let Some((last, parents)) = path.split_last() {
        let mut field = Field::new(last, data_type, true).with_metadata(leaf_metadata);
        for part in parents.iter().rev() {
            field = Field::new(part, DataType::Struct(vec![field].into()), true);
        }
        Field::new(column, DataType::Struct(vec![field].into()), true)
    } else {
        Field::new(column, data_type, true).with_metadata(leaf_metadata)
    };
    if let Some(field) = fields
        .iter_mut()
        .find(|f| merge_names_equal(f.name(), column, case_sensitive))
    {
        if let Some(initial) = original_field {
            if !exact_target
                && evolve_row_level_field(initial, &candidate, case_sensitive, true)?.data_type()
                    != initial.data_type()
            {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot change column type for a differently cased field in `{column}`"
                )));
            }
            validate_merge_added_names(
                initial.data_type(),
                field.data_type(),
                candidate.data_type(),
                case_sensitive,
            )?;
        } else if field.name() != column {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE field `{column}`"
            )));
        }
        *field = evolve_row_level_field(field, &candidate, case_sensitive, true)?;
    } else {
        fields.push(evolved_new_field(&candidate));
    }
    Ok(())
}

fn build_merge_read_target(
    original_schema: &Arc<arrow_schema::Schema>,
    write_fields: &[Field],
    case_sensitive: bool,
    tz_label: &str,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    HashMap<String, datafusion_expr::Expr>,
)> {
    let mut columns: Vec<Arc<Field>> = Vec::with_capacity(write_fields.len());
    let mut bindings = HashMap::new();
    for (idx, field) in write_fields.iter().enumerate() {
        if let Some(original) = original_schema.fields().get(idx) {
            if field.data_type() == original.data_type() {
                columns.push(Arc::clone(original));
                continue;
            }
            let aligned = align_row_level_value(
                datafusion_expr::Expr::Column(Column::from_name(original.name())),
                original.data_type(),
                field.data_type(),
                case_sensitive,
                StructFieldAlignment::FillMissingWithNull,
                tz_label,
            )?;
            columns.push(Arc::new(field.clone().with_name(original.name())));
            bindings.insert(original.name().clone(), aligned);
        } else {
            let null_expr = lit(ScalarValue::try_new_null(field.data_type())?);
            columns.push(Arc::new(field.clone()));
            bindings.insert(field.name().clone(), null_expr);
        }
    }
    if bindings.is_empty() {
        return Ok((Arc::clone(original_schema), bindings));
    }
    Ok((
        Arc::new(arrow_schema::Schema::new_with_metadata(
            columns,
            original_schema.metadata().clone(),
        )),
        bindings,
    ))
}

fn bind_merge_expression(
    expr: datafusion_expr::Expr,
    bindings: &HashMap<String, datafusion_expr::Expr>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    if bindings.is_empty() {
        return Ok(expr);
    }
    Ok(expr
        .transform_up(|node| {
            if let datafusion_expr::Expr::Column(col) = &node
                && let Some(replacement) = bindings.get(&col.name)
            {
                return Ok(Transformed::yes(replacement.clone()));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

#[expect(clippy::too_many_arguments)]
async fn validate_initial_merge_reads(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    on: &spec::Expr,
    clauses: &[spec::MergeClause],
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    evolved_target: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    target_alias: Option<&str>,
    target_leaf: Option<&str>,
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<()> {
    if !target_schema
        .fields()
        .iter()
        .zip(evolved_target.fields().iter())
        .any(|(old, new)| old.data_type().is_nested() && old.data_type() != new.data_type())
    {
        return Ok(());
    }
    let initial_fields: Vec<Arc<Field>> = target_schema
        .fields()
        .iter()
        .cloned()
        .chain(
            evolved_target
                .fields()
                .iter()
                .skip(target_schema.fields().len())
                .cloned(),
        )
        .collect();
    let initial_target = Arc::new(arrow_schema::Schema::new_with_metadata(
        initial_fields,
        evolved_target.metadata().clone(),
    ));
    let effective_source_alias = source_alias.unwrap_or("__sail_merge_source_rel");
    let disambig_on = disambiguate_merge_spec_expr(
        on,
        target_schema,
        source_schema,
        &initial_target,
        target_alias.or(target_leaf),
        effective_source_alias,
        config.case_sensitive,
    )?;
    let _ = resolve_merge_expr(
        context,
        config,
        Arc::clone(&kernels),
        &disambig_on,
        &initial_target,
        source_schema,
        source_column_aliases,
        target_alias.or(target_leaf),
        Some(effective_source_alias),
        source_plan_id,
    )
    .await?;
    for clause in clauses {
        match clause {
            spec::MergeClause::Matched(spec::MergeMatchedClause {
                condition: Some(cond),
                ..
            }) => {
                let disambig = disambiguate_merge_spec_expr(
                    &cond.expr,
                    target_schema,
                    source_schema,
                    &initial_target,
                    target_alias.or(target_leaf),
                    effective_source_alias,
                    config.case_sensitive,
                )?;
                let _ = resolve_merge_expr(
                    context,
                    config,
                    Arc::clone(&kernels),
                    &disambig,
                    &initial_target,
                    source_schema,
                    source_column_aliases,
                    target_alias.or(target_leaf),
                    Some(effective_source_alias),
                    source_plan_id,
                )
                .await?;
            }
            spec::MergeClause::NotMatchedBySource(spec::MergeNotMatchedBySourceClause {
                action: spec::MergeNotMatchedBySourceAction::UpdateSet(assignments),
                ..
            }) => {
                for (_, value) in assignments {
                    if is_default_column_assignment(
                        value,
                        &[initial_target.as_ref()],
                        config.case_sensitive,
                    ) {
                        continue;
                    }
                    if spec_expr_contains_unshadowed_default(
                        value,
                        &[initial_target.as_ref()],
                        config.case_sensitive,
                    ) {
                        return Err(PlanServiceError::InvalidInput(
                            "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                                .to_string(),
                        ));
                    }
                    let disambig = disambiguate_target_only_merge_spec_expr(
                        value,
                        target_schema,
                        &initial_target,
                        target_alias.or(target_leaf),
                        config.case_sensitive,
                    )?;
                    let _ = resolve_row_level_expr(
                        context,
                        config,
                        Arc::clone(&kernels),
                        &disambig,
                        &initial_target,
                        target_alias,
                        target_leaf,
                    )
                    .await?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn disambiguate_merge_spec_expr(
    expr: &spec::Expr,
    original_target: &arrow_schema::Schema,
    source_schema: &arrow_schema::Schema,
    evolved_target: &arrow_schema::Schema,
    target_alias: Option<&str>,
    source_alias: &str,
    case_sensitive: bool,
) -> PlanServiceResult<spec::Expr> {
    disambiguate_merge_spec_expr_inner(
        expr,
        original_target,
        Some((source_schema, source_alias)),
        evolved_target,
        target_alias,
        case_sensitive,
        &HashSet::new(),
    )
}

fn disambiguate_target_only_merge_spec_expr(
    expr: &spec::Expr,
    original_target: &arrow_schema::Schema,
    evolved_target: &arrow_schema::Schema,
    target_alias: Option<&str>,
    case_sensitive: bool,
) -> PlanServiceResult<spec::Expr> {
    disambiguate_merge_spec_expr_inner(
        expr,
        original_target,
        None,
        evolved_target,
        target_alias,
        case_sensitive,
        &HashSet::new(),
    )
}

fn disambiguate_merge_spec_expr_inner(
    expr: &spec::Expr,
    original_target: &arrow_schema::Schema,
    source: Option<(&arrow_schema::Schema, &str)>,
    evolved_target: &arrow_schema::Schema,
    target_alias: Option<&str>,
    case_sensitive: bool,
    lambda_vars: &HashSet<String>,
) -> PlanServiceResult<spec::Expr> {
    let has_field = |schema: &arrow_schema::Schema, name: &str| {
        schema
            .fields()
            .iter()
            .any(|f| merge_names_equal(f.name(), name, case_sensitive))
    };
    let has_struct_child = |schema: &arrow_schema::Schema, parent: &str, child: &str| {
        schema
            .fields()
            .iter()
            .find(|f| merge_names_equal(f.name(), parent, case_sensitive))
            .is_some_and(|f| {
                if let DataType::Struct(children) = f.data_type() {
                    children
                        .iter()
                        .any(|c| merge_names_equal(c.name(), child, case_sensitive))
                } else {
                    false
                }
            })
    };
    let rec = |e: &spec::Expr| {
        disambiguate_merge_spec_expr_inner(
            e,
            original_target,
            source,
            evolved_target,
            target_alias,
            case_sensitive,
            lambda_vars,
        )
    };
    match expr {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            let parts = name.parts();
            if let Some(first) = parts.first() {
                let first_str = first.as_ref();
                if lambda_vars.contains(&merge_name_key(first_str, case_sensitive)) {
                    return Ok(expr.clone());
                }
                if parts.len() >= 2
                    && let Some(t_alias) = target_alias
                    && merge_names_equal(first_str, t_alias, case_sensitive)
                    && !has_field(original_target, parts[1].as_ref())
                    && has_field(evolved_target, parts[1].as_ref())
                {
                    let target_has_struct =
                        has_struct_child(original_target, first_str, parts[1].as_ref());
                    let source_has_struct = source.is_some_and(|(src_schema, _)| {
                        has_struct_child(src_schema, first_str, parts[1].as_ref())
                    });
                    if target_has_struct && source_has_struct {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "ambiguous attribute `{}` in MERGE expression",
                            parts
                                .iter()
                                .map(AsRef::as_ref)
                                .collect::<Vec<_>>()
                                .join(".")
                        )));
                    }
                    if target_has_struct {
                        let mut rewritten = Vec::with_capacity(parts.len() + 1);
                        rewritten.push(spec::Identifier::from(t_alias));
                        rewritten.extend(parts.iter().cloned());
                        return Ok(spec::Expr::UnresolvedAttribute {
                            name: spec::ObjectName::from(rewritten),
                            plan_id: None,
                            is_metadata_column: false,
                        });
                    }
                    if source_has_struct && let Some((_, source_alias)) = source {
                        let mut rewritten = Vec::with_capacity(parts.len() + 1);
                        rewritten.push(spec::Identifier::from(source_alias));
                        rewritten.extend(parts.iter().cloned());
                        return Ok(spec::Expr::UnresolvedAttribute {
                            name: spec::ObjectName::from(rewritten),
                            plan_id: None,
                            is_metadata_column: false,
                        });
                    }
                }
                if let Some((source_schema, source_alias)) = source
                    && !has_field(original_target, first_str)
                    && has_field(source_schema, first_str)
                    && has_field(evolved_target, first_str)
                {
                    let mut rewritten = Vec::with_capacity(parts.len() + 1);
                    rewritten.push(spec::Identifier::from(source_alias));
                    rewritten.extend(parts.iter().cloned());
                    return Ok(spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::from(rewritten),
                        plan_id: None,
                        is_metadata_column: false,
                    });
                }
            }
            Ok(expr.clone())
        }
        spec::Expr::UnresolvedFunction(f) => {
            let mut f = f.clone();
            f.arguments = f
                .arguments
                .iter()
                .map(&rec)
                .collect::<PlanServiceResult<Vec<_>>>()?;
            f.named_arguments = f
                .named_arguments
                .iter()
                .map(|(k, v)| Ok((k.clone(), rec(v)?)))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            f.filter = f.filter.as_deref().map(&rec).transpose()?.map(Box::new);
            Ok(spec::Expr::UnresolvedFunction(f))
        }
        spec::Expr::Alias {
            expr,
            name,
            metadata,
        } => Ok(spec::Expr::Alias {
            expr: Box::new(rec(expr)?),
            name: name.clone(),
            metadata: metadata.clone(),
        }),
        spec::Expr::Cast {
            expr,
            cast_to_type,
            naming,
            is_try,
        } => Ok(spec::Expr::Cast {
            expr: Box::new(rec(expr)?),
            cast_to_type: cast_to_type.clone(),
            naming: *naming,
            is_try: *is_try,
        }),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            Ok(spec::Expr::UnresolvedExtractValue {
                child: Box::new(rec(child)?),
                extraction: Box::new(rec(extraction)?),
            })
        }
        spec::Expr::IsNull(e) => Ok(spec::Expr::IsNull(Box::new(rec(e)?))),
        spec::Expr::IsNotNull(e) => Ok(spec::Expr::IsNotNull(Box::new(rec(e)?))),
        spec::Expr::IsTrue(e) => Ok(spec::Expr::IsTrue(Box::new(rec(e)?))),
        spec::Expr::IsNotTrue(e) => Ok(spec::Expr::IsNotTrue(Box::new(rec(e)?))),
        spec::Expr::IsFalse(e) => Ok(spec::Expr::IsFalse(Box::new(rec(e)?))),
        spec::Expr::IsNotFalse(e) => Ok(spec::Expr::IsNotFalse(Box::new(rec(e)?))),
        spec::Expr::IsUnknown(e) => Ok(spec::Expr::IsUnknown(Box::new(rec(e)?))),
        spec::Expr::IsNotUnknown(e) => Ok(spec::Expr::IsNotUnknown(Box::new(rec(e)?))),
        spec::Expr::InList {
            expr,
            list,
            negated,
        } => Ok(spec::Expr::InList {
            expr: Box::new(rec(expr)?),
            list: list
                .iter()
                .map(&rec)
                .collect::<PlanServiceResult<Vec<_>>>()?,
            negated: *negated,
        }),
        spec::Expr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(spec::Expr::Between {
            expr: Box::new(rec(expr)?),
            negated: *negated,
            low: Box::new(rec(low)?),
            high: Box::new(rec(high)?),
        }),
        spec::Expr::IsDistinctFrom { left, right } => Ok(spec::Expr::IsDistinctFrom {
            left: Box::new(rec(left)?),
            right: Box::new(rec(right)?),
        }),
        spec::Expr::IsNotDistinctFrom { left, right } => Ok(spec::Expr::IsNotDistinctFrom {
            left: Box::new(rec(left)?),
            right: Box::new(rec(right)?),
        }),
        spec::Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let mut inner_vars = lambda_vars.clone();
            for arg in arguments {
                if let Some(last) = arg.name.parts().last() {
                    inner_vars.insert(merge_name_key(last.as_ref(), case_sensitive));
                }
            }
            Ok(spec::Expr::LambdaFunction {
                function: Box::new(disambiguate_merge_spec_expr_inner(
                    function,
                    original_target,
                    source,
                    evolved_target,
                    target_alias,
                    case_sensitive,
                    &inner_vars,
                )?),
                arguments: arguments.clone(),
            })
        }
        _ => Ok(expr.clone()),
    }
}

type MergeSourceScope<'a> = (
    &'a Arc<arrow_schema::Schema>,
    &'a [(String, String)],
    &'a str,
    Option<i64>,
);
type GroupedMergeAssignments = Vec<(String, Vec<(Vec<String>, datafusion_expr::Expr)>)>;

#[expect(clippy::too_many_arguments)]
async fn resolve_merge_update_assignments(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    assignments: &[(spec::ObjectName, spec::Expr)],
    original_target_schema: &Arc<arrow_schema::Schema>,
    evolved_target_schema: &Arc<arrow_schema::Schema>,
    source: Option<MergeSourceScope<'_>>,
    write_fields: &[Field],
    evolved_target_names: &[String],
    target_bindings: &HashMap<String, datafusion_expr::Expr>,
    target_alias: Option<&str>,
    target_leaf: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    iceberg_evolution: bool,
    with_schema_evolution: bool,
) -> PlanServiceResult<Vec<MergeAssignment>> {
    let mut groups: GroupedMergeAssignments = Vec::new();
    for (col_name, val_expr) in assignments {
        let (target_col, path, found_in_schema) = merge_update_target(
            col_name,
            target_alias,
            target_table_name,
            parsed_target_identifier,
            evolved_target_names,
            original_target_schema,
            Some(write_fields),
            config.case_sensitive,
        )?;
        if !found_in_schema && (iceberg_evolution || !with_schema_evolution) {
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{target_col}`"
            )));
        }
        let scope_schemas: Vec<&arrow_schema::Schema> = match source {
            Some((src_schema, _, _, _)) => {
                vec![evolved_target_schema.as_ref(), src_schema.as_ref()]
            }
            None => vec![evolved_target_schema.as_ref()],
        };
        let effective_expr = if path.is_empty()
            && is_default_column_assignment(val_expr, &scope_schemas, config.case_sensitive)
        {
            if let Ok(field) = evolved_target_schema.field_with_name(&target_col) {
                resolve_default_column_spec_expr(field, DefaultColumnContext::MergeUpdate)?
            } else {
                spec::Expr::Literal(spec::Literal::Null)
            }
        } else if spec_expr_contains_unshadowed_default(
            val_expr,
            &scope_schemas,
            config.case_sensitive,
        ) {
            return Err(PlanServiceError::InvalidInput(
                "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                    .to_string(),
            ));
        } else {
            val_expr.clone()
        };
        let val = match source {
            Some((src_schema, src_aliases, src_alias, src_plan_id)) => {
                let disambig = disambiguate_merge_spec_expr(
                    &effective_expr,
                    original_target_schema,
                    src_schema,
                    evolved_target_schema,
                    target_alias.or(target_leaf),
                    src_alias,
                    config.case_sensitive,
                )?;
                resolve_merge_expr(
                    context,
                    config,
                    Arc::clone(&kernels),
                    &disambig,
                    evolved_target_schema,
                    src_schema,
                    src_aliases,
                    target_alias.or(target_leaf),
                    Some(src_alias),
                    src_plan_id,
                )
                .await?
            }
            None => {
                let disambig = disambiguate_target_only_merge_spec_expr(
                    &effective_expr,
                    original_target_schema,
                    evolved_target_schema,
                    target_alias.or(target_leaf),
                    config.case_sensitive,
                )?;
                resolve_row_level_expr(
                    context,
                    config,
                    Arc::clone(&kernels),
                    &disambig,
                    evolved_target_schema,
                    target_alias,
                    target_leaf,
                )
                .await?
            }
        };
        let val = bind_merge_expression(val, target_bindings)?;

        if let Some((_, list)) = groups
            .iter_mut()
            .find(|(name, _)| merge_names_equal(name, &target_col, config.case_sensitive))
        {
            if list.iter().any(|(other, _)| {
                other
                    .iter()
                    .zip(&path)
                    .all(|(a, b)| merge_names_equal(a, b, config.case_sensitive))
            }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Multiple assignments for MERGE target column `{target_col}`"
                )));
            }
            list.push((path, val));
        } else {
            groups.push((target_col, vec![(path, val)]));
        }
    }

    let mut out = Vec::with_capacity(groups.len());
    for (column, col_assignments) in groups {
        let value = if let [(path, val)] = col_assignments.as_slice()
            && path.is_empty()
        {
            val.clone()
        } else {
            let idx = evolved_target_names
                .iter()
                .position(|n| merge_names_equal(n, &column, config.case_sensitive))
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "Cannot resolve MERGE target column `{column}`"
                    ))
                })?;
            let data_type = write_fields.get(idx).map_or_else(
                || evolved_target_schema.field(idx).data_type(),
                Field::data_type,
            );
            let target_col_expr = bind_merge_expression(
                datafusion_expr::Expr::Column(Column::from_name(
                    evolved_target_schema.field(idx).name(),
                )),
                target_bindings,
            )?;
            rebuild_row_level_struct(target_col_expr, data_type, &col_assignments)?
        };
        out.push(MergeAssignment { column, value });
    }
    Ok(out)
}

#[expect(clippy::too_many_arguments)]
fn validate_and_align_explicit_merge_assignment_types(
    matched_clauses: &mut [MergeMatchedClause],
    not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
    not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
    merge_schema: &DFSchema,
    target_schema: &DFSchema,
    source_schema: &DFSchema,
    original_target_arrow: &arrow_schema::Schema,
    evolved: Option<&[Field]>,
    allow_delta_new_explicit_columns: bool,
    config: &ServicePlanConfig,
    tz_label: &str,
) -> PlanServiceResult<()> {
    let align_assignment = |column: &str,
                            value: &mut datafusion_expr::Expr,
                            value_schema: &DFSchema|
     -> PlanServiceResult<()> {
        let field = match evolved {
            Some(fields) => fields
                .iter()
                .find(|f| merge_names_equal(f.name(), column, config.case_sensitive)),
            None => original_target_arrow
                .fields()
                .iter()
                .find(|f| merge_names_equal(f.name(), column, config.case_sensitive))
                .map(Arc::as_ref),
        };
        let Some(field) = field else {
            if allow_delta_new_explicit_columns {
                return Ok(());
            }
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{column}`"
            )));
        };
        let write_type = value.get_type(value_schema)?;
        validate_store_assignment_type_with_evolution(
            &write_type,
            field.data_type(),
            column,
            config,
            evolved.map(|_| MergeEvolutionAssignment {
                kind: MergeAssignmentKind::Explicit,
                allow_missing_fields: config.merge_nested_type_coercion,
            }),
        )?;
        *value = align_row_level_value(
            value.clone(),
            &write_type,
            field.data_type(),
            config.case_sensitive,
            if evolved.is_some() {
                StructFieldAlignment::Evolve
            } else {
                StructFieldAlignment::Exact
            },
            tz_label,
        )?;
        Ok(())
    };

    for clause in matched_clauses {
        if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, merge_schema)?;
            }
        }
    }
    for clause in not_matched_by_source_clauses {
        if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, target_schema)?;
            }
        }
    }
    for clause in not_matched_by_target_clauses {
        if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } = &mut clause.action
        {
            for (column, value) in columns.iter().zip(values.iter_mut()) {
                align_assignment(column, value, source_schema)?;
            }
        }
    }
    Ok(())
}

fn validate_store_assignment_type_with_evolution(
    write_type: &DataType,
    target_type: &DataType,
    target_name: &str,
    config: &ServicePlanConfig,
    evolution: Option<MergeEvolutionAssignment>,
) -> PlanServiceResult<()> {
    if store_assignment_compatible(
        write_type,
        target_type,
        config.store_assignment_policy,
        config.case_sensitive,
        evolution,
    ) {
        Ok(())
    } else {
        Err(PlanServiceError::InvalidInput(format!(
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{write_type}\" to \"{target_type}\"."
        )))
    }
}

fn store_assignment_compatible(
    write_type: &DataType,
    target_type: &DataType,
    policy: StoreAssignmentPolicy,
    case_sensitive: bool,
    evolution: Option<MergeEvolutionAssignment>,
) -> bool {
    if write_type.is_null() {
        return !evolution.is_some_and(|e| {
            e.allow_missing_fields
                && matches!(e.kind, MergeAssignmentKind::Star { update: true, .. })
                && matches!(target_type, DataType::Struct(_))
        });
    }
    if evolution.is_some() {
        let variable_binary = |ty: &DataType| {
            matches!(
                ty,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
        };
        if variable_binary(write_type) && variable_binary(target_type) {
            return true;
        }
    }
    if let DataType::Dictionary(_, value_type) = write_type {
        return store_assignment_compatible(
            value_type,
            target_type,
            policy,
            case_sensitive,
            evolution,
        );
    }
    if let DataType::Dictionary(_, value_type) = target_type {
        return store_assignment_compatible(
            write_type,
            value_type,
            policy,
            case_sensitive,
            evolution,
        );
    }
    let collection = evolution.map(|policy| MergeEvolutionAssignment {
        kind: MergeAssignmentKind::Explicit,
        ..policy
    });
    if let (Some(write_field), Some(target_field)) = (
        list_element_field(write_type),
        list_element_field(target_type),
    ) {
        return resolvable_nullability(write_field.is_nullable(), target_field.is_nullable())
            && store_assignment_compatible(
                write_field.data_type(),
                target_field.data_type(),
                policy,
                case_sensitive,
                collection,
            );
    }
    if let (Some((write_key, write_value)), Some((target_key, target_value))) =
        (map_fields(write_type), map_fields(target_type))
    {
        return resolvable_nullability(write_value.is_nullable(), target_value.is_nullable())
            && store_assignment_compatible(
                write_key.data_type(),
                target_key.data_type(),
                policy,
                case_sensitive,
                collection,
            )
            && store_assignment_compatible(
                write_value.data_type(),
                target_value.data_type(),
                policy,
                case_sensitive,
                collection,
            );
    }
    if let (DataType::Struct(write_fields), DataType::Struct(target_fields)) =
        (write_type, target_type)
    {
        let allow_missing_fields = evolution.is_some_and(|e| e.allow_missing_fields);
        let preserves_target = evolution.is_some_and(|e| {
            matches!(
                e.kind,
                MergeAssignmentKind::Star {
                    update: true,
                    insert: false
                }
            )
        });
        if !allow_missing_fields && write_fields.len() != target_fields.len() {
            return false;
        }
        let all_write_fields_valid = write_fields.iter().all(|write_field| {
            let mut matching_targets = target_fields.iter().filter(|target_field| {
                merge_names_equal(write_field.name(), target_field.name(), case_sensitive)
            });
            let Some(target_field) = matching_targets.next() else {
                return false;
            };
            matching_targets.next().is_none()
                && (evolution.is_some()
                    || resolvable_nullability(
                        write_field.is_nullable(),
                        target_field.is_nullable(),
                    ))
                && store_assignment_compatible(
                    write_field.data_type(),
                    target_field.data_type(),
                    policy,
                    case_sensitive,
                    evolution,
                )
        });
        if !all_write_fields_valid {
            return false;
        }
        return target_fields.iter().all(|target_field| {
            let mut matching_fields = write_fields.iter().filter(|write_field| {
                merge_names_equal(write_field.name(), target_field.name(), case_sensitive)
            });
            match matching_fields.next() {
                Some(_) => matching_fields.next().is_none(),
                None => allow_missing_fields && (preserves_target || target_field.is_nullable()),
            }
        });
    }
    if is_nested_type(write_type) || is_nested_type(target_type) {
        return false;
    }
    match policy {
        StoreAssignmentPolicy::Ansi => ansi_store_assignment_compatible(write_type, target_type),
        StoreAssignmentPolicy::Strict => {
            strict_store_assignment_compatible(write_type, target_type)
        }
        StoreAssignmentPolicy::Legacy => false,
    }
}

fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

fn map_fields(data_type: &DataType) -> Option<(&Field, &Field)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    let [key, value] = fields.as_ref() else {
        return None;
    };
    Some((key.as_ref(), value.as_ref()))
}

fn is_nested_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::ListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

fn resolvable_nullability(write_nullable: bool, target_nullable: bool) -> bool {
    !write_nullable || target_nullable
}

fn ansi_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    write_type == target_type
        || (is_numeric_type(write_type) && is_numeric_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_datetime_type(write_type) && is_datetime_type(target_type))
}

fn strict_store_assignment_compatible(write_type: &DataType, target_type: &DataType) -> bool {
    write_type == target_type
        || decimal_wider_than(target_type, write_type)
        || decimal_tighter_than(write_type, target_type)
        || legal_numeric_precedence(write_type, target_type)
        || (is_date_type(write_type) && is_timestamp_type(target_type))
        || (is_timestamp_type(write_type) && is_timestamp_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_timestamp_ltz_type(write_type) && matches!(target_type, DataType::Int64))
        || (matches!(write_type, DataType::Int64) && is_timestamp_ltz_type(target_type))
        || interval_family_matches(write_type, target_type)
}

fn is_numeric_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_datetime_type(data_type: &DataType) -> bool {
    is_date_type(data_type) || is_timestamp_type(data_type)
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn is_timestamp_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, _))
}

fn is_timestamp_ltz_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

fn is_interval_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_))
}

fn is_atomic_type(data_type: &DataType) -> bool {
    !matches!(data_type, DataType::Null) && !is_nested_type(data_type)
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn integral_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn decimal_wider_than(target_type: &DataType, write_type: &DataType) -> bool {
    let Some((target_precision, target_scale)) = decimal_parts(target_type) else {
        return false;
    };
    let write_decimal = decimal_parts(write_type)
        .or_else(|| integral_decimal_precision(write_type).map(|precision| (precision, 0)));
    let Some((write_precision, write_scale)) = write_decimal else {
        return false;
    };
    i16::from(target_precision) - i16::from(target_scale)
        >= i16::from(write_precision) - i16::from(write_scale)
        && target_scale >= write_scale
}

fn decimal_tighter_than(write_type: &DataType, target_type: &DataType) -> bool {
    let Some((write_precision, write_scale)) = decimal_parts(write_type) else {
        return false;
    };
    if let Some((target_precision, target_scale)) = decimal_parts(target_type) {
        return i16::from(write_precision) - i16::from(write_scale)
            <= i16::from(target_precision) - i16::from(target_scale)
            && write_scale <= target_scale;
    }
    integral_decimal_precision(target_type)
        .is_some_and(|target_precision| write_precision < target_precision && write_scale == 0)
}

fn legal_numeric_precedence(write_type: &DataType, target_type: &DataType) -> bool {
    let rank = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float16 | DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    };
    if let (Some(write_rank), Some(target_rank)) = (rank(write_type), rank(target_type)) {
        return write_rank < target_rank;
    }
    let unsigned_bits = |data_type: &DataType| match data_type {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    };
    let signed_bits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    match (unsigned_bits(write_type), unsigned_bits(target_type)) {
        (Some(write_bits), Some(target_bits)) => return write_bits < target_bits,
        (Some(write_bits), None) => {
            if let Some(target_bits) = signed_bits(target_type) {
                return write_bits < target_bits;
            }
            return matches!(
                target_type,
                DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        }
        _ => {}
    }
    false
}

fn interval_family_matches(write_type: &DataType, target_type: &DataType) -> bool {
    matches!(
        (write_type, target_type),
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth)
        ) | (
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano),
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    )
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
    let mut no_prune_config = config.clone();
    no_prune_config.enable_projection_pruning = false;
    let mut op = PlanningOperation::new(context, &no_prune_config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let target = add_dml_schema_relation(
        &mut graph,
        source_schema.as_ref(),
        "__sail_merge_source",
        source_alias,
        source_plan_id,
    )?;
    let (mut graph, origins, expr_id) =
        translate_expr_into_graph(graph, OriginMap::new(), &mut op.catalog_state, expr, None)?;
    let cmd_id = graph
        .add_command(Command::new(
            CommandKind::Dml(DmlCommand::ScopedExpressions {
                target,
                source: None,
                items: vec![ScopedDmlExpr {
                    expression: expr_id,
                    scope: DmlExprScope::Target,
                }],
            }),
            Origin::none(),
        ))
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
    graph
        .set_command_root(cmd_id)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;

    let compiled = Box::pin(compile_graph_with_operation(op, origins, graph)).await?;
    let graph = compiled.graph();
    let (resolved_expr, target_rel, _) =
        extract_scoped_dml_result(graph, "MERGE source expression")?;
    let input_rel = graph.relation(target_rel).ok_or_else(|| {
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
    if let Some(expr) = build_datafusion_expression(
        graph,
        resolved_expr,
        &aliased_schema,
        kernels.as_ref(),
        compiled.lease(),
    )? {
        return Ok(expr);
    }
    build_datafusion_filter_expression(
        graph,
        resolved_expr,
        aliased_schema.as_ref(),
        Some(rel_schema),
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "MERGE source expression cannot be lowered to DataFusion expression".to_string(),
        )
    })
}

fn disambiguate_merge_unqualified_plan_ids(
    expr: spec::Expr,
    target_schema: &arrow_schema::Schema,
    source_schema: &arrow_schema::Schema,
    target_alias: &str,
    source_plan_id: i64,
    case_sensitive: bool,
) -> spec::Expr {
    let field_count = |schema: &arrow_schema::Schema, name: &str| {
        schema
            .fields()
            .iter()
            .filter(|f| {
                if case_sensitive {
                    f.name() == name
                } else {
                    f.name().eq_ignore_ascii_case(name)
                }
            })
            .count()
    };
    let rec = |e: spec::Expr| {
        disambiguate_merge_unqualified_plan_ids(
            e,
            target_schema,
            source_schema,
            target_alias,
            source_plan_id,
            case_sensitive,
        )
    };
    match expr {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            if let [first, ..] = name.parts() {
                let in_target = field_count(target_schema, first.as_ref());
                let in_source = field_count(source_schema, first.as_ref());
                if in_target == 1 {
                    let mut qualified = Vec::with_capacity(name.parts().len() + 1);
                    qualified.push(target_alias.to_string());
                    qualified.extend(name.parts().iter().map(|p| p.as_ref().to_string()));
                    return spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::from(qualified),
                        plan_id: None,
                        is_metadata_column: false,
                    };
                }
                if in_target == 0 && in_source == 1 {
                    return spec::Expr::UnresolvedAttribute {
                        name,
                        plan_id: Some(source_plan_id),
                        is_metadata_column: false,
                    };
                }
            }
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: None,
                is_metadata_column: false,
            }
        }
        spec::Expr::UnresolvedFunction(mut f) => {
            f.arguments = f.arguments.into_iter().map(rec).collect();
            f.named_arguments = f
                .named_arguments
                .into_iter()
                .map(|(k, v)| (k, rec(v)))
                .collect();
            f.filter = f.filter.map(|b| Box::new(rec(*b)));
            f.order_by = f.order_by.map(|obs| {
                obs.into_iter()
                    .map(|mut o| {
                        o.child = Box::new(rec(*o.child));
                        o
                    })
                    .collect()
            });
            spec::Expr::UnresolvedFunction(f)
        }
        spec::Expr::Alias {
            expr,
            name,
            metadata,
        } => spec::Expr::Alias {
            expr: Box::new(rec(*expr)),
            name,
            metadata,
        },
        spec::Expr::Cast {
            expr,
            cast_to_type,
            naming,
            is_try,
        } => spec::Expr::Cast {
            expr: Box::new(rec(*expr)),
            cast_to_type,
            naming,
            is_try,
        },
        spec::Expr::IsNull(e) => spec::Expr::IsNull(Box::new(rec(*e))),
        spec::Expr::IsNotNull(e) => spec::Expr::IsNotNull(Box::new(rec(*e))),
        spec::Expr::IsTrue(e) => spec::Expr::IsTrue(Box::new(rec(*e))),
        spec::Expr::IsNotTrue(e) => spec::Expr::IsNotTrue(Box::new(rec(*e))),
        spec::Expr::IsFalse(e) => spec::Expr::IsFalse(Box::new(rec(*e))),
        spec::Expr::IsNotFalse(e) => spec::Expr::IsNotFalse(Box::new(rec(*e))),
        spec::Expr::IsUnknown(e) => spec::Expr::IsUnknown(Box::new(rec(*e))),
        spec::Expr::IsNotUnknown(e) => spec::Expr::IsNotUnknown(Box::new(rec(*e))),
        spec::Expr::IsDistinctFrom { left, right } => spec::Expr::IsDistinctFrom {
            left: Box::new(rec(*left)),
            right: Box::new(rec(*right)),
        },
        spec::Expr::IsNotDistinctFrom { left, right } => spec::Expr::IsNotDistinctFrom {
            left: Box::new(rec(*left)),
            right: Box::new(rec(*right)),
        },
        spec::Expr::Between {
            expr,
            negated,
            low,
            high,
        } => spec::Expr::Between {
            expr: Box::new(rec(*expr)),
            negated,
            low: Box::new(rec(*low)),
            high: Box::new(rec(*high)),
        },
        spec::Expr::InList {
            expr,
            list,
            negated,
        } => spec::Expr::InList {
            expr: Box::new(rec(*expr)),
            list: list.into_iter().map(rec).collect(),
            negated,
        },
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            spec::Expr::UnresolvedExtractValue {
                child: Box::new(rec(*child)),
                extraction: Box::new(rec(*extraction)),
            }
        }
        other => other,
    }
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
    let mut op = PlanningOperation::new(context, config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let effective_target_alias =
        target_alias.or_else(|| source_plan_id.map(|_| "__sail_merge_target_scope"));
    let target = add_dml_schema_relation(
        &mut graph,
        target_schema.as_ref(),
        "__sail_merge_target",
        effective_target_alias,
        None,
    )?;
    let source = add_dml_schema_relation(
        &mut graph,
        source_schema.as_ref(),
        "__sail_merge_source",
        source_alias,
        source_plan_id,
    )?;
    let effective_expr = if let Some(src_pid) = source_plan_id {
        disambiguate_merge_unqualified_plan_ids(
            expr.clone(),
            target_schema,
            source_schema,
            effective_target_alias.unwrap_or("__sail_merge_target_scope"),
            src_pid,
            config.case_sensitive,
        )
    } else {
        expr.clone()
    };
    let (mut graph, origins, expr_id) = translate_expr_into_graph(
        graph,
        OriginMap::new(),
        &mut op.catalog_state,
        &effective_expr,
        None,
    )?;
    let cmd_id = graph
        .add_command(Command::new(
            CommandKind::Dml(DmlCommand::ScopedExpressions {
                target,
                source: Some(source),
                items: vec![ScopedDmlExpr {
                    expression: expr_id,
                    scope: DmlExprScope::TargetAndSource,
                }],
            }),
            Origin::none(),
        ))
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
    graph
        .set_command_root(cmd_id)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;

    let compiled = Box::pin(compile_graph_with_operation(op, origins, graph)).await?;
    let graph = compiled.graph();
    let (resolved_expr, target_rel, source_rel) =
        extract_scoped_dml_result(graph, "MERGE expression")?;
    let target_rel_schema = match graph.relation(target_rel).map(|r| &r.schema) {
        Some(Deferred::Ready(s)) => s,
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "Unresolved MERGE target schema".to_string(),
            ));
        }
    };
    let source_rel_schema = match source_rel
        .and_then(|id| graph.relation(id))
        .map(|r| &r.schema)
    {
        Some(Deferred::Ready(s)) => s,
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "Unresolved MERGE source schema".to_string(),
            ));
        }
    };
    let mut combined_attrs =
        Vec::with_capacity(target_rel_schema.attributes.len() + source_rel_schema.attributes.len());
    combined_attrs.extend(target_rel_schema.attributes.iter().cloned());
    combined_attrs.extend(source_rel_schema.attributes.iter().cloned());
    let combined_rel_schema = RelationSchema::new(combined_attrs);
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
    if let Some(expr) = build_datafusion_expression(
        graph,
        resolved_expr,
        &combined_schema,
        kernels.as_ref(),
        compiled.lease(),
    )? {
        return Ok(expr);
    }
    build_datafusion_filter_expression(
        graph,
        resolved_expr,
        combined_schema.as_ref(),
        Some(&combined_rel_schema),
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
    let key = if key.len() > 7
        && key
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("option."))
    {
        &key[7..]
    } else {
        key
    };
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
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanServiceResult<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push(field.name().as_str());
    let display_path = path.join(".");
    let quoted_sql_path = path
        .iter()
        .map(|segment| quote_delta_identifier(segment))
        .collect::<Vec<_>>()
        .join(".");

    if !field.is_nullable() {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} not null"),
            expression: format!("{quoted_sql_path} IS NOT NULL"),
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

fn validate_delta_check_builtin_name(name: &str, constraint_name: &str) -> PlanServiceResult<()> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "input_file_block_length"
        | "input_file_block_start"
        | "input_file_name"
        | "monotonically_increasing_id"
        | "rand"
        | "randn"
        | "random"
        | "random_poisson"
        | "randstr"
        | "shuffle"
        | "spark_partition_id"
        | "uuid" => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}()"
        ))),
        "sum"
        | "try_sum"
        | "count"
        | "count_if"
        | "avg"
        | "mean"
        | "try_avg"
        | "min"
        | "max"
        | "min_by"
        | "max_by"
        | "first"
        | "first_value"
        | "last"
        | "last_value"
        | "any_value"
        | "collect_list"
        | "collect_set"
        | "array_agg"
        | "stddev"
        | "std"
        | "stddev_samp"
        | "stddev_pop"
        | "variance"
        | "var_samp"
        | "var_pop"
        | "covar_samp"
        | "covar_pop"
        | "corr"
        | "approx_count_distinct"
        | "percentile"
        | "percentile_approx"
        | "approx_percentile"
        | "median"
        | "mode"
        | "skewness"
        | "kurtosis"
        | "product"
        | "bit_and"
        | "bit_or"
        | "bit_xor"
        | "bool_and"
        | "every"
        | "bool_or"
        | "some"
        | "grouping"
        | "grouping_id"
        | "string_agg"
        | "listagg"
        | "hll_sketch_agg"
        | "hll_union_agg"
        | "theta_sketch_agg"
        | "theta_union_agg"
        | "count_min_sketch"
        | "histogram_numeric" => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use an aggregate ({lower})"
        ))),
        "!" | "%" | "&" | "*" | "+" | "-" | "/" | "<" | "<=" | "<=>" | "=" | "==" | ">" | ">="
        | "^" | "abs" | "acos" | "acosh" | "add_months" | "aggregate" | "and" | "array"
        | "array_append" | "array_compact" | "array_contains" | "array_distinct"
        | "array_except" | "array_insert" | "array_intersect" | "array_join" | "array_max"
        | "array_min" | "array_position" | "array_prepend" | "array_remove" | "array_repeat"
        | "array_size" | "array_sort" | "array_union" | "arrays_overlap" | "arrays_zip"
        | "ascii" | "asin" | "asinh" | "assert_true" | "atan" | "atan2" | "atanh" | "base64"
        | "bin" | "bit_count" | "bit_length" | "bround" | "cardinality" | "cast" | "cbrt"
        | "ceil" | "ceiling" | "char" | "char_length" | "character_length" | "charindex"
        | "chr" | "coalesce" | "concat" | "concat_ws" | "contains" | "conv" | "cos" | "cosh"
        | "cot" | "crc32" | "current_date" | "current_timestamp" | "date_add" | "date_format"
        | "date_part" | "date_sub" | "date_trunc" | "datediff" | "day" | "dayofmonth"
        | "dayofweek" | "dayofyear" | "decode" | "degrees" | "div" | "e" | "element_at" | "elt"
        | "encode" | "endswith" | "exists" | "exp" | "expm1" | "extract" | "factorial"
        | "filter" | "find_in_set" | "flatten" | "floor" | "forall" | "format_number"
        | "format_string" | "from_csv" | "from_json" | "from_unixtime" | "from_utc_timestamp"
        | "get_json_object" | "greatest" | "hash" | "hex" | "hour" | "hypot" | "if" | "iff"
        | "ifnull" | "ilike" | "in" | "initcap" | "instr" | "isnan" | "isnotnull" | "isnull"
        | "json_tuple" | "last_day" | "lcase" | "least" | "left" | "length" | "levenshtein"
        | "like" | "ln" | "locate" | "log" | "log10" | "log1p" | "log2" | "lower" | "lpad"
        | "ltrim" | "make_date" | "make_interval" | "make_timestamp" | "map" | "map_concat"
        | "map_entries" | "map_filter" | "map_from_arrays" | "map_from_entries" | "map_keys"
        | "map_values" | "map_zip_with" | "md5" | "minute" | "mod" | "month" | "months_between"
        | "named_struct" | "nanvl" | "negative" | "next_day" | "not" | "now" | "nullif" | "nvl"
        | "nvl2" | "octet_length" | "or" | "overlay" | "parse_url" | "pi" | "pmod" | "position"
        | "positive" | "pow" | "power" | "printf" | "quarter" | "radians" | "raise_error"
        | "reduce" | "regexp_extract" | "regexp_like" | "regexp_replace" | "repeat" | "replace"
        | "reverse" | "right" | "rint" | "rlike" | "round" | "rpad" | "rtrim" | "schema_of_csv"
        | "schema_of_json" | "second" | "sentences" | "sequence" | "sha" | "sha1" | "sha2"
        | "shiftleft" | "shiftright" | "shiftrightunsigned" | "sign" | "signum" | "sin"
        | "sinh" | "size" | "slice" | "sort_array" | "soundex" | "space" | "split" | "sqrt"
        | "startswith" | "str_to_map" | "substr" | "substring" | "substring_index" | "tan"
        | "tanh" | "timestampadd" | "timestampdiff" | "to_csv" | "to_date" | "to_json"
        | "to_number" | "to_timestamp" | "to_unix_timestamp" | "to_utc_timestamp" | "transform"
        | "transform_keys" | "transform_values" | "translate" | "trim" | "trunc" | "try_add"
        | "try_divide" | "try_multiply" | "try_subtract" | "try_to_binary" | "try_to_number"
        | "typeof" | "ucase" | "unbase64" | "unhex" | "unix_timestamp" | "upper"
        | "variant_get" | "weekday" | "weekofyear" | "when" | "window" | "xpath"
        | "xpath_boolean" | "xpath_double" | "xpath_float" | "xpath_int" | "xpath_long"
        | "xpath_number" | "xpath_short" | "xpath_string" | "xxhash64" | "year" | "zip_with"
        | "|" | "~" | "!=" | "<<" | ">>" | ">>>" | "bigint" | "binary" | "boolean" | "curdate"
        | "date" | "date_diff" | "dateadd" | "datepart" | "decimal" | "double" | "float"
        | "int" | "len" | "make_timestamp_ltz" | "make_timestamp_ntz" | "regexp" | "smallint"
        | "st_asbinary" | "st_geogfromwkb" | "st_geomfromwkb" | "st_setsrid" | "st_srid"
        | "string" | "strpos" | "struct" | "time" | "timestamp" | "tinyint"
        | "to_timestamp_ltz" | "to_timestamp_ntz" | "try_to_date" | "try_to_timestamp"
        | "try_variant_get" => Ok(()),
        _ => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}()"
        ))),
    }
}

fn validate_check_spec_expr(
    context: &SessionContext,
    expr: &spec::Expr,
    constraint_name: &str,
    table_columns: &[String],
    lambda_params: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    use datafusion::execution::FunctionRegistry;

    let name_matches = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.eq_ignore_ascii_case(b)
        }
    };
    match expr {
        spec::Expr::Between { .. } => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use BETWEEN"
        ))),
        spec::Expr::SimilarTo { .. } => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use SIMILAR TO"
        ))),
        spec::Expr::Window { .. }
        | spec::Expr::ScalarSubquery { .. }
        | spec::Expr::Exists { .. }
        | spec::Expr::InSubquery { .. }
        | spec::Expr::Subquery { .. } => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use windows or subqueries"
        ))),
        spec::Expr::UnresolvedFunction(f) => {
            if let [single] = f.function_name.parts() {
                let raw = single.as_ref();
                let lower = raw.to_ascii_lowercase();
                if context.udf(&lower).is_ok() || context.udf(raw).is_ok() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use a user-defined function"
                    )));
                }
                if context.udaf(&lower).is_ok() || context.udaf(raw).is_ok() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use an aggregate"
                    )));
                }
                validate_delta_check_builtin_name(raw, constraint_name)?;
            } else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use qualified function"
                )));
            }
            for arg in &f.arguments {
                validate_check_spec_expr(
                    context,
                    arg,
                    constraint_name,
                    table_columns,
                    lambda_params,
                    case_sensitive,
                )?;
            }
            for (_, arg) in &f.named_arguments {
                validate_check_spec_expr(
                    context,
                    arg,
                    constraint_name,
                    table_columns,
                    lambda_params,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
        spec::Expr::UnresolvedAttribute { name, .. } => {
            if let [single] = name.parts() {
                let raw = single.as_ref();
                let in_lambda = lambda_params.iter().any(|p| name_matches(p, raw));
                let in_table = table_columns.iter().any(|c| name_matches(c, raw));
                if !in_lambda && !in_table {
                    let lower = raw.to_ascii_lowercase();
                    if matches!(
                        lower.as_str(),
                        "current_user"
                            | "session_user"
                            | "user"
                            | "current_catalog"
                            | "current_database"
                            | "current_schema"
                            | "current_timezone"
                            | "localtimestamp"
                    ) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}"
                        )));
                    }
                }
            }
            Ok(())
        }
        spec::Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let mut next_params = lambda_params.to_vec();
            for arg in arguments {
                if let [single] = arg.name.parts() {
                    next_params.push(single.as_ref().to_string());
                }
            }
            validate_check_spec_expr(
                context,
                function,
                constraint_name,
                table_columns,
                &next_params,
                case_sensitive,
            )
        }
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => validate_check_spec_expr(
            context,
            expr,
            constraint_name,
            table_columns,
            lambda_params,
            case_sensitive,
        ),
        spec::Expr::InList { expr, list, .. } => {
            validate_check_spec_expr(
                context,
                expr,
                constraint_name,
                table_columns,
                lambda_params,
                case_sensitive,
            )?;
            for item in list {
                validate_check_spec_expr(
                    context,
                    item,
                    constraint_name,
                    table_columns,
                    lambda_params,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            validate_check_spec_expr(
                context,
                child,
                constraint_name,
                table_columns,
                lambda_params,
                case_sensitive,
            )?;
            validate_check_spec_expr(
                context,
                extraction,
                constraint_name,
                table_columns,
                lambda_params,
                case_sensitive,
            )
        }
        _ => Ok(()),
    }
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
    let table_column_names: Vec<String> =
        schema.fields().iter().map(|f| f.name().clone()).collect();
    validate_check_spec_expr(
        context,
        expression,
        name,
        &table_column_names,
        &[],
        config.case_sensitive,
    )?;
    let mut check_config = config.clone();
    check_config.enable_predicate_simplification = false;
    let expr = resolve_row_level_expr(
        context,
        &check_config,
        kernels,
        expression,
        schema,
        None,
        None,
    )
    .await
    .map_err(|err| {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: {err}"
        ))
    })?;
    let df_schema = datafusion_common::DFSchema::try_from(schema.as_ref().clone())?;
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
            Expr::ScalarFunction(call)
                if call
                    .func
                    .inner()
                    .is::<sail_function::scalar::r#struct::array_struct_field::ArrayStructField>()
        ) || matches!(
            node,
            Expr::WindowFunction(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ))
    })? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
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

pub(crate) async fn resolve_merge_default_column_exprs(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<Vec<(String, datafusion_expr::Expr)>> {
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut out = Vec::new();
    for field in schema.fields() {
        let features = ColumnFeatures::from_field(field);
        if let Some(default_value) = features.current_default_value()? {
            out.push((field.name().clone(), lit(default_value)));
            continue;
        }
        let Some(default_sql) = features.current_default() else {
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
