// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{Column, DFSchema};
use datafusion_expr::ExprSchemable;
use sail_common_datafusion::datasource::UpdateAssignment;
use sail_common_datafusion::lakesource::{LakeSource, PhysicalUpdateRequest, WriteOutputKind};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_logical_plan::row_level::rebuild_row_level_struct;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, Update};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_graph_expr, resolve_default_column_df_expr,
};
use crate::services::command::write::constraint::{
    delta_constraints_from_schema_and_properties, resolve_delta_check_constraints,
    resolve_delta_generated_column_exprs,
};
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::write::{expr_contains_default, expr_is_default, expr_is_volatile};
use crate::services::command::{
    column_path_parts, make_schema_desc, name_parts, noop_prepare_response, sym_opt,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Update,
) -> PlanServiceResult<ExternalSchemaDescription> {
    if op.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
        return Err(PlanServiceError::InvalidInput(
            "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                .to_string(),
        ));
    }
    let table_parts = name_parts(graph, &cmd.target.name)?;
    let resolved = resolve_row_level_target(&op.context, &op.config, &table_parts).await?;
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Update);
    op.catalog_state
        .pin_write_target(WriteTargetHandle(site), Arc::new(resolved));
    let mut desc = make_schema_desc(
        output_schema.as_ref(),
        None,
        CommandEffects::data_only(),
        false,
    )?;
    desc.executable_inputs = Some(Vec::new());
    Ok(desc)
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &Update,
) -> PlanServiceResult<CommandPrepareResponse> {
    let resolved = op
        .catalog_state
        .write_target(WriteTargetHandle(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!("missing pinned write target for site {site}"))
        })?;
    let parsed_target_identifier = name_parts(graph, &cmd.target.name)?;
    let table_alias_str = sym_opt(graph, cmd.target.alias)?;
    let cond_source_str = sym_opt(graph, cmd.condition_source)?;
    let target_rel_schema = graph.relation_schema(cmd.target.relation).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing target relation schema for UPDATE".to_string())
    })?;
    let target_arrow_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        target_rel_schema,
    )?);
    let alias_str = table_alias_str.as_deref();
    let table_leaf = parsed_target_identifier.last().map(String::as_str);
    let outer_qual = alias_str.or(table_leaf);
    let df_condition = match cmd.condition {
        Some(cond_id) => {
            if expr_is_volatile(graph, cond_id) {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in UPDATE conditions"
                        .to_string(),
                ));
            }
            let expr = build_write_graph_expr(
                op,
                graph,
                cond_id,
                &target_arrow_schema,
                target_rel_schema,
                outer_qual,
            )?;
            if expr.is_volatile() {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in UPDATE conditions"
                        .to_string(),
                ));
            }
            Some(ExprWithSource::new(expr, cond_source_str))
        }
        None => None,
    };
    let case_sensitive = op.config.case_sensitive;
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let field_names: Vec<&str> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let mut paths: Vec<Vec<String>> = Vec::new();
    type GroupedExprUpdate = (String, usize, Vec<(Vec<String>, datafusion_expr::Expr)>);
    let mut grouped: Vec<GroupedExprUpdate> = Vec::new();

    for assignment in &cmd.assignments {
        let mut parts = column_path_parts(graph, &assignment.column)?;
        let has_alias_qualifier =
            parts.len() > 1 && alias_str.is_some_and(|alias| names_equal(alias, &parts[0]));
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
            if matches_suffix(&resolved.target.table_name)
                || matches_suffix(&parsed_target_identifier)
            {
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
        let root_field = resolved.schema.field(root_index);
        let root_name = root_field.name().clone();
        let mut canonical_path = vec![root_name.clone()];
        let mut data_type = root_field.data_type().clone();
        for requested in &parts[1..] {
            let DataType::Struct(fields) = &data_type else {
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

        let built_val = if canonical_path.len() == 1 && expr_is_default(graph, assignment.value) {
            resolve_default_column_df_expr(
                op,
                root_field,
                &resolved.schema,
                DefaultColumnContext::Update,
            )
            .await?
        } else if expr_contains_default(graph, assignment.value) {
            return Err(PlanServiceError::InvalidInput(
                "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                    .to_string(),
            ));
        } else {
            build_write_graph_expr(
                op,
                graph,
                assignment.value,
                &target_arrow_schema,
                target_rel_schema,
                outer_qual,
            )?
        };

        if let Some((_, _, list)) = grouped.iter_mut().find(|(root, _, _)| root == &root_name) {
            list.push((canonical_path[1..].to_vec(), built_val));
        } else {
            grouped.push((
                root_name,
                root_index,
                vec![(canonical_path[1..].to_vec(), built_val)],
            ));
        }
    }

    let target_df_schema = DFSchema::try_from(resolved.schema.as_ref().clone())?;
    let mut resolved_assignments = Vec::with_capacity(grouped.len());
    for (target_col, root_index, col_assignments) in grouped {
        let mut val = if col_assignments.len() == 1 && col_assignments[0].0.is_empty() {
            col_assignments[0].1.clone()
        } else {
            let target_col_expr =
                datafusion_expr::Expr::Column(Column::from_name(target_col.clone()));
            rebuild_row_level_struct(
                target_col_expr,
                resolved.schema.field(root_index).data_type(),
                &col_assignments,
            )?
        };
        if let Some(target_field) = resolved.schema.fields().get(root_index)
            && let Ok(val_type) = val.get_type(&target_df_schema)
        {
            match (val_type, target_field.data_type()) {
                (DataType::Timestamp(_, Some(_)), DataType::Timestamp(unit, None)) => {
                    let local =
                        sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_ntz(
                            val,
                            &op.config.session_timezone,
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
                    let tz: Arc<str> = Arc::from(op.config.session_timezone.as_str());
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

    let caps = resolved.lake_source.write_capabilities();
    let (generated_column_exprs, check_constraint_exprs) =
        if caps.generated_columns || caps.check_constraints {
            let gen_exprs = if caps.generated_columns {
                resolve_delta_generated_column_exprs(op, &resolved.schema).await?
            } else {
                Vec::new()
            };
            let check_exprs = if caps.check_constraints {
                let raw_constraints = delta_constraints_from_schema_and_properties(
                    resolved.schema.fields().iter().map(|f| f.as_ref()),
                    &resolved.live_properties,
                )?;
                resolve_delta_check_constraints(
                    op,
                    raw_constraints,
                    &resolved.schema,
                    &resolved.target.partition_by,
                )
                .await?
            } else {
                Vec::new()
            };
            (gen_exprs, check_exprs)
        } else {
            (Vec::new(), Vec::new())
        };

    let request = PhysicalUpdateRequest {
        source_info: resolved.source_info.clone(),
        target: resolved.target.clone(),
        table_alias: table_alias_str,
        condition: df_condition,
        assignments: resolved_assignments,
        case_sensitive: op.config.case_sensitive,
        generated_column_exprs,
        check_constraint_exprs,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalUpdateBuilder {
        lake_source: Arc::clone(&resolved.lake_source),
        request,
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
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
