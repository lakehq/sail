// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow_schema::TimeUnit;
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::{Column, DFSchema};
use datafusion_expr::{Expr, ExprSchemable, cast};
use sail_common_datafusion::datasource::UpdateAssignment;
use sail_common_datafusion::lakesource::{LakeSource, PhysicalUpdateRequest, WriteOutputKind};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_logical_plan::row_level::rebuild_row_level_struct;
use sail_plan_analyzer::analysis::{
    AssignmentDestinationError, ExternalCommandAnalysis, ExternalSchemaDescription,
    StoreAssignmentMode, is_store_assignment_compatible, resolve_assignment_destinations,
};
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::finalize::{
    finalize_provider_execution_plan, without_datafusion_optimizers,
};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, CommandId, Deferred, Field, PlanGraph, Update};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_expression, resolve_default_column_from_analyzed,
};
use crate::services::command::write::constraint::{
    build_analyzed_dynamic_table_exprs, collect_table_dynamic_expressions,
};
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::write::{
    has_default_expression, is_default_expression, is_expression_volatile,
};
use crate::services::command::{
    build_schema_description, column_path_parts, name_parts, noop_prepare_response,
    optional_symbol_string,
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
    let resolved = resolve_row_level_target(
        &op.context,
        &op.config,
        &table_parts,
        Some(&mut op.catalog_state),
    )
    .await?;
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Update);
    let target_schema = Arc::clone(&resolved.schema);
    let live_properties = resolved.live_properties.clone();
    let lake_source = Arc::clone(&resolved.lake_source);
    op.catalog_state
        .pin_write_target(WriteTargetHandle(site), Arc::new(resolved));
    let mut desc = build_schema_description(
        output_schema.as_ref(),
        Some(target_schema.as_ref()),
        CommandEffects::data_only(),
        false,
    )?;
    let (dynamic_exprs, physical_reqs) = collect_table_dynamic_expressions(
        op,
        lake_source.as_ref(),
        &target_schema,
        &live_properties,
        0,
        &mut desc.symbols,
    )
    .await?;
    desc.dynamic_expressions = dynamic_exprs;
    desc.physical_requirements = Some(physical_reqs);
    desc.executable_inputs = Some(Vec::new());
    Ok(desc)
}

/// Validates UPDATE assignment paths, duplicate/overlapping targets, DEFAULT usage, condition
/// determinism, and analyzed provider check constraints before optimization and `PhysicalPlan`.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    _round: u8,
    cmd: &Update,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if let Some(binding) = graph.command_schema_binding(command_id, 0) {
        let target_fields: Vec<Field> = binding
            .schema
            .attributes
            .iter()
            .map(|attr| attr.field.clone())
            .collect();
        let table_alias_str = optional_symbol_string(graph, cmd.target.alias)?;
        let alias_str = table_alias_str.as_deref();
        let parsed_target_identifier = name_parts(graph, &cmd.target.name)?;
        let resolved_table_name = op
            .catalog_state
            .write_target(WriteTargetHandle(site))
            .map(|resolved| resolved.target.table_name.clone())
            .unwrap_or_default();
        let case_sensitive = op.config.case_sensitive;
        let names_equal = |left: &str, right: &str| {
            if case_sensitive {
                left == right
            } else {
                left.eq_ignore_ascii_case(right)
            }
        };
        let field_names: Vec<&str> = target_fields
            .iter()
            .filter_map(|f| graph.symbols().get(f.name))
            .collect();
        let stripped_assignments: Vec<_> = cmd
            .assignments
            .iter()
            .map(|assignment| {
                let mut stripped = assignment.clone();
                let parts: Vec<&str> = stripped
                    .column
                    .0
                    .iter()
                    .filter_map(|&sym| graph.symbols().get(sym))
                    .collect();
                if parts.len() == stripped.column.0.len() {
                    let has_alias_qualifier = parts.len() > 1
                        && alias_str.is_some_and(|alias| names_equal(alias, parts[0]));
                    if has_alias_qualifier {
                        stripped.column.0.remove(0);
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
                        if matches_suffix(&resolved_table_name)
                            || matches_suffix(&parsed_target_identifier)
                        {
                            stripped.column.0.drain(..root_position);
                        }
                    }
                }
                stripped
            })
            .collect();
        let resolved_dests = resolve_assignment_destinations(
            graph.symbols(),
            graph.data_types(),
            stripped_assignments.as_slice(),
            target_fields.as_slice(),
            op.config.case_sensitive,
        )
        .map_err(|err| match err {
            AssignmentDestinationError::EmptyPath { .. } => {
                PlanServiceError::InvalidInput("Empty assignment column path".to_string())
            }
            AssignmentDestinationError::DuplicateTarget { name, .. } => {
                let col = graph.symbols().get(name).unwrap_or("");
                PlanServiceError::InvalidInput(format!("Multiple assignments to column `{col}`"))
            }
            AssignmentDestinationError::UnknownColumn { name, .. } => {
                let col = graph.symbols().get(name).unwrap_or("");
                PlanServiceError::InvalidInput(format!("Column `{col}` not found in target table"))
            }
            AssignmentDestinationError::NonStructNestedParent { name, .. } => {
                let col = graph.symbols().get(name).unwrap_or("");
                PlanServiceError::InvalidInput(format!("Column `{col}` is not a struct"))
            }
        })?;
        let store_mode = match op.config.store_assignment_policy {
            StoreAssignmentPolicy::Strict => StoreAssignmentMode::Strict,
            StoreAssignmentPolicy::Ansi => StoreAssignmentMode::Ansi,
            StoreAssignmentPolicy::Legacy => StoreAssignmentMode::Legacy,
        };
        for dest in &resolved_dests {
            if let Some(expr) = graph.expression(cmd.assignments[dest.assignment_index].value)
                && let Deferred::Ready(field) = &expr.field
            {
                let _compatible = is_store_assignment_compatible(
                    graph.data_types(),
                    field.data_type,
                    dest.target_type,
                    store_mode,
                );
            }
        }
    }
    let _ = build_physical_update_request(op, graph, command_id, site, cmd)?;
    Ok(ExternalCommandAnalysis::done())
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &Update,
) -> PlanServiceResult<CommandPrepareResponse> {
    let (lake_source, request) = build_physical_update_request(op, graph, command_id, site, cmd)?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalUpdateBuilder {
        lake_source,
        request,
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

fn build_physical_update_request(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    cmd: &Update,
) -> PlanServiceResult<(Arc<dyn LakeSource>, PhysicalUpdateRequest)> {
    let resolved = op
        .catalog_state
        .write_target(WriteTargetHandle(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!("missing pinned write target for site {site}"))
        })?;
    let parsed_target_identifier = name_parts(graph, &cmd.target.name)?;
    let table_alias_str = optional_symbol_string(graph, cmd.target.alias)?;
    let cond_source_str = optional_symbol_string(graph, cmd.condition_source)?;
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
            if is_expression_volatile(graph, cond_id) {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in UPDATE conditions"
                        .to_string(),
                ));
            }
            let expr = build_write_expression(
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
    let (generated_column_expressions, check_constraint_expressions, pre_analyzed_defaults) =
        build_analyzed_dynamic_table_exprs(
            op,
            graph,
            command_id,
            0,
            &resolved.target.partition_by,
        )?;
    let mut paths: Vec<Vec<String>> = Vec::new();
    type GroupedExprUpdate = (String, usize, Vec<(Vec<String>, Expr)>);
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
        if resolved.target.format.eq_ignore_ascii_case("delta")
            && sail_common_datafusion::column_features::ColumnFeatures::from_field(root_field)
                .identity()
                .is_some()
        {
            return Err(PlanServiceError::Unsupported(format!(
                "UPDATE cannot assign Delta identity column '{root_name}'"
            )));
        }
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

        let built_val = if canonical_path.len() == 1
            && is_default_expression(graph, assignment.value)
        {
            resolve_default_column_from_analyzed(
                root_field,
                &pre_analyzed_defaults,
                DefaultColumnContext::Update,
            )?
        } else if has_default_expression(graph, assignment.value) {
            return Err(PlanServiceError::InvalidInput(
                "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                    .to_string(),
            ));
        } else {
            build_write_expression(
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
            let target_col_expr = Expr::Column(Column::from_name(target_col.clone()));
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
                    let local = cast_timestamp_ltz_to_ntz(val, &op.config.session_timezone, false);
                    val = if *unit == TimeUnit::Microsecond {
                        local
                    } else {
                        cast(local, target_field.data_type().clone())
                    };
                }
                (
                    DataType::Timestamp(_, None),
                    DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
                ) => {
                    let tz: Arc<str> = Arc::from(op.config.session_timezone.as_str());
                    val = cast_timestamp_ntz_to_ltz(val, &tz, false);
                }
                _ => {}
            }
        }
        resolved_assignments.push(UpdateAssignment {
            column: target_col,
            value: val,
        });
    }

    let request = PhysicalUpdateRequest {
        source_info: resolved.source_info.clone(),
        target: resolved.target.clone(),
        table_alias: table_alias_str,
        condition: df_condition,
        assignments: resolved_assignments,
        case_sensitive: op.config.case_sensitive,
        generated_column_expressions,
        check_constraint_expressions,
    };
    Ok((Arc::clone(&resolved.lake_source), request))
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
        let no_opt_state = without_datafusion_optimizers(state);
        let has_subquery =
            self.request.condition.as_ref().is_some_and(|c| {
                crate::services::command::write::subquery::expr_contains_subquery(&c.expr)
            }) || self.request.assignments.iter().any(|a| {
                crate::services::command::write::subquery::expr_contains_subquery(&a.value)
            });
        let plan = if !has_subquery {
            self.lake_source
                .plan_physical_update(&no_opt_state, self.request.clone())
                .await?
        } else {
            let request = self.request.clone();
            let table_source = self
                .lake_source
                .create_source(&no_opt_state, request.source_info)
                .await?;
            let table_name = request
                .target
                .table_name
                .last()
                .cloned()
                .unwrap_or_else(|| "target".to_string());
            let mut target_plan =
                datafusion_expr::LogicalPlanBuilder::scan(table_name, table_source, None)?
                    .build()?;
            if let Some(alias) = request.table_alias {
                target_plan = datafusion_expr::LogicalPlan::SubqueryAlias(
                    datafusion_expr::SubqueryAlias::try_new(
                        Arc::new(target_plan),
                        datafusion_common::TableReference::Bare {
                            table: Arc::from(alias),
                        },
                    )?,
                );
            }
            let input_schema = target_plan.schema().clone();
            let resolved_target_field_names: Vec<String> = input_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let update_info = sail_common_datafusion::datasource::UpdateInfo {
                target_plan: Arc::new(target_plan),
                target: request.target,
                condition: request.condition,
                assignments: request.assignments,
                input_schema,
                resolved_target_field_names,
                case_sensitive: request.case_sensitive,
                generated_column_exprs: request.generated_column_expressions,
                check_constraint_exprs: request.check_constraint_expressions,
            };
            match self
                .lake_source
                .plan_row_level_operation(
                    &no_opt_state,
                    sail_common_datafusion::lakesource::RowLevelOperation::Update(Box::new(
                        update_info,
                    )),
                )
                .await
            {
                Ok(logical_plan) => {
                    let logical_plan =
                        crate::services::command::write::subquery::decorrelate_row_level_plan(
                            logical_plan,
                        )?;
                    no_opt_state.create_physical_plan(&logical_plan).await?
                }
                Err(datafusion_common::DataFusionError::NotImplemented(_)) => {
                    self.lake_source
                        .plan_physical_update(&no_opt_state, self.request.clone())
                        .await?
                }
                Err(err) => return Err(err.into()),
            }
        };
        finalize_provider_execution_plan(plan, state.config_options().as_ref())
    }
}
