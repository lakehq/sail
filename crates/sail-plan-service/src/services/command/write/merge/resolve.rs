// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common_datafusion::lakesource::WriteOutputKind;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{CommandEffects, Merge, PlanGraph};

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::constraint::collect_table_dynamic_expressions;
use crate::services::command::write::merge::clause::validate_merge_clause_order;
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::{build_schema_description, name_parts};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Merge,
) -> PlanServiceResult<ExternalSchemaDescription> {
    if op.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
        return Err(PlanServiceError::InvalidInput(
            "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                .to_string(),
        ));
    }
    validate_merge_clause_order(&cmd.clauses)?;
    let table_parts = name_parts(graph, &cmd.target.name)?;
    let resolved = resolve_row_level_target(
        &op.context,
        &op.config,
        &table_parts,
        Some(&mut op.catalog_state),
    )
    .await?;
    let pre_evolve = resolved
        .lake_source
        .pre_evolves_merge_target_schema(&resolved.target.options)
        && cmd.schema_evolution;
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Merge);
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
    desc.defer_command_expressions = pre_evolve;
    desc.executable_inputs = Some(vec![cmd.source]);
    Ok(desc)
}
