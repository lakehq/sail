// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, StreamingCommand, StreamingSink};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::insert::{
    DeferredWriteBuilder, PlannedWrite, WriteAction, WriteSaveTarget,
};
use crate::services::command::{cmd_options, make_schema_desc, name_parts, sym_str, sym_vec};

pub(crate) fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &StreamingCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let StreamingCommand::Start(stream) = cmd;
    if stream.has_foreach_writer {
        return Err(PlanServiceError::Unsupported(
            "foreach sink in write stream".to_string(),
        ));
    }
    if stream.has_foreach_batch {
        return Err(PlanServiceError::Unsupported(
            "foreach batch is not supported in write stream".to_string(),
        ));
    }
    let fmt = sym_str(graph, stream.format)?;
    let mut opts = cmd_options(graph, &stream.options.options)?;
    let part_cols: Vec<CatalogPartitionField> = sym_vec(graph, &stream.partitioning_columns)?
        .into_iter()
        .map(|column| CatalogPartitionField {
            column,
            transform: None,
        })
        .collect();
    let cluster_cols = sym_vec(graph, &stream.clustering_columns)?;
    let save_target = match &stream.sink {
        StreamingSink::Default => WriteSaveTarget::Sink,
        StreamingSink::Path(p) => {
            let path = sym_str(graph, *p)?;
            opts.push(("path".to_string(), path.clone()));
            WriteSaveTarget::Path(path)
        }
        StreamingSink::Table(t) => WriteSaveTarget::Table {
            table: name_parts(graph, t)?,
            insert_into: true,
        },
    };
    let planned_write = PlannedWrite {
        source: Some(fmt),
        save_target,
        mode: Some(SaveMode::Append),
        partitioning_columns: part_cols,
        clustering_columns: cluster_cols,
        options: opts,
        source_alias: None,
    };
    let schema = Arc::new(arrow_schema::Schema::empty());
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        action: WriteAction::Write(planned_write),
        config: op.config.clone(),
        context: op.context.clone(),
        eval_context: op.eval_context.clone(),
        kernels: Arc::clone(&op.kernels),
        sql_frontend: op.sql_frontend.clone(),
    });
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    make_schema_desc(&schema, None, CommandEffects::session_and_data(), req)
}
