// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_common_datafusion::datasource::SinkMode;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, StreamingCommand, StreamingSink};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::insert::{
    DeferredWriteBuilder, PlannedInsertMode, PreparedPathWrite, PreparedTableDataWrite,
    PreparedWritePlan, TableDataSemantics, find_option_ci,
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
    let fmt_lower = fmt.to_ascii_lowercase();
    let mut opts = cmd_options(graph, &stream.options.options)?;
    crate::services::command::write::insert::validate_write_options_before_create(
        &op.context,
        &op.context.state(),
        &op.config,
        &fmt_lower,
        &[],
        &opts,
        false,
    )?;
    let part_cols: Vec<CatalogPartitionField> = sym_vec(graph, &stream.partitioning_columns)?
        .into_iter()
        .map(|column| CatalogPartitionField {
            column,
            transform: None,
        })
        .collect();
    let cluster_cols = sym_vec(graph, &stream.clustering_columns)?;
    let plan = match &stream.sink {
        StreamingSink::Default => {
            let path = find_option_ci(&opts, &["path", "location"])
                .map(str::to_string)
                .unwrap_or_default();
            PreparedWritePlan::Path(PreparedPathWrite {
                path,
                is_sink: true,
                format: fmt.to_ascii_lowercase(),
                base_sink_mode: SinkMode::Append,
                options: opts,
                partition_by: part_cols,
                clustering_columns: cluster_cols,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        StreamingSink::Path(p) => {
            let path = sym_str(graph, *p)?;
            opts.push(("path".to_string(), path.clone()));
            PreparedWritePlan::Path(PreparedPathWrite {
                path,
                is_sink: false,
                format: fmt.to_ascii_lowercase(),
                base_sink_mode: SinkMode::Append,
                options: opts,
                partition_by: part_cols,
                clustering_columns: cluster_cols,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        StreamingSink::Table(t) => PreparedWritePlan::TableData(PreparedTableDataWrite {
            table: name_parts(graph, t)?,
            mode: PlannedInsertMode::InsertByPosition { overwrite: false },
            base_sink_mode: SinkMode::Append,
            semantics: TableDataSemantics::PositionalInsert,
            partition_by: part_cols,
            clustering_columns: cluster_cols,
            options: opts,
            table_properties: Vec::new(),
            defer_until_execute: false,
        }),
    };
    let schema = Arc::new(arrow_schema::Schema::empty());
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        plan,
        pre_analyzed: Arc::new(PreAnalyzedWriteMetadata::default()),
        config: op.config.clone(),
        context: op.context.clone(),
    });
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    make_schema_desc(&schema, None, CommandEffects::session_and_data(), req)
}
