// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, StreamingCommand, StreamingSink};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::insert::{
    DeferredWriteBuilder, PlannedInsertMode, PreparedPathWrite, PreparedTableDataWrite,
    PreparedWritePlan, TableDataSemantics, find_option_ci, parse_cluster_by_identifiers,
    validate_write_options_before_create,
};
use crate::services::command::write::target::{
    WritableTargetLookup, find_writable_table_or_lake_relation,
};
use crate::services::command::{
    build_schema_description, command_options, name_parts, symbol_string, symbol_strings,
};

pub(crate) async fn resolve(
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
    let fmt = symbol_string(graph, stream.format)?;
    let lowercase_format = fmt.to_ascii_lowercase();
    let mut opts = command_options(graph, &stream.options.options)?;
    validate_write_options_before_create(
        &op.context,
        &op.context.state(),
        &op.config,
        &lowercase_format,
        &[],
        &opts,
        false,
    )?;
    let part_cols: Vec<CatalogPartitionField> =
        symbol_strings(graph, &stream.partitioning_columns)?
            .into_iter()
            .map(|column| CatalogPartitionField {
                column,
                transform: None,
            })
            .collect();
    let cluster_cols = symbol_strings(graph, &stream.clustering_columns)?;
    let _ = parse_cluster_by_identifiers(&cluster_cols)?;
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
            let path = symbol_string(graph, *p)?;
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
        StreamingSink::Table(t) => {
            let table_parts = name_parts(graph, t)?;
            let is_format_path = table_parts.len() == 2
                && op
                    .context
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .is_some_and(|reg| {
                        reg.get_data_source(&table_parts[0].to_ascii_lowercase())
                            .is_ok()
                    });
            if !is_format_path && let Ok(manager) = op.context.extension::<CatalogManager>() {
                match find_writable_table_or_lake_relation(
                    &op.context,
                    manager.as_ref(),
                    &table_parts,
                    true,
                )
                .await?
                {
                    WritableTargetLookup::NotFound(error) => {
                        return Err(PlanServiceError::InvalidInput(error.to_string()));
                    }
                    WritableTargetLookup::Found { status, .. } => match status.kind {
                        TableKind::Table {
                            location: Some(_), ..
                        } => {}
                        TableKind::TemporaryView {
                            source: Some(src), ..
                        }
                        | TableKind::GlobalTemporaryView {
                            source: Some(src), ..
                        } => {
                            let has_path = src
                                .options
                                .iter()
                                .any(|(k, _)| k.eq_ignore_ascii_case("path"));
                            if !has_path {
                                return Err(PlanServiceError::InvalidInput(
                                    "temporary view source has no path option".to_string(),
                                ));
                            }
                        }
                        _ => {
                            return Err(PlanServiceError::InvalidInput(
                                "table does not have a writable location".to_string(),
                            ));
                        }
                    },
                }
            }
            PreparedWritePlan::TableData(PreparedTableDataWrite {
                table: table_parts,
                mode: PlannedInsertMode::InsertByPosition { overwrite: false },
                base_sink_mode: SinkMode::Append,
                semantics: TableDataSemantics::PositionalInsert,
                partition_by: part_cols,
                clustering_columns: cluster_cols,
                options: opts,
                table_properties: Vec::new(),
                defer_until_execute: false,
                cached_target: None,
            })
        }
    };
    let schema = Arc::new(Schema::empty());
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        plan,
        pre_analyzed: Arc::new(PreAnalyzedWriteMetadata::default()),
        config: op.config.clone(),
        context: op.context.clone(),
    });
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description(&schema, None, CommandEffects::session_and_data(), req)
}
