// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::table::SaveMode;
use sail_common_datafusion::datasource::SinkMode;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    ColumnMapping, CommandId, Insert, InsertMode, PlanGraph, SiteId, WriteExistencePolicy,
    WriteTarget,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::convert_table_file_format;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::insert::helpers::{
    build_sql_planned_insert_mode, write_save_mode_to_save_mode,
};
use crate::services::command::write::insert::normalize::find_option_ci;
use crate::services::command::write::insert::sink::{
    DeferredWriteBuilder, PlannedInsertMode, PreparedPathWrite, PreparedTableDataWrite,
    PreparedWritePlan, TableDataSemantics, save_mode_to_sink_mode,
};
use crate::services::command::write::partition::convert_partition_transform;
use crate::services::command::{
    command_options, name_parts, noop_prepare_response, optional_symbol_string, symbol_strings,
};

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    _command_id: CommandId,
    site: u32,
    scope_id: u32,
    _for_explain: bool,
    cmd: &Insert,
) -> PlanServiceResult<CommandPrepareResponse> {
    let pre_analyzed = op
        .catalog_state
        .pre_analyzed_write(SiteId(site))
        .unwrap_or_else(|| Arc::new(PreAnalyzedWriteMetadata::default()));

    let plan = match &cmd.target {
        WriteTarget::Path(path_target) if path_target.is_directory_insert => {
            let Some(location) = optional_symbol_string(graph, path_target.location)? else {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            };
            let format = convert_table_file_format(
                graph,
                path_target.file_format.as_ref(),
                &op.config.default_table_file_format,
            )?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path: location,
                is_sink: false,
                format,
                base_sink_mode: SinkMode::Overwrite,
                options: command_options(graph, &cmd.input.options.options)?,
                partition_by: Vec::new(),
                clustering_columns: Vec::new(),
                sql_insert: true,
                is_directory_insert: true,
            })
        }
        WriteTarget::Path(path_target) => {
            let location = optional_symbol_string(graph, path_target.location)?.unwrap_or_default();
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let format =
                optional_symbol_string(graph, path_target.provider.or(cmd.input.options.provider))?
                    .unwrap_or_else(|| op.config.default_table_file_format.clone())
                    .to_ascii_lowercase();
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path: location,
                is_sink: false,
                format,
                base_sink_mode: save_mode_to_sink_mode(save_mode.as_ref()),
                options: command_options(graph, &cmd.input.options.options)?,
                partition_by,
                clustering_columns: symbol_strings(graph, &cmd.input.options.clustering_columns)?,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        WriteTarget::Sink(sink_target) => {
            let options = command_options(graph, &cmd.input.options.options)?;
            let path = find_option_ci(&options, &["path", "location"])
                .map(str::to_string)
                .unwrap_or_default();
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let format =
                optional_symbol_string(graph, sink_target.provider.or(cmd.input.options.provider))?
                    .unwrap_or_else(|| op.config.default_table_file_format.clone())
                    .to_ascii_lowercase();
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            PreparedWritePlan::Path(PreparedPathWrite {
                path,
                is_sink: true,
                format,
                base_sink_mode: save_mode_to_sink_mode(save_mode.as_ref()),
                options,
                partition_by,
                clustering_columns: symbol_strings(graph, &cmd.input.options.clustering_columns)?,
                sql_insert: false,
                is_directory_insert: false,
            })
        }
        WriteTarget::Table(name) if cmd.is_sql_insert => {
            let table_parts = name_parts(graph, name)?;
            let planned_mode = build_sql_planned_insert_mode(graph, cmd)?;
            let cached_target = op.catalog_state.insert_target(SiteId(site));
            PreparedWritePlan::TableData(PreparedTableDataWrite {
                table: table_parts,
                mode: planned_mode,
                base_sink_mode: SinkMode::Append,
                semantics: TableDataSemantics::SqlInsert,
                partition_by: Vec::new(),
                clustering_columns: Vec::new(),
                options: Vec::new(),
                table_properties: Vec::new(),
                defer_until_execute: false,
                cached_target,
            })
        }
        WriteTarget::Table(name) => {
            let table_parts = name_parts(graph, name)?;
            let partition_by = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
            let options = command_options(graph, &cmd.input.options.options)?;
            let table_properties = command_options(graph, &cmd.input.options.table_properties)?;
            let cached_target = op.catalog_state.insert_target(SiteId(site));

            match cmd.existence {
                WriteExistencePolicy::TableSave { save_mode } => {
                    let sm = save_mode.map(write_save_mode_to_save_mode);
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByName {
                            overwrite: matches!(sm, Some(SaveMode::Overwrite)),
                        },
                        base_sink_mode: save_mode_to_sink_mode(sm.as_ref()),
                        semantics: TableDataSemantics::ExistingTableSave { save_mode: sm },
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: true,
                        cached_target: None,
                    })
                }
                _ if matches!(cmd.input.mapping, ColumnMapping::ByPosition)
                    && matches!(
                        cmd.mode,
                        InsertMode::Append
                            | InsertMode::Overwrite
                            | InsertMode::ReplaceOn(_)
                            | InsertMode::ReplaceUsing(_)
                    ) =>
                {
                    let base_sink_mode = match cmd.mode {
                        InsertMode::Append => SinkMode::Append,
                        _ => SinkMode::Overwrite,
                    };
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByPosition {
                            overwrite: !matches!(cmd.mode, InsertMode::Append),
                        },
                        base_sink_mode,
                        semantics: TableDataSemantics::PositionalInsert,
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: false,
                        cached_target,
                    })
                }
                _ => {
                    let base_sink_mode = match &cmd.mode {
                        InsertMode::Append => SinkMode::Append,
                        InsertMode::OverwritePartitions => SinkMode::OverwritePartitions,
                        InsertMode::Overwrite
                        | InsertMode::ReplaceWhere(_)
                        | InsertMode::ReplaceOn(_)
                        | InsertMode::ReplaceUsing(_) => SinkMode::Overwrite,
                    };
                    PreparedWritePlan::TableData(PreparedTableDataWrite {
                        table: table_parts,
                        mode: PlannedInsertMode::InsertByName {
                            overwrite: !matches!(cmd.mode, InsertMode::Append),
                        },
                        base_sink_mode,
                        semantics: TableDataSemantics::NameAlignedWrite,
                        partition_by,
                        clustering_columns,
                        options,
                        table_properties,
                        defer_until_execute: false,
                        cached_target,
                    })
                }
            }
        }
    };

    let mut pre_analyzed = pre_analyzed;
    if let Some(pins) = op.catalog_state.existing_lake_snapshot_pins() {
        Arc::make_mut(&mut pre_analyzed).snapshot_pins = Some(pins);
    }
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        plan,
        pre_analyzed,
        config: op.config.clone(),
        context: op.context.clone(),
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}
