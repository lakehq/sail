// SPDX-License-Identifier: Apache-2.0

use sail_catalog::command::{self, ConvertTarget};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{AlterTableOptions, DropTableOptions};
use sail_common::table::ColumnChange;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{CatalogCommand, CommandEffects, CommandId, PlanGraph};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::catalog::table::create::convert_table_columns;
use crate::services::command::catalog::table::{alter, clone, create, describe, show};
use crate::services::command::write::lake_source_for_format;
use crate::services::command::{
    build_schema_description, column_path_parts, name_parts, optional_name_parts,
    optional_symbol_string, symbol_string,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &mut OriginMap,
    _command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let config = &op.config;
    match cmd {
        CatalogCommand::ShowTables(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ShowTables {
                    database: optional_name_parts(graph, c.database.as_ref())?,
                    pattern: optional_symbol_string(graph, c.pattern)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::ShowTableExtended(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ShowTableExtended {
                    redaction: config.property_redaction.clone(),
                    database: optional_name_parts(graph, c.database.as_ref())?,
                    pattern: symbol_string(graph, c.pattern)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::ListTables(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ListTables {
                    database: optional_name_parts(graph, c.database.as_ref())?,
                    pattern: optional_symbol_string(graph, c.pattern)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::GetTable(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::GetTable {
                    table: name_parts(graph, &c.table)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::TableExists(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::TableExists {
                    table: name_parts(graph, &c.table)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::ListColumns(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ListColumns {
                    table: name_parts(graph, &c.table)?,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::ShowPartitions(c) => show::resolve_show_partitions(op, graph, c).await,
        CatalogCommand::ShowTableProperties(c) => {
            show::resolve_show_table_properties(op, graph, site, scope_id, c)
        }
        CatalogCommand::ShowCreateTable(c) => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ShowCreateTable {
                    case_sensitive: config.case_sensitive,
                    redaction: config.property_redaction.clone(),
                    table: name_parts(graph, &c.table)?,
                    as_serde: c.as_serde,
                },
                CommandEffects::read_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::DescribeTable(c) => describe::resolve(op, graph, site, scope_id, c),
        CatalogCommand::DescribeQuery(_) => Err(PlanServiceError::Unsupported(
            "DESCRIBE QUERY is not yet supported in unified planner".to_string(),
        )),
        CatalogCommand::CreateTable(c) => create::resolve(op, graph, site, scope_id, c).await,
        CatalogCommand::CloneTable(c) => clone::resolve(op, graph, c),
        CatalogCommand::ConvertTable(c) => {
            let target_format = symbol_string(graph, c.target_format)?;
            let target_lake = lake_source_for_format(context, &target_format);
            if !target_lake
                .as_ref()
                .is_some_and(|src| src.write_capabilities().convert_to_format)
            {
                return Err(PlanServiceError::Unsupported(format!(
                    "CONVERT TO {target_format} is not supported"
                )));
            }
            let table_parts = name_parts(graph, &c.table)?;
            let part_cols = convert_table_columns(graph, &c.partition_by)?;
            let target = match table_parts.as_slice() {
                [fmt, path]
                    if target_lake
                        .as_ref()
                        .is_some_and(|src| src.supports_convert_from(fmt)) =>
                {
                    ConvertTarget::Path(path.clone())
                }
                _ => ConvertTarget::Table(table_parts),
            };
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::ConvertToDelta {
                    target,
                    collect_stats: c.collect_stats,
                    partition_by: part_cols,
                },
                CommandEffects::catalog_and_data(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::DropTable(c) => {
            let table_parts = name_parts(graph, &c.table)?;
            let effects = match context.extension::<CatalogManager>().ok() {
                Some(manager) => match manager.get_table_or_view(&table_parts).await {
                    Ok(status) => match &status.kind {
                        TableKind::Table {
                            is_external: false, ..
                        } => CommandEffects::catalog_and_data(),
                        _ => CommandEffects::catalog_only(),
                    },
                    Err(CatalogError::NotFound(_, _)) => CommandEffects::catalog_only(),
                    Err(err) => return Err(err.into()),
                },
                None => CommandEffects::catalog_only(),
            };
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::DropTable {
                    table: table_parts,
                    options: DropTableOptions {
                        if_exists: c.if_exists,
                        purge: c.purge,
                    },
                    case_sensitive: config.case_sensitive,
                },
                effects,
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::AlterTable(c) => {
            alter::resolve(op, graph, origins, site, scope_id, c).await
        }
        CatalogCommand::CommentOnTable(c) => {
            let table_parts = name_parts(graph, &c.table)?;
            let value_str = optional_symbol_string(graph, c.value)?;
            let manager = context.extension::<CatalogManager>()?;
            let status = manager.get_table_or_view(&table_parts).await?;
            if !matches!(status.kind, TableKind::Table { .. }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "COMMENT ON TABLE requires a table, but '{}' is a view",
                    table_parts.join(".")
                )));
            }
            let options = match value_str {
                Some(comment) => AlterTableOptions::SetTableProperties {
                    properties: vec![("comment".into(), comment)],
                },
                None => AlterTableOptions::UnsetTableProperties {
                    keys: vec!["comment".into()],
                    if_exists: true,
                },
            };
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: false,
                    options,
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        CatalogCommand::CommentOnColumn(c) => {
            let mut table_parts = column_path_parts(graph, &c.column)?;
            if table_parts.len() < 2 {
                return Err(PlanServiceError::InvalidInput(
                    "COMMENT ON COLUMN requires a table-qualified column name".to_string(),
                ));
            }
            let col_path = table_parts.split_off(table_parts.len() - 1);
            let manager = context.extension::<CatalogManager>()?;
            let status = manager.get_table_or_view(&table_parts).await?;
            if !matches!(status.kind, TableKind::Table { .. }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "COMMENT ON COLUMN requires a table, but '{}' is a view",
                    table_parts.join(".")
                )));
            }
            let options = AlterTableOptions::AlterColumns {
                changes: vec![ColumnChange::Comment {
                    path: col_path,
                    comment: optional_symbol_string(graph, c.value)?,
                }],
                case_sensitive: config.case_sensitive,
            };
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: false,
                    options,
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        _ => Err(PlanServiceError::InvalidInput(
            "unexpected catalog command in table service".to_string(),
        )),
    }
}
