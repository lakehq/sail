// SPDX-License-Identifier: Apache-2.0

pub(crate) mod alter;
pub(crate) mod clone;
pub(crate) mod create;
pub(crate) mod describe;

use std::sync::Arc;

use arrow::array::StringArray;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use datafusion_common::tree_node::TreeNodeRecursion;
use sail_catalog::command::{self, ConvertTarget};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{AlterTableOptions, DropTableOptions};
use sail_common::table::ColumnChange;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::catalog::display::{PropertyRedaction, is_user_table_property};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    BinaryOperator, CatalogCommand, ColumnReference, CommandEffects, CommandId, Deferred,
    Expression, ExpressionId, ExpressionKind, Origin, PlanGraph, Relation, RelationKind, Scan,
    SelectItem, ShowPartitions, SnapshotSelector, SourceSyntax, UnresolvedColumn,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::compile::scalar_value_to_graph_expr;
use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::catalog::table::create::convert_table_columns;
use crate::services::command::write::partition::decode_partition_items;
use crate::services::command::write::target::{
    infer_lake_path_metadata_with_ctx, resolve_write_lakehouse_table,
};
use crate::services::command::write::{lake_source_for_format, lake_write_capabilities};
use crate::services::command::{
    build_schema_description, column_path_parts, name_parts, noop_prepare_response,
    optional_name_parts, optional_symbol_string, symbol_string,
};
use crate::services::function::{ConstantEvalOutcome, evaluate_constant_expression};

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
        CatalogCommand::ShowPartitions(c) => {
            let table_parts = name_parts(graph, &c.table)?;
            let part_cols: Vec<(String, bool)> = c
                .partition
                .iter()
                .map(|item| Ok((symbol_string(graph, item.column)?, item.value.is_some())))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            let (_, part_schema) =
                validate_show_partitions_target(context, config, &table_parts, &part_cols).await?;
            build_schema_description(&part_schema, None, CommandEffects::read_only(), false)
        }
        CatalogCommand::ShowTableProperties(c) => {
            let schema = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("key", arrow_schema::DataType::Utf8, false),
                arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
            ]));
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(ShowTablePropertiesBuilder {
                context: context.clone(),
                table: name_parts(graph, &c.table)?,
                property: optional_symbol_string(graph, c.property)?,
                case_sensitive: config.case_sensitive,
                property_redaction: config.property_redaction.clone(),
                schema: Arc::clone(&schema),
            });
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, CommandEffects::read_only(), req)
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

pub(crate) async fn analyze_show_partitions(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    round: u8,
    c: &ShowPartitions,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if round == 0 {
        let table_parts = name_parts(graph, &c.table)?;
        let part_items = decode_partition_items(graph, &c.partition)?;
        let q = build_show_partitions_query_graph(op, graph, &table_parts, &part_items).await?;
        let mut out = ExternalCommandAnalysis::done();
        out.extra_executable_inputs.push(q);
        out.needs_reanalysis = true;
        return Ok(out);
    }
    let Some(cmd) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let mut exec_inputs = Vec::new();
    cmd.push_executable_relations(&mut exec_inputs);
    let Some(&relation_id) = exec_inputs.first() else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let Some(relation_schema) = graph.relation_schema(relation_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let arrow_schema =
        relation_schema_to_arrow(graph.symbols(), graph.data_types(), relation_schema)?;
    let mut out = ExternalCommandAnalysis::done();
    let portable = schema_from_arrow(&mut out.symbols, &mut out.data_types, &arrow_schema)?;
    out.schema = Some(portable);
    Ok(out)
}

pub(crate) async fn prepare_show_partitions(
    op: &mut PlanningOperation,
    _graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    _c: &ShowPartitions,
) -> PlanServiceResult<CommandPrepareResponse> {
    op.registry
        .register_site_builder(scope_id, site, Arc::new(PassThroughInputBuilder));
    Ok(noop_prepare_response())
}

async fn validate_show_partitions_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
    partition_cols: &[(String, bool)],
) -> PlanServiceResult<(Vec<String>, Arc<arrow_schema::Schema>)> {
    let is_path_table = matches!(
        table_parts,
        [fmt, path]
            if lake_write_capabilities(context, fmt)
                .partition_writes
                && (std::path::Path::new(path).is_absolute() || path.contains("://"))
    );
    let (format, partition_by, table_schema) = if is_path_table {
        let fmt = table_parts[0].to_ascii_lowercase();
        let path = table_parts[1].clone();
        let registry = context.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source(&fmt)?;
        let metadata = lake_source
            .infer_metadata(
                &context.state(),
                SourceInfo {
                    paths: vec![path],
                    lakehouse_table: None,
                    schema: None,
                    constraints: Default::default(),
                    partition_by: Vec::new(),
                    bucket_by: None,
                    sort_order: Vec::new(),
                    options: Vec::new(),
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                },
            )
            .await?;
        let parts: Vec<String> = metadata
            .partition_by
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.column)
            .collect();
        (fmt, parts, metadata.schema)
    } else {
        let manager = context.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(table_parts).await?;
        match status.kind {
            TableKind::Table {
                format,
                columns,
                location,
                partition_by,
                properties,
                ..
            } => {
                let fmt = format.to_ascii_lowercase();
                let mut parts: Vec<String> = partition_by.into_iter().map(|p| p.column).collect();
                let mut schema = Arc::new(arrow_schema::Schema::new(
                    columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                ));
                if lake_write_capabilities(context, &fmt).partition_writes
                    && let Some(loc) = location
                {
                    let lakehouse_table =
                        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts)
                            .await?;
                    if let Some((inferred_cols, inferred_parts, _)) =
                        infer_lake_path_metadata_with_ctx(
                            context,
                            &context.state(),
                            config,
                            &fmt,
                            &loc,
                            lakehouse_table,
                            &properties,
                        )
                        .await
                    {
                        parts = inferred_parts.into_iter().map(|p| p.column).collect();
                        if !inferred_cols.is_empty() {
                            schema = Arc::new(arrow_schema::Schema::new(
                                inferred_cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                            ));
                        }
                    }
                }
                (fmt, parts, schema)
            }
            _ => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "SHOW PARTITIONS requires a table: {}",
                    table_parts.join(".")
                )));
            }
        }
    };
    if !lake_write_capabilities(context, &format).partition_writes {
        return Err(PlanServiceError::Unsupported(
            "SHOW PARTITIONS requires a Delta table".to_string(),
        ));
    }
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE] SHOW PARTITIONS is not allowed on a table that is not partitioned: {}",
            table_parts.join(".")
        )));
    }
    let mut seen = std::collections::HashSet::new();
    for (col_name, has_value) in partition_cols {
        let Some(matched_part) = partition_by.iter().find(|p| {
            if config.case_sensitive {
                *p == col_name
            } else {
                p.eq_ignore_ascii_case(col_name)
            }
        }) else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN] Non-partitioning column(s) [{col_name}] are specified for SHOW PARTITIONS"
            )));
        };
        if !seen.insert(matched_part.clone()) {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DUPLICATE_KEY] Duplicate partition column `{col_name}`"
            )));
        }
        if !has_value {
            return Err(PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{col_name}`"
            )));
        }
    }
    let proj_fields: Vec<Arc<arrow_schema::Field>> = partition_by
        .iter()
        .map(|col| {
            table_schema
                .fields()
                .iter()
                .find(|f| {
                    if config.case_sensitive {
                        f.name() == col
                    } else {
                        f.name().eq_ignore_ascii_case(col)
                    }
                })
                .cloned()
                .unwrap_or_else(|| {
                    Arc::new(arrow_schema::Field::new(
                        col.clone(),
                        arrow_schema::DataType::Utf8,
                        true,
                    ))
                })
        })
        .collect();
    Ok((
        partition_by,
        Arc::new(arrow_schema::Schema::new(proj_fields)),
    ))
}

async fn build_show_partitions_query_graph(
    op: &PlanningOperation,
    source_graph: &PlanGraph,
    table_parts: &[String],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<PlanGraph> {
    let part_cols: Vec<(String, bool)> = partition
        .iter()
        .map(|(c, v)| (c.clone(), v.is_some()))
        .collect();
    let (partition_by, _) =
        validate_show_partitions_target(&op.context, &op.config, table_parts, &part_cols).await?;

    let mut q = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let scan_site = q.allocate_site_id().map_err(PlanBackendError::from)?;
    let name_syms = table_parts
        .iter()
        .map(|p| q.intern_symbol(p))
        .collect::<Result<Vec<_>, _>>()
        .map_err(PlanBackendError::from)?;
    let mut current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: scan_site,
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: name_syms,
                    options: Vec::new(),
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;

    let mut combined_pred: Option<ExpressionId> = None;
    for (col_name, val_opt) in partition {
        let matched_part = partition_by
            .iter()
            .find(|p| {
                if op.config.case_sensitive {
                    *p == col_name
                } else {
                    p.eq_ignore_ascii_case(col_name)
                }
            })
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN] Non-partitioning column(s) [{col_name}] are specified for SHOW PARTITIONS"
                ))
            })?;
        let val_expr_id = val_opt.ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{col_name}`"
            ))
        })?;
        let scalar = match evaluate_constant_expression(
            source_graph,
            val_expr_id,
            op.kernels.as_ref(),
            &op.registry,
        ) {
            ConstantEvalOutcome::Value(s) => s,
            ConstantEvalOutcome::NotFoldable => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "SHOW PARTITIONS requires a foldable constant value for partition column `{col_name}`"
                )));
            }
            ConstantEvalOutcome::Error(err) => return Err(err),
        };
        let col_sym = q
            .intern_symbol(matched_part)
            .map_err(PlanBackendError::from)?;
        let col_expr = q
            .add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: col_sym,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                })),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        let lit_expr = scalar_value_to_graph_expr(&mut q, &scalar)?;
        let eq_expr = q
            .add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::IsNotDistinctFrom,
                    left: col_expr,
                    right: lit_expr,
                },
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        combined_pred = match combined_pred {
            None => Some(eq_expr),
            Some(prev) => Some(
                q.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::And,
                        left: prev,
                        right: eq_expr,
                    },
                    Origin::none(),
                ))
                .map_err(PlanBackendError::from)?,
            ),
        };
    }
    if let Some(predicate) = combined_pred {
        current_relation = q
            .add_relation_detached(Relation::new(
                RelationKind::Filter(sail_plan_core::graph::Filter {
                    input: current_relation,
                    predicate,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
    }

    let mut proj_items = Vec::with_capacity(partition_by.len());
    for col in &partition_by {
        let sym = q.intern_symbol(col).map_err(PlanBackendError::from)?;
        let col_expr = q
            .add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: sym,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                })),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        proj_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: None,
            metadata: None,
        });
    }
    current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Project(sail_plan_core::graph::Project {
                input: current_relation,
                items: proj_items,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Distinct(sail_plan_core::graph::Distinct {
                input: current_relation,
                on_exprs: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    q.set_relation_root(current_relation)
        .map_err(PlanBackendError::from)?;
    Ok(q)
}

struct PassThroughInputBuilder;

#[async_trait]
impl PinnedPlanBuilder for PassThroughInputBuilder {
    async fn build(
        &self,
        mut inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        if inputs.is_empty() {
            return Err(PlanBackendError::MissingArgument(
                "SHOW PARTITIONS missing planned input relation".to_string(),
            ));
        }
        Ok(inputs.remove(0))
    }
}

struct ShowTablePropertiesBuilder {
    context: SessionContext,
    table: Vec<String>,
    property: Option<String>,
    case_sensitive: bool,
    property_redaction: PropertyRedaction,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for ShowTablePropertiesBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ShowTablePropertiesExec::new(
            self.context.clone(),
            self.table.clone(),
            self.property.clone(),
            self.case_sensitive,
            self.property_redaction.clone(),
            Arc::clone(&self.schema),
        )))
    }
}

struct ShowTablePropertiesExec {
    context: SessionContext,
    table: Vec<String>,
    property: Option<String>,
    case_sensitive: bool,
    property_redaction: PropertyRedaction,
    schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for ShowTablePropertiesExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShowTablePropertiesExec")
            .field("table", &self.table)
            .field("property", &self.property)
            .finish()
    }
}

impl ShowTablePropertiesExec {
    fn new(
        context: SessionContext,
        table: Vec<String>,
        property: Option<String>,
        case_sensitive: bool,
        property_redaction: PropertyRedaction,
        schema: Arc<arrow_schema::Schema>,
    ) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            context,
            table,
            property,
            case_sensitive,
            property_redaction,
            schema,
            plan_properties,
        }
    }
}

impl DisplayAs for ShowTablePropertiesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ShowTablePropertiesExec: {}", self.table.join("."))
    }
}

impl ExecutionPlan for ShowTablePropertiesExec {
    fn name(&self) -> &str {
        "ShowTablePropertiesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let session_ctx = self.context.clone();
        let table = self.table.clone();
        let property = self.property.clone();
        let case_sensitive = self.case_sensitive;
        let property_redaction = self.property_redaction.clone();
        let schema = Arc::clone(&self.schema);
        let stream_schema = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let registry = session_ctx.extension::<DataSourceRegistry>()?;
            let path_table = match table.as_slice() {
                [fmt, path]
                    if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
                        && (std::path::Path::new(path).is_absolute() || path.contains("://")) =>
                {
                    Some((fmt.to_ascii_lowercase(), path.clone()))
                }
                _ => None,
            };
            let (raw_props, temporary) = if let Some((fmt, path)) = path_table {
                let props = registry
                    .get_lake_source(&fmt)?
                    .table_properties(
                        &session_ctx.state(),
                        SourceInfo {
                            paths: vec![path],
                            lakehouse_table: None,
                            schema: None,
                            constraints: Default::default(),
                            partition_by: Vec::new(),
                            bucket_by: None,
                            sort_order: Vec::new(),
                            options: Vec::new(),
                            read_case_sensitive: case_sensitive,
                            snapshot_pins: None,
                        },
                    )
                    .await?;
                (props, false)
            } else {
                let manager = context.extension::<CatalogManager>()?;
                let status = manager
                    .get_table_or_view(&table)
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                let is_temp = status.kind.is_temporary();
                let props = match &status.kind {
                    TableKind::Table {
                        format,
                        location: Some(loc),
                        properties,
                        ..
                    } if registry
                        .get_lake_source(&format.to_ascii_lowercase())
                        .is_ok() =>
                    {
                        let fmt = format.to_ascii_lowercase();
                        let lakehouse_table =
                            resolve_write_lakehouse_table(&session_ctx, manager.as_ref(), &table)
                                .await
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                        registry
                            .get_lake_source(&fmt)?
                            .table_properties(
                                &session_ctx.state(),
                                SourceInfo {
                                    paths: vec![loc.clone()],
                                    lakehouse_table,
                                    schema: None,
                                    constraints: Default::default(),
                                    partition_by: Vec::new(),
                                    bucket_by: None,
                                    sort_order: Vec::new(),
                                    options: vec![OptionLayer::TablePropertyList {
                                        items: properties.clone(),
                                    }],
                                    read_case_sensitive: case_sensitive,
                                    snapshot_pins: None,
                                },
                            )
                            .await?
                    }
                    kind => kind.properties().to_vec(),
                };
                (props, is_temp)
            };
            let mut props: std::collections::BTreeMap<String, String> = raw_props
                .into_iter()
                .filter(|(k, _)| is_user_table_property(k))
                .collect();
            let redactor = property_redaction
                .compile()
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            for (key, value) in &mut props {
                *value = redactor
                    .value(key, value)
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?
                    .to_owned();
            }
            let rows: Vec<(String, String)> = if temporary {
                Vec::new()
            } else if let Some(key) = property {
                let value = props.remove(&key).unwrap_or_else(|| {
                    format!("Table {} does not have property: {key}", table.join("."))
                });
                vec![(key, value)]
            } else {
                props.into_iter().collect()
            };
            let keys: Vec<String> = rows.iter().map(|(k, _)| k.clone()).collect();
            let vals: Vec<String> = rows.iter().map(|(_, v)| v.clone()).collect();
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(keys)),
                    Arc::new(StringArray::from(vals)),
                ],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}
