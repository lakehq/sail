// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{BooleanArray, StringArray};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, ScalarValue};
use futures::TryStreamExt;
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_catalog::command::{CatalogCommand, CloneTarget, ConvertTarget};
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, ResolveLakehouseTableRequest,
    TableAccessPurpose,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    AlterTableOptions, CreateDatabaseOptions, CreateTableColumnOptions, CreateTableOptions,
    CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropTemporaryViewOptions,
    DropViewOptions,
};
use sail_catalog::storage_credentials::{
    begin_table_access_and_install_credentials, install_replacement_storage_credentials,
};
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, LakehouseOperation, PartitionTransform,
    TableColumnStatus, TableKind, TemporaryViewPlan, TemporaryViewSource,
    UnifiedViewCapturedSource,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, PhysicalSinkInfo, SinkMode, SourceInfo, TableDefinitionReplace,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceCreateTableColumn;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::session::job::JobService;
use sail_data_source::listing::catalog_commit::same_catalog_write_location;
use sail_data_source::listing::partition_write::format_partition_scalar_value;
use sail_data_source::parse_absolute_directory_url;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::remote_checkpoint::{
    RemoteCheckpointCommitExec, RemoteCheckpointWriteExec, checkpoint_storage_schema,
};
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::build_physical_cast;
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder, ResourceRegistry};
use sail_plan_core::graph::{CommandEffect, CommandId, PlanGraph, SymbolTable};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::{TranslationAttachments, spec_data_type_to_arrow};

/// Resolves a `CommandKind::Action` by computing its output schema, effect policy, and registering
/// a lazy, side-effect-free `PinnedPlanBuilder` in `registry`.
///
/// Analysis and physical plan construction (`EXPLAIN`) never mutate catalog or storage state.
/// All side effects execute strictly inside `ExecutionPlan::execute`.
pub async fn resolve_command_action(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    attachments: &TranslationAttachments,
    registry: &mut ResourceRegistry,
    site: u32,
    command_id: CommandId,
    graph_snapshot: &PlanGraph,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let command_node = attachments.commands.get(&site).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing command payload for site {site}"))
    })?;

    let (arrow_schema, effect, builder): (
        Arc<arrow_schema::Schema>,
        CommandEffect,
        Arc<dyn PinnedPlanBuilder>,
    ) = match command_node {
        spec::CommandNode::CurrentCatalog => catalog_builder(
            context,
            CatalogCommand::CurrentCatalog,
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::SetCurrentCatalog { catalog } => catalog_builder(
            context,
            CatalogCommand::SetCurrentCatalog {
                catalog: catalog.as_ref().to_string(),
            },
            CommandEffect::SessionState,
        )?,
        spec::CommandNode::ListCatalogs { pattern } => catalog_builder(
            context,
            CatalogCommand::ListCatalogs {
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::CurrentDatabase => catalog_builder(
            context,
            CatalogCommand::CurrentDatabase,
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::SetCurrentDatabase { database } => catalog_builder(
            context,
            CatalogCommand::SetCurrentDatabase {
                database: database.clone().into(),
            },
            CommandEffect::SessionState,
        )?,
        spec::CommandNode::SetCurrentNamespace { name } => catalog_builder(
            context,
            CatalogCommand::SetCurrentNamespace {
                name: name.clone().into(),
            },
            CommandEffect::SessionState,
        )?,
        spec::CommandNode::CreateDatabase {
            database,
            definition,
        } => catalog_builder(
            context,
            CatalogCommand::CreateDatabase {
                database: database.clone().into(),
                options: CreateDatabaseOptions {
                    comment: definition.comment.clone(),
                    location: definition.location.clone(),
                    if_not_exists: definition.if_not_exists,
                    properties: definition.properties.clone(),
                },
            },
            CommandEffect::CatalogMetadata,
        )?,
        spec::CommandNode::DropDatabase {
            database,
            if_exists,
            cascade,
        } => catalog_builder(
            context,
            CatalogCommand::DropDatabase {
                database: database.clone().into(),
                options: DropDatabaseOptions {
                    if_exists: *if_exists,
                    cascade: *cascade,
                },
            },
            CommandEffect::CatalogMetadata,
        )?,
        spec::CommandNode::ListDatabases { qualifier, pattern } => catalog_builder(
            context,
            CatalogCommand::ListDatabases {
                qualifier: qualifier.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DatabaseExists { database } => catalog_builder(
            context,
            CatalogCommand::DatabaseExists {
                database: database.clone().into(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::GetDatabase { database } => catalog_builder(
            context,
            CatalogCommand::GetDatabase {
                database: database.clone().into(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ShowTables { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ShowTables {
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ListTables { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ListTables {
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ListViews { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ListViews {
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ListColumns { table } => catalog_builder(
            context,
            CatalogCommand::ListColumns {
                table: table.clone().into(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::GetTable { table } => catalog_builder(
            context,
            CatalogCommand::GetTable {
                table: table.clone().into(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::TableExists { table } => catalog_builder(
            context,
            CatalogCommand::TableExists {
                table: table.clone().into(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DropTable {
            table,
            if_exists,
            purge,
        } => catalog_builder(
            context,
            CatalogCommand::DropTable {
                table: table.clone().into(),
                options: DropTableOptions {
                    if_exists: *if_exists,
                    purge: *purge,
                },
                case_sensitive: config.case_sensitive,
            },
            CommandEffect::CatalogMetadata,
        )?,
        spec::CommandNode::DropView { view, if_exists } => catalog_builder(
            context,
            CatalogCommand::DropView {
                view: view.clone().into(),
                options: DropViewOptions {
                    if_exists: *if_exists,
                },
            },
            CommandEffect::CatalogMetadata,
        )?,
        spec::CommandNode::DropTemporaryView {
            view,
            is_global,
            if_exists,
        } => catalog_builder(
            context,
            CatalogCommand::DropTemporaryView {
                view: view.as_ref().to_string(),
                is_global: *is_global,
                options: DropTemporaryViewOptions {
                    if_exists: *if_exists,
                },
            },
            CommandEffect::SessionState,
        )?,
        spec::CommandNode::CreateView { view, definition } => {
            let query_plan = spec::Plan::Query((*definition.input).clone());
            let (analyzed, _) = Box::pin(crate::compile::analyze_spec(
                context,
                config,
                Arc::clone(&kernels),
                &query_plan,
            ))
            .await?;
            let g = analyzed.graph();
            let sail_plan_core::graph::PlanRoot::Relation(root) = g.root() else {
                return Err(PlanServiceError::InvalidInput(
                    "CREATE VIEW query did not analyze to relation".to_string(),
                ));
            };
            let rel = g.relation(root).ok_or_else(|| {
                PlanServiceError::InvalidInput("CREATE VIEW query relation missing".to_string())
            })?;
            let sail_plan_core::graph::Deferred::Ready(rel_schema) = &rel.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "CREATE VIEW query schema not ready".to_string(),
                ));
            };
            let arrow_schema = sail_plan_backend::arrow::relation_schema_to_arrow(
                g.symbols(),
                g.data_types(),
                rel_schema,
            )?;
            let columns = if let Some(cols) = definition.columns.as_ref() {
                let field_count = arrow_schema.fields().len();
                if cols.len() != field_count {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "CREATE VIEW column list has {} columns, but the query produces {} columns",
                        cols.len(),
                        field_count
                    )));
                }
                cols.iter()
                    .zip(arrow_schema.fields().iter())
                    .map(|(c, field)| CreateViewColumnOptions {
                        name: c.name.clone(),
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        comment: c.comment.clone(),
                    })
                    .collect()
            } else {
                arrow_schema
                    .fields()
                    .iter()
                    .map(|field| CreateViewColumnOptions {
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        comment: None,
                    })
                    .collect()
            };
            catalog_builder(
                context,
                CatalogCommand::CreateView {
                    view: view.clone().into(),
                    options: CreateViewOptions {
                        definition: definition.definition.clone(),
                        columns,
                        if_not_exists: definition.if_not_exists,
                        replace: definition.replace,
                        comment: definition.comment.clone(),
                        properties: definition.properties.clone(),
                    },
                },
                CommandEffect::CatalogMetadata,
            )?
        }
        spec::CommandNode::CreateTemporaryView {
            view,
            is_global,
            definition,
        } => {
            let manager = context.extension::<CatalogManager>()?;
            let source = match &definition.input.node {
                spec::QueryNode::Read {
                    read_type: spec::ReadType::DataSource(data_source),
                    ..
                } => data_source
                    .format
                    .clone()
                    .map(|format| TemporaryViewSource {
                        format,
                        options: data_source.options.clone(),
                    }),
                _ => None,
            };
            let mut inlined_def = definition.clone();
            let mut captured_sources = Vec::new();
            let inlined_input = inline_temp_views_in_query(
                context,
                config,
                manager.as_ref(),
                *definition.input.clone(),
                *is_global,
                &mut captured_sources,
            )
            .await;
            inlined_def.input = Box::new(inlined_input);
            let schema = bool_result_schema();
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTempViewBuilder {
                view_name: view.as_ref().to_string(),
                is_global: *is_global,
                definition: inlined_def,
                captured_sources,
                source,
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::CreateTable { table, definition } => {
            let raw_format = table_file_format_string(
                definition.file_format.as_ref(),
                &config.default_table_file_format,
            );
            let format = context
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|reg| reg.get_data_source(&raw_format).ok())
                .map(|ds| ds.name().to_string())
                .unwrap_or(raw_format);
            let mut columns = convert_table_columns(&definition.columns)?;
            let (partition_by, extra_part_cols) =
                convert_partition_columns(&definition.partition_by)?;
            for part_col in extra_part_cols {
                if let Some(existing) = columns.iter().find(|c| {
                    if config.case_sensitive {
                        c.name == part_col.name
                    } else {
                        spark_case_insensitive_name_eq(&c.name, &part_col.name)
                    }
                }) {
                    if existing.data_type != part_col.data_type {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "partition column '{}' has incompatible type",
                            part_col.name
                        )));
                    }
                } else {
                    columns.push(part_col);
                }
            }
            for col in &columns {
                if let Some(identity) = &col.identity {
                    if col.data_type != arrow_schema::DataType::Int64 {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "identity column `{}` must be BIGINT, got {:?}",
                            col.name, col.data_type
                        )));
                    }
                    if identity.step == 0 {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "INCREMENT BY value for identity column cannot be 0 (column `{}`)",
                            col.name
                        )));
                    }
                    if partition_by.iter().any(|p| {
                        if config.case_sensitive {
                            p.column == col.name
                        } else {
                            spark_case_insensitive_name_eq(&p.column, &col.name)
                        }
                    }) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "PARTITIONED BY IDENTITY column `{}` is not supported",
                            col.name
                        )));
                    }
                }
            }
            let cluster_by = definition.cluster_by.as_ref().map(|cols| {
                cols.iter()
                    .map(|name| name.clone().into())
                    .collect::<Vec<Vec<String>>>()
            });
            let properties: Vec<(String, String)> = definition
                .properties
                .iter()
                .cloned()
                .chain(
                    definition
                        .options
                        .iter()
                        .map(|(k, v)| (format!("option.{k}"), v.clone())),
                )
                .collect();
            let manager = context.extension::<CatalogManager>()?;
            if format.eq_ignore_ascii_case("delta") && !columns.is_empty() {
                let table_parts: Vec<String> = table.clone().into();
                let skip_if_exists = definition.mode == spec::CreateTableMode::CreateIfNotExists
                    && manager.get_table(&table_parts).await.is_ok();
                let check_constraints =
                    crate::services::dml::delta_check_constraints_from_properties(&properties);
                if !skip_if_exists && !check_constraints.is_empty() {
                    let check_schema = Arc::new(arrow_schema::Schema::new(
                        columns
                            .iter()
                            .map(|c| {
                                arrow_schema::Field::new(
                                    c.name.clone(),
                                    c.data_type.clone(),
                                    c.nullable,
                                )
                            })
                            .collect::<Vec<_>>(),
                    ));
                    let part_names: Vec<String> =
                        partition_by.iter().map(|p| p.column.clone()).collect();
                    crate::services::dml::resolve_delta_check_constraints(
                        context,
                        config,
                        Arc::clone(&kernels),
                        check_constraints,
                        &check_schema,
                        &part_names,
                    )
                    .await?;
                }
            }
            if let Some(delta_path) = manager.delta_table_path(table.parts()).await? {
                if definition.location.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "Cannot specify LOCATION when creating a path-based Delta table"
                            .to_string(),
                    ));
                }
                if !format.eq_ignore_ascii_case("delta") {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Path-based Delta table requires USING DELTA, got `{format}`"
                    )));
                }
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateDeltaPathTableBuilder {
                    context: context.clone(),
                    path: delta_path.to_string(),
                    columns,
                    comment: definition.comment.clone(),
                    mode: definition.mode,
                    partition_by,
                    properties,
                    options: definition.options.clone(),
                });
                (schema, CommandEffect::DataPublication, builder)
            } else {
                let (resolved_loc, reservation) =
                    resolve_create_or_replace_location_with_reservation(
                        context,
                        manager.as_ref(),
                        config,
                        table,
                        definition.location.as_deref(),
                        definition.mode.is_replace(),
                    )
                    .await?;
                let is_external = definition.external
                    || spec::has_path_or_location(
                        definition.location.as_deref(),
                        &definition.options,
                    );
                catalog_builder_with_reservation(
                    context,
                    CatalogCommand::CreateTable {
                        table: table.clone().into(),
                        options: CreateTableOptions {
                            columns,
                            comment: definition.comment.clone(),
                            constraints: Vec::new(),
                            location: Some(resolved_loc),
                            format,
                            partition_by,
                            sort_by: Vec::new(),
                            bucket_by: None,
                            cluster_by,
                            mode: definition.mode,
                            properties,
                            is_external,
                            is_write_precondition: false,
                        },
                    },
                    CommandEffect::CatalogMetadata,
                    reservation,
                )?
            }
        }
        spec::CommandNode::CreateTableLike {
            table,
            source,
            definition,
        } => {
            let schema = bool_result_schema();
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTableLikeBuilder {
                context: context.clone(),
                table: table.clone(),
                source: source.clone(),
                definition: definition.clone(),
                config: config.clone(),
            });
            (schema, CommandEffect::CatalogMetadata, builder)
        }
        spec::CommandNode::CloneTable {
            table,
            source,
            temporal,
            definition,
        } => {
            if !definition.columns.is_empty()
                || definition.comment.is_some()
                || definition.file_format.is_some()
                || !definition.partition_by.is_empty()
                || !definition.sort_by.is_empty()
                || definition.bucket_by.is_some()
                || definition.cluster_by.is_some()
                || !definition.options.is_empty()
            {
                return Err(PlanServiceError::Unsupported(
                    "SHALLOW CLONE supports only LOCATION and TBLPROPERTIES; schema and layout are inherited from the source"
                        .to_string(),
                ));
            }
            let mut seen_keys = std::collections::HashSet::new();
            for (key, _) in &definition.properties {
                if !seen_keys.insert(key.as_str()) {
                    let escaped = key.replace('`', "``").replace('.', "`.`");
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DUPLICATE_KEY] Found duplicate keys `{escaped}`."
                    )));
                }
            }
            let (version_as_of, timestamp_as_of) = resolve_clone_temporal_target(
                context,
                config,
                Arc::clone(&kernels),
                temporal.as_deref(),
            )
            .await?;
            let manager = context.extension::<CatalogManager>()?;
            let target = if let Some(delta_path) = manager.delta_table_path(table.parts()).await? {
                CloneTarget::Path(delta_path.to_string())
            } else {
                let default_location = match &definition.location {
                    Some(loc) => loc.clone(),
                    None => resolve_default_table_location(context, config, table).await?,
                };
                CloneTarget::Table {
                    name: table.clone().into(),
                    default_location,
                }
            };
            let location = definition.location.clone();
            catalog_builder(
                context,
                CatalogCommand::CloneTable {
                    target,
                    source: source.clone().into(),
                    version_as_of,
                    timestamp_as_of,
                    properties: definition.properties.clone(),
                    location,
                    mode: definition.mode,
                    is_external: definition.external,
                },
                CommandEffect::DataPublication,
            )?
        }
        spec::CommandNode::ConvertToDelta {
            table,
            collect_stats,
            partition_by,
        } => {
            let part_cols = convert_table_columns(partition_by)?;
            let target = match table.parts() {
                [fmt, path] if fmt.as_ref().eq_ignore_ascii_case("parquet") => {
                    ConvertTarget::Path(path.as_ref().to_string())
                }
                _ => ConvertTarget::Table(table.clone().into()),
            };
            catalog_builder(
                context,
                CatalogCommand::ConvertToDelta {
                    target,
                    collect_stats: *collect_stats,
                    partition_by: part_cols,
                },
                CommandEffect::DataPublication,
            )?
        }
        spec::CommandNode::TruncateTable { table, partition } => {
            let registry = context.extension::<DataSourceRegistry>()?;
            let manager = context.extension::<CatalogManager>()?;
            let reference: Vec<String> = table.clone().into();
            let path_is_lake = match table.parts() {
                [format_part, _] => registry
                    .get_lake_source(&format_part.as_ref().to_ascii_lowercase())
                    .is_ok(),
                _ => false,
            };
            if let Some(view) = manager
                .find_ddl_temporary_view(&reference, config.case_sensitive)
                .await?
            {
                return Err(PlanServiceError::Unsupported(format!(
                    "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                    view.name
                )));
            }
            match manager.get_table_or_view(&reference).await {
                Ok(status) => match &status.kind {
                    TableKind::Table {
                        format,
                        columns,
                        partition_by,
                        properties,
                        is_external,
                        ..
                    } => {
                        if registry
                            .get_lake_source(&format.to_ascii_lowercase())
                            .is_ok()
                        {
                            crate::services::dml::resolve_truncate_lake_table(
                                context,
                                config,
                                Arc::clone(&kernels),
                                table,
                                partition,
                            )
                            .await?
                        } else {
                            let partition_specs = if partition.is_empty() {
                                Vec::new()
                            } else {
                                if *is_external {
                                    return Err(PlanServiceError::Unsupported(format!(
                                        "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: `{}`.",
                                        status.name
                                    )));
                                }
                                resolve_file_truncate_partition(
                                    context,
                                    config,
                                    Arc::clone(&kernels),
                                    &status.name,
                                    columns,
                                    partition_by,
                                    properties,
                                    partition,
                                )
                                .await?
                            };
                            catalog_builder(
                                context,
                                CatalogCommand::TruncateTable {
                                    table: reference,
                                    partition: partition_specs,
                                    case_sensitive: config.case_sensitive,
                                },
                                CommandEffect::DataPublication,
                            )?
                        }
                    }
                    _ => {
                        return Err(PlanServiceError::Unsupported(format!(
                            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                            status.name
                        )));
                    }
                },
                Err(sail_catalog::error::CatalogError::NotFound(_, _)) if path_is_lake => {
                    crate::services::dml::resolve_truncate_lake_table(
                        context,
                        config,
                        Arc::clone(&kernels),
                        table,
                        partition,
                    )
                    .await?
                }
                Err(_) => {
                    let partition_specs = partition
                        .iter()
                        .map(|(ident, expr)| {
                            let val = expr.as_ref().and_then(extract_literal_string);
                            (ident.as_ref().to_string(), val)
                        })
                        .collect();
                    catalog_builder(
                        context,
                        CatalogCommand::TruncateTable {
                            table: reference,
                            partition: partition_specs,
                            case_sensitive: config.case_sensitive,
                        },
                        CommandEffect::DataPublication,
                    )?
                }
            }
        }
        spec::CommandNode::ShowPartitions { table, partition } => {
            resolve_show_partitions(context, config, Arc::clone(&kernels), table, partition).await?
        }
        spec::CommandNode::ShowTableProperties { table, property } => {
            let schema = Arc::new(arrow_schema::Schema::new(vec![
                arrow_schema::Field::new("key", arrow_schema::DataType::Utf8, false),
                arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
            ]));
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(ShowTablePropertiesBuilder {
                context: context.clone(),
                table: table.clone().into(),
                property: property.clone(),
                case_sensitive: config.case_sensitive,
                property_redaction: config.property_redaction.clone(),
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffect::ReadOnly, builder)
        }
        spec::CommandNode::CreateTableAsSelect {
            table,
            definition,
            query: _,
        } => {
            if !definition.columns.is_empty() {
                return Err(PlanServiceError::InvalidInput(
                    "Schema may not be specified in a Create Table As Select".to_string(),
                ));
            }
            if definition.row_format.is_some() {
                return Err(PlanServiceError::InvalidInput(
                    "ROW FORMAT in CREATE TABLE AS SELECT statement is not supported".to_string(),
                ));
            }
            if !definition.sort_by.is_empty() {
                return Err(PlanServiceError::InvalidInput(
                    "SORT_BY in CREATE TABLE AS SELECT statement is not supported".to_string(),
                ));
            }
            if definition.bucket_by.is_some() {
                return Err(PlanServiceError::InvalidInput(
                    "BUCKET_BY in CREATE TABLE AS SELECT statement is not supported".to_string(),
                ));
            }
            let format = table_file_format_string(
                definition.file_format.as_ref(),
                &config.default_table_file_format,
            );
            if definition.cluster_by.is_some() && !format.eq_ignore_ascii_case("delta") {
                return Err(PlanServiceError::InvalidInput(
                    "CLUSTER BY is only supported for Delta Lake tables".to_string(),
                ));
            }
            let schema = if format.eq_ignore_ascii_case("delta") {
                CommandOutput::Count.schema()
            } else {
                Arc::new(arrow_schema::Schema::empty())
            };
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::CreateTableAsSelect {
                    table: table.clone(),
                    definition: definition.clone(),
                },
                config: config.clone(),
                context: context.clone(),
                kernels: Arc::clone(&kernels),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::InsertInto {
            input,
            table,
            mode,
            partition,
            if_not_exists: _,
        } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::InsertInto {
                    table: table.clone(),
                    mode: mode.clone(),
                    partition: partition.clone(),
                    source_alias: extract_source_qualifier(input),
                },
                config: config.clone(),
                context: context.clone(),
                kernels: Arc::clone(&kernels),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::InsertOverwriteDirectory {
            input: _,
            local: _,
            location,
            file_format,
            row_format: _,
            options,
        } => {
            let Some(location) = location.clone() else {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            };
            let format =
                table_file_format_string(file_format.as_ref(), &config.default_table_file_format);
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::Path {
                    path: location,
                    format,
                    mode: SinkMode::Overwrite,
                    options: options.clone(),
                    partition_by: Vec::new(),
                    sql_insert: true,
                },
                config: config.clone(),
                context: context.clone(),
                kernels: Arc::clone(&kernels),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::ShowTableExtended { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ShowTableExtended {
                redaction: config.property_redaction.clone(),
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ShowCreateTable { table, as_serde } => catalog_builder(
            context,
            CatalogCommand::ShowCreateTable {
                case_sensitive: config.case_sensitive,
                redaction: config.property_redaction.clone(),
                table: table.clone().into(),
                as_serde: *as_serde,
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DescribeTable {
            table,
            extended,
            partition: _,
            column: _,
        } => catalog_builder(
            context,
            CatalogCommand::DescribeTable {
                redaction: config.property_redaction.clone(),
                table: table.clone().into(),
                extended: *extended,
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DescribeDatabase { database, extended } => catalog_builder(
            context,
            CatalogCommand::DescribeDatabase {
                database: database.clone().into(),
                extended: *extended,
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ShowFunctions {
            database,
            pattern,
            show_user_functions,
            show_system_functions,
        } => catalog_builder(
            context,
            CatalogCommand::ShowFunctions {
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
                system_functions: kernels.list_built_in_function_statuses(),
                show_user_functions: *show_user_functions,
                show_system_functions: *show_system_functions,
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ListFunctions { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ListFunctions {
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::GetFunction { function } => catalog_builder(
            context,
            CatalogCommand::GetFunction {
                function: function.clone().into(),
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::FunctionExists { function } => catalog_builder(
            context,
            CatalogCommand::FunctionExists {
                function: function.clone().into(),
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DescribeFunction { function, extended } => catalog_builder(
            context,
            CatalogCommand::DescribeFunction {
                function: function.clone().into(),
                extended: *extended,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::DropFunction {
            function,
            if_exists,
            is_temporary,
        } => catalog_builder(
            context,
            CatalogCommand::DropFunction {
                function: function.clone().into(),
                if_exists: *if_exists,
                is_temporary: *is_temporary,
            },
            CommandEffect::SessionState,
        )?,
        spec::CommandNode::RegisterFunction(function) => {
            let udf = build_python_udf_descriptor(function)?;
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                udf,
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::RegisterTableFunction(function) => {
            let udf = build_python_udtf_descriptor(function)?;
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                udf,
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::AlterTable {
            table,
            if_exists,
            operation,
        } => match operation {
            spec::AlterTableOperation::RenameTable { name } => catalog_builder(
                context,
                CatalogCommand::RenameTable {
                    table: table.clone().into(),
                    destination: name.clone().into(),
                    if_exists: *if_exists,
                },
                CommandEffect::CatalogMetadata,
            )?,
            spec::AlterTableOperation::AddCheckConstraint { name, expression } => {
                resolve_delta_add_check_constraint(
                    context,
                    config,
                    Arc::clone(&kernels),
                    table,
                    *if_exists,
                    name.as_ref().to_string(),
                    expression,
                )
                .await?
            }
            op => {
                let alter_options = convert_alter_table_operation(op, config.case_sensitive)?;
                catalog_builder(
                    context,
                    CatalogCommand::AlterTable {
                        table: table.clone().into(),
                        if_exists: *if_exists,
                        options: alter_options,
                    },
                    CommandEffect::CatalogMetadata,
                )?
            }
        },
        spec::CommandNode::Write(write) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::Write(write.clone()),
                config: config.clone(),
                context: context.clone(),
                kernels: Arc::clone(&kernels),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::Delete {
            table,
            table_alias,
            condition,
        } => {
            crate::services::dml::resolve_delete(
                context,
                config,
                Arc::clone(&kernels),
                table,
                table_alias.as_ref(),
                condition.as_ref(),
            )
            .await?
        }
        spec::CommandNode::Update {
            table,
            table_alias,
            assignments,
            condition,
        } => {
            crate::services::dml::resolve_update(
                context,
                config,
                Arc::clone(&kernels),
                table,
                table_alias.as_ref(),
                assignments,
                condition.as_ref(),
            )
            .await?
        }
        spec::CommandNode::MergeInto(merge) => {
            crate::services::dml::resolve_merge(
                context,
                config,
                Arc::clone(&kernels),
                merge,
                graph_snapshot,
                command_id,
            )
            .await?
        }
        spec::CommandNode::CallProcedure {
            procedure,
            arguments,
            named_arguments,
        } => {
            crate::services::procedure::resolve_call_procedure(
                context,
                config,
                Arc::clone(&kernels),
                procedure,
                arguments,
                named_arguments,
            )
            .await?
        }
        spec::CommandNode::CallTableProcedure {
            format,
            procedure,
            target,
            arguments,
        } => {
            crate::services::procedure::resolve_call_table_procedure(
                context,
                config,
                Arc::clone(&kernels),
                format,
                procedure,
                target,
                arguments,
            )
            .await?
        }
        spec::CommandNode::RemoteCheckpoint { relation_id, .. } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RemoteCheckpointBuilder {
                relation_id: relation_id.clone(),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::CommentOnTable { table, value } => {
            let table_parts: Vec<String> = table.clone().into();
            let manager = context.extension::<CatalogManager>()?;
            let status = manager.get_table_or_view(&table_parts).await?;
            if !matches!(status.kind, TableKind::Table { .. }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "COMMENT ON TABLE requires a table, but '{}' is a view",
                    table_parts.join(".")
                )));
            }
            let options = match value {
                Some(comment) => AlterTableOptions::SetTableProperties {
                    properties: vec![("comment".into(), comment.clone())],
                },
                None => AlterTableOptions::UnsetTableProperties {
                    keys: vec!["comment".into()],
                    if_exists: true,
                },
            };
            catalog_builder(
                context,
                CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: false,
                    options,
                },
                CommandEffect::CatalogMetadata,
            )?
        }
        spec::CommandNode::CommentOnColumn { column, value } => {
            let mut table_parts: Vec<String> = column.clone().into();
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
                changes: vec![spec::ColumnChange::Comment {
                    path: col_path,
                    comment: value.clone(),
                }],
                case_sensitive: config.case_sensitive,
            };
            catalog_builder(
                context,
                CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: false,
                    options,
                },
                CommandEffect::CatalogMetadata,
            )?
        }
        spec::CommandNode::SetVariable { variable, value } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                variable: variable.clone(),
                value: Some(value.clone()),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::ResetVariable { variable } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                variable: variable.clone().unwrap_or_default(),
                value: None,
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::WriteTo(write_to) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::WriteTo(write_to.clone()),
                config: config.clone(),
                context: context.clone(),
                kernels: Arc::clone(&kernels),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        other => {
            return Err(PlanServiceError::Unsupported(format!(
                "command {:?} is not yet supported in unified planner",
                std::mem::discriminant(other)
            )));
        }
    };

    registry.register_site_builder(site, builder);
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema.as_ref())?;
    Ok(ExternalSchemaDescription {
        symbols,
        data_types,
        schema,
        effect,
    })
}

fn bool_result_schema() -> Arc<arrow_schema::Schema> {
    Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "value",
        arrow_schema::DataType::Boolean,
        false,
    )]))
}

fn catalog_builder(
    context: &SessionContext,
    command: CatalogCommand,
    effect: CommandEffect,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    catalog_builder_with_reservation(context, command, effect, None)
}

fn catalog_builder_with_reservation(
    context: &SessionContext,
    command: CatalogCommand,
    effect: CommandEffect,
    reservation: Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let schema = command.schema(context)?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(StaticCatalogCommandBuilder {
        command,
        schema: Arc::clone(&schema),
        reservation,
    });
    Ok((schema, effect, builder))
}

struct StaticCatalogCommandBuilder {
    command: CatalogCommand,
    schema: Arc<arrow_schema::Schema>,
    reservation: Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
}

#[async_trait]
impl PinnedPlanBuilder for StaticCatalogCommandBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(
            CatalogCommandExec::new(self.command.clone(), Arc::clone(&self.schema))
                .with_reservation(self.reservation.clone()),
        ))
    }
}

fn occupied_table_directory(dir: &std::path::Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => Ok(!meta.is_dir() || std::fs::read_dir(dir)?.next().is_some()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Pure, read-only default warehouse location computation for managed tables.
pub(crate) async fn resolve_create_or_replace_location(
    context: &SessionContext,
    manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
    explicit_location: Option<&str>,
    is_replace: bool,
) -> PlanServiceResult<String> {
    let (loc, _) = resolve_create_or_replace_location_with_reservation(
        context,
        manager,
        config,
        table,
        explicit_location,
        is_replace,
    )
    .await?;
    Ok(loc)
}

async fn resolve_create_or_replace_location_with_reservation(
    _context: &SessionContext,
    manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
    explicit_location: Option<&str>,
    is_replace: bool,
) -> PlanServiceResult<(
    String,
    Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
)> {
    if let Some(loc) = explicit_location {
        if is_replace
            && let Ok(status) = manager.get_table(table.parts()).await
            && let TableKind::Table {
                format: existing_format,
                location: Some(existing_loc),
                ..
            } = status.kind
            && same_write_location(&existing_format, loc, &existing_loc).unwrap_or(false)
        {
            return Ok((existing_loc, None));
        }
        return Ok((loc.to_string(), None));
    }
    if is_replace
        && let Ok(status) = manager.get_table(table.parts()).await
        && let TableKind::Table {
            location: Some(existing_loc),
            ..
        } = status.kind
    {
        return Ok((existing_loc, None));
    }
    resolve_default_table_location_with_reservation(manager, config, table).await
}

fn same_write_location(format: &str, left: &str, right: &str) -> PlanServiceResult<bool> {
    if left == right {
        return Ok(true);
    }
    if format.eq_ignore_ascii_case("iceberg") {
        let left_url = parse_absolute_directory_url(left).ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "Iceberg table location must be an absolute path or URL: {left}"
            ))
        })?;
        let right_url = parse_absolute_directory_url(right).ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "Iceberg table location must be an absolute path or URL: {right}"
            ))
        })?;
        Ok(left_url == right_url)
    } else {
        same_catalog_write_location(left, right)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))
    }
}

pub(crate) async fn resolve_default_table_location(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
) -> PlanServiceResult<String> {
    let manager = context.extension::<CatalogManager>()?;
    let (loc, _) =
        resolve_default_table_location_with_reservation(manager.as_ref(), config, table).await?;
    Ok(loc)
}

async fn resolve_default_table_location_with_reservation(
    catalog_manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
) -> PlanServiceResult<(
    String,
    Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
)> {
    let [qualifier @ .., last] = table.parts() else {
        return Err(PlanServiceError::InvalidInput(
            "missing table name".to_string(),
        ));
    };
    let name: String = last
        .as_ref()
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c.to_string()
            } else {
                let v = c as u32;
                if v <= 0xFFFF {
                    format!("u+{v:04X}")
                } else {
                    format!("U+{v:08X}")
                }
            }
        })
        .collect();
    let database = catalog_manager.get_database_by_qualifier(qualifier).await?;
    let base = database
        .location
        .as_deref()
        .unwrap_or(&config.default_warehouse_directory);
    let raw_location = format!("{}/{}", base.trim_end_matches('/'), name);
    let unique_location = || {
        let raw = format!("{raw_location}-{}", uuid::Uuid::new_v4());
        normalize_table_location_url(&raw)
    };
    if database.location.is_none() {
        return Ok((unique_location()?, None));
    }
    let Some(provider) = catalog_manager.session_local_catalog_provider(&database.catalog)? else {
        return Ok((normalize_table_location_url(&raw_location)?, None));
    };
    let namespace: sail_catalog::provider::Namespace = database.database.try_into()?;
    match provider.get_table(&namespace, last.as_ref()).await {
        Ok(existing) => {
            let loc = match existing.kind {
                TableKind::Table {
                    location: Some(current),
                    is_external: false,
                    ..
                } => current,
                _ => unique_location()?,
            };
            return Ok((loc, None));
        }
        Err(sail_catalog::error::CatalogError::NotFound(
            sail_catalog::error::CatalogObject::Table,
            _,
        )) => {}
        Err(err) => return Err(err.into()),
    }
    let normalized_location = normalize_table_location_url(&raw_location)?;
    let dir = sail_catalog::utils::resolve_local_table_dir(&normalized_location, "CREATE TABLE")?
        .map(sail_catalog::utils::normalize_local_table_dir);
    let occupied = match dir.as_deref() {
        Some(dir) => occupied_table_directory(dir)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
        None => false,
    };
    let empty_dir = dir.as_deref().filter(|_| !occupied);
    let Some(reservation) = provider
        .reserve_managed_table_location(
            &namespace,
            last.as_ref(),
            &normalized_location,
            empty_dir,
            !occupied,
        )
        .await?
    else {
        return Ok((unique_location()?, None));
    };
    if occupied {
        return Err(PlanServiceError::DataFusion(DataFusionError::Plan(
            format!(
                "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{name}` at non-empty location '{raw_location}'."
            ),
        )));
    }
    Ok((normalized_location, Some(reservation)))
}

pub(crate) fn normalize_table_location_url(location: &str) -> PlanServiceResult<String> {
    if location.contains("://") {
        return Ok(location.to_string());
    }
    let path = std::path::Path::new(location);
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| PlanServiceError::InvalidInput(format!("failed to get cwd: {e}")))?
            .join(path)
    };
    Ok(format!("file://{}", abs.to_string_lossy()))
}

fn convert_table_columns(
    columns: &[spec::TableColumnDefinition],
) -> PlanServiceResult<Vec<CreateTableColumnOptions>> {
    let resolver = sail_common_datafusion::data_type::DataTypeResolver {
        session_timezone: Arc::from("UTC"),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    };
    columns
        .iter()
        .map(|c| {
            let spec_field = spec::Field {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                metadata: Vec::new(),
            };
            let arrow_field = resolver.resolve_field(&spec_field)?;
            let metadata: std::collections::BTreeMap<String, String> = arrow_field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let identity = c.identity.as_ref().map(|id| {
                sail_common_datafusion::catalog::CatalogTableColumnIdentity {
                    start: id.start.unwrap_or(1),
                    step: id.step.unwrap_or(1),
                    allow_explicit_insert: id.allow_explicit_insert,
                    high_water_mark: None,
                }
            });
            Ok(CreateTableColumnOptions {
                metadata,
                name: c.name.clone(),
                data_type: arrow_field.data_type().clone(),
                nullable: c.nullable,
                comment: c.comment.clone(),
                default: c.default.clone(),
                generated_always_as: c.generated_always_as.clone(),
                identity,
            })
        })
        .collect()
}

fn convert_partition_columns(
    partition_by: &[spec::PartitionColumn],
) -> PlanServiceResult<(Vec<CatalogPartitionField>, Vec<CreateTableColumnOptions>)> {
    let resolver = sail_common_datafusion::data_type::DataTypeResolver {
        session_timezone: Arc::from("UTC"),
        default_timestamp_ltz: true,
        use_large_var_types: false,
    };
    let mut fields = Vec::with_capacity(partition_by.len());
    let mut extra_columns = Vec::new();
    for p in partition_by {
        match p {
            spec::PartitionColumn::Definition(col_def) => {
                let spec_field = spec::Field {
                    name: col_def.name.clone(),
                    data_type: col_def.data_type.clone(),
                    nullable: col_def.nullable,
                    metadata: Vec::new(),
                };
                let arrow_field = resolver.resolve_field(&spec_field)?;
                let metadata: std::collections::BTreeMap<String, String> = arrow_field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let identity = col_def.identity.as_ref().map(|id| {
                    sail_common_datafusion::catalog::CatalogTableColumnIdentity {
                        start: id.start.unwrap_or(1),
                        step: id.step.unwrap_or(1),
                        allow_explicit_insert: id.allow_explicit_insert,
                        high_water_mark: None,
                    }
                });
                extra_columns.push(CreateTableColumnOptions {
                    metadata,
                    name: col_def.name.clone(),
                    data_type: arrow_field.data_type().clone(),
                    nullable: col_def.nullable,
                    comment: col_def.comment.clone(),
                    default: col_def.default.clone(),
                    generated_always_as: col_def.generated_always_as.clone(),
                    identity,
                });
                fields.push(CatalogPartitionField {
                    column: col_def.name.clone(),
                    transform: None,
                });
            }
            spec::PartitionColumn::Expression(expr) => {
                if let Some(field) = parse_partition_expr(expr) {
                    fields.push(field);
                }
            }
        }
    }
    Ok((fields, extra_columns))
}

fn parse_partition_expr(expr: &spec::Expr) -> Option<CatalogPartitionField> {
    let join_parts = |name: &spec::ObjectName| -> Option<String> {
        if name.parts().is_empty() {
            None
        } else {
            Some(
                name.parts()
                    .iter()
                    .map(|p| p.as_ref())
                    .collect::<Vec<_>>()
                    .join("."),
            )
        }
    };
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => {
            join_parts(name).map(|column| CatalogPartitionField {
                column,
                transform: None,
            })
        }
        spec::Expr::UnresolvedFunction(func) => {
            let fn_name = func
                .function_name
                .parts()
                .last()?
                .as_ref()
                .to_ascii_lowercase();
            let extract_col = |e: &spec::Expr| match e {
                spec::Expr::UnresolvedAttribute { name, .. } => join_parts(name),
                _ => None,
            };
            let extract_u32 = |e: &spec::Expr| match e {
                spec::Expr::Literal(spec::Literal::Int32 { value: Some(n) }) if *n > 0 => {
                    Some(*n as u32)
                }
                spec::Expr::Literal(spec::Literal::Int64 { value: Some(n) }) if *n > 0 => {
                    Some(*n as u32)
                }
                _ => None,
            };
            match fn_name.as_str() {
                "year" | "years" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.first()?)?,
                    transform: Some(PartitionTransform::Year),
                }),
                "month" | "months" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.first()?)?,
                    transform: Some(PartitionTransform::Month),
                }),
                "day" | "days" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.first()?)?,
                    transform: Some(PartitionTransform::Day),
                }),
                "hour" | "hours" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.first()?)?,
                    transform: Some(PartitionTransform::Hour),
                }),
                "bucket" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.get(1)?)?,
                    transform: Some(PartitionTransform::Bucket(extract_u32(
                        func.arguments.first()?,
                    )?)),
                }),
                "truncate" => Some(CatalogPartitionField {
                    column: extract_col(func.arguments.get(1)?)?,
                    transform: Some(PartitionTransform::Truncate(extract_u32(
                        func.arguments.first()?,
                    )?)),
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

fn extract_literal_string(expr: &spec::Expr) -> Option<String> {
    match expr {
        spec::Expr::Literal(spec::Literal::Utf8 { value: Some(s) }) => Some(s.clone()),
        spec::Expr::Literal(spec::Literal::Int64 { value: Some(n) }) => Some(n.to_string()),
        spec::Expr::Literal(spec::Literal::Int32 { value: Some(n) }) => Some(n.to_string()),
        spec::Expr::Literal(spec::Literal::Boolean { value: Some(b) }) => Some(b.to_string()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Lazy Temporary View Creation (native TemporaryViewPlan::Unified, zero MemTable)
// ---------------------------------------------------------------------------

fn has_time_travel_option_pairs(options: &[(String, String)]) -> bool {
    options.iter().any(|(k, v)| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "versionasof" | "version_as_of" | "timestampasof" | "timestamp_as_of"
        ) && !v.trim().is_empty()
    })
}

fn has_cdf_option_pairs(options: &[(String, String)]) -> bool {
    options.iter().any(|(k, v)| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "readchangefeed" | "read_change_feed"
        ) && matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1")
    })
}

async fn capture_live_catalog_table_source(
    context: &SessionContext,
    config: &ServicePlanConfig,
    manager: &CatalogManager,
    fqn: &[String],
    format_required: Option<String>,
    options: &[(String, String)],
    is_global: bool,
) -> Option<UnifiedViewCapturedSource> {
    let request = ResolveLakehouseTableRequest {
        catalog_table: fqn.to_vec(),
        operation: LakehouseOperation::Read,
        requested_format: None,
        options: Vec::new(),
    };
    let (status, resolved) = manager
        .get_catalog_lakehouse_table_or_view(fqn, request)
        .await
        .ok()?;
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
        return None;
    };
    let format = format.to_ascii_lowercase();
    let registry = context.extension::<DataSourceRegistry>().ok()?;
    let data_source = registry.get_data_source(&format).ok()?;
    let catalog_schema = arrow_schema::Schema::new(
        columns
            .iter()
            .map(|column| column.field())
            .collect::<Vec<_>>(),
    );
    let lakehouse_table = if let Some(resolved) = resolved {
        let catalog_table = resolved.execution.catalog_table.clone();
        begin_table_access_and_install_credentials(
            context,
            &catalog_table,
            None,
            resolved.execution,
            TableAccessPurpose::DataRead,
            resolved.initial_credentials,
        )
        .await
        .ok()
    } else {
        None
    };
    let source_info = SourceInfo {
        paths: location.into_iter().collect(),
        lakehouse_table,
        schema: Some(catalog_schema.clone()),
        constraints: Default::default(),
        partition_by: partition_by.into_iter().map(|p| p.column).collect(),
        bucket_by: bucket_by.map(Into::into),
        sort_order: sort_by.into_iter().map(Into::into).collect(),
        options: vec![
            OptionLayer::TablePropertyList { items: properties },
            OptionLayer::OptionList {
                items: options.to_vec(),
            },
        ],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let schema = match data_source
        .create_source(&context.state(), source_info)
        .await
    {
        Ok(provider) => provider.schema(),
        Err(_) => Arc::new(catalog_schema),
    };
    let session_catalog = if is_global
        && let Some(catalog_name) = fqn.first()
        && let Ok(Some(provider)) = manager.session_local_catalog_provider(catalog_name)
    {
        Some(Arc::new(provider) as Arc<dyn std::any::Any + Send + Sync>)
    } else {
        None
    };
    Some(UnifiedViewCapturedSource {
        table_name: Some(fqn.to_vec()),
        format_required,
        paths: Vec::new(),
        options: options.to_vec(),
        schema,
        read_case_sensitive: config.case_sensitive,
        session_catalog,
    })
}

async fn capture_live_lake_path_source(
    context: &SessionContext,
    config: &ServicePlanConfig,
    format: &str,
    paths: &[String],
    options: &[(String, String)],
) -> Option<UnifiedViewCapturedSource> {
    let registry = context.extension::<DataSourceRegistry>().ok()?;
    let format_lower = format.to_ascii_lowercase();
    if registry.get_lake_source(&format_lower).is_err() {
        return None;
    }
    let data_source = registry.get_data_source(&format_lower).ok()?;
    let source_info = SourceInfo {
        paths: paths.to_vec(),
        lakehouse_table: None,
        schema: None,
        constraints: Default::default(),
        partition_by: Vec::new(),
        bucket_by: None,
        sort_order: Vec::new(),
        options: vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let provider = data_source
        .create_source(&context.state(), source_info)
        .await
        .ok()?;
    Some(UnifiedViewCapturedSource {
        table_name: None,
        format_required: Some(format_lower),
        paths: paths.to_vec(),
        options: options.to_vec(),
        schema: provider.schema(),
        read_case_sensitive: config.case_sensitive,
        session_catalog: None,
    })
}

fn looks_like_url_str(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    })
}

fn inline_temp_views_in_expr<'a>(
    context: &'a SessionContext,
    config: &'a ServicePlanConfig,
    manager: &'a CatalogManager,
    expr: spec::Expr,
    is_global: bool,
    captured: &'a mut Vec<UnifiedViewCapturedSource>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = spec::Expr> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            spec::Expr::ScalarSubquery { subquery } => spec::Expr::ScalarSubquery {
                subquery: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *subquery, is_global, captured,
                    )
                    .await,
                ),
            },
            spec::Expr::Exists { subquery, negated } => spec::Expr::Exists {
                subquery: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *subquery, is_global, captured,
                    )
                    .await,
                ),
                negated,
            },
            spec::Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => spec::Expr::InSubquery {
                expr: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *expr, is_global, captured)
                        .await,
                ),
                subquery: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *subquery, is_global, captured,
                    )
                    .await,
                ),
                negated,
            },
            spec::Expr::UnresolvedFunction(mut f) => {
                let mut new_args = Vec::with_capacity(f.arguments.len());
                for arg in f.arguments {
                    new_args.push(
                        inline_temp_views_in_expr(
                            context, config, manager, arg, is_global, captured,
                        )
                        .await,
                    );
                }
                f.arguments = new_args;
                let mut new_named = Vec::with_capacity(f.named_arguments.len());
                for (k, v) in f.named_arguments {
                    new_named.push((
                        k,
                        inline_temp_views_in_expr(context, config, manager, v, is_global, captured)
                            .await,
                    ));
                }
                f.named_arguments = new_named;
                if let Some(filter) = f.filter {
                    f.filter = Some(Box::new(
                        inline_temp_views_in_expr(
                            context, config, manager, *filter, is_global, captured,
                        )
                        .await,
                    ));
                }
                spec::Expr::UnresolvedFunction(f)
            }
            spec::Expr::Alias {
                expr,
                name,
                metadata,
            } => spec::Expr::Alias {
                expr: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *expr, is_global, captured)
                        .await,
                ),
                name,
                metadata,
            },
            spec::Expr::Cast {
                expr,
                cast_to_type,
                naming,
                is_try,
            } => spec::Expr::Cast {
                expr: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *expr, is_global, captured)
                        .await,
                ),
                cast_to_type,
                naming,
                is_try,
            },
            spec::Expr::IsNull(e) => spec::Expr::IsNull(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::IsNotNull(e) => spec::Expr::IsNotNull(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::IsTrue(e) => spec::Expr::IsTrue(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::IsNotTrue(e) => spec::Expr::IsNotTrue(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::IsFalse(e) => spec::Expr::IsFalse(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::IsNotFalse(e) => spec::Expr::IsNotFalse(Box::new(
                inline_temp_views_in_expr(context, config, manager, *e, is_global, captured).await,
            )),
            spec::Expr::InList {
                expr,
                list,
                negated,
            } => {
                let expr = Box::new(
                    inline_temp_views_in_expr(context, config, manager, *expr, is_global, captured)
                        .await,
                );
                let mut new_list = Vec::with_capacity(list.len());
                for item in list {
                    new_list.push(
                        inline_temp_views_in_expr(
                            context, config, manager, item, is_global, captured,
                        )
                        .await,
                    );
                }
                spec::Expr::InList {
                    expr,
                    list: new_list,
                    negated,
                }
            }
            spec::Expr::Between {
                expr,
                negated,
                low,
                high,
            } => spec::Expr::Between {
                expr: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *expr, is_global, captured)
                        .await,
                ),
                negated,
                low: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *low, is_global, captured)
                        .await,
                ),
                high: Box::new(
                    inline_temp_views_in_expr(context, config, manager, *high, is_global, captured)
                        .await,
                ),
            },
            spec::Expr::Window {
                window_function,
                window,
            } => spec::Expr::Window {
                window_function: Box::new(
                    inline_temp_views_in_expr(
                        context,
                        config,
                        manager,
                        *window_function,
                        is_global,
                        captured,
                    )
                    .await,
                ),
                window,
            },
            other => other,
        }
    })
}

/// Replaces direct references to existing temporary views in `query` with their stored
/// definitions so nested/replaced views keep the inner view definition they were created with
/// without quadratic lookup round-trips. Base catalog tables remain live references, and their
/// initial schemas are captured for whole-schema compatibility validation on read.
fn inline_temp_views_in_query<'a>(
    context: &'a SessionContext,
    config: &'a ServicePlanConfig,
    manager: &'a CatalogManager,
    mut query: spec::QueryPlan,
    is_global: bool,
    captured: &'a mut Vec<UnifiedViewCapturedSource>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = spec::QueryPlan> + Send + 'a>> {
    Box::pin(async move {
        let plan_id = query.plan_id;
        query.node = match query.node {
            spec::QueryNode::Read {
                read_type: spec::ReadType::NamedTable(ref nt),
                is_streaming,
            } => {
                let parts: Vec<String> = nt.name.clone().into();
                if nt.temporal.is_none()
                    && nt.sample.is_none()
                    && nt.options.is_empty()
                    && let Ok(Some(status)) = manager.find_temporary_view(&parts).await
                {
                    let stored = match status.kind {
                        TableKind::TemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    plan,
                                    captured_sources,
                                    ..
                                },
                            ..
                        }
                        | TableKind::GlobalTemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    plan,
                                    captured_sources,
                                    ..
                                },
                            ..
                        } => Some((plan, captured_sources)),
                        _ => None,
                    };
                    if let Some((plan, inner_sources)) = stored
                        && let spec::Plan::Query(inner_q) = plan.as_ref()
                    {
                        for mut src in inner_sources {
                            if is_global
                                && src.session_catalog.is_none()
                                && let Some(cat_name) =
                                    src.table_name.as_ref().and_then(|n| n.first())
                                && let Ok(Some(provider)) =
                                    manager.session_local_catalog_provider(cat_name)
                            {
                                src.session_catalog = Some(
                                    Arc::new(provider) as Arc<dyn std::any::Any + Send + Sync>
                                );
                            }
                            captured.push(src);
                        }
                        let leaf = nt
                            .name
                            .parts()
                            .last()
                            .cloned()
                            .unwrap_or_else(|| spec::Identifier::from("view"));
                        let unwrapped_inner = match &inner_q.node {
                            spec::QueryNode::SubqueryAlias { input, .. } => input.as_ref().clone(),
                            _ => inner_q.clone(),
                        };
                        return spec::QueryPlan {
                            node: spec::QueryNode::SubqueryAlias {
                                input: Box::new(unwrapped_inner),
                                alias: leaf,
                                qualifier: Vec::new(),
                            },
                            plan_id,
                        };
                    }
                }
                let mut nt_cloned = nt.clone();
                let is_pinned = nt.temporal.is_some() || has_time_travel_option_pairs(&nt.options);
                // Check `<format>.<path>` lakehouse path syntax.
                if let [fmt_part, path_part] = parts.as_slice()
                    && let Ok(registry) = context.extension::<DataSourceRegistry>()
                    && registry
                        .get_lake_source(&fmt_part.to_ascii_lowercase())
                        .is_ok()
                {
                    if !is_pinned
                        && !has_cdf_option_pairs(&nt.options)
                        && let Some(src) = capture_live_lake_path_source(
                            context,
                            config,
                            fmt_part,
                            std::slice::from_ref(path_part),
                            &nt.options,
                        )
                        .await
                    {
                        captured.push(src);
                    }
                } else if manager.get_table_or_view(&parts).await.is_ok()
                    && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&parts)
                {
                    // Qualify catalog tables/views with the active database at view-creation time
                    // so subsequent `USE <other_db>` does not rebind the view to another database.
                    if parts.len() <= 2 {
                        nt_cloned.name = spec::ObjectName::from(fqn.clone());
                    }
                    if !is_pinned
                        && !has_cdf_option_pairs(&nt.options)
                        && let Some(src) = capture_live_catalog_table_source(
                            context,
                            config,
                            manager,
                            &fqn,
                            None,
                            &nt.options,
                            is_global,
                        )
                        .await
                    {
                        captured.push(src);
                    }
                }
                spec::QueryNode::Read {
                    read_type: spec::ReadType::NamedTable(nt_cloned),
                    is_streaming,
                }
            }
            spec::QueryNode::Read {
                read_type: spec::ReadType::DataSource(mut ds),
                is_streaming,
            } => {
                let format = ds
                    .format
                    .clone()
                    .unwrap_or_else(|| config.default_table_file_format.clone())
                    .to_ascii_lowercase();
                let is_pinned = has_time_travel_option_pairs(&ds.options);
                let mut paths = ds.paths.clone();
                if paths.is_empty()
                    && let Some((_, p)) = ds
                        .options
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                {
                    paths.push(p.clone());
                }
                if format == "iceberg"
                    && let [path] = paths.as_slice()
                    && !path.contains(['/', '\\'])
                    && !looks_like_url_str(path)
                    && let Ok(ast_name) = sail_sql_analyzer::parser::parse_object_name(path)
                    && let Ok(spec_name) =
                        sail_sql_analyzer::expression::from_ast_object_name(ast_name)
                {
                    let name_parts: Vec<String> = spec_name
                        .parts()
                        .iter()
                        .map(|p| p.as_ref().to_string())
                        .collect();
                    if manager.get_table_or_view(&name_parts).await.is_ok()
                        && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&name_parts)
                    {
                        if name_parts.len() <= 2 {
                            let qualified = fqn
                                .iter()
                                .map(|part| sail_catalog::utils::quote_name_if_needed(part))
                                .collect::<Vec<_>>()
                                .join(".");
                            ds.paths = vec![qualified];
                            ds.options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
                        }
                        if !is_pinned
                            && !has_cdf_option_pairs(&ds.options)
                            && let Some(src) = capture_live_catalog_table_source(
                                context,
                                config,
                                manager,
                                &fqn,
                                Some(format.clone()),
                                &ds.options,
                                is_global,
                            )
                            .await
                        {
                            captured.push(src);
                        }
                    }
                } else if !is_pinned && !has_cdf_option_pairs(&ds.options) && !paths.is_empty() {
                    let non_path_opts: Vec<(String, String)> = ds
                        .options
                        .iter()
                        .filter(|(k, _)| !k.eq_ignore_ascii_case("path"))
                        .cloned()
                        .collect();
                    if let Some(src) = capture_live_lake_path_source(
                        context,
                        config,
                        &format,
                        &paths,
                        &non_path_opts,
                    )
                    .await
                    {
                        captured.push(src);
                    }
                }
                spec::QueryNode::Read {
                    read_type: spec::ReadType::DataSource(ds),
                    is_streaming,
                }
            }
            spec::QueryNode::Project { input, expressions } => {
                let input = match input {
                    Some(child) => Some(Box::new(
                        inline_temp_views_in_query(
                            context, config, manager, *child, is_global, captured,
                        )
                        .await,
                    )),
                    None => None,
                };
                let mut new_exprs = Vec::with_capacity(expressions.len());
                for expr in expressions {
                    new_exprs.push(
                        inline_temp_views_in_expr(
                            context, config, manager, expr, is_global, captured,
                        )
                        .await,
                    );
                }
                spec::QueryNode::Project {
                    input,
                    expressions: new_exprs,
                }
            }
            spec::QueryNode::Filter { input, condition } => {
                let input = Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                );
                let condition = inline_temp_views_in_expr(
                    context, config, manager, condition, is_global, captured,
                )
                .await;
                spec::QueryNode::Filter { input, condition }
            }
            spec::QueryNode::SubqueryAlias {
                input,
                alias,
                qualifier,
            } => spec::QueryNode::SubqueryAlias {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                alias,
                qualifier,
            },
            spec::QueryNode::TableAlias {
                input,
                name,
                columns,
            } => spec::QueryNode::TableAlias {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                name,
                columns,
            },
            spec::QueryNode::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } => spec::QueryNode::WithParameters {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                positional_arguments,
                named_arguments,
            },
            spec::QueryNode::Join(mut join) => {
                join.left = Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *join.left, is_global, captured,
                    )
                    .await,
                );
                join.right = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *join.right,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::Join(join)
            }
            spec::QueryNode::SetOperation(mut set_op) => {
                set_op.left = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *set_op.left,
                        is_global,
                        captured,
                    )
                    .await,
                );
                set_op.right = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *set_op.right,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::SetOperation(set_op)
            }
            spec::QueryNode::Aggregate(mut agg) => {
                agg.input = Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *agg.input, is_global, captured,
                    )
                    .await,
                );
                spec::QueryNode::Aggregate(agg)
            }
            spec::QueryNode::Sort {
                input,
                order,
                is_global: sort_global,
            } => spec::QueryNode::Sort {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                order,
                is_global: sort_global,
            },
            spec::QueryNode::Limit { input, skip, limit } => spec::QueryNode::Limit {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                skip,
                limit,
            },
            spec::QueryNode::Tail { input, limit } => spec::QueryNode::Tail {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                limit,
            },
            spec::QueryNode::WithColumns { input, aliases } => spec::QueryNode::WithColumns {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                aliases,
            },
            spec::QueryNode::WithColumnsRenamed {
                input,
                rename_columns_map,
            } => spec::QueryNode::WithColumnsRenamed {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                rename_columns_map,
            },
            spec::QueryNode::Drop {
                input,
                columns,
                column_names,
            } => spec::QueryNode::Drop {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                columns,
                column_names,
            },
            spec::QueryNode::Deduplicate(mut dedup) => {
                dedup.input = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *dedup.input,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::Deduplicate(dedup)
            }
            spec::QueryNode::Sample(mut sample) => {
                sample.input = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *sample.input,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::Sample(sample)
            }
            spec::QueryNode::TableSample { input, sample } => spec::QueryNode::TableSample {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                sample,
            },
            spec::QueryNode::Repartition {
                input,
                num_partitions,
                shuffle,
            } => spec::QueryNode::Repartition {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                num_partitions,
                shuffle,
            },
            spec::QueryNode::RepartitionByExpression {
                input,
                partition_expressions,
                num_partitions,
            } => spec::QueryNode::RepartitionByExpression {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                partition_expressions,
                num_partitions,
            },
            spec::QueryNode::ToDf {
                input,
                column_names,
            } => spec::QueryNode::ToDf {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                column_names,
            },
            spec::QueryNode::Hint {
                input,
                name,
                parameters,
            } => spec::QueryNode::Hint {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                name,
                parameters,
            },
            spec::QueryNode::NamedWindows { input, windows } => spec::QueryNode::NamedWindows {
                input: Box::new(
                    inline_temp_views_in_query(
                        context, config, manager, *input, is_global, captured,
                    )
                    .await,
                ),
                windows,
            },
            spec::QueryNode::Pivot(mut pivot) => {
                pivot.input = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *pivot.input,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::Pivot(pivot)
            }
            spec::QueryNode::Unpivot(mut unpivot) => {
                unpivot.input = Box::new(
                    inline_temp_views_in_query(
                        context,
                        config,
                        manager,
                        *unpivot.input,
                        is_global,
                        captured,
                    )
                    .await,
                );
                spec::QueryNode::Unpivot(unpivot)
            }
            spec::QueryNode::LateralView {
                input,
                function,
                arguments,
                named_arguments,
                table_alias,
                column_aliases,
                outer,
            } => {
                let input = match input {
                    Some(child) => Some(Box::new(
                        inline_temp_views_in_query(
                            context, config, manager, *child, is_global, captured,
                        )
                        .await,
                    )),
                    None => None,
                };
                spec::QueryNode::LateralView {
                    input,
                    function,
                    arguments,
                    named_arguments,
                    table_alias,
                    column_aliases,
                    outer,
                }
            }
            spec::QueryNode::WithCtes {
                input,
                recursive,
                ctes,
            } => {
                let mut new_ctes = Vec::with_capacity(ctes.len());
                for (name, cte) in ctes {
                    new_ctes.push((
                        name,
                        inline_temp_views_in_query(
                            context, config, manager, cte, is_global, captured,
                        )
                        .await,
                    ));
                }
                spec::QueryNode::WithCtes {
                    input: Box::new(
                        inline_temp_views_in_query(
                            context, config, manager, *input, is_global, captured,
                        )
                        .await,
                    ),
                    recursive,
                    ctes: new_ctes,
                }
            }
            spec::QueryNode::WithRelations { root, references } => {
                let mut new_refs = Vec::with_capacity(references.len());
                for r in references {
                    new_refs.push(
                        inline_temp_views_in_query(
                            context, config, manager, r, is_global, captured,
                        )
                        .await,
                    );
                }
                spec::QueryNode::WithRelations {
                    root: Box::new(
                        inline_temp_views_in_query(
                            context, config, manager, *root, is_global, captured,
                        )
                        .await,
                    ),
                    references: new_refs,
                }
            }
            other => other,
        };
        query
    })
}

fn query_may_change_output_columns(query: &spec::QueryPlan) -> bool {
    match &query.node {
        spec::QueryNode::Read { .. } => true,
        spec::QueryNode::Project { expressions, .. } => expressions
            .iter()
            .any(|e| matches!(e, spec::Expr::UnresolvedStar { .. })),
        spec::QueryNode::Filter { input, .. }
        | spec::QueryNode::SubqueryAlias { input, .. }
        | spec::QueryNode::TableAlias { input, .. }
        | spec::QueryNode::WithParameters { input, .. }
        | spec::QueryNode::Sort { input, .. }
        | spec::QueryNode::Limit { input, .. }
        | spec::QueryNode::Tail { input, .. }
        | spec::QueryNode::Hint { input, .. }
        | spec::QueryNode::NamedWindows { input, .. }
        | spec::QueryNode::Repartition { input, .. }
        | spec::QueryNode::RepartitionByExpression { input, .. }
        | spec::QueryNode::TableSample { input, .. }
        | spec::QueryNode::WithCtes { input, .. } => query_may_change_output_columns(input),
        spec::QueryNode::Sample(sample) => query_may_change_output_columns(&sample.input),
        spec::QueryNode::Deduplicate(dedup) => query_may_change_output_columns(&dedup.input),
        spec::QueryNode::WithRelations { root, .. } => query_may_change_output_columns(root),
        _ => false,
    }
}

fn has_unique_case_insensitive_fields(schema: &arrow_schema::Schema) -> bool {
    let mut seen = std::collections::HashSet::with_capacity(schema.fields().len());
    schema
        .fields()
        .iter()
        .all(|f| seen.insert(f.name().to_ascii_lowercase()))
}

struct CreateTempViewBuilder {
    view_name: String,
    is_global: bool,
    definition: spec::TemporaryViewDefinition,
    captured_sources: Vec<UnifiedViewCapturedSource>,
    source: Option<TemporaryViewSource>,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTempViewBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "CreateTemporaryView requires one input plan".to_string(),
            ));
        };
        let orig_schema = input.schema();
        let (schema, column_options) = if let Some(cols) = &self.definition.columns {
            if cols.len() != orig_schema.fields().len() {
                return Err(PlanBackendError::Unsupported(format!(
                    "temporary view column count ({}) does not match input schema ({})",
                    cols.len(),
                    orig_schema.fields().len()
                )));
            }
            let renamed_fields: Vec<Arc<arrow_schema::Field>> = orig_schema
                .fields()
                .iter()
                .zip(cols.iter())
                .map(|(f, c)| Arc::new(f.as_ref().clone().with_name(c.name.clone())))
                .collect();
            let renamed_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                renamed_fields,
                orig_schema.metadata().clone(),
            ));
            let col_opts = cols
                .iter()
                .map(|c| CreateTemporaryViewColumnOptions {
                    comment: c.comment.clone(),
                })
                .collect();
            (renamed_schema, col_opts)
        } else {
            (Arc::clone(&orig_schema), Vec::new())
        };
        let stored_query = if !orig_schema.fields().is_empty()
            && has_unique_case_insensitive_fields(orig_schema.as_ref())
            && (query_may_change_output_columns(&self.definition.input)
                || !self.captured_sources.is_empty())
        {
            let expressions = orig_schema
                .fields()
                .iter()
                .zip(schema.fields().iter())
                .map(|(orig_f, out_f)| {
                    let metadata = out_f
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<Vec<_>>();
                    spec::Expr::Alias {
                        expr: Box::new(spec::Expr::UnresolvedAttribute {
                            name: spec::ObjectName::bare(orig_f.name().clone()),
                            plan_id: None,
                            is_metadata_column: false,
                        }),
                        name: vec![spec::Identifier::from(out_f.name().clone())],
                        metadata: Some(metadata),
                    }
                })
                .collect();
            spec::QueryPlan::new(spec::QueryNode::Project {
                input: Some(self.definition.input.clone()),
                expressions,
            })
        } else {
            *self.definition.input.clone()
        };
        let plan = Arc::new(spec::Plan::Query(stored_query));
        Ok(Arc::new(CreateUnifiedTempViewExec::new(
            self.view_name.clone(),
            self.is_global,
            plan,
            schema,
            self.captured_sources.clone(),
            column_options,
            self.definition.if_not_exists,
            self.definition.replace,
            self.definition.comment.clone(),
            self.definition.properties.clone(),
            self.source.clone(),
        )))
    }
}

#[derive(Debug)]
struct CreateUnifiedTempViewExec {
    view_name: String,
    is_global: bool,
    plan: Arc<spec::Plan>,
    view_schema: Arc<arrow_schema::Schema>,
    captured_sources: Vec<UnifiedViewCapturedSource>,
    columns: Vec<CreateTemporaryViewColumnOptions>,
    if_not_exists: bool,
    replace: bool,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    source: Option<TemporaryViewSource>,
    output_schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl CreateUnifiedTempViewExec {
    #[expect(clippy::too_many_arguments)]
    fn new(
        view_name: String,
        is_global: bool,
        plan: Arc<spec::Plan>,
        view_schema: Arc<arrow_schema::Schema>,
        captured_sources: Vec<UnifiedViewCapturedSource>,
        columns: Vec<CreateTemporaryViewColumnOptions>,
        if_not_exists: bool,
        replace: bool,
        comment: Option<String>,
        properties: Vec<(String, String)>,
        source: Option<TemporaryViewSource>,
    ) -> Self {
        let output_schema = bool_result_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            view_name,
            is_global,
            plan,
            view_schema,
            captured_sources,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
            source,
            output_schema,
            plan_properties,
        }
    }
}

impl DisplayAs for CreateUnifiedTempViewExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "CreateUnifiedTempViewExec: {} (global={})",
            self.view_name, self.is_global
        )
    }
}

impl ExecutionPlan for CreateUnifiedTempViewExec {
    fn name(&self) -> &str {
        "CreateUnifiedTempViewExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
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
        let view_name = self.view_name.clone();
        let is_global = self.is_global;
        let options = CreateTemporaryViewOptions {
            input: TemporaryViewPlan::Unified {
                plan: Arc::clone(&self.plan),
                schema: Arc::clone(&self.view_schema),
                captured_sources: self.captured_sources.clone(),
            },
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment.clone(),
            properties: self.properties.clone(),
            source: self.source.clone(),
        };
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let manager = context.extension::<CatalogManager>()?;
            if is_global {
                manager
                    .create_global_temporary_view(&view_name, options)
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            } else {
                manager
                    .create_temporary_view(&view_name, options)
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            }
            let batch = RecordBatch::try_new(
                output_schema,
                vec![Arc::new(BooleanArray::from(vec![true]))],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

// ---------------------------------------------------------------------------
// Lazy Python UDF / UDTF Registration (zero side effects during analysis/EXPLAIN)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PythonFunctionDescriptor {
    name: String,
    python_version: String,
    eval_type: spec::PySparkUdfType,
    command: Vec<u8>,
    output_type: Option<arrow_schema::DataType>,
    deterministic: bool,
}

fn build_python_udf_descriptor(
    function: &spec::CommonInlineUserDefinedFunction,
) -> PlanServiceResult<PythonFunctionDescriptor> {
    let function_name: String = function.function_name.clone().into();
    let function_name = function_name.to_ascii_lowercase();
    let spec::FunctionDefinition::PythonUdf {
        output_type,
        eval_type,
        command,
        python_version,
        ..
    } = &function.function
    else {
        return Err(PlanServiceError::Unsupported(format!(
            "unsupported function definition for {function_name}"
        )));
    };
    let arrow_output_type = spec_data_type_to_arrow(output_type)?;
    Ok(PythonFunctionDescriptor {
        name: function_name,
        python_version: python_version.clone(),
        eval_type: *eval_type,
        command: command.clone(),
        output_type: Some(arrow_output_type),
        deterministic: function.deterministic,
    })
}

fn build_python_udtf_descriptor(
    function: &spec::CommonInlineUserDefinedTableFunction,
) -> PlanServiceResult<PythonFunctionDescriptor> {
    let function_name: String = function.function_name.clone().into();
    let function_name = function_name.to_ascii_lowercase();
    let spec::TableFunctionDefinition::PythonUdtf {
        return_type,
        eval_type,
        command,
        python_version,
    } = &function.function;
    let arrow_return_type = return_type
        .as_ref()
        .map(spec_data_type_to_arrow)
        .transpose()?;
    Ok(PythonFunctionDescriptor {
        name: function_name,
        python_version: python_version.clone(),
        eval_type: *eval_type,
        command: command.clone(),
        output_type: arrow_return_type,
        deterministic: function.deterministic,
    })
}

struct RegisterPythonFunctionBuilder {
    udf: PythonFunctionDescriptor,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for RegisterPythonFunctionBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let manager = state
            .extension::<CatalogManager>()
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        let udf = PySparkUnresolvedUDF::new(
            self.udf.name.clone(),
            self.udf.python_version.clone(),
            self.udf.eval_type,
            self.udf.command.clone(),
            self.udf.output_type.clone(),
            self.udf.deterministic,
        );
        let tracked = manager
            .track_function(datafusion_expr::ScalarUDF::from(udf))
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        Ok(Arc::new(CatalogCommandExec::new(
            CatalogCommand::RegisterFunction { udf: tracked },
            Arc::clone(&self.schema),
        )))
    }
}

// ---------------------------------------------------------------------------
// Lazy SHOW TBLPROPERTIES and CREATE TABLE LIKE
// ---------------------------------------------------------------------------

async fn resolve_show_partitions(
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
    let table_parts: Vec<String> = table.clone().into();
    let is_path_table = matches!(
        table_parts.as_slice(),
        [fmt, path]
            if fmt.eq_ignore_ascii_case("delta")
                && (std::path::Path::new(path).is_absolute() || path.contains("://"))
    );
    let (format, partition_by) = if is_path_table {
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
        (fmt, parts)
    } else {
        let manager = context.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(&table_parts).await?;
        match status.kind {
            TableKind::Table {
                format,
                location,
                partition_by,
                properties,
                ..
            } => {
                let fmt = format.to_ascii_lowercase();
                let mut parts: Vec<String> = partition_by.into_iter().map(|p| p.column).collect();
                if fmt == "delta"
                    && let Some(loc) = location
                {
                    let lakehouse_table =
                        resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
                            .await;
                    if let Some((_, inferred_parts, _)) = infer_lake_path_metadata_with_ctx(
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
                    }
                }
                (fmt, parts)
            }
            _ => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "SHOW PARTITIONS requires a table: {}",
                    table_parts.join(".")
                )));
            }
        }
    };
    if !format.eq_ignore_ascii_case("delta") {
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
    let mut filters = Vec::new();
    for (col_id, val_opt) in partition {
        let col_name = col_id.as_ref().to_string();
        let Some(matched_part) = partition_by.iter().find(|p| {
            if config.case_sensitive {
                *p == &col_name
            } else {
                p.eq_ignore_ascii_case(&col_name)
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
        let Some(val_expr) = val_opt else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{col_name}`"
            )));
        };
        let col_expr = spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::bare(matched_part.clone()),
            plan_id: None,
            is_metadata_column: false,
        };
        filters.push(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare("<=>"),
            arguments: vec![col_expr, val_expr.clone()],
            named_arguments: Vec::new(),
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        }));
    }
    let mut query = spec::QueryPlan::new(spec::QueryNode::Read {
        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
            name: table.clone(),
            temporal: None,
            sample: None,
            options: Vec::new(),
        })),
        is_streaming: false,
    });
    if let Some(pred) = filters.into_iter().reduce(|acc, next| {
        spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare("and"),
            arguments: vec![acc, next],
            named_arguments: Vec::new(),
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        })
    }) {
        query = spec::QueryPlan::new(spec::QueryNode::Filter {
            input: Box::new(query),
            condition: pred,
        });
    }
    let proj_exprs: Vec<spec::Expr> = partition_by
        .iter()
        .map(|col| spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::bare(col.clone()),
            plan_id: None,
            is_metadata_column: false,
        })
        .collect();
    query = spec::QueryPlan::new(spec::QueryNode::Project {
        input: Some(Box::new(query)),
        expressions: proj_exprs,
    });
    query = spec::QueryPlan::new(spec::QueryNode::Deduplicate(spec::Deduplicate {
        input: Box::new(query),
        column_names: Vec::new(),
        all_columns_as_keys: true,
        within_watermark: false,
    }));
    let compiled = Box::pin(crate::compile::compile_spec(
        context,
        config,
        Arc::clone(&kernels),
        &spec::Plan::Query(query),
    ))
    .await?;
    let output_schema = Arc::clone(compiled.admitted.output_schema());
    let plan =
        sail_plan_backend::datafusion::build_execution_plan(&compiled.admitted, &context.state())
            .await?;
    Ok((
        output_schema,
        CommandEffect::ReadOnly,
        Arc::new(StaticExecutionPlanBuilder { plan }),
    ))
}

struct StaticExecutionPlanBuilder {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl PinnedPlanBuilder for StaticExecutionPlanBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::clone(&self.plan))
    }
}

struct ShowTablePropertiesBuilder {
    context: SessionContext,
    table: Vec<String>,
    property: Option<String>,
    case_sensitive: bool,
    property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for ShowTablePropertiesBuilder {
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
    property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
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
        property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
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
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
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
                    if (fmt.eq_ignore_ascii_case("delta")
                        || fmt.eq_ignore_ascii_case("iceberg"))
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
                    } if format.eq_ignore_ascii_case("delta")
                        || format.eq_ignore_ascii_case("iceberg") =>
                    {
                        let fmt = format.to_ascii_lowercase();
                        let lakehouse_table =
                            resolve_write_lakehouse_table(&session_ctx, manager.as_ref(), &table)
                                .await;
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
                .filter(|(k, _)| {
                    sail_common_datafusion::catalog::display::is_user_table_property(k)
                })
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

struct CreateTableLikeBuilder {
    context: SessionContext,
    table: spec::ObjectName,
    source: spec::ObjectName,
    definition: spec::TableDefinition,
    config: ServicePlanConfig,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTableLikeBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(CreateTableLikeExec::new(
            self.context.clone(),
            self.table.clone(),
            self.source.clone(),
            self.definition.clone(),
            self.config.clone(),
        )))
    }
}

struct CreateTableLikeExec {
    session_ctx: SessionContext,
    table: spec::ObjectName,
    source: spec::ObjectName,
    definition: spec::TableDefinition,
    config: ServicePlanConfig,
    output_schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for CreateTableLikeExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateTableLikeExec")
            .field("table", &self.table)
            .field("source", &self.source)
            .finish()
    }
}

impl CreateTableLikeExec {
    fn new(
        session_ctx: SessionContext,
        table: spec::ObjectName,
        source: spec::ObjectName,
        definition: spec::TableDefinition,
        config: ServicePlanConfig,
    ) -> Self {
        let output_schema = bool_result_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            session_ctx,
            table,
            source,
            definition,
            config,
            output_schema,
            plan_properties,
        }
    }
}

impl DisplayAs for CreateTableLikeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CreateTableLikeExec")
    }
}

impl ExecutionPlan for CreateTableLikeExec {
    fn name(&self) -> &str {
        "CreateTableLikeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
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
        let session_ctx = self.session_ctx.clone();
        let table = self.table.clone();
        let source = self.source.clone();
        let definition = self.definition.clone();
        let config = self.config.clone();
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            use sail_common_datafusion::catalog::delta::is_delta_coordinated_property;
            use sail_common_datafusion::catalog::display::is_user_table_property;
            use sail_common_datafusion::datasource::is_lakehouse_format;

            if !definition.columns.is_empty() {
                return Err(DataFusionError::Plan(
                    "Columns cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if !definition.constraints.is_empty() {
                return Err(DataFusionError::Plan(
                    "Constraints cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if !definition.partition_by.is_empty() {
                return Err(DataFusionError::Plan(
                    "PARTITIONED BY cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if matches!(
                definition.mode,
                spec::CreateTableMode::CreateOrReplace | spec::CreateTableMode::Replace
            ) {
                return Err(DataFusionError::Plan(
                    "OR REPLACE is not allowed with CREATE TABLE ... LIKE".to_string(),
                ));
            }

            let manager = context.extension::<CatalogManager>()?;
            let registry = context.extension::<DataSourceRegistry>()?;
            let source_parts: Vec<String> = source.into();
            let source_kind = sail_catalog::command::resolve_table_like_source(
                context.as_ref(),
                manager.as_ref(),
                &source_parts,
                config.case_sensitive,
            )
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

            let format = if let Some(fmt) = definition.file_format.as_ref() {
                let raw = table_file_format_string(Some(fmt), &config.default_table_file_format);
                let target_fqn = manager
                    .resolve_fully_qualified_object_name(table.parts())
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                if let Some(catalog) = target_fqn.first()
                    && manager
                        .session_local_catalog_provider(catalog)
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?
                        .is_some()
                {
                    let ds = registry.get_data_source(&raw)?;
                    ds.name().to_string()
                } else {
                    registry
                        .get_data_source_if_registered(&raw)?
                        .map(|ds| ds.name().to_string())
                        .unwrap_or(raw)
                }
            } else if let Some(source_format) = source_kind.format() {
                registry
                    .get_data_source_if_registered(source_format)?
                    .map(|ds| ds.name().to_string())
                    .unwrap_or_else(|| source_format.to_ascii_lowercase())
            } else {
                config.default_table_file_format.to_ascii_lowercase()
            };

            let mut inherited_properties = Vec::new();
            let mut comment = definition.comment;
            let (
                source_columns,
                source_constraints,
                source_partition_by,
                source_sort_by,
                source_bucket_by,
            ) = match source_kind {
                TableKind::Table {
                    columns,
                    constraints,
                    format: source_format,
                    partition_by,
                    sort_by,
                    bucket_by,
                    properties: source_properties,
                    comment: source_comment,
                    ..
                } => {
                    if format.eq_ignore_ascii_case("delta")
                        && (source_format.eq_ignore_ascii_case("delta")
                            || !is_lakehouse_format(&source_format))
                    {
                        comment = comment.or(source_comment);
                        inherited_properties = source_properties;
                        inherited_properties.retain(|(key, _)| {
                            !key.starts_with("option.")
                                && !key.starts_with("__sail.")
                                && !key.eq_ignore_ascii_case("path")
                                && is_user_table_property(key)
                                && !is_delta_coordinated_property(key)
                                && !definition
                                    .properties
                                    .iter()
                                    .any(|(k, _)| k.eq_ignore_ascii_case(key))
                        });
                    } else if let Some(target_ds) =
                        registry.get_data_source_if_registered(&format)?
                        && let Some(source_ds) =
                            registry.get_data_source_if_registered(&source_format)?
                    {
                        inherited_properties = source_properties;
                        inherited_properties.retain(|(key, _)| {
                            sail_data_source::options::is_file_table_option(source_ds.name(), key)
                                && sail_data_source::options::is_file_table_option(
                                    target_ds.name(),
                                    key,
                                )
                                && !definition.options.iter().any(|(k, _)| {
                                    key.strip_prefix("option.")
                                        .is_some_and(|opt| opt.eq_ignore_ascii_case(k))
                                })
                        });
                    }
                    (columns, constraints, partition_by, sort_by, bucket_by)
                }
                TableKind::View { columns, .. }
                | TableKind::TemporaryView { columns, .. }
                | TableKind::GlobalTemporaryView { columns, .. } => {
                    (columns, Vec::new(), Vec::new(), Vec::new(), None)
                }
            };

            let columns: Vec<CreateTableColumnOptions> = source_columns
                .into_iter()
                .map(|c| CreateTableColumnOptions {
                    metadata: c.metadata,
                    name: c.name,
                    data_type: c.data_type,
                    nullable: c.nullable,
                    comment: c.comment,
                    default: c.default,
                    generated_always_as: c.generated_always_as,
                    identity: c.identity,
                })
                .collect();

            let mut properties = inherited_properties;
            properties.extend(definition.properties);
            if let Some(delta_path) = manager
                .delta_table_path(table.parts())
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?
            {
                if definition.location.is_some() {
                    return Err(DataFusionError::Plan(
                        "Cannot specify LOCATION when creating a path-based Delta table"
                            .to_string(),
                    ));
                }
                if !format.eq_ignore_ascii_case("delta") {
                    return Err(DataFusionError::Plan(format!(
                        "Path-based Delta table requires USING DELTA, got `{format}`"
                    )));
                }
                if !source_constraints.is_empty() {
                    return Err(DataFusionError::NotImplemented(
                        "CONSTRAINTS in path-based Delta CREATE TABLE statement".to_string(),
                    ));
                }
                if let Some(c) = comment {
                    properties.push(("comment".to_string(), c));
                }
                let builder = CreateDeltaPathTableBuilder {
                    context: session_ctx.clone(),
                    path: delta_path.to_string(),
                    columns,
                    comment: None,
                    mode: definition.mode,
                    partition_by: source_partition_by,
                    properties,
                    options: definition.options,
                };
                let state = session_ctx.state();
                let writer = builder
                    .build(Vec::new(), &state)
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                let mut stream = execute_stream(writer, Arc::clone(&context))?;
                while stream.try_next().await?.is_some() {}
                let batch = RecordBatch::try_new(
                    output_schema,
                    vec![Arc::new(BooleanArray::from(vec![true]))],
                )?;
                return Ok(batch);
            }
            let is_external = definition.external
                || spec::has_path_or_location(definition.location.as_deref(), &definition.options);
            let (resolved_loc, _reservation) = match definition.location.clone() {
                Some(loc) => (loc, None),
                None => resolve_default_table_location_with_reservation(
                    manager.as_ref(),
                    &config,
                    &table,
                )
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?,
            };
            let location = Some(resolved_loc);

            properties.extend(
                definition
                    .options
                    .into_iter()
                    .map(|(k, v)| (format!("option.{k}"), v)),
            );

            let is_lakehouse = is_lakehouse_format(&format);
            let (target_sort_by, target_bucket_by) = if is_lakehouse {
                (Vec::new(), None)
            } else {
                (source_sort_by, source_bucket_by)
            };
            let table_parts: Vec<String> = table.into();
            let cmd = CatalogCommand::CreateTable {
                table: table_parts,
                options: CreateTableOptions {
                    columns,
                    comment,
                    constraints: source_constraints,
                    location: location.clone(),
                    format,
                    partition_by: source_partition_by,
                    sort_by: target_sort_by,
                    bucket_by: target_bucket_by,
                    cluster_by: None,
                    mode: definition.mode,
                    properties,
                    is_external,
                    is_write_precondition: false,
                },
            };
            cmd.execute(context.as_ref(), manager.as_ref())
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            if !is_lakehouse
                && let Some(loc) = location.as_deref()
                && let Some(fs_path) = loc.strip_prefix("file://")
            {
                let _ = std::fs::create_dir_all(fs_path);
            }
            let batch = RecordBatch::try_new(
                output_schema,
                vec![Arc::new(BooleanArray::from(vec![true]))],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

// ---------------------------------------------------------------------------
// Streaming, Lazy Physical Writes (zero MemTable, zero LogicalPlan, pure EXPLAIN)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
#[expect(clippy::large_enum_variant)]
enum WriteAction {
    Path {
        path: String,
        format: String,
        mode: SinkMode,
        options: Vec<(String, String)>,
        partition_by: Vec<CatalogPartitionField>,
        sql_insert: bool,
    },
    Write(spec::Write),
    WriteTo(spec::WriteTo),
    CreateTableAsSelect {
        table: spec::ObjectName,
        definition: spec::TableDefinition,
    },
    InsertInto {
        table: spec::ObjectName,
        mode: spec::InsertMode,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        source_alias: Option<String>,
    },
}

struct DeferredWriteBuilder {
    action: WriteAction,
    config: ServicePlanConfig,
    context: SessionContext,
    kernels: Arc<dyn FunctionKernels>,
}

struct CreateDeltaPathTableBuilder {
    context: SessionContext,
    path: String,
    columns: Vec<CreateTableColumnOptions>,
    comment: Option<String>,
    mode: spec::CreateTableMode,
    partition_by: Vec<CatalogPartitionField>,
    properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
}

#[async_trait]
impl PinnedPlanBuilder for CreateDeltaPathTableBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let arrow_fields: Vec<arrow_schema::Field> = self
            .columns
            .iter()
            .map(|col| {
                let mut metadata: std::collections::HashMap<String, String> = col
                    .metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if let Some(default) = &col.default {
                    metadata.insert("CURRENT_DEFAULT".to_string(), default.clone());
                }
                if let Some(gen_expr) = &col.generated_always_as {
                    metadata.insert("delta.generationExpression".to_string(), gen_expr.clone());
                }
                if let Some(comment) = &col.comment {
                    metadata.insert("comment".to_string(), comment.clone());
                }
                if let Some(identity) = &col.identity {
                    let identity_meta =
                        sail_common_datafusion::column_features::ColumnFeaturesBuilder::new()
                            .with_identity(identity)
                            .build();
                    metadata.extend(identity_meta);
                }
                arrow_schema::Field::new(col.name.clone(), col.data_type.clone(), col.nullable)
                    .with_metadata(metadata)
            })
            .collect();
        let empty_schema = Arc::new(arrow_schema::Schema::new(arrow_fields));
        let empty_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(empty_schema));
        let sink_mode = match self.mode {
            spec::CreateTableMode::Create => SinkMode::ErrorIfExists,
            spec::CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
            spec::CreateTableMode::Replace | spec::CreateTableMode::CreateOrReplace => {
                SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                    columns: self
                        .columns
                        .iter()
                        .map(LakeSourceCreateTableColumn::from)
                        .collect(),
                    comment: self.comment.clone(),
                    properties: self.properties.clone(),
                    partition_by: self.partition_by.clone(),
                    replace_metadata: true,
                    existing_catalog_schema: None,
                }))
            }
        };
        let mut properties = self.properties.clone();
        if !self.mode.is_replace()
            && let Some(comment) = &self.comment
        {
            properties.push(("comment".to_string(), comment.clone()));
        }
        let writer = build_streaming_writer_metadata_only(
            &self.context,
            state,
            &ServicePlanConfig::default(),
            empty_input,
            "delta".to_string(),
            self.path.clone(),
            sink_mode,
            properties,
            self.options.clone(),
            self.partition_by.clone(),
            None,
            false,
        )
        .await?;
        Ok(writer)
    }
}

#[async_trait]
impl PinnedPlanBuilder for DeferredWriteBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "Write command requires one input plan".to_string(),
            ));
        };
        let direct_serializable = match &self.action {
            WriteAction::Path { .. } | WriteAction::InsertInto { .. } => true,
            WriteAction::Write(write) => matches!(
                write.save_type,
                spec::SaveType::Path(_)
                    | spec::SaveType::Sink
                    | spec::SaveType::Table {
                        save_method: spec::TableSaveMethod::InsertInto,
                        ..
                    }
            ),
            WriteAction::WriteTo(write_to) => matches!(
                write_to.mode,
                spec::WriteToMode::Append
                    | spec::WriteToMode::OverwritePartitions
                    | spec::WriteToMode::Overwrite { .. }
            ),
            WriteAction::CreateTableAsSelect { .. } => false,
        };
        if direct_serializable {
            let task_ctx = self.context.task_ctx();
            let writer = prepare_physical_writer(
                &self.context,
                &task_ctx,
                &self.config,
                Arc::clone(&self.kernels),
                input,
                self.action.clone(),
            )
            .await?;
            return Ok(writer);
        }
        Ok(Arc::new(DeferredWriteExec::new(
            input,
            self.action.clone(),
            self.config.clone(),
            self.context.clone(),
            Arc::clone(&self.kernels),
        )))
    }
}

/// Streams `input` directly into a format `DataSource::create_physical_writer` when executed.
///
/// Building this plan (including for `EXPLAIN`) performs zero catalog mutations, zero storage
/// writes, and zero `MemTable` buffering.
struct DeferredWriteExec {
    input: Arc<dyn ExecutionPlan>,
    action: WriteAction,
    config: ServicePlanConfig,
    context: SessionContext,
    kernels: Arc<dyn FunctionKernels>,
    properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for DeferredWriteExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredWriteExec")
            .field("action", &self.action)
            .finish()
    }
}

fn deferred_write_output_schema(
    action: &WriteAction,
    config: &ServicePlanConfig,
) -> Arc<arrow_schema::Schema> {
    if let WriteAction::CreateTableAsSelect { definition, .. } = action {
        let format = table_file_format_string(
            definition.file_format.as_ref(),
            &config.default_table_file_format,
        );
        if format.eq_ignore_ascii_case("delta") {
            return CommandOutput::Count.schema();
        }
    }
    Arc::new(arrow_schema::Schema::empty())
}

impl DeferredWriteExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        action: WriteAction,
        config: ServicePlanConfig,
        context: SessionContext,
        kernels: Arc<dyn FunctionKernels>,
    ) -> Self {
        let schema = deferred_write_output_schema(&action, &config);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            action,
            config,
            context,
            kernels,
            properties,
        }
    }
}

impl DisplayAs for DeferredWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match &self.action {
            WriteAction::Path { format, .. } => format!("Path({format})"),
            WriteAction::Write(_) => "Write".to_string(),
            WriteAction::WriteTo(_) => "WriteTo".to_string(),
            WriteAction::CreateTableAsSelect { .. } => "CreateTableAsSelect".to_string(),
            WriteAction::InsertInto { .. } => "InsertInto".to_string(),
        };
        write!(f, "DeferredWriteExec: {label}")
    }
}

impl ExecutionPlan for DeferredWriteExec {
    fn name(&self) -> &str {
        "DeferredWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let child = children.into_iter().next().ok_or_else(|| {
            DataFusionError::Plan("DeferredWriteExec requires 1 child".to_string())
        })?;
        Ok(Arc::new(Self::new(
            child,
            self.action.clone(),
            self.config.clone(),
            self.context.clone(),
            Arc::clone(&self.kernels),
        )))
    }

    fn execute(
        &self,
        _partition: usize,
        task_ctx: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let action = self.action.clone();
        let config = self.config.clone();
        let session_ctx = self.context.clone();
        let kernels = Arc::clone(&self.kernels);
        let output_schema = Arc::clone(self.properties.equivalence_properties().schema());
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let writer_plan =
                prepare_physical_writer(&session_ctx, &task_ctx, &config, kernels, input, action)
                    .await?;
            let writer_plan =
                crate::execute::optimize_physical_plan(writer_plan, &session_ctx.state())?;
            let mut writer_stream = if let Ok(job_service) = session_ctx.extension::<JobService>() {
                job_service
                    .runner()
                    .execute(&session_ctx, writer_plan)
                    .await?
            } else {
                execute_stream(writer_plan, task_ctx)?
            };
            if output_schema.fields().is_empty() {
                while writer_stream.try_next().await?.is_some() {}
                Ok(RecordBatch::new_empty(output_schema))
            } else {
                let mut batches = Vec::new();
                while let Some(batch) = writer_stream.try_next().await? {
                    if batch.num_rows() > 0 && batch.schema() == output_schema {
                        batches.push(batch);
                    }
                }
                if batches.is_empty() {
                    Ok(RecordBatch::new_empty(output_schema))
                } else {
                    arrow::compute::concat_batches(&output_schema, &batches)
                        .map_err(DataFusionError::from)
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

fn extract_source_qualifier(plan: &spec::QueryPlan) -> Option<String> {
    match &plan.node {
        spec::QueryNode::WithRelations { root, .. } => extract_source_qualifier(root),
        spec::QueryNode::SubqueryAlias { alias, .. } => Some(alias.as_ref().to_string()),
        spec::QueryNode::TableAlias { name, .. } => Some(name.as_ref().to_string()),
        spec::QueryNode::Read {
            read_type: spec::ReadType::NamedTable(nt),
            ..
        } => nt.name.parts().last().map(|p| p.as_ref().to_string()),
        spec::QueryNode::Project {
            input: Some(child), ..
        }
        | spec::QueryNode::Filter { input: child, .. }
        | spec::QueryNode::Sort { input: child, .. }
        | spec::QueryNode::Limit { input: child, .. }
        | spec::QueryNode::Drop { input: child, .. }
        | spec::QueryNode::Deduplicate(spec::Deduplicate { input: child, .. })
        | spec::QueryNode::Sample(spec::Sample { input: child, .. })
        | spec::QueryNode::WithColumns { input: child, .. }
        | spec::QueryNode::WithColumnsRenamed { input: child, .. }
        | spec::QueryNode::Hint { input: child, .. }
        | spec::QueryNode::Repartition { input: child, .. }
        | spec::QueryNode::RepartitionByExpression { input: child, .. } => {
            extract_source_qualifier(child)
        }
        _ => None,
    }
}

fn find_option_ci<'a>(options: &'a [(String, String)], keys: &[&str]) -> Option<&'a str> {
    options
        .iter()
        .rev()
        .find(|(k, _)| keys.iter().any(|key| k.eq_ignore_ascii_case(key)))
        .map(|(_, v)| v.as_str())
}

fn has_replace_matching_options(options: &[(String, String)]) -> bool {
    find_option_ci(options, &["replaceUsing", "replace_using"]).is_some()
        || find_option_ci(options, &["replaceOn", "replace_on"]).is_some()
}

fn parse_replace_using_columns(value: &str) -> datafusion_common::Result<Vec<String>> {
    let mut columns = Vec::new();
    for name in value.split(',').map(str::trim) {
        if name.is_empty() {
            return Err(DataFusionError::Plan(
                "[DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES] replaceUsing requires non-empty column names"
                    .to_string(),
            ));
        }
        for part in name.split('.') {
            let digit_identifier_ok = !part.starts_with(|c: char| c.is_ascii_digit())
                || matches!(
                    sail_sql_analyzer::parser::parse_expression(part)
                        .and_then(sail_sql_analyzer::expression::from_ast_expression),
                    Ok(spec::Expr::UnresolvedAttribute { .. })
                );
            if part.is_empty()
                || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !digit_identifier_ok
            {
                return Err(DataFusionError::Plan(format!(
                    "[INVALID_IDENTIFIER] Invalid replaceUsing column `{name}`"
                )));
            }
        }
        if !columns.iter().any(|c| c == name) {
            columns.push(name.to_string());
        }
    }
    Ok(columns)
}

fn parse_replace_on_expression(value: &str) -> datafusion_common::Result<spec::Expr> {
    sail_sql_analyzer::parser::parse_replace_on_expression(value)
        .and_then(sail_sql_analyzer::expression::from_ast_expression)
        .map_err(|e| DataFusionError::Plan(format!("invalid replaceOn expression: {value} ({e})")))
}

fn is_orderable_arrow_field(field: &arrow_schema::Field) -> bool {
    if sail_common_datafusion::variant::is_variant_storage_field(field) {
        return false;
    }
    is_orderable_arrow_type(field.data_type())
}

fn is_orderable_arrow_type(data_type: &arrow_schema::DataType) -> bool {
    match data_type {
        arrow_schema::DataType::Map(_, _)
        | arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => false,
        arrow_schema::DataType::List(field)
        | arrow_schema::DataType::LargeList(field)
        | arrow_schema::DataType::FixedSizeList(field, _)
        | arrow_schema::DataType::ListView(field)
        | arrow_schema::DataType::LargeListView(field) => is_orderable_arrow_field(field),
        arrow_schema::DataType::Struct(fields) => {
            fields.iter().all(|field| is_orderable_arrow_field(field))
        }
        arrow_schema::DataType::Dictionary(_, value) => is_orderable_arrow_type(value),
        _ => true,
    }
}

fn replace_on_names_eq(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        left == right
    } else {
        spark_case_insensitive_name_eq(left, right)
    }
}

fn validate_nested_field_access(
    field: &arrow_schema::Field,
    rest: &[&str],
    case_sensitive: bool,
    full_name: &spec::ObjectName,
) -> datafusion_common::Result<()> {
    if rest.is_empty() {
        return Ok(());
    }
    match field.data_type() {
        arrow_schema::DataType::Struct(children) => {
            let mut matches = children
                .iter()
                .filter(|child| replace_on_names_eq(child.name(), rest[0], case_sensitive));
            let Some(child) = matches.next() else {
                return Err(DataFusionError::Plan(format!(
                    "cannot resolve attribute {full_name:?}"
                )));
            };
            if matches.next().is_some() {
                return Err(DataFusionError::Plan(format!(
                    "ambiguous attribute: {full_name:?}"
                )));
            }
            validate_nested_field_access(child.as_ref(), &rest[1..], case_sensitive, full_name)
        }
        arrow_schema::DataType::List(elem)
        | arrow_schema::DataType::LargeList(elem)
        | arrow_schema::DataType::FixedSizeList(elem, _)
        | arrow_schema::DataType::ListView(elem)
        | arrow_schema::DataType::LargeListView(elem) => {
            if matches!(elem.data_type(), arrow_schema::DataType::Struct(_)) {
                validate_nested_field_access(elem.as_ref(), rest, case_sensitive, full_name)
            } else {
                Ok(())
            }
        }
        arrow_schema::DataType::Map(_, _) => Ok(()),
        _ => Err(DataFusionError::Plan(format!(
            "cannot resolve attribute {full_name:?}"
        ))),
    }
}

#[derive(Clone)]
struct ReplaceOnScope<'a> {
    target_schema: &'a arrow_schema::Schema,
    raw_input_schema: &'a arrow_schema::Schema,
    target_alias: Option<&'a str>,
    source_alias: Option<&'a str>,
    case_sensitive: bool,
}

enum SideMatch {
    Missing,
    Matched(Vec<String>),
}

impl ReplaceOnScope<'_> {
    fn resolve_target(&self, name: &spec::ObjectName) -> datafusion_common::Result<SideMatch> {
        let parts: Vec<&str> = name.parts().iter().map(|p| p.as_ref()).collect();
        let mut candidates: Vec<Vec<String>> = Vec::new();
        if parts.len() >= 2
            && self
                .target_alias
                .is_some_and(|a| replace_on_names_eq(parts[0], a, self.case_sensitive))
        {
            let mut matched_fields = self
                .target_schema
                .fields()
                .iter()
                .filter(|f| replace_on_names_eq(f.name(), parts[1], self.case_sensitive));
            if let Some(field) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[2..],
                    self.case_sensitive,
                    name,
                )?;
                let mut out = vec!["__sail_replace_tgt".to_string(), field.name().clone()];
                out.extend(parts[2..].iter().map(|s| (*s).to_string()));
                candidates.push(out);
            }
        }
        if !parts.is_empty() {
            let mut matched_fields = self
                .target_schema
                .fields()
                .iter()
                .filter(|f| replace_on_names_eq(f.name(), parts[0], self.case_sensitive));
            if let Some(field) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[1..],
                    self.case_sensitive,
                    name,
                )?;
                let mut out = vec!["__sail_replace_tgt".to_string(), field.name().clone()];
                out.extend(parts[1..].iter().map(|s| (*s).to_string()));
                candidates.push(out);
            }
        }
        match candidates.len() {
            0 => Ok(SideMatch::Missing),
            1 => Ok(SideMatch::Matched(candidates.remove(0))),
            _ => Err(DataFusionError::Plan(format!(
                "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
            ))),
        }
    }

    fn resolve_source(&self, name: &spec::ObjectName) -> datafusion_common::Result<SideMatch> {
        let parts: Vec<&str> = name.parts().iter().map(|p| p.as_ref()).collect();
        let mut candidates: Vec<Vec<String>> = Vec::new();
        if parts.len() >= 2
            && self
                .source_alias
                .is_some_and(|a| replace_on_names_eq(parts[0], a, self.case_sensitive))
        {
            let mut matched_fields = self
                .raw_input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| replace_on_names_eq(f.name(), parts[1], self.case_sensitive));
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[2..],
                    self.case_sensitive,
                    name,
                )?;
                let mut out = vec![
                    "__sail_replace_src".to_string(),
                    format!("__sail_replace_src_{idx}"),
                ];
                out.extend(parts[2..].iter().map(|s| (*s).to_string()));
                candidates.push(out);
            }
        }
        if !parts.is_empty() {
            let mut matched_fields = self
                .raw_input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| replace_on_names_eq(f.name(), parts[0], self.case_sensitive));
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(DataFusionError::Plan(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[1..],
                    self.case_sensitive,
                    name,
                )?;
                let mut out = vec![
                    "__sail_replace_src".to_string(),
                    format!("__sail_replace_src_{idx}"),
                ];
                out.extend(parts[1..].iter().map(|s| (*s).to_string()));
                candidates.push(out);
            }
        }
        match candidates.len() {
            0 => Ok(SideMatch::Missing),
            1 => Ok(SideMatch::Matched(candidates.remove(0))),
            _ => Err(DataFusionError::Plan(format!(
                "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
            ))),
        }
    }
}

fn disambiguate_replace_on_expr(
    expr: &spec::Expr,
    scope: &ReplaceOnScope<'_>,
    lambda_vars: &[String],
    missing: &mut Option<spec::ObjectName>,
) -> datafusion_common::Result<spec::Expr> {
    let rec = |child: &spec::Expr,
               lvars: &[String],
               missing: &mut Option<spec::ObjectName>|
     -> datafusion_common::Result<spec::Expr> {
        disambiguate_replace_on_expr(child, scope, lvars, missing)
    };
    match expr {
        spec::Expr::UnresolvedStar { .. } | spec::Expr::UnresolvedRegex { .. } => {
            Err(DataFusionError::Plan(
                "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition"
                    .to_string(),
            ))
        }
        spec::Expr::InSubquery { .. }
        | spec::Expr::ScalarSubquery { .. }
        | spec::Expr::Exists { .. }
        | spec::Expr::Subquery { .. } => Err(DataFusionError::Plan(
            "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                .to_string(),
        )),
        spec::Expr::Window { .. } => Err(DataFusionError::Plan(
            "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                .to_string(),
        )),
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id,
            is_metadata_column,
        } => {
            if let Some(first) = name.parts().first()
                && lambda_vars
                    .iter()
                    .any(|v| replace_on_names_eq(v, first.as_ref(), scope.case_sensitive))
            {
                return Ok(expr.clone());
            }
            match (scope.resolve_target(name)?, scope.resolve_source(name)?) {
                (SideMatch::Missing, SideMatch::Missing) => {
                    missing.get_or_insert_with(|| name.clone());
                    Ok(expr.clone())
                }
                (SideMatch::Matched(parts), SideMatch::Missing)
                | (SideMatch::Missing, SideMatch::Matched(parts)) => {
                    Ok(spec::Expr::UnresolvedAttribute {
                        name: spec::ObjectName::from(parts),
                        plan_id: *plan_id,
                        is_metadata_column: *is_metadata_column,
                    })
                }
                (SideMatch::Matched(_), SideMatch::Matched(src_parts)) => {
                    if !lambda_vars.is_empty() {
                        // Inside lambda expressions, Spark resolves captured attributes against
                        // the source relation before the outer target.
                        Ok(spec::Expr::UnresolvedAttribute {
                            name: spec::ObjectName::from(src_parts),
                            plan_id: *plan_id,
                            is_metadata_column: *is_metadata_column,
                        })
                    } else {
                        Err(DataFusionError::Plan(format!(
                            "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
                        )))
                    }
                }
            }
        }
        spec::Expr::LambdaFunction {
            function,
            arguments,
        } => {
            let mut next_vars = lambda_vars.to_vec();
            for arg in arguments {
                if let Some(last) = arg.name.parts().last() {
                    next_vars.push(last.as_ref().to_string());
                }
            }
            Ok(spec::Expr::LambdaFunction {
                function: Box::new(rec(function, &next_vars, missing)?),
                arguments: arguments.clone(),
            })
        }
        spec::Expr::UnresolvedFunction(func) => {
            let mut arguments = Vec::with_capacity(func.arguments.len());
            for arg in &func.arguments {
                arguments.push(rec(arg, lambda_vars, missing)?);
            }
            let mut named_arguments = Vec::with_capacity(func.named_arguments.len());
            for (k, v) in &func.named_arguments {
                named_arguments.push((k.clone(), rec(v, lambda_vars, missing)?));
            }
            let filter = match &func.filter {
                Some(f) => Some(Box::new(rec(f, lambda_vars, missing)?)),
                None => None,
            };
            let order_by = match &func.order_by {
                Some(orders) => {
                    let mut out = Vec::with_capacity(orders.len());
                    for o in orders {
                        out.push(spec::SortOrder {
                            child: Box::new(rec(&o.child, lambda_vars, missing)?),
                            direction: o.direction.clone(),
                            null_ordering: o.null_ordering.clone(),
                        });
                    }
                    Some(out)
                }
                None => None,
            };
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: func.function_name.clone(),
                arguments,
                named_arguments,
                is_distinct: func.is_distinct,
                is_user_defined_function: func.is_user_defined_function,
                is_internal: func.is_internal,
                ignore_nulls: func.ignore_nulls,
                filter,
                order_by,
            }))
        }
        spec::Expr::Alias {
            expr: inner,
            name,
            metadata,
        } => Ok(spec::Expr::Alias {
            expr: Box::new(rec(inner, lambda_vars, missing)?),
            name: name.clone(),
            metadata: metadata.clone(),
        }),
        spec::Expr::Cast {
            expr: inner,
            cast_to_type,
            naming,
            is_try,
        } => Ok(spec::Expr::Cast {
            expr: Box::new(rec(inner, lambda_vars, missing)?),
            cast_to_type: cast_to_type.clone(),
            naming: *naming,
            is_try: *is_try,
        }),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            Ok(spec::Expr::UnresolvedExtractValue {
                child: Box::new(rec(child, lambda_vars, missing)?),
                extraction: Box::new(rec(extraction, lambda_vars, missing)?),
            })
        }
        spec::Expr::UpdateFields {
            struct_expression,
            field_name,
            value_expression,
        } => Ok(spec::Expr::UpdateFields {
            struct_expression: Box::new(rec(struct_expression, lambda_vars, missing)?),
            field_name: field_name.clone(),
            value_expression: match value_expression {
                Some(v) => Some(Box::new(rec(v, lambda_vars, missing)?)),
                None => None,
            },
        }),
        spec::Expr::CallFunction {
            function_name,
            arguments,
        } => {
            let mut out = Vec::with_capacity(arguments.len());
            for arg in arguments {
                out.push(rec(arg, lambda_vars, missing)?);
            }
            Ok(spec::Expr::CallFunction {
                function_name: function_name.clone(),
                arguments: out,
            })
        }
        spec::Expr::NamedArgument { key, value } => Ok(spec::Expr::NamedArgument {
            key: key.clone(),
            value: Box::new(rec(value, lambda_vars, missing)?),
        }),
        spec::Expr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let inner = Box::new(rec(inner, lambda_vars, missing)?);
            let mut out = Vec::with_capacity(list.len());
            for item in list {
                out.push(rec(item, lambda_vars, missing)?);
            }
            Ok(spec::Expr::InList {
                expr: inner,
                list: out,
                negated: *negated,
            })
        }
        spec::Expr::IsFalse(inner) => Ok(spec::Expr::IsFalse(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsNotFalse(inner) => Ok(spec::Expr::IsNotFalse(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsTrue(inner) => Ok(spec::Expr::IsTrue(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsNotTrue(inner) => Ok(spec::Expr::IsNotTrue(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsNull(inner) => Ok(spec::Expr::IsNull(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsNotNull(inner) => Ok(spec::Expr::IsNotNull(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsUnknown(inner) => Ok(spec::Expr::IsUnknown(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::IsNotUnknown(inner) => Ok(spec::Expr::IsNotUnknown(Box::new(rec(
            inner,
            lambda_vars,
            missing,
        )?))),
        spec::Expr::Between {
            expr: inner,
            negated,
            low,
            high,
        } => Ok(spec::Expr::Between {
            expr: Box::new(rec(inner, lambda_vars, missing)?),
            negated: *negated,
            low: Box::new(rec(low, lambda_vars, missing)?),
            high: Box::new(rec(high, lambda_vars, missing)?),
        }),
        spec::Expr::IsDistinctFrom { left, right } => Ok(spec::Expr::IsDistinctFrom {
            left: Box::new(rec(left, lambda_vars, missing)?),
            right: Box::new(rec(right, lambda_vars, missing)?),
        }),
        spec::Expr::IsNotDistinctFrom { left, right } => Ok(spec::Expr::IsNotDistinctFrom {
            left: Box::new(rec(left, lambda_vars, missing)?),
            right: Box::new(rec(right, lambda_vars, missing)?),
        }),
        spec::Expr::SimilarTo {
            expr: inner,
            pattern,
            negated,
            escape_char,
            case_insensitive,
        } => Ok(spec::Expr::SimilarTo {
            expr: Box::new(rec(inner, lambda_vars, missing)?),
            pattern: Box::new(rec(pattern, lambda_vars, missing)?),
            negated: *negated,
            escape_char: *escape_char,
            case_insensitive: *case_insensitive,
        }),
        _ => Ok(expr.clone()),
    }
}

struct ResolvedReplaceOn {
    sink_mode: SinkMode,
    originals: Vec<(usize, String)>,
}

#[expect(clippy::too_many_arguments)]
async fn resolve_replace_on_plan(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    cond: &spec::ExprWithSource,
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    target_schema: &Arc<arrow_schema::Schema>,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    by_name: bool,
) -> datafusion_common::Result<ResolvedReplaceOn> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_common::{Column as DfColumn, DFSchema, TableReference};
    use datafusion_expr::{Expr as DfExpr, ExprSchemable, Operator};

    let scope = ReplaceOnScope {
        target_schema: target_schema.as_ref(),
        raw_input_schema: raw_input_schema.as_ref(),
        target_alias,
        source_alias,
        case_sensitive: config.case_sensitive,
    };
    let mut missing = None;
    let disambiguated = disambiguate_replace_on_expr(&cond.expr, &scope, &[], &mut missing)?;
    if let Some(name) = missing {
        return Err(DataFusionError::Plan(format!(
            "[DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION] cannot resolve attribute {name:?}"
        )));
    }

    let mut unique_source_fields: Vec<Arc<arrow_schema::Field>> =
        Vec::with_capacity(raw_input_schema.fields().len());
    let mut source_aliases: Vec<(String, String)> =
        Vec::with_capacity(raw_input_schema.fields().len());
    let mut source_target_names: Vec<String> = Vec::with_capacity(raw_input_schema.fields().len());
    let mut originals: Vec<(usize, String)> = Vec::new();
    for (idx, field) in raw_input_schema.fields().iter().enumerate() {
        let synthetic = format!("__sail_replace_src_{idx}");
        unique_source_fields.push(Arc::new(field.as_ref().clone().with_name(&synthetic)));
        source_aliases.push((synthetic.clone(), synthetic));
        let assigned = if by_name {
            target_schema
                .fields()
                .iter()
                .find(|tf| spark_case_insensitive_name_eq(tf.name(), field.name()))
                .map(|f| f.as_ref())
        } else {
            target_schema.fields().get(idx).map(|f| f.as_ref())
        };
        if assigned.is_some_and(|tf| tf.data_type() != field.data_type()) {
            let mut orig_name = format!("__sail_replace_source_{idx}");
            while raw_input_schema
                .fields()
                .iter()
                .any(|f| spark_case_insensitive_name_eq(f.name(), &orig_name))
                || target_schema
                    .fields()
                    .iter()
                    .any(|f| spark_case_insensitive_name_eq(f.name(), &orig_name))
            {
                orig_name.push('_');
            }
            originals.push((idx, orig_name.clone()));
            source_target_names.push(orig_name);
        } else {
            let assigned_name = assigned
                .map(|tf| tf.name().clone())
                .unwrap_or_else(|| field.name().clone());
            source_target_names.push(assigned_name);
        }
    }
    let unique_source_schema = Arc::new(arrow_schema::Schema::new(unique_source_fields));
    let resolved = crate::services::dml::resolve_merge_expr(
        session_ctx,
        config,
        kernels,
        &disambiguated,
        target_schema,
        &unique_source_schema,
        &source_aliases,
        Some("__sail_replace_tgt"),
        Some("__sail_replace_src"),
        None,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;

    #[expect(deprecated)]
    if resolved.exists(|node| Ok(matches!(node, DfExpr::Wildcard { .. })))? {
        return Err(DataFusionError::Plan(
            "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition".to_string(),
        ));
    }
    if resolved.is_volatile() {
        return Err(DataFusionError::Plan(
            "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] REPLACE ON requires a deterministic condition"
                .to_string(),
        ));
    }
    if resolved.exists(|node| {
        Ok(matches!(
            node,
            DfExpr::AggregateFunction(_)
                | DfExpr::WindowFunction(_)
                | DfExpr::Exists(_)
                | DfExpr::InSubquery(_)
                | DfExpr::SetComparison(_)
                | DfExpr::ScalarSubquery(_)
        ))
    })? {
        return Err(DataFusionError::Plan(
            "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                .to_string(),
        ));
    }

    let mut combined_fields =
        Vec::with_capacity(target_schema.fields().len() + unique_source_schema.fields().len());
    for f in target_schema.fields() {
        combined_fields.push((None, Arc::clone(f)));
    }
    for f in unique_source_schema.fields() {
        combined_fields.push((None, Arc::clone(f)));
    }
    let combined_df_schema =
        DFSchema::new_with_metadata(combined_fields, std::collections::HashMap::new())?;
    let mut invalid_ordering = false;
    let is_cmp_op = |op: Operator| {
        matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        )
    };
    let resolved = resolved
        .transform_up(|node| {
            let is_cmp = matches!(&node, DfExpr::BinaryExpr(b) if is_cmp_op(b.op))
                || matches!(node, DfExpr::InList(_) | DfExpr::Between(_));
            if !is_cmp {
                return Ok(Transformed::no(node));
            }
            node.map_children(|operand| {
                if let Ok((_, field)) = operand.to_field(&combined_df_schema)
                    && !is_orderable_arrow_field(field.as_ref())
                {
                    invalid_ordering = true;
                }
                Ok(Transformed::no(operand))
            })
        })?
        .data;
    if invalid_ordering {
        return Err(DataFusionError::Plan(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE ON cannot compare non-orderable values"
                .to_string(),
        ));
    }
    if let Ok(dt) = resolved.get_type(&combined_df_schema)
        && dt != arrow_schema::DataType::Boolean
    {
        return Err(DataFusionError::Plan(
            "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] REPLACE ON requires a boolean condition"
                .to_string(),
        ));
    }

    let rewritten = resolved
        .transform_up(|node| match node {
            DfExpr::Column(col) => {
                if let Some(idx) = source_aliases
                    .iter()
                    .position(|(_, alias)| alias == &col.name)
                {
                    Ok(Transformed::yes(DfExpr::Column(DfColumn::new(
                        Some(TableReference::bare("source")),
                        source_target_names[idx].clone(),
                    ))))
                } else {
                    Ok(Transformed::yes(DfExpr::Column(DfColumn::new(
                        Some(TableReference::bare("target")),
                        col.name,
                    ))))
                }
            }
            other => Ok(Transformed::no(other)),
        })?
        .data;

    let refs = rewritten.column_refs();
    originals.retain(|(_, name)| {
        refs.contains(&DfColumn::new(
            Some(TableReference::bare("source")),
            name.as_str(),
        ))
    });

    Ok(ResolvedReplaceOn {
        sink_mode: SinkMode::OverwriteOn {
            condition: Box::new(ExprWithSource::new(rewritten, cond.source.clone())),
            case_sensitive: config.case_sensitive,
            predicate_columns: originals.len(),
        },
        originals,
    })
}

fn capture_replace_using_source_keys(
    columns: &[String],
    raw_input_schema: &arrow_schema::Schema,
    case_sensitive: bool,
) -> Vec<Arc<arrow_schema::Field>> {
    let mut keys = Vec::new();
    for col in columns {
        if let Some(field) = raw_input_schema.fields().iter().find(|f| {
            if case_sensitive {
                f.name() == col
            } else {
                spark_case_insensitive_name_eq(f.name(), col)
            }
        }) {
            keys.push(Arc::clone(field));
        }
    }
    keys
}

fn align_delta_path_input_case_insensitive(
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    extra_tail_columns: &[(usize, String)],
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if target_columns.is_empty() && extra_tail_columns.is_empty() {
        return Ok(input);
    }
    let input_schema = input.schema();
    let mut changed = !extra_tail_columns.is_empty();
    let mut exprs = Vec::with_capacity(input_schema.fields().len() + extra_tail_columns.len());
    for (idx, field) in input_schema.fields().iter().enumerate() {
        let target_name = target_columns
            .iter()
            .find(|tc| spark_case_insensitive_name_eq(&tc.name, field.name()))
            .map(|tc| tc.name.clone())
            .unwrap_or_else(|| field.name().clone());
        if target_name != *field.name() {
            changed = true;
        }
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(field.name(), idx)),
            target_name,
        ));
    }
    for (raw_idx, orig_name) in extra_tail_columns {
        let f = input_schema.field(*raw_idx);
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), *raw_idx)),
            orig_name.clone(),
        ));
    }
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}

#[expect(clippy::too_many_arguments)]
async fn resolve_effective_overwrite_mode(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    sink_mode: SinkMode,
    target_schema: &Arc<arrow_schema::Schema>,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    source_alias: Option<&str>,
    by_name: bool,
    options: &[(String, String)],
    explicit_condition: Option<&spec::Expr>,
) -> datafusion_common::Result<(SinkMode, Vec<(usize, String)>)> {
    let has_replace_where = find_option_ci(options, &["replaceWhere", "replace_where"]).is_some();
    let replace_using_opt = find_option_ci(options, &["replaceUsing", "replace_using"]);
    let replace_on_opt = find_option_ci(options, &["replaceOn", "replace_on"]);
    let is_overwrite = matches!(sink_mode, SinkMode::Overwrite);

    if replace_using_opt.is_some() || replace_on_opt.is_some() {
        if has_replace_where
            || explicit_condition.is_some()
            || matches!(sink_mode, SinkMode::OverwriteIf { .. })
        {
            return Err(DataFusionError::Plan(
                "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine overwrite by filter and replaceUsing or replaceOn"
                    .to_string(),
            ));
        }
        if matches!(sink_mode, SinkMode::OverwritePartitions)
            || find_option_ci(
                options,
                &["partitionOverwriteMode", "partition_overwrite_mode"],
            )
            .is_some()
        {
            return Err(DataFusionError::Plan(
                "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine dynamic partition overwrite and replaceUsing or replaceOn"
                    .to_string(),
            ));
        }
        let overwrite_schema = find_option_ci(options, &["overwriteSchema", "overwrite_schema"])
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        if (replace_using_opt.is_some() && replace_on_opt.is_some())
            || (is_overwrite && overwrite_schema)
        {
            return Err(DataFusionError::Plan(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing, replaceOn or overwriteSchema"
                    .to_string(),
            ));
        }
        if find_option_ci(options, &["dataChange", "data_change"])
            .is_some_and(|v| v.eq_ignore_ascii_case("false"))
        {
            return Err(DataFusionError::Plan(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing or replaceOn with dataChange=false"
                    .to_string(),
            ));
        }
        if let Some(raw_cols) = replace_using_opt {
            let cols = parse_replace_using_columns(raw_cols)?;
            if is_overwrite {
                let source_keys = if by_name {
                    capture_replace_using_source_keys(
                        &cols,
                        raw_input_schema.as_ref(),
                        config.case_sensitive,
                    )
                } else {
                    Vec::new()
                };
                return Ok((
                    SinkMode::OverwriteUsing {
                        columns: cols,
                        case_sensitive: config.case_sensitive,
                        source_keys,
                    },
                    Vec::new(),
                ));
            }
        }
        if let Some(raw_cond) = replace_on_opt {
            let spec_expr = parse_replace_on_expression(raw_cond)?;
            if is_overwrite {
                let cond = spec::ExprWithSource {
                    expr: spec_expr,
                    source: Some(raw_cond.to_string()),
                };
                let target_alias = find_option_ci(options, &["targetAlias", "target_alias"]);
                let resolved = resolve_replace_on_plan(
                    session_ctx,
                    config,
                    kernels,
                    &cond,
                    target_alias,
                    source_alias,
                    target_schema,
                    raw_input_schema,
                    by_name,
                )
                .await?;
                return Ok((resolved.sink_mode, resolved.originals));
            }
        }
    }

    if let Some(cond_expr) = explicit_condition {
        if crate::services::dml::spec_expr_is_nondeterministic(cond_expr) {
            return Err(DataFusionError::Plan(
                "Non-deterministic expressions are not allowed in OVERWRITE conditions".to_string(),
            ));
        }
        let resolved = crate::services::dml::resolve_row_level_expr(
            session_ctx,
            config,
            kernels,
            cond_expr,
            target_schema,
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        if resolved.is_volatile() {
            return Err(DataFusionError::Plan(
                "Non-deterministic expressions are not allowed in overwrite condition".to_string(),
            ));
        }
        return Ok((
            SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(resolved, None)),
            },
            Vec::new(),
        ));
    }
    if is_overwrite {
        if let Some(raw) = find_option_ci(options, &["replaceWhere", "replace_where"]) {
            let ast = sail_sql_analyzer::parser::parse_expression(raw)
                .map_err(|e| DataFusionError::Plan(format!("invalid replaceWhere: {e}")))?;
            let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast)
                .map_err(|e| DataFusionError::Plan(format!("invalid replaceWhere: {e}")))?;
            if crate::services::dml::spec_expr_is_nondeterministic(&spec_expr) {
                return Err(DataFusionError::Plan(
                    "Non-deterministic expressions are not allowed in OVERWRITE conditions"
                        .to_string(),
                ));
            }
            let target_alias = find_option_ci(options, &["targetAlias", "target_alias"]);
            let resolved = crate::services::dml::resolve_row_level_expr(
                session_ctx,
                config,
                kernels,
                &spec_expr,
                target_schema,
                target_alias,
                None,
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            if resolved.is_volatile() {
                return Err(DataFusionError::Plan(
                    "Non-deterministic expressions are not allowed in replaceWhere".to_string(),
                ));
            }
            return Ok((
                SinkMode::OverwriteIf {
                    condition: Box::new(ExprWithSource::new(resolved, Some(raw.to_string()))),
                },
                Vec::new(),
            ));
        }
        let dynamic_opt = find_option_ci(
            options,
            &["partitionOverwriteMode", "partition_overwrite_mode"],
        );
        let is_dynamic = match dynamic_opt {
            Some(v) if v.eq_ignore_ascii_case("dynamic") => true,
            Some(v) if v.eq_ignore_ascii_case("static") => false,
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "Invalid partitionOverwriteMode: {other}"
                )));
            }
            None => match find_option_ci(options, &["overwrite-mode"]) {
                Some(v) if v.eq_ignore_ascii_case("dynamic") => true,
                Some(v) if v.eq_ignore_ascii_case("static") => false,
                _ => config.dynamic_partition_overwrite,
            },
        };
        if is_dynamic {
            return Ok((SinkMode::OverwritePartitions, Vec::new()));
        }
    }
    Ok((sink_mode, Vec::new()))
}

struct ResolvedInsertPartitions {
    static_values: Vec<(usize, String, ScalarValue)>,
}

async fn resolve_insert_partition_clause(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
    format: &str,
    target_columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    is_listing: bool,
) -> datafusion_common::Result<ResolvedInsertPartitions> {
    if partition.is_empty() {
        return Ok(ResolvedInsertPartitions {
            static_values: Vec::new(),
        });
    }
    if !format.eq_ignore_ascii_case("delta") && !is_listing {
        return Err(DataFusionError::Plan(format!(
            "PARTITION for writes is not supported for format '{format}'"
        )));
    }
    let names_equal = |left: &str, right: &str| {
        if config.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut seen = std::collections::HashSet::new();
    let mut static_values = Vec::new();
    for (ident, value_opt) in partition {
        let Some(part_idx) = partition_by
            .iter()
            .position(|p| names_equal(&p.column, ident.as_ref()))
        else {
            return Err(DataFusionError::Plan(format!(
                "PARTITION clause cannot contain the non-partition column: {}",
                ident.as_ref()
            )));
        };
        if !seen.insert(part_idx) {
            return Err(DataFusionError::Plan(format!(
                "duplicate partition column: {}",
                ident.as_ref()
            )));
        }
        if let Some(value_expr) = value_opt {
            let canonical_name = &partition_by[part_idx].column;
            let Some((col_idx, target)) = target_columns
                .iter()
                .enumerate()
                .find(|(_, c)| names_equal(&c.name, canonical_name))
            else {
                return Err(DataFusionError::Plan(format!(
                    "partition column missing from table schema: {canonical_name}"
                )));
            };
            let target_field = target.field();
            let scalar = eval_static_partition_scalar(
                session_ctx,
                config,
                Arc::clone(&kernels),
                value_expr,
                &target_field,
                is_listing,
            )
            .await?;
            static_values.push((col_idx, target.name.clone(), scalar));
        }
    }
    Ok(ResolvedInsertPartitions { static_values })
}

async fn resolve_insert_overwrite_mode(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    overwrite: bool,
    replace_condition: Option<&spec::ExprWithSource>,
    resolved_partitions: &ResolvedInsertPartitions,
    target_schema: &Arc<arrow_schema::Schema>,
) -> datafusion_common::Result<SinkMode> {
    if let Some(cond) = replace_condition {
        if crate::services::dml::spec_expr_is_nondeterministic(&cond.expr) {
            return Err(DataFusionError::Plan(
                "Non-deterministic expressions are not allowed in OVERWRITE conditions".to_string(),
            ));
        }
        let resolved = crate::services::dml::resolve_row_level_expr(
            session_ctx,
            config,
            kernels,
            &cond.expr,
            target_schema,
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        if resolved.is_volatile() {
            return Err(DataFusionError::Plan(
                "Non-deterministic expressions are not allowed in REPLACE WHERE condition"
                    .to_string(),
            ));
        }
        return Ok(SinkMode::OverwriteIf {
            condition: Box::new(ExprWithSource::new(resolved, cond.source.clone())),
        });
    }
    if !overwrite {
        return Ok(SinkMode::Append);
    }
    if config.dynamic_partition_overwrite {
        return Ok(SinkMode::OverwritePartitions);
    }
    if !resolved_partitions.static_values.is_empty() {
        let mut pred: Option<datafusion_expr::Expr> = None;
        for (_, col_name, scalar) in &resolved_partitions.static_values {
            let col_expr = datafusion_expr::col(datafusion_common::Column::from_name(col_name));
            let eq = if scalar.is_null() {
                col_expr.is_null()
            } else {
                col_expr.eq(datafusion_expr::lit(scalar.clone()))
            };
            pred = Some(match pred {
                None => eq,
                Some(acc) => acc.and(eq),
            });
        }
        if let Some(cond_expr) = pred {
            return Ok(SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(cond_expr, None)),
            });
        }
    }
    Ok(SinkMode::Overwrite)
}

async fn prepare_physical_writer(
    session_ctx: &SessionContext,
    task_ctx: &Arc<TaskContext>,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    input: Arc<dyn ExecutionPlan>,
    action: WriteAction,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let state = session_ctx.state();
    match action {
        WriteAction::Path {
            path,
            format,
            mode,
            options,
            partition_by,
            sql_insert,
        } => {
            build_streaming_writer(
                session_ctx,
                &state,
                config,
                input,
                format,
                path,
                mode,
                Vec::new(),
                options,
                partition_by,
                None,
                sql_insert,
            )
            .await
        }
        WriteAction::CreateTableAsSelect { table, definition } => {
            let format = table_file_format_string(
                definition.file_format.as_ref(),
                &config.default_table_file_format,
            );
            let manager = task_ctx.extension::<CatalogManager>()?;
            if let Some(delta_path) = manager
                .delta_table_path(table.parts())
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?
            {
                let (partition_by, _) = convert_partition_columns(&definition.partition_by)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                let sink_mode = match definition.mode {
                    spec::CreateTableMode::Create => SinkMode::ErrorIfExists,
                    spec::CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
                    spec::CreateTableMode::Replace | spec::CreateTableMode::CreateOrReplace => {
                        SinkMode::Overwrite
                    }
                };
                return build_streaming_writer(
                    session_ctx,
                    &state,
                    config,
                    input,
                    "delta".to_string(),
                    delta_path.to_string(),
                    sink_mode,
                    definition.properties,
                    definition.options,
                    partition_by,
                    None,
                    false,
                )
                .await;
            }
            let explicit_location = definition
                .location
                .as_deref()
                .or_else(|| find_option_ci(&definition.options, &["path"]));
            let location = resolve_create_or_replace_location(
                session_ctx,
                manager.as_ref(),
                config,
                &table,
                explicit_location,
                definition.mode.is_replace(),
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let schema = input.schema();
            let columns: Vec<CreateTableColumnOptions> = schema
                .fields()
                .iter()
                .map(|f| CreateTableColumnOptions {
                    metadata: f
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name: f.name().clone(),
                    data_type: f.data_type().clone(),
                    nullable: f.is_nullable(),
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                })
                .collect();
            let (mut partition_by, _) = convert_partition_columns(&definition.partition_by)
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            for part in &mut partition_by {
                if let Some(field) = schema.fields().iter().find(|f| {
                    if config.case_sensitive {
                        f.name() == &part.column
                    } else {
                        spark_case_insensitive_name_eq(f.name(), &part.column)
                    }
                }) {
                    part.column = field.name().clone();
                }
            }
            let cluster_by = definition.cluster_by.as_ref().map(|cols| {
                cols.iter()
                    .map(|name| name.clone().into())
                    .collect::<Vec<Vec<String>>>()
            });
            let mut properties =
                filter_create_table_properties(&format, definition.properties, &definition.options);
            if format.eq_ignore_ascii_case("iceberg")
                && let Some(comment) = definition.comment.as_ref()
            {
                properties.retain(|(k, _)| k != "comment");
                properties.push(("comment".to_string(), comment.clone()));
            }
            let mut ctas_options = definition.options;
            if definition.location.is_some() {
                ctas_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
            }
            validate_write_options_before_create(
                session_ctx,
                &state,
                config,
                &format,
                &properties,
                &ctas_options,
                definition.mode.is_replace(),
            )?;
            let table_parts: Vec<String> = table.into();
            let manager = task_ctx.extension::<CatalogManager>()?;
            if definition.mode == spec::CreateTableMode::CreateIfNotExists
                && manager.get_table(&table_parts).await.is_ok()
            {
                let empty_schema = if format.eq_ignore_ascii_case("delta") {
                    CommandOutput::Count.schema()
                } else {
                    Arc::new(arrow_schema::Schema::empty())
                };
                return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                    empty_schema,
                )));
            }
            let create_options = CreateTableOptions {
                columns: columns.clone(),
                comment: definition.comment.clone(),
                constraints: Vec::new(),
                location: Some(location.clone()),
                format: format.clone(),
                partition_by: partition_by.clone(),
                sort_by: Vec::new(),
                bucket_by: None,
                cluster_by: cluster_by.clone(),
                mode: definition.mode,
                properties: properties.clone(),
                is_external: definition.external
                    || spec::has_path_or_location(definition.location.as_deref(), &ctas_options),
                is_write_precondition: true,
            };
            if format.eq_ignore_ascii_case("iceberg")
                && definition.mode.is_replace()
                && let Some((replacement, lakehouse_table, out_path)) =
                    stage_iceberg_table_replacement(
                        session_ctx,
                        manager.as_ref(),
                        &table_parts,
                        create_options.clone(),
                    )
                    .await?
            {
                return build_streaming_writer_with_cluster(
                    session_ctx,
                    &state,
                    config,
                    input,
                    format,
                    out_path,
                    SinkMode::ReplaceTable {
                        replacement: Box::new(replacement),
                        mode: spec::SaveMode::Overwrite,
                    },
                    properties,
                    ctas_options,
                    partition_by,
                    lakehouse_table,
                    false,
                    cluster_by,
                )
                .await;
            }
            if format.eq_ignore_ascii_case("delta")
                && definition.mode.is_replace()
                && let Some((out_path, lakehouse_table, replacement)) =
                    try_prepare_delta_in_place_replace(
                        manager.as_ref(),
                        &table_parts,
                        &create_options,
                        &properties,
                    )
                    .await?
            {
                return build_streaming_writer_with_cluster(
                    session_ctx,
                    &state,
                    config,
                    input,
                    format,
                    out_path,
                    SinkMode::ReplaceTableDefinition(Box::new(replacement)),
                    properties,
                    ctas_options,
                    partition_by,
                    Some(lakehouse_table),
                    false,
                    cluster_by,
                )
                .await;
            }
            let create_cmd = CatalogCommand::CreateTable {
                table: table_parts.clone(),
                options: create_options.clone(),
            };
            create_cmd
                .execute(task_ctx.as_ref(), manager.as_ref())
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            let status = manager
                .get_table(&table_parts)
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            let (out_format, out_path, out_parts, out_props) = match status.kind {
                TableKind::Table {
                    location: Some(loc),
                    format,
                    partition_by,
                    properties,
                    ..
                } => (format.to_ascii_lowercase(), loc, partition_by, properties),
                _ => (format, location, partition_by, properties.clone()),
            };
            let lakehouse_table =
                resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts).await;
            let ctas_sink_mode = if out_format.eq_ignore_ascii_case("delta")
                && (definition.mode.is_replace() || definition.comment.is_some())
            {
                SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                    columns: create_options
                        .columns
                        .iter()
                        .map(LakeSourceCreateTableColumn::from)
                        .collect(),
                    comment: definition.comment,
                    properties: properties.clone(),
                    partition_by: out_parts.clone(),
                    replace_metadata: true,
                    existing_catalog_schema: None,
                }))
            } else if definition.mode.is_replace() {
                SinkMode::Overwrite
            } else {
                SinkMode::Append
            };
            build_streaming_writer_with_cluster(
                session_ctx,
                &state,
                config,
                input,
                out_format,
                out_path,
                ctas_sink_mode,
                out_props,
                ctas_options,
                out_parts,
                lakehouse_table,
                false,
                cluster_by,
            )
            .await
        }
        WriteAction::InsertInto {
            table,
            mode,
            partition,
            source_alias,
        } => {
            let table_parts: Vec<String> = table.into();
            let overwrite = matches!(
                &mode,
                spec::InsertMode::InsertByPosition { overwrite: true }
                    | spec::InsertMode::InsertByName { overwrite: true }
                    | spec::InsertMode::InsertByColumns {
                        overwrite: true,
                        ..
                    }
            );
            let replace_condition = match &mode {
                spec::InsertMode::Replace { condition } => Some(condition.as_ref()),
                _ => None,
            };
            if let [format_part, path_part] = table_parts.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                    && registry.get_data_source(&format).is_ok()
                {
                    let raw_input_schema = input.schema();
                    let inferred =
                        infer_lake_path_metadata(session_ctx, &state, config, &format, path_part)
                            .await;
                    let pre_target_schema = inferred
                        .as_ref()
                        .filter(|(cols, _, _)| !cols.is_empty())
                        .map(|(cols, _, _)| {
                            Arc::new(arrow_schema::Schema::new(
                                cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                            ))
                        })
                        .unwrap_or_else(|| Arc::clone(&raw_input_schema));
                    let pre_replace_on = if let spec::InsertMode::ReplaceOn {
                        condition,
                        target_alias,
                        by_name,
                    } = &mode
                    {
                        if !format.eq_ignore_ascii_case("delta") {
                            return Err(DataFusionError::Plan(
                                "REPLACE ON requires a Delta table".to_string(),
                            ));
                        }
                        Some(
                            resolve_replace_on_plan(
                                session_ctx,
                                config,
                                Arc::clone(&kernels),
                                condition.as_ref(),
                                target_alias.as_ref().map(|a| a.as_ref()),
                                source_alias.as_deref(),
                                &pre_target_schema,
                                &raw_input_schema,
                                *by_name,
                            )
                            .await?,
                        )
                    } else {
                        None
                    };
                    let extra_tail = pre_replace_on
                        .as_ref()
                        .map(|r| r.originals.as_slice())
                        .unwrap_or(&[]);
                    let (
                        aligned_input,
                        partition_by,
                        table_props,
                        identity_to_track,
                        resolved_parts,
                    ) = if let Some((target_columns, part_by, props)) = inferred {
                        let resolved_parts = resolve_insert_partition_clause(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            &partition,
                            &format,
                            &target_columns,
                            &part_by,
                            false,
                        )
                        .await?;
                        let (input, target_columns) = if format.eq_ignore_ascii_case("delta")
                            && let spec::InsertMode::ReplaceUsing { columns, by_name } = &mode
                        {
                            let col_names: Vec<String> =
                                columns.iter().map(|c| c.as_ref().to_string()).collect();
                            let rm_ctx =
                                crate::services::replace_matching::ReplaceMatchingContext {
                                    session_ctx,
                                    state: &state,
                                    config,
                                    target_columns: &target_columns,
                                    table_properties: &props,
                                    partition_by: &part_by,
                                    columns: &col_names,
                                    by_name: *by_name,
                                    sql_insert: true,
                                    merge_schema: false,
                                };
                            crate::services::replace_matching::prepare_replace_matching_input(
                                &rm_ctx, input,
                            )?
                        } else {
                            (input, target_columns)
                        };
                        let (aligned, tracked) = align_input_to_table_columns(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            input,
                            &target_columns,
                            &mode,
                            &resolved_parts,
                            &format,
                            config.case_sensitive,
                            config.ansi_mode,
                            &config.session_timezone,
                            extra_tail,
                        )
                        .await?;
                        (aligned, part_by, props, tracked, resolved_parts)
                    } else {
                        (
                            input,
                            Vec::new(),
                            Vec::new(),
                            Vec::new(),
                            ResolvedInsertPartitions {
                                static_values: Vec::new(),
                            },
                        )
                    };
                    let target_schema = aligned_input.schema();
                    let sink_mode = if let Some(resolved) = pre_replace_on {
                        resolved.sink_mode
                    } else if let spec::InsertMode::ReplaceUsing { columns, by_name } = &mode {
                        if !format.eq_ignore_ascii_case("delta") {
                            return Err(DataFusionError::Plan(
                                "REPLACE USING requires a Delta table".to_string(),
                            ));
                        }
                        let col_names: Vec<String> =
                            columns.iter().map(|c| c.as_ref().to_string()).collect();
                        let source_keys = if *by_name {
                            crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                &col_names,
                                raw_input_schema.as_ref(),
                                aligned_input.schema().as_ref(),
                                config.case_sensitive,
                            )?
                        } else {
                            Vec::new()
                        };
                        SinkMode::OverwriteUsing {
                            columns: col_names,
                            case_sensitive: config.case_sensitive,
                            source_keys,
                        }
                    } else {
                        resolve_insert_overwrite_mode(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            overwrite,
                            replace_condition,
                            &resolved_parts,
                            &target_schema,
                        )
                        .await?
                    };
                    let aligned_input = enforce_delta_write_constraints(
                        session_ctx,
                        &state,
                        config,
                        Arc::clone(&kernels),
                        aligned_input,
                        &format,
                        path_part,
                        &sink_mode,
                        &table_props,
                        &[],
                        &partition_by,
                        None,
                    )
                    .await?;
                    return build_streaming_writer_with_identities(
                        session_ctx,
                        &state,
                        config,
                        aligned_input,
                        format,
                        path_part.clone(),
                        sink_mode,
                        table_props,
                        Vec::new(),
                        partition_by,
                        None,
                        true,
                        identity_to_track,
                    )
                    .await;
                }
            }
            let manager = task_ctx.extension::<CatalogManager>()?;
            let (status, effective_table_parts, lake_relation_options) =
                resolve_writable_table_or_lake_relation(
                    session_ctx,
                    manager.as_ref(),
                    &table_parts,
                    true,
                )
                .await?;
            if matches!(
                status.kind,
                TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. }
            ) && !partition.is_empty()
            {
                return Err(DataFusionError::NotImplemented(
                    "PARTITION for writes to temporary views".to_string(),
                ));
            }
            let (
                format,
                path,
                mut target_columns,
                mut partition_by,
                table_props,
                mut extra_options,
            ) = match status.kind {
                TableKind::Table {
                    columns,
                    location: Some(loc),
                    format,
                    partition_by,
                    properties,
                    ..
                } => (
                    format.to_ascii_lowercase(),
                    loc,
                    columns,
                    partition_by,
                    properties,
                    Vec::new(),
                ),
                TableKind::TemporaryView {
                    columns,
                    source: Some(src),
                    ..
                }
                | TableKind::GlobalTemporaryView {
                    columns,
                    source: Some(src),
                    ..
                } => {
                    let path = src
                        .options
                        .iter()
                        .rev()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                        .map(|(_, v)| v.clone())
                        .ok_or_else(|| {
                            DataFusionError::Plan(
                                "temporary view source has no path option".to_string(),
                            )
                        })?;
                    (
                        src.format.to_ascii_lowercase(),
                        path,
                        columns,
                        Vec::new(),
                        Vec::new(),
                        src.options,
                    )
                }
                _ => {
                    return Err(DataFusionError::Plan(
                        "target table does not have a writable location".to_string(),
                    ));
                }
            };
            extra_options.extend(lake_relation_options);
            let lakehouse_table = resolve_write_lakehouse_table(
                session_ctx,
                manager.as_ref(),
                &effective_table_parts,
            )
            .await;
            if let Some((refreshed_cols, refreshed_parts, _)) = infer_lake_path_metadata_with_ctx(
                session_ctx,
                &state,
                config,
                &format,
                &path,
                lakehouse_table.clone(),
                &table_props,
            )
            .await
            {
                if !refreshed_cols.is_empty() {
                    target_columns = merge_refreshed_target_columns(
                        refreshed_cols,
                        &target_columns,
                        config.case_sensitive,
                    );
                }
                if !refreshed_parts.is_empty() {
                    partition_by = refreshed_parts;
                }
            } else if target_columns.is_empty()
                && let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                && let Ok(ds) = registry.get_data_source(&format)
                && let Ok(Some((inferred_schema, inferred_parts))) = ds
                    .infer_file_table_schema(
                        &state,
                        SourceInfo {
                            paths: vec![path.clone()],
                            lakehouse_table: lakehouse_table.clone(),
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
                    .await
            {
                target_columns = inferred_schema
                    .fields()
                    .iter()
                    .map(|field| TableColumnStatus {
                        metadata: field
                            .metadata()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        is_partition: inferred_parts
                            .iter()
                            .any(|p| p.eq_ignore_ascii_case(field.name())),
                        is_bucket: false,
                        is_cluster: false,
                    })
                    .collect();
                if partition_by.is_empty() && !inferred_parts.is_empty() {
                    partition_by =
                        sail_common_datafusion::catalog::identity_partition_fields(&inferred_parts);
                }
            }
            let raw_input_schema = input.schema();
            let pre_target_schema = if target_columns.is_empty() {
                Arc::clone(&raw_input_schema)
            } else {
                Arc::new(arrow_schema::Schema::new(
                    target_columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                ))
            };
            let pre_replace_on = if let spec::InsertMode::ReplaceOn {
                condition,
                target_alias,
                by_name,
            } = &mode
            {
                if !format.eq_ignore_ascii_case("delta") {
                    return Err(DataFusionError::Plan(
                        "REPLACE ON requires a Delta table".to_string(),
                    ));
                }
                Some(
                    resolve_replace_on_plan(
                        session_ctx,
                        config,
                        Arc::clone(&kernels),
                        condition.as_ref(),
                        target_alias.as_ref().map(|a| a.as_ref()),
                        source_alias.as_deref(),
                        &pre_target_schema,
                        &raw_input_schema,
                        *by_name,
                    )
                    .await?,
                )
            } else {
                None
            };
            let extra_tail = pre_replace_on
                .as_ref()
                .map(|r| r.originals.as_slice())
                .unwrap_or(&[]);
            let is_listing_table = session_ctx
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|reg| reg.get_data_source(&format).ok())
                .is_some_and(|ds| ds.supports_registered_partitions());
            let resolved_parts = resolve_insert_partition_clause(
                session_ctx,
                config,
                Arc::clone(&kernels),
                &partition,
                &format,
                &target_columns,
                &partition_by,
                is_listing_table,
            )
            .await?;
            let (input, target_columns) = if format.eq_ignore_ascii_case("delta")
                && let spec::InsertMode::ReplaceUsing { columns, by_name } = &mode
            {
                let col_names: Vec<String> =
                    columns.iter().map(|c| c.as_ref().to_string()).collect();
                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                    session_ctx,
                    state: &state,
                    config,
                    target_columns: &target_columns,
                    table_properties: &table_props,
                    partition_by: &partition_by,
                    columns: &col_names,
                    by_name: *by_name,
                    sql_insert: true,
                    merge_schema: false,
                };
                crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
            } else {
                (input, target_columns)
            };
            let (aligned_input, identity_to_track) = align_input_to_table_columns(
                session_ctx,
                config,
                Arc::clone(&kernels),
                input,
                &target_columns,
                &mode,
                &resolved_parts,
                &format,
                config.case_sensitive,
                config.ansi_mode,
                &config.session_timezone,
                extra_tail,
            )
            .await?;
            let target_schema = aligned_input.schema();
            let (sink_mode, overwrite_static_partition) = if let Some(resolved) = pre_replace_on {
                (resolved.sink_mode, Vec::new())
            } else if let spec::InsertMode::ReplaceUsing { columns, by_name } = &mode {
                if !format.eq_ignore_ascii_case("delta") {
                    return Err(DataFusionError::Plan(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                let col_names: Vec<String> =
                    columns.iter().map(|c| c.as_ref().to_string()).collect();
                let source_keys = if *by_name {
                    crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                        &col_names,
                        raw_input_schema.as_ref(),
                        aligned_input.schema().as_ref(),
                        config.case_sensitive,
                    )?
                } else {
                    Vec::new()
                };
                (
                    SinkMode::OverwriteUsing {
                        columns: col_names,
                        case_sensitive: config.case_sensitive,
                        source_keys,
                    },
                    Vec::new(),
                )
            } else if is_listing_table {
                resolve_listing_insert_overwrite_mode(
                    config,
                    overwrite,
                    &partition,
                    &resolved_parts,
                    &target_columns,
                    &partition_by,
                )?
            } else {
                let sm = resolve_insert_overwrite_mode(
                    session_ctx,
                    config,
                    Arc::clone(&kernels),
                    overwrite,
                    replace_condition,
                    &resolved_parts,
                    &target_schema,
                )
                .await?;
                (sm, Vec::new())
            };
            let aligned_input = enforce_delta_write_constraints(
                session_ctx,
                &state,
                config,
                kernels,
                aligned_input,
                &format,
                &path,
                &sink_mode,
                &table_props,
                &extra_options,
                &partition_by,
                lakehouse_table.clone(),
            )
            .await?;
            build_streaming_writer_full(
                session_ctx,
                &state,
                config,
                aligned_input,
                format,
                path,
                sink_mode,
                table_props,
                extra_options,
                partition_by,
                lakehouse_table,
                true,
                identity_to_track,
                overwrite_static_partition,
                None,
            )
            .await
        }
        WriteAction::Write(write) => {
            let partition_by = extract_partition_fields(&write.partitioning_columns);
            let sink_mode = save_mode_to_sink_mode(write.mode.as_ref());
            let source_alias = extract_source_qualifier(&write.input);
            match &write.save_type {
                spec::SaveType::Path(path_arg) => {
                    let format = write
                        .source
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    let p = path_arg.as_str();
                    let raw_input_schema = input.schema();
                    let merge_schema =
                        find_option_ci(&write.options, &["mergeSchema", "merge_schema"])
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                    let overwrite_schema =
                        find_option_ci(&write.options, &["overwriteSchema", "overwrite_schema"])
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                    let has_selective_overwrite = has_replace_matching_options(&write.options)
                        || find_option_ci(&write.options, &["replaceWhere", "replace_where"])
                            .is_some();
                    let inferred = if format.eq_ignore_ascii_case("delta")
                        && (has_selective_overwrite
                            || (!overwrite_schema
                                && matches!(sink_mode, SinkMode::Append | SinkMode::Overwrite)))
                    {
                        infer_lake_path_metadata(session_ctx, &state, config, &format, p).await
                    } else {
                        None
                    };
                    let inferred_cols = inferred.as_ref().map(|(cols, _, _)| cols.clone());
                    let inferred_parts = inferred
                        .as_ref()
                        .map(|(_, parts, _)| parts.clone())
                        .unwrap_or_default();
                    let inferred_props = inferred
                        .as_ref()
                        .map(|(_, _, props)| props.clone())
                        .unwrap_or_default();
                    if format.eq_ignore_ascii_case("delta")
                        && matches!(sink_mode, SinkMode::Overwrite)
                        && find_option_ci(&write.options, &["replaceOn", "replace_on"]).is_some()
                        && inferred_cols.is_none()
                    {
                        return Err(DataFusionError::Plan(
                            "REPLACE ON requires an existing Delta table".to_string(),
                        ));
                    }
                    let target_schema = inferred_cols
                        .as_ref()
                        .filter(|cols| !cols.is_empty())
                        .map(|cols| {
                            Arc::new(arrow_schema::Schema::new(
                                cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                            ))
                        })
                        .unwrap_or_else(|| Arc::clone(&raw_input_schema));
                    let (mut sink_mode, replace_on_originals) = resolve_effective_overwrite_mode(
                        session_ctx,
                        config,
                        Arc::clone(&kernels),
                        sink_mode,
                        &target_schema,
                        &raw_input_schema,
                        source_alias.as_deref(),
                        true,
                        &write.options,
                        None,
                    )
                    .await?;
                    let input = if let Some(target_columns) = inferred_cols.as_deref()
                        && matches!(
                            sink_mode,
                            SinkMode::OverwriteOn { .. } | SinkMode::OverwriteUsing { .. }
                        )
                        && !overwrite_schema
                    {
                        let (pre_input, effective_cols) =
                            if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
                                let rm_ctx =
                                    crate::services::replace_matching::ReplaceMatchingContext {
                                        session_ctx,
                                        state: &state,
                                        config,
                                        target_columns,
                                        table_properties: &inferred_props,
                                        partition_by: &inferred_parts,
                                        columns,
                                        by_name: true,
                                        sql_insert: false,
                                        merge_schema,
                                    };
                                crate::services::replace_matching::prepare_replace_matching_input(
                                    &rm_ctx, input,
                                )?
                            } else {
                                (input, target_columns.to_vec())
                            };
                        let (aligned, _) = align_delta_save_as_table_input(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            pre_input,
                            &effective_cols,
                            merge_schema,
                            true,
                            &replace_on_originals,
                        )
                        .await?;
                        if let SinkMode::OverwriteUsing {
                            columns,
                            case_sensitive,
                            source_keys,
                        } = &mut sink_mode
                        {
                            *source_keys = crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                columns,
                                raw_input_schema.as_ref(),
                                aligned.schema().as_ref(),
                                *case_sensitive,
                            )?;
                        }
                        aligned
                    } else if let Some(target_columns) = inferred_cols.as_deref()
                        && !overwrite_schema
                        && target_columns
                            .iter()
                            .any(|c| c.generated_always_as.is_some())
                    {
                        let (aligned, _) = align_delta_save_as_table_input(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            input,
                            target_columns,
                            merge_schema,
                            has_selective_overwrite,
                            &replace_on_originals,
                        )
                        .await?;
                        aligned
                    } else if let Some(target_columns) = inferred_cols.as_deref()
                        && has_selective_overwrite
                    {
                        align_delta_path_input_case_insensitive(
                            input,
                            target_columns,
                            &replace_on_originals,
                        )?
                    } else {
                        input
                    };
                    let input = enforce_delta_write_constraints(
                        session_ctx,
                        &state,
                        config,
                        kernels,
                        input,
                        &format,
                        p,
                        &sink_mode,
                        &[],
                        &write.options,
                        &partition_by,
                        None,
                    )
                    .await?;
                    let write_cluster_by = parse_cluster_by_identifiers(&write.clustering_columns)?;
                    build_streaming_writer_with_cluster(
                        session_ctx,
                        &state,
                        config,
                        input,
                        format,
                        p.to_string(),
                        sink_mode,
                        Vec::new(),
                        write.options,
                        partition_by,
                        None,
                        false,
                        write_cluster_by,
                    )
                    .await
                }
                spec::SaveType::Table { table, save_method } => {
                    let table_parts: Vec<String> = table.clone().into();
                    if let [format_part, path_part] = table_parts.as_slice() {
                        let format = format_part.to_ascii_lowercase();
                        if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                            && registry.get_data_source(&format).is_ok()
                        {
                            let is_insert =
                                matches!(save_method, spec::TableSaveMethod::InsertInto);
                            let raw_input_schema = input.schema();
                            let inferred = if is_insert
                                || (format.eq_ignore_ascii_case("delta")
                                    && (has_replace_matching_options(&write.options)
                                        || find_option_ci(
                                            &write.options,
                                            &["replaceWhere", "replace_where"],
                                        )
                                        .is_some()))
                            {
                                infer_lake_path_metadata(
                                    session_ctx,
                                    &state,
                                    config,
                                    &format,
                                    path_part,
                                )
                                .await
                            } else {
                                None
                            };
                            let pre_target_schema = inferred
                                .as_ref()
                                .filter(|(cols, _, _)| !cols.is_empty())
                                .map(|(cols, _, _)| {
                                    Arc::new(arrow_schema::Schema::new(
                                        cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                                    ))
                                })
                                .unwrap_or_else(|| Arc::clone(&raw_input_schema));
                            let (mut sink_mode, replace_on_originals) =
                                resolve_effective_overwrite_mode(
                                    session_ctx,
                                    config,
                                    Arc::clone(&kernels),
                                    sink_mode,
                                    &pre_target_schema,
                                    &raw_input_schema,
                                    source_alias.as_deref(),
                                    !is_insert,
                                    &write.options,
                                    None,
                                )
                                .await?;
                            let merge_schema =
                                find_option_ci(&write.options, &["mergeSchema", "merge_schema"])
                                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                            let (aligned_input, effective_part_by, table_props, identity_to_track) =
                                if is_insert
                                    && let Some((target_columns, part_by, props)) = inferred
                                {
                                    let (pre_input, effective_cols) =
                                        if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode
                                        {
                                            let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                                            session_ctx,
                                            state: &state,
                                            config,
                                            target_columns: &target_columns,
                                            table_properties: &props,
                                            partition_by: &part_by,
                                            columns,
                                            by_name: false,
                                            sql_insert: false,
                                            merge_schema,
                                        };
                                            crate::services::replace_matching::prepare_replace_matching_input(
                                            &rm_ctx, input,
                                        )?
                                        } else {
                                            (input, target_columns)
                                        };
                                    let empty_parts = ResolvedInsertPartitions {
                                        static_values: Vec::new(),
                                    };
                                    let (aligned, tracked) = align_input_to_table_columns(
                                        session_ctx,
                                        config,
                                        Arc::clone(&kernels),
                                        pre_input,
                                        &effective_cols,
                                        &spec::InsertMode::InsertByPosition { overwrite: false },
                                        &empty_parts,
                                        &format,
                                        config.case_sensitive,
                                        config.ansi_mode,
                                        &config.session_timezone,
                                        &replace_on_originals,
                                    )
                                    .await?;
                                    (
                                        aligned,
                                        if partition_by.is_empty() {
                                            part_by
                                        } else {
                                            partition_by
                                        },
                                        props,
                                        tracked,
                                    )
                                } else if let Some((target_columns, part_by, props)) = inferred {
                                    if matches!(
                                        sink_mode,
                                        SinkMode::OverwriteOn { .. }
                                            | SinkMode::OverwriteUsing { .. }
                                    ) {
                                        let (pre_input, effective_cols) =
                                            if let SinkMode::OverwriteUsing { columns, .. } =
                                                &sink_mode
                                            {
                                                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                                                    session_ctx,
                                                    state: &state,
                                                    config,
                                                    target_columns: &target_columns,
                                                    table_properties: &props,
                                                    partition_by: &part_by,
                                                    columns,
                                                    by_name: true,
                                                    sql_insert: false,
                                                    merge_schema,
                                                };
                                                crate::services::replace_matching::prepare_replace_matching_input(
                                                    &rm_ctx, input,
                                                )?
                                            } else {
                                                (input, target_columns)
                                            };
                                        let (aligned, tracked) = align_delta_save_as_table_input(
                                            session_ctx,
                                            config,
                                            Arc::clone(&kernels),
                                            pre_input,
                                            &effective_cols,
                                            merge_schema,
                                            true,
                                            &replace_on_originals,
                                        )
                                        .await?;
                                        if let SinkMode::OverwriteUsing {
                                            columns,
                                            case_sensitive,
                                            source_keys,
                                        } = &mut sink_mode
                                        {
                                            *source_keys = crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                                columns,
                                                raw_input_schema.as_ref(),
                                                aligned.schema().as_ref(),
                                                *case_sensitive,
                                            )?;
                                        }
                                        (aligned, part_by, props, tracked)
                                    } else {
                                        let aligned = align_delta_path_input_case_insensitive(
                                            input,
                                            &target_columns,
                                            &replace_on_originals,
                                        )?;
                                        (aligned, partition_by, Vec::new(), Vec::new())
                                    }
                                } else {
                                    (input, partition_by, Vec::new(), Vec::new())
                                };
                            let aligned_input = enforce_delta_write_constraints(
                                session_ctx,
                                &state,
                                config,
                                kernels,
                                aligned_input,
                                &format,
                                path_part,
                                &sink_mode,
                                &table_props,
                                &write.options,
                                &effective_part_by,
                                None,
                            )
                            .await?;
                            return build_streaming_writer_with_identities(
                                session_ctx,
                                &state,
                                config,
                                aligned_input,
                                format,
                                path_part.clone(),
                                sink_mode,
                                table_props,
                                write.options,
                                effective_part_by,
                                None,
                                is_insert,
                                identity_to_track,
                            )
                            .await;
                        }
                    }
                    let manager = task_ctx.extension::<CatalogManager>()?;
                    match save_method {
                        spec::TableSaveMethod::InsertInto => {
                            let (status, effective_table_parts, lake_relation_options) =
                                resolve_writable_table_or_lake_relation(
                                    session_ctx,
                                    manager.as_ref(),
                                    &table_parts,
                                    true,
                                )
                                .await?;
                            let mut effective_options = write.options;
                            effective_options.extend(lake_relation_options);
                            let (format, path, target_columns, table_parts_cols, table_props) =
                                match status.kind {
                                    TableKind::Table {
                                        columns,
                                        location: Some(loc),
                                        format,
                                        partition_by,
                                        properties,
                                        ..
                                    } => (
                                        format.to_ascii_lowercase(),
                                        loc,
                                        columns,
                                        partition_by,
                                        properties,
                                    ),
                                    TableKind::TemporaryView {
                                        columns,
                                        source: Some(src),
                                        ..
                                    }
                                    | TableKind::GlobalTemporaryView {
                                        columns,
                                        source: Some(src),
                                        ..
                                    } => {
                                        let path = src
                                            .options
                                            .iter()
                                            .rev()
                                            .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                                            .map(|(_, v)| v.clone())
                                            .ok_or_else(|| {
                                                DataFusionError::Plan(
                                                    "temporary view source has no path option"
                                                        .to_string(),
                                                )
                                            })?;
                                        effective_options.extend(src.options);
                                        (
                                            src.format.to_ascii_lowercase(),
                                            path,
                                            columns,
                                            Vec::new(),
                                            Vec::new(),
                                        )
                                    }
                                    _ => {
                                        return Err(DataFusionError::Plan(
                                            "table does not have a writable location".to_string(),
                                        ));
                                    }
                                };
                            let insert_base_mode = match sink_mode {
                                SinkMode::ErrorIfExists | SinkMode::IgnoreIfExists => {
                                    SinkMode::Append
                                }
                                other => other,
                            };
                            let lakehouse_table = resolve_write_lakehouse_table(
                                session_ctx,
                                manager.as_ref(),
                                &effective_table_parts,
                            )
                            .await;
                            let (target_columns, live_table_props) =
                                if let Some((refreshed_cols, _, refreshed_props)) =
                                    infer_lake_path_metadata_with_ctx(
                                        session_ctx,
                                        &state,
                                        config,
                                        &format,
                                        &path,
                                        lakehouse_table.clone(),
                                        &table_props,
                                    )
                                    .await
                                {
                                    let mut merged_props = table_props.clone();
                                    merged_props.extend(refreshed_props);
                                    let cols = if refreshed_cols.is_empty() {
                                        target_columns
                                    } else {
                                        merge_refreshed_target_columns(
                                            refreshed_cols,
                                            &target_columns,
                                            config.case_sensitive,
                                        )
                                    };
                                    (cols, merged_props)
                                } else {
                                    (target_columns, table_props.clone())
                                };
                            let raw_input_schema = input.schema();
                            let pre_target_schema = if target_columns.is_empty() {
                                Arc::clone(&raw_input_schema)
                            } else {
                                Arc::new(arrow_schema::Schema::new(
                                    target_columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                                ))
                            };
                            let insert_overwrite_options: Vec<(String, String)> = effective_options
                                .iter()
                                .filter(|(k, _)| {
                                    !k.eq_ignore_ascii_case("replaceWhere")
                                        && !k.eq_ignore_ascii_case("replace_where")
                                })
                                .cloned()
                                .collect();
                            let (sink_mode, replace_on_originals) =
                                resolve_effective_overwrite_mode(
                                    session_ctx,
                                    config,
                                    Arc::clone(&kernels),
                                    insert_base_mode,
                                    &pre_target_schema,
                                    &raw_input_schema,
                                    source_alias.as_deref(),
                                    false,
                                    &insert_overwrite_options,
                                    None,
                                )
                                .await?;
                            let merge_schema = find_option_ci(
                                &insert_overwrite_options,
                                &["mergeSchema", "merge_schema"],
                            )
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                            let (input, target_columns) = if format.eq_ignore_ascii_case("delta")
                                && let SinkMode::OverwriteUsing { columns, .. } = &sink_mode
                            {
                                let rm_ctx =
                                    crate::services::replace_matching::ReplaceMatchingContext {
                                        session_ctx,
                                        state: &state,
                                        config,
                                        target_columns: &target_columns,
                                        table_properties: &live_table_props,
                                        partition_by: &table_parts_cols,
                                        columns,
                                        by_name: false,
                                        sql_insert: false,
                                        merge_schema,
                                    };
                                crate::services::replace_matching::prepare_replace_matching_input(
                                    &rm_ctx, input,
                                )?
                            } else {
                                (input, target_columns)
                            };
                            let empty_parts = ResolvedInsertPartitions {
                                static_values: Vec::new(),
                            };
                            let (aligned, identity_to_track) = align_input_to_table_columns(
                                session_ctx,
                                config,
                                Arc::clone(&kernels),
                                input,
                                &target_columns,
                                &spec::InsertMode::InsertByPosition { overwrite: false },
                                &empty_parts,
                                &format,
                                config.case_sensitive,
                                config.ansi_mode,
                                &config.session_timezone,
                                &replace_on_originals,
                            )
                            .await?;
                            let aligned = enforce_delta_write_constraints(
                                session_ctx,
                                &state,
                                config,
                                kernels,
                                aligned,
                                &format,
                                &path,
                                &sink_mode,
                                &table_props,
                                &insert_overwrite_options,
                                &table_parts_cols,
                                lakehouse_table.clone(),
                            )
                            .await?;
                            build_streaming_writer_with_identities(
                                session_ctx,
                                &state,
                                config,
                                aligned,
                                format,
                                path,
                                sink_mode,
                                table_props,
                                insert_overwrite_options,
                                table_parts_cols,
                                lakehouse_table,
                                true,
                                identity_to_track,
                            )
                            .await
                        }
                        spec::TableSaveMethod::SaveAsTable => {
                            let existing_table = manager.get_table(&table_parts).await.ok();
                            if matches!(write.mode, Some(spec::SaveMode::IgnoreIfExists))
                                && existing_table.is_some()
                            {
                                return Ok(Arc::new(EmptyExec::new(Arc::new(
                                    arrow_schema::Schema::empty(),
                                ))));
                            }
                            let fmt = write
                                .source
                                .as_deref()
                                .unwrap_or(&config.default_table_file_format)
                                .to_ascii_lowercase();
                            // V1 `saveAsTable(overwrite)` on an existing Delta table performs an
                            // in-place overwrite (preserving the existing table location, schema,
                            // and metadata for `replaceWhere` / schema compatibility checks).
                            if matches!(write.mode, Some(spec::SaveMode::Overwrite))
                                && let Some(status) = existing_table.as_ref()
                                && let TableKind::Table {
                                    columns: existing_cols,
                                    location: Some(existing_loc),
                                    format: existing_fmt,
                                    partition_by: existing_parts,
                                    properties: existing_props,
                                    ..
                                } = &status.kind
                                && existing_fmt.eq_ignore_ascii_case("delta")
                                && (write.source.is_none()
                                    || write
                                        .source
                                        .as_deref()
                                        .is_some_and(|s| s.eq_ignore_ascii_case("delta")))
                            {
                                validate_write_options_before_create(
                                    session_ctx,
                                    &state,
                                    config,
                                    "delta",
                                    existing_props,
                                    &write.options,
                                    false,
                                )?;
                                let lakehouse_table = resolve_write_lakehouse_table(
                                    session_ctx,
                                    manager.as_ref(),
                                    &table_parts,
                                )
                                .await;
                                let (live_cols, live_parts, live_props) = if let Some((
                                    refreshed_cols,
                                    refreshed_parts,
                                    refreshed_props,
                                )) =
                                    infer_lake_path_metadata_with_ctx(
                                        session_ctx,
                                        &state,
                                        config,
                                        "delta",
                                        existing_loc,
                                        lakehouse_table.clone(),
                                        existing_props,
                                    )
                                    .await
                                {
                                    let mut merged_props = existing_props.clone();
                                    merged_props.extend(refreshed_props);
                                    (
                                        if refreshed_cols.is_empty() {
                                            existing_cols.clone()
                                        } else {
                                            refreshed_cols
                                        },
                                        if refreshed_parts.is_empty() {
                                            existing_parts.clone()
                                        } else {
                                            refreshed_parts
                                        },
                                        merged_props,
                                    )
                                } else {
                                    (
                                        existing_cols.clone(),
                                        existing_parts.clone(),
                                        existing_props.clone(),
                                    )
                                };
                                let target_schema = if live_cols.is_empty() {
                                    input.schema()
                                } else {
                                    Arc::new(arrow_schema::Schema::new(
                                        live_cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                                    ))
                                };
                                let overwrite_schema = write.options.iter().rev().any(|(k, v)| {
                                    (k.eq_ignore_ascii_case("overwriteSchema")
                                        || k.eq_ignore_ascii_case("overwrite_schema"))
                                        && v.eq_ignore_ascii_case("true")
                                });
                                let merge_schema = write.options.iter().rev().any(|(k, v)| {
                                    (k.eq_ignore_ascii_case("mergeSchema")
                                        || k.eq_ignore_ascii_case("merge_schema"))
                                        && v.eq_ignore_ascii_case("true")
                                });
                                let has_replace_where = find_option_ci(
                                    &write.options,
                                    &["replaceWhere", "replace_where"],
                                )
                                .is_some();
                                let raw_input_schema = input.schema();
                                let (mut effective_sink_mode, replace_on_originals) =
                                    if overwrite_schema
                                        && !has_replace_where
                                        && !has_replace_matching_options(&write.options)
                                    {
                                        (SinkMode::Overwrite, Vec::new())
                                    } else {
                                        resolve_effective_overwrite_mode(
                                            session_ctx,
                                            config,
                                            Arc::clone(&kernels),
                                            SinkMode::Overwrite,
                                            &target_schema,
                                            &raw_input_schema,
                                            source_alias.as_deref(),
                                            true,
                                            &write.options,
                                            None,
                                        )
                                        .await?
                                    };
                                let (aligned_input, identity_to_track) = if overwrite_schema
                                    && !has_replace_where
                                    && !has_replace_matching_options(&write.options)
                                {
                                    (input, Vec::new())
                                } else {
                                    let (pre_input, effective_cols) =
                                        if let SinkMode::OverwriteUsing { columns, .. } =
                                            &effective_sink_mode
                                        {
                                            let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                                                session_ctx,
                                                state: &state,
                                                config,
                                                target_columns: &live_cols,
                                                table_properties: &live_props,
                                                partition_by: &live_parts,
                                                columns,
                                                by_name: true,
                                                sql_insert: false,
                                                merge_schema,
                                            };
                                            crate::services::replace_matching::prepare_replace_matching_input(
                                                &rm_ctx, input,
                                            )?
                                        } else {
                                            (input, live_cols)
                                        };
                                    let (aligned, tracked) = align_delta_save_as_table_input(
                                        session_ctx,
                                        config,
                                        Arc::clone(&kernels),
                                        pre_input,
                                        &effective_cols,
                                        merge_schema,
                                        has_replace_where,
                                        &replace_on_originals,
                                    )
                                    .await?;
                                    if let SinkMode::OverwriteUsing {
                                        columns,
                                        case_sensitive,
                                        source_keys,
                                    } = &mut effective_sink_mode
                                    {
                                        *source_keys = crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                            columns,
                                            raw_input_schema.as_ref(),
                                            aligned.schema().as_ref(),
                                            *case_sensitive,
                                        )?;
                                    }
                                    (aligned, tracked)
                                };
                                let out_parts = if partition_by.is_empty() {
                                    live_parts
                                } else {
                                    partition_by
                                };
                                let aligned_input = enforce_delta_write_constraints(
                                    session_ctx,
                                    &state,
                                    config,
                                    kernels,
                                    aligned_input,
                                    "delta",
                                    existing_loc,
                                    &effective_sink_mode,
                                    existing_props,
                                    &write.options,
                                    &out_parts,
                                    lakehouse_table.clone(),
                                )
                                .await?;
                                let write_cluster_by =
                                    parse_cluster_by_identifiers(&write.clustering_columns)?;
                                return build_streaming_writer_full(
                                    session_ctx,
                                    &state,
                                    config,
                                    aligned_input,
                                    "delta".to_string(),
                                    existing_loc.clone(),
                                    effective_sink_mode,
                                    existing_props.clone(),
                                    write.options,
                                    out_parts,
                                    lakehouse_table,
                                    false,
                                    identity_to_track,
                                    Vec::new(),
                                    write_cluster_by,
                                )
                                .await;
                            }
                            let create_mode = match write
                                .mode
                                .as_ref()
                                .unwrap_or(&spec::SaveMode::ErrorIfExists)
                            {
                                spec::SaveMode::Overwrite => spec::CreateTableMode::CreateOrReplace,
                                spec::SaveMode::IgnoreIfExists | spec::SaveMode::Append => {
                                    spec::CreateTableMode::CreateIfNotExists
                                }
                                spec::SaveMode::ErrorIfExists => spec::CreateTableMode::Create,
                            };
                            if fmt.eq_ignore_ascii_case("delta")
                                && (existing_table.is_none() || create_mode.is_replace())
                                && has_replace_matching_options(&write.options)
                            {
                                return Err(DataFusionError::Plan(
                                    "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine create or replace table with replaceUsing or replaceOn"
                                        .to_string(),
                                ));
                            }
                            let properties =
                                filter_create_table_properties(&fmt, Vec::new(), &write.options);
                            validate_write_options_before_create(
                                session_ctx,
                                &state,
                                config,
                                &fmt,
                                &properties,
                                &write.options,
                                create_mode.is_replace(),
                            )?;
                            let explicit_path = write
                                .options
                                .iter()
                                .rev()
                                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                                .map(|(_, v)| v.clone());
                            let location = resolve_create_or_replace_location(
                                session_ctx,
                                manager.as_ref(),
                                config,
                                table,
                                explicit_path.as_deref(),
                                create_mode.is_replace(),
                            )
                            .await
                            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                            let schema = input.schema();
                            let columns = schema
                                .fields()
                                .iter()
                                .map(|f| CreateTableColumnOptions {
                                    metadata: f
                                        .metadata()
                                        .iter()
                                        .map(|(k, v)| (k.clone(), v.clone()))
                                        .collect(),
                                    name: f.name().clone(),
                                    data_type: f.data_type().clone(),
                                    nullable: f.is_nullable(),
                                    comment: None,
                                    default: None,
                                    generated_always_as: None,
                                    identity: None,
                                })
                                .collect();
                            let write_cluster_by =
                                parse_cluster_by_identifiers(&write.clustering_columns)?;
                            let create_options = CreateTableOptions {
                                columns,
                                comment: None,
                                constraints: Vec::new(),
                                location: Some(location.clone()),
                                format: fmt.clone(),
                                partition_by: partition_by.clone(),
                                sort_by: Vec::new(),
                                bucket_by: None,
                                cluster_by: write_cluster_by.clone(),
                                mode: create_mode,
                                properties: properties.clone(),
                                is_external: write
                                    .options
                                    .iter()
                                    .any(|(k, _)| k.eq_ignore_ascii_case("path")),
                                is_write_precondition: true,
                            };
                            if fmt.eq_ignore_ascii_case("iceberg")
                                && create_mode.is_replace()
                                && let Some((replacement, lakehouse_table, out_path)) =
                                    stage_iceberg_table_replacement(
                                        session_ctx,
                                        manager.as_ref(),
                                        &table_parts,
                                        create_options.clone(),
                                    )
                                    .await?
                            {
                                return build_streaming_writer(
                                    session_ctx,
                                    &state,
                                    config,
                                    input,
                                    fmt,
                                    out_path,
                                    SinkMode::ReplaceTable {
                                        replacement: Box::new(replacement),
                                        mode: spec::SaveMode::Overwrite,
                                    },
                                    properties,
                                    write.options,
                                    partition_by,
                                    lakehouse_table,
                                    false,
                                )
                                .await;
                            }
                            let create_cmd = CatalogCommand::CreateTable {
                                table: table_parts.clone(),
                                options: create_options,
                            };
                            create_cmd
                                .execute(task_ctx.as_ref(), manager.as_ref())
                                .await
                                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                            let status = manager
                                .get_table(&table_parts)
                                .await
                                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                            let (out_fmt, out_path, out_parts, out_props) = match status.kind {
                                TableKind::Table {
                                    location: Some(loc),
                                    format,
                                    partition_by,
                                    properties,
                                    ..
                                } => (format.to_ascii_lowercase(), loc, partition_by, properties),
                                _ => (fmt, location, partition_by, properties),
                            };
                            let lakehouse_table = resolve_write_lakehouse_table(
                                session_ctx,
                                manager.as_ref(),
                                &table_parts,
                            )
                            .await;
                            let effective_sink_mode = match sink_mode {
                                SinkMode::ErrorIfExists => SinkMode::Append,
                                other => other,
                            };
                            let iceberg_merge_schema =
                                find_option_ci(&write.options, &["mergeSchema", "merge_schema"])
                                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                            let input = if matches!(write.mode, Some(spec::SaveMode::Append))
                                && out_fmt.eq_ignore_ascii_case("iceberg")
                                && !iceberg_merge_schema
                                && let Some(existing_status) = existing_table.as_ref()
                                && let TableKind::Table {
                                    columns: existing_cols,
                                    ..
                                } = &existing_status.kind
                                && !existing_cols.is_empty()
                            {
                                let target_cols = if let Some((refreshed_cols, _, _)) =
                                    infer_lake_path_metadata_with_ctx(
                                        session_ctx,
                                        &state,
                                        config,
                                        &out_fmt,
                                        &out_path,
                                        lakehouse_table.clone(),
                                        &out_props,
                                    )
                                    .await
                                {
                                    if refreshed_cols.is_empty() {
                                        existing_cols.clone()
                                    } else {
                                        merge_refreshed_target_columns(
                                            refreshed_cols,
                                            existing_cols,
                                            config.case_sensitive,
                                        )
                                    }
                                } else {
                                    existing_cols.clone()
                                };
                                let empty_parts = ResolvedInsertPartitions {
                                    static_values: Vec::new(),
                                };
                                let (aligned, _) = align_input_to_table_columns(
                                    session_ctx,
                                    config,
                                    Arc::clone(&kernels),
                                    input,
                                    &target_cols,
                                    &spec::InsertMode::InsertByName { overwrite: false },
                                    &empty_parts,
                                    &out_fmt,
                                    config.case_sensitive,
                                    config.ansi_mode,
                                    &config.session_timezone,
                                    &[],
                                )
                                .await?;
                                aligned
                            } else {
                                input
                            };
                            let save_options: Vec<(String, String)> = write
                                .options
                                .into_iter()
                                .filter(|(k, _)| {
                                    !k.eq_ignore_ascii_case("replaceWhere")
                                        && !k.eq_ignore_ascii_case("replace_where")
                                })
                                .collect();
                            let input = enforce_delta_write_constraints(
                                session_ctx,
                                &state,
                                config,
                                kernels,
                                input,
                                &out_fmt,
                                &out_path,
                                &effective_sink_mode,
                                &out_props,
                                &save_options,
                                &out_parts,
                                lakehouse_table.clone(),
                            )
                            .await?;
                            build_streaming_writer_with_cluster(
                                session_ctx,
                                &state,
                                config,
                                input,
                                out_fmt,
                                out_path,
                                effective_sink_mode,
                                out_props,
                                save_options,
                                out_parts,
                                lakehouse_table,
                                false,
                                write_cluster_by,
                            )
                            .await
                        }
                    }
                }
                spec::SaveType::Sink => {
                    let format = write
                        .source
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    let path = write
                        .options
                        .iter()
                        .rev()
                        .find(|(k, _)| {
                            k.eq_ignore_ascii_case("path") || k.eq_ignore_ascii_case("location")
                        })
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default();
                    let raw_input_schema = input.schema();
                    let has_selective_overwrite = has_replace_matching_options(&write.options)
                        || find_option_ci(&write.options, &["replaceWhere", "replace_where"])
                            .is_some();
                    let inferred = if format.eq_ignore_ascii_case("delta")
                        && !path.is_empty()
                        && has_selective_overwrite
                    {
                        infer_lake_path_metadata(session_ctx, &state, config, &format, &path).await
                    } else {
                        None
                    };
                    let inferred_cols = inferred.as_ref().map(|(cols, _, _)| cols.clone());
                    let inferred_parts = inferred
                        .as_ref()
                        .map(|(_, parts, _)| parts.clone())
                        .unwrap_or_default();
                    let inferred_props = inferred
                        .as_ref()
                        .map(|(_, _, props)| props.clone())
                        .unwrap_or_default();
                    if format.eq_ignore_ascii_case("delta")
                        && matches!(sink_mode, SinkMode::Overwrite)
                        && find_option_ci(&write.options, &["replaceOn", "replace_on"]).is_some()
                        && inferred_cols.is_none()
                    {
                        return Err(DataFusionError::Plan(
                            "REPLACE ON requires an existing Delta table".to_string(),
                        ));
                    }
                    let target_schema = inferred_cols
                        .as_ref()
                        .filter(|cols| !cols.is_empty())
                        .map(|cols| {
                            Arc::new(arrow_schema::Schema::new(
                                cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                            ))
                        })
                        .unwrap_or_else(|| Arc::clone(&raw_input_schema));
                    let merge_schema =
                        find_option_ci(&write.options, &["mergeSchema", "merge_schema"])
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                    let overwrite_schema =
                        find_option_ci(&write.options, &["overwriteSchema", "overwrite_schema"])
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                    let (mut sink_mode, replace_on_originals) = resolve_effective_overwrite_mode(
                        session_ctx,
                        config,
                        Arc::clone(&kernels),
                        sink_mode,
                        &target_schema,
                        &raw_input_schema,
                        source_alias.as_deref(),
                        true,
                        &write.options,
                        None,
                    )
                    .await?;
                    let input = if let Some(target_columns) = inferred_cols.as_deref()
                        && matches!(
                            sink_mode,
                            SinkMode::OverwriteOn { .. } | SinkMode::OverwriteUsing { .. }
                        )
                        && !overwrite_schema
                    {
                        let (pre_input, effective_cols) =
                            if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
                                let rm_ctx =
                                    crate::services::replace_matching::ReplaceMatchingContext {
                                        session_ctx,
                                        state: &state,
                                        config,
                                        target_columns,
                                        table_properties: &inferred_props,
                                        partition_by: &inferred_parts,
                                        columns,
                                        by_name: true,
                                        sql_insert: false,
                                        merge_schema,
                                    };
                                crate::services::replace_matching::prepare_replace_matching_input(
                                    &rm_ctx, input,
                                )?
                            } else {
                                (input, target_columns.to_vec())
                            };
                        let (aligned, _) = align_delta_save_as_table_input(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            pre_input,
                            &effective_cols,
                            merge_schema,
                            true,
                            &replace_on_originals,
                        )
                        .await?;
                        if let SinkMode::OverwriteUsing {
                            columns,
                            case_sensitive,
                            source_keys,
                        } = &mut sink_mode
                        {
                            *source_keys = crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                columns,
                                raw_input_schema.as_ref(),
                                aligned.schema().as_ref(),
                                *case_sensitive,
                            )?;
                        }
                        aligned
                    } else if let Some(target_columns) = inferred_cols.as_deref() {
                        align_delta_path_input_case_insensitive(
                            input,
                            target_columns,
                            &replace_on_originals,
                        )?
                    } else {
                        input
                    };
                    let input = if !path.is_empty() {
                        enforce_delta_write_constraints(
                            session_ctx,
                            &state,
                            config,
                            kernels,
                            input,
                            &format,
                            &path,
                            &sink_mode,
                            &[],
                            &write.options,
                            &partition_by,
                            None,
                        )
                        .await?
                    } else {
                        input
                    };
                    let write_cluster_by = parse_cluster_by_identifiers(&write.clustering_columns)?;
                    build_streaming_writer_with_cluster(
                        session_ctx,
                        &state,
                        config,
                        input,
                        format,
                        path,
                        sink_mode,
                        Vec::new(),
                        write.options,
                        partition_by,
                        None,
                        false,
                        write_cluster_by,
                    )
                    .await
                }
            }
        }
        WriteAction::WriteTo(write_to) => {
            let table_parts: Vec<String> = write_to.table.clone().into();
            let partition_by = extract_partition_fields(&write_to.partitioning_columns);
            let source_alias = extract_source_qualifier(&write_to.input);
            if let [format_part, path_part] = table_parts.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                    && registry.get_data_source(&format).is_ok()
                {
                    let (base_sink_mode, explicit_cond) = match &write_to.mode {
                        spec::WriteToMode::Append => (SinkMode::Append, None),
                        spec::WriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        spec::WriteToMode::Create => (SinkMode::ErrorIfExists, None),
                        spec::WriteToMode::Overwrite { condition } => {
                            (SinkMode::Overwrite, Some(condition.as_ref()))
                        }
                        _ => (SinkMode::Overwrite, None),
                    };
                    let target_schema = input.schema();
                    let (sink_mode, _) = resolve_effective_overwrite_mode(
                        session_ctx,
                        config,
                        kernels,
                        base_sink_mode,
                        &target_schema,
                        &target_schema,
                        source_alias.as_deref(),
                        true,
                        &write_to.options,
                        explicit_cond,
                    )
                    .await?;
                    return build_streaming_writer(
                        session_ctx,
                        &state,
                        config,
                        input,
                        format,
                        path_part.clone(),
                        sink_mode,
                        write_to.table_properties,
                        write_to.options,
                        partition_by,
                        None,
                        false,
                    )
                    .await;
                }
            }
            let manager = task_ctx.extension::<CatalogManager>()?;
            let cluster_by = parse_cluster_by_identifiers(&write_to.clustering_columns)?;
            match &write_to.mode {
                spec::WriteToMode::Create
                | spec::WriteToMode::CreateOrReplace
                | spec::WriteToMode::Replace => {
                    let create_mode = match write_to.mode {
                        spec::WriteToMode::Create => spec::CreateTableMode::Create,
                        spec::WriteToMode::Replace => spec::CreateTableMode::Replace,
                        spec::WriteToMode::CreateOrReplace => {
                            spec::CreateTableMode::CreateOrReplace
                        }
                        _ => unreachable!(),
                    };
                    let fmt = write_to
                        .provider
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    if fmt.eq_ignore_ascii_case("delta")
                        && has_replace_matching_options(&write_to.options)
                    {
                        return Err(DataFusionError::Plan(
                            "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine create or replace table with replaceUsing or replaceOn"
                                .to_string(),
                        ));
                    }
                    let mut raw_table_properties = write_to.table_properties.clone();
                    let mut explicit_path = write_to
                        .options
                        .iter()
                        .rev()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                        .map(|(_, v)| v.clone());
                    if let Some(index) = raw_table_properties
                        .iter()
                        .position(|(k, _)| k == "location")
                    {
                        let (_, loc) = raw_table_properties.remove(index);
                        if fmt.eq_ignore_ascii_case("delta") || fmt.eq_ignore_ascii_case("iceberg")
                        {
                            explicit_path.get_or_insert(loc);
                        }
                    }
                    let properties = filter_create_table_properties(
                        &fmt,
                        raw_table_properties,
                        &write_to.options,
                    );
                    validate_write_options_before_create(
                        session_ctx,
                        &state,
                        config,
                        &fmt,
                        &properties,
                        &write_to.options,
                        create_mode.is_replace(),
                    )?;
                    let location = resolve_create_or_replace_location(
                        session_ctx,
                        manager.as_ref(),
                        config,
                        &write_to.table,
                        explicit_path.as_deref(),
                        create_mode.is_replace(),
                    )
                    .await
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                    let schema = input.schema();
                    let columns = schema
                        .fields()
                        .iter()
                        .map(|f| CreateTableColumnOptions {
                            metadata: f
                                .metadata()
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                            name: f.name().clone(),
                            data_type: f.data_type().clone(),
                            nullable: f.is_nullable(),
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                        })
                        .collect();
                    let create_options = CreateTableOptions {
                        columns,
                        comment: None,
                        constraints: Vec::new(),
                        location: Some(location.clone()),
                        format: fmt.clone(),
                        partition_by: partition_by.clone(),
                        sort_by: Vec::new(),
                        bucket_by: None,
                        cluster_by: cluster_by.clone(),
                        mode: create_mode,
                        properties: properties.clone(),
                        is_external: explicit_path.is_some(),
                        is_write_precondition: true,
                    };
                    if fmt.eq_ignore_ascii_case("iceberg")
                        && create_mode.is_replace()
                        && let Some((replacement, lakehouse_table, out_path)) =
                            stage_iceberg_table_replacement(
                                session_ctx,
                                manager.as_ref(),
                                &table_parts,
                                create_options.clone(),
                            )
                            .await?
                    {
                        return build_streaming_writer_with_cluster(
                            session_ctx,
                            &state,
                            config,
                            input,
                            fmt,
                            out_path,
                            SinkMode::ReplaceTable {
                                replacement: Box::new(replacement),
                                mode: spec::SaveMode::Overwrite,
                            },
                            properties,
                            write_to.options,
                            partition_by,
                            lakehouse_table,
                            false,
                            cluster_by,
                        )
                        .await;
                    }
                    if fmt.eq_ignore_ascii_case("delta")
                        && create_mode.is_replace()
                        && let Some((out_path, lakehouse_table, replacement)) =
                            try_prepare_delta_in_place_replace(
                                manager.as_ref(),
                                &table_parts,
                                &create_options,
                                &properties,
                            )
                            .await?
                    {
                        return build_streaming_writer_with_cluster(
                            session_ctx,
                            &state,
                            config,
                            input,
                            fmt,
                            out_path,
                            SinkMode::ReplaceTableDefinition(Box::new(replacement)),
                            properties,
                            write_to.options,
                            partition_by,
                            Some(lakehouse_table),
                            false,
                            cluster_by,
                        )
                        .await;
                    }
                    let create_cmd = CatalogCommand::CreateTable {
                        table: table_parts.clone(),
                        options: create_options.clone(),
                    };
                    create_cmd
                        .execute(task_ctx.as_ref(), manager.as_ref())
                        .await
                        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                    let status = manager
                        .get_table(&table_parts)
                        .await
                        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                    let (out_fmt, out_path, out_parts, out_props) = match status.kind {
                        TableKind::Table {
                            location: Some(loc),
                            format,
                            partition_by,
                            properties,
                            ..
                        } => (format.to_ascii_lowercase(), loc, partition_by, properties),
                        _ => (fmt, location, partition_by, properties.clone()),
                    };
                    let lakehouse_table =
                        resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts)
                            .await;
                    let write_to_sink_mode =
                        if out_fmt.eq_ignore_ascii_case("delta") && create_mode.is_replace() {
                            SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                                columns: create_options
                                    .columns
                                    .iter()
                                    .map(LakeSourceCreateTableColumn::from)
                                    .collect(),
                                comment: None,
                                properties: properties.clone(),
                                partition_by: out_parts.clone(),
                                replace_metadata: true,
                                existing_catalog_schema: None,
                            }))
                        } else {
                            match write_to.mode {
                                spec::WriteToMode::Create => SinkMode::Append,
                                _ => SinkMode::Overwrite,
                            }
                        };
                    build_streaming_writer_with_cluster(
                        session_ctx,
                        &state,
                        config,
                        input,
                        out_fmt,
                        out_path,
                        write_to_sink_mode,
                        out_props,
                        write_to.options,
                        out_parts,
                        lakehouse_table,
                        false,
                        cluster_by,
                    )
                    .await
                }
                spec::WriteToMode::Append
                | spec::WriteToMode::OverwritePartitions
                | spec::WriteToMode::Overwrite { .. } => {
                    let (status, effective_table_parts, lake_relation_options) =
                        resolve_writable_table_or_lake_relation(
                            session_ctx,
                            manager.as_ref(),
                            &table_parts,
                            false,
                        )
                        .await?;
                    let mut effective_options = write_to.options;
                    effective_options.extend(lake_relation_options);
                    let (format, path, target_columns, table_parts_cols, table_props) =
                        match status.kind {
                            TableKind::Table {
                                columns,
                                location: Some(loc),
                                format,
                                partition_by,
                                properties,
                                ..
                            } => (
                                format.to_ascii_lowercase(),
                                loc,
                                columns,
                                partition_by,
                                properties,
                            ),
                            TableKind::TemporaryView {
                                columns,
                                source: Some(src),
                                ..
                            }
                            | TableKind::GlobalTemporaryView {
                                columns,
                                source: Some(src),
                                ..
                            } => {
                                let path = src
                                    .options
                                    .iter()
                                    .rev()
                                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                                    .map(|(_, v)| v.clone())
                                    .ok_or_else(|| {
                                        DataFusionError::Plan(
                                            "temporary view source has no path option".to_string(),
                                        )
                                    })?;
                                effective_options.extend(src.options);
                                (
                                    src.format.to_ascii_lowercase(),
                                    path,
                                    columns,
                                    Vec::new(),
                                    Vec::new(),
                                )
                            }
                            _ => {
                                return Err(DataFusionError::Plan(
                                    "target table does not have a writable location".to_string(),
                                ));
                            }
                        };
                    let lakehouse_table = resolve_write_lakehouse_table(
                        session_ctx,
                        manager.as_ref(),
                        &effective_table_parts,
                    )
                    .await;
                    let target_columns = if let Some((refreshed_cols, _, _)) =
                        infer_lake_path_metadata_with_ctx(
                            session_ctx,
                            &state,
                            config,
                            &format,
                            &path,
                            lakehouse_table.clone(),
                            &table_props,
                        )
                        .await
                    {
                        if refreshed_cols.is_empty() {
                            target_columns
                        } else {
                            merge_refreshed_target_columns(
                                refreshed_cols,
                                &target_columns,
                                config.case_sensitive,
                            )
                        }
                    } else {
                        target_columns
                    };
                    let raw_input_schema = input.schema();
                    let pre_target_schema = if target_columns.is_empty() {
                        Arc::clone(&raw_input_schema)
                    } else {
                        Arc::new(arrow_schema::Schema::new(
                            target_columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                        ))
                    };
                    let (base_sink_mode, explicit_cond) = match &write_to.mode {
                        spec::WriteToMode::Append => (SinkMode::Append, None),
                        spec::WriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        spec::WriteToMode::Overwrite { condition } => {
                            (SinkMode::Overwrite, Some(condition.as_ref()))
                        }
                        _ => unreachable!(),
                    };
                    let (sink_mode, replace_on_originals) = resolve_effective_overwrite_mode(
                        session_ctx,
                        config,
                        Arc::clone(&kernels),
                        base_sink_mode,
                        &pre_target_schema,
                        &raw_input_schema,
                        source_alias.as_deref(),
                        true,
                        &effective_options,
                        explicit_cond,
                    )
                    .await?;
                    let empty_parts = ResolvedInsertPartitions {
                        static_values: Vec::new(),
                    };
                    let delta_merge_schema = format.eq_ignore_ascii_case("delta")
                        && find_option_ci(&effective_options, &["mergeSchema", "merge_schema"])
                            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                    let (aligned, identity_to_track) = if delta_merge_schema {
                        align_delta_save_as_table_input(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            input,
                            &target_columns,
                            true,
                            false,
                            &replace_on_originals,
                        )
                        .await?
                    } else if format.eq_ignore_ascii_case("iceberg")
                        || format.eq_ignore_ascii_case("delta")
                    {
                        align_input_to_table_columns(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            input,
                            &target_columns,
                            &spec::InsertMode::InsertByName { overwrite: false },
                            &empty_parts,
                            &format,
                            config.case_sensitive,
                            config.ansi_mode,
                            &config.session_timezone,
                            &replace_on_originals,
                        )
                        .await?
                    } else {
                        match align_input_to_table_columns(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            Arc::clone(&input),
                            &target_columns,
                            &spec::InsertMode::InsertByName { overwrite: false },
                            &empty_parts,
                            &format,
                            config.case_sensitive,
                            config.ansi_mode,
                            &config.session_timezone,
                            &replace_on_originals,
                        )
                        .await
                        {
                            Ok(res) => res,
                            Err(_) => {
                                align_input_to_table_columns(
                                    session_ctx,
                                    config,
                                    Arc::clone(&kernels),
                                    input,
                                    &target_columns,
                                    &spec::InsertMode::InsertByPosition { overwrite: false },
                                    &empty_parts,
                                    &format,
                                    config.case_sensitive,
                                    config.ansi_mode,
                                    &config.session_timezone,
                                    &replace_on_originals,
                                )
                                .await?
                            }
                        }
                    };
                    let aligned = enforce_delta_write_constraints(
                        session_ctx,
                        &state,
                        config,
                        kernels,
                        aligned,
                        &format,
                        &path,
                        &sink_mode,
                        &table_props,
                        &effective_options,
                        &table_parts_cols,
                        lakehouse_table.clone(),
                    )
                    .await?;
                    build_streaming_writer_with_identities(
                        session_ctx,
                        &state,
                        config,
                        aligned,
                        format,
                        path,
                        sink_mode,
                        table_props,
                        effective_options,
                        table_parts_cols,
                        lakehouse_table,
                        false,
                        identity_to_track,
                    )
                    .await
                }
            }
        }
    }
}

async fn resolve_writable_table_or_lake_relation(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    allow_view: bool,
) -> datafusion_common::Result<(
    sail_common_datafusion::catalog::TableStatus,
    Vec<String>,
    Vec<(String, String)>,
)> {
    let primary = if allow_view {
        manager.get_table_or_view(table_parts).await
    } else {
        manager.get_table(table_parts).await
    };
    match primary {
        Ok(status) => Ok((status, table_parts.to_vec(), Vec::new())),
        Err(
            error @ (sail_catalog::error::CatalogError::NotFound(_, _)
            | sail_catalog::error::CatalogError::NotSupported(_)
            | sail_catalog::error::CatalogError::InvalidNamespace(_)),
        ) => {
            let Some((candidate_name, base_parts)) = table_parts.split_last() else {
                return Err(DataFusionError::Plan(error.to_string()));
            };
            if base_parts.is_empty() {
                return Err(DataFusionError::Plan(error.to_string()));
            }
            let base_status = match manager.get_table(base_parts).await {
                Ok(status) => status,
                Err(
                    sail_catalog::error::CatalogError::NotFound(_, _)
                    | sail_catalog::error::CatalogError::NotSupported(_)
                    | sail_catalog::error::CatalogError::InvalidNamespace(_)
                    | sail_catalog::error::CatalogError::InvalidArgument(_),
                ) => return Err(DataFusionError::Plan(error.to_string())),
                Err(base_error) => return Err(DataFusionError::Plan(base_error.to_string())),
            };
            let TableKind::Table { format, .. } = &base_status.kind else {
                return Err(DataFusionError::Plan(error.to_string()));
            };
            let registry = session_ctx.extension::<DataSourceRegistry>()?;
            let Some(lake_source) = registry.get_lake_source_if_supported(format.as_str())? else {
                return Err(DataFusionError::Plan(error.to_string()));
            };
            let Some(relation_provider) = lake_source.relation_provider() else {
                return Err(DataFusionError::Plan(error.to_string()));
            };
            match relation_provider.resolve_relation(candidate_name) {
                sail_common_datafusion::lakerelation::LakeRelationResolution::Unrecognized => {
                    Err(DataFusionError::Plan(error.to_string()))
                }
                sail_common_datafusion::lakerelation::LakeRelationResolution::Unsupported {
                    reason,
                } => Err(DataFusionError::NotImplemented(reason)),
                sail_common_datafusion::lakerelation::LakeRelationResolution::Supported(
                    relation,
                ) => match relation.write() {
                    sail_common_datafusion::lakerelation::LakeRelationWrite::Disallowed {
                        reason,
                    } => Err(DataFusionError::Plan(reason.clone())),
                    sail_common_datafusion::lakerelation::LakeRelationWrite::Options(opts) => {
                        Ok((base_status, base_parts.to_vec(), opts.clone()))
                    }
                },
            }
        }
        Err(error) => Err(DataFusionError::Plan(error.to_string())),
    }
}

async fn resolve_write_lakehouse_table(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
) -> Option<LakehouseExecutionContext> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .ok()?;
    let request = ResolveLakehouseTableRequest {
        catalog_table: fqn.clone(),
        operation: LakehouseOperation::Write,
        requested_format: None,
        options: Vec::new(),
    };
    let (_, resolved) = manager.get_lakehouse_table(&fqn, request).await.ok()?;
    let catalog_table = resolved.execution.catalog_table.clone();
    begin_table_access_and_install_credentials(
        session_ctx,
        &catalog_table,
        None,
        resolved.execution,
        TableAccessPurpose::DataWrite,
        resolved.initial_credentials,
    )
    .await
    .ok()
}

#[expect(clippy::too_many_arguments)]
async fn build_streaming_writer(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        Vec::new(),
        Vec::new(),
        None,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn build_streaming_writer_with_cluster(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    cluster_by: Option<Vec<Vec<String>>>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        Vec::new(),
        Vec::new(),
        cluster_by,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn build_streaming_writer_with_identities(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    identity_columns_to_track: Vec<String>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        identity_columns_to_track,
        Vec::new(),
        None,
    )
    .await
}

#[expect(clippy::too_many_arguments)]
async fn build_streaming_writer_metadata_only(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    mut options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(&format)?;
    if !options.iter().any(|(k, _)| k.eq_ignore_ascii_case("path")) {
        options.push(("path".to_string(), path.clone()));
    }
    let mut option_layers = vec![OptionLayer::TableLocation { value: path }];
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties,
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    option_layers.push(OptionLayer::OptionList { items: options });
    let sink_info = PhysicalSinkInfo {
        input,
        identity_columns_to_track: Vec::new(),
        sql_insert,
        metadata_only: true,
        mode,
        delta_append_predicate: None,
        partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by: None,
        options: option_layers,
        lakehouse_table,
        snapshot_pins: None,
        overwrite_static_partition: Vec::new(),
        catalog_commit: None,
    };
    data_source.create_physical_writer(state, sink_info).await
}

#[expect(clippy::too_many_arguments)]
async fn build_streaming_writer_full(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    mut options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    identity_columns_to_track: Vec<String>,
    overwrite_static_partition: Vec<(String, String)>,
    cluster_by: Option<Vec<Vec<String>>>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(&format)?;
    if !options.iter().any(|(k, _)| k.eq_ignore_ascii_case("path")) {
        options.push(("path".to_string(), path.clone()));
    }
    let mut option_layers = vec![OptionLayer::TableLocation { value: path }];
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties,
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    option_layers.push(OptionLayer::OptionList { items: options });
    let sink_info = PhysicalSinkInfo {
        input,
        identity_columns_to_track,
        sql_insert,
        metadata_only: false,
        mode,
        delta_append_predicate: None,
        partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by,
        options: option_layers,
        lakehouse_table,
        snapshot_pins: None,
        overwrite_static_partition,
        catalog_commit: None,
    };
    data_source.create_physical_writer(state, sink_info).await
}

async fn try_prepare_delta_in_place_replace(
    manager: &CatalogManager,
    table_parts: &[String],
    create_options: &CreateTableOptions,
    replace_properties: &[(String, String)],
) -> datafusion_common::Result<Option<(String, LakehouseExecutionContext, TableDefinitionReplace)>>
{
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let Ok(status) = manager.get_table(&fqn).await else {
        return Ok(None);
    };
    let Ok(resolved) = manager
        .resolve_lakehouse_table(
            &fqn,
            ResolveLakehouseTableRequest {
                catalog_table: fqn.clone(),
                operation: LakehouseOperation::Write,
                requested_format: Some(sail_common_datafusion::catalog::LakehouseFormat::Delta),
                options: Vec::new(),
            },
        )
        .await
    else {
        return Ok(None);
    };
    let Some(plan) = manager
        .prepare_delta_in_place_replace(
            &fqn,
            DeltaInPlaceReplaceRequest {
                catalog_table: fqn.clone(),
                options: create_options.clone(),
                existing: Some(ExistingDeltaReplaceTarget {
                    status: Box::new(status),
                    execution: Box::new(resolved.execution),
                }),
            },
        )
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?
    else {
        return Ok(None);
    };
    let replacement = TableDefinitionReplace {
        columns: create_options
            .columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect(),
        comment: create_options.comment.clone(),
        properties: replace_properties.to_vec(),
        partition_by: create_options.partition_by.clone(),
        replace_metadata: true,
        existing_catalog_schema: plan.existing_catalog_schema,
    };
    Ok(Some((plan.location, plan.execution, replacement)))
}

fn filter_create_table_properties(
    format: &str,
    base_properties: Vec<(String, String)>,
    options: &[(String, String)],
) -> Vec<(String, String)> {
    let is_iceberg = format.eq_ignore_ascii_case("iceberg");
    base_properties
        .into_iter()
        .chain(options.iter().filter_map(|(k, v)| {
            if k.eq_ignore_ascii_case("path")
                || k.eq_ignore_ascii_case("location")
                || k.eq_ignore_ascii_case("partitionOverwriteMode")
                || k.eq_ignore_ascii_case("partition_overwrite_mode")
                || (is_iceberg
                    && (k.to_ascii_lowercase().starts_with("snapshot-property.")
                        || k.eq_ignore_ascii_case("delete-granularity")
                        || k.eq_ignore_ascii_case("delete_granularity")
                        || k.eq_ignore_ascii_case("deleteGranularity")
                        || k.eq_ignore_ascii_case("target-delete-file-size-bytes")
                        || k.eq_ignore_ascii_case("target_delete_file_size_bytes")
                        || k.eq_ignore_ascii_case("targetDeleteFileSizeBytes")))
            {
                None
            } else {
                Some((format!("option.{k}"), v.clone()))
            }
        }))
        .collect()
}

fn validate_write_options_before_create(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    table_properties: &[(String, String)],
    options: &[(String, String)],
    is_replace: bool,
) -> datafusion_common::Result<()> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let Some(data_source) = registry.get_data_source_if_registered(format)? else {
        return Ok(());
    };
    let mut option_layers = Vec::new();
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties.to_vec(),
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    if !options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: options.to_vec(),
        });
    }
    data_source.validate_write_options(state, &option_layers, is_replace)
}

async fn stage_iceberg_table_replacement(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    create_options: CreateTableOptions,
) -> datafusion_common::Result<
    Option<(
        sail_common_datafusion::catalog::TableReplacement,
        Option<LakehouseExecutionContext>,
        String,
    )>,
> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let Some(mut staged) = manager
        .stage_table_replacement(&fqn, create_options)
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?
    else {
        return Ok(None);
    };
    let _cleanup = install_replacement_storage_credentials(session_ctx, &fqn, &mut staged)
        .await
        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
    let replacement = staged.replacement;
    let lakehouse_table = replacement.authority.execution().cloned();
    let out_path = replacement.location.clone();
    Ok(Some((replacement, lakehouse_table, out_path)))
}

fn resolve_listing_insert_overwrite_mode(
    config: &ServicePlanConfig,
    overwrite: bool,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
    resolved_partitions: &ResolvedInsertPartitions,
    target_columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
) -> datafusion_common::Result<(SinkMode, Vec<(String, String)>)> {
    if !overwrite {
        return Ok((SinkMode::Append, Vec::new()));
    }
    let has_dynamic = partition.iter().any(|(_, v)| v.is_none());
    if has_dynamic
        || (partition.is_empty() && config.dynamic_partition_overwrite && !partition_by.is_empty())
    {
        return Ok((SinkMode::OverwritePartitions, Vec::new()));
    }
    let mut overwrite_static_partition = Vec::new();
    for (col_idx, _, scalar) in &resolved_partitions.static_values {
        let target_field = target_columns[*col_idx].field();
        let formatted = format_partition_scalar_value(
            &target_field,
            scalar,
            Some(&config.session_timezone),
            config.ansi_mode,
        )?;
        overwrite_static_partition.push((target_field.name().clone(), formatted));
    }
    if config.dynamic_partition_overwrite
        && !partition_by.is_empty()
        && overwrite_static_partition.len() < partition_by.len()
    {
        return Ok((SinkMode::OverwritePartitions, Vec::new()));
    }
    Ok((SinkMode::Overwrite, overwrite_static_partition))
}

type InferredLakeMetadata = (
    Vec<TableColumnStatus>,
    Vec<CatalogPartitionField>,
    Vec<(String, String)>,
);

async fn infer_lake_path_metadata(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    path: &str,
) -> Option<InferredLakeMetadata> {
    infer_lake_path_metadata_with_ctx(session_ctx, state, config, format, path, None, &[]).await
}

async fn infer_lake_path_metadata_with_ctx(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    path: &str,
    lakehouse_table: Option<LakehouseExecutionContext>,
    table_props: &[(String, String)],
) -> Option<InferredLakeMetadata> {
    let registry = session_ctx.extension::<DataSourceRegistry>().ok()?;
    let lake_source = registry.get_lake_source(format).ok()?;
    let options = if table_props.is_empty() {
        Vec::new()
    } else {
        vec![OptionLayer::TablePropertyList {
            items: table_props.to_vec(),
        }]
    };
    let metadata = lake_source
        .infer_metadata(
            state,
            SourceInfo {
                paths: vec![path.to_string()],
                lakehouse_table,
                schema: None,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options,
                read_case_sensitive: config.case_sensitive,
                snapshot_pins: None,
            },
        )
        .await
        .ok()?;
    let columns: Vec<TableColumnStatus> = metadata
        .schema
        .fields()
        .iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(field);
            TableColumnStatus {
                metadata: field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: None,
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                is_partition: false,
                is_bucket: false,
                is_cluster: false,
            }
        })
        .collect();
    Some((
        columns,
        metadata.partition_by.unwrap_or_default(),
        metadata.properties,
    ))
}

fn merge_refreshed_target_columns(
    mut refreshed: Vec<TableColumnStatus>,
    existing: &[TableColumnStatus],
    case_sensitive: bool,
) -> Vec<TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    for col in &mut refreshed {
        if col.default.is_none()
            && let Some(prev) = existing.iter().find(|e| names_equal(&e.name, &col.name))
        {
            col.default = prev.default.clone();
        }
    }
    refreshed
}

fn has_explicit_timezone_suffix(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.ends_with('Z') || trimmed.ends_with('z') {
        return true;
    }
    if trimmed.contains("UTC") || trimmed.contains("GMT") {
        return true;
    }
    // Check for trailing +/-HH or +/-HH:MM or +/-HH:MM:SS after the time component.
    if let Some(time_sep) = trimmed.find(['T', 't', ' ']) {
        let time_part = &trimmed[time_sep + 1..];
        if time_part.contains('+') || time_part.contains('-') {
            return true;
        }
    }
    false
}

async fn eval_static_partition_scalar(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: &spec::Expr,
    target_field: &arrow_schema::Field,
    is_listing: bool,
) -> datafusion_common::Result<ScalarValue> {
    let literal_spec = match expr {
        spec::Expr::UnresolvedTimestamp {
            value,
            timestamp_type,
        } => {
            let effective_type = match timestamp_type {
                spec::TimestampType::Configured if has_explicit_timezone_suffix(value) => {
                    spec::TimestampType::WithLocalTimeZone
                }
                other => other.clone(),
            };
            spec::Expr::UnresolvedTimestamp {
                value: value.clone(),
                timestamp_type: effective_type,
            }
        }
        spec::Expr::Literal(_)
        | spec::Expr::UnresolvedDate { .. }
        | spec::Expr::UnresolvedTime { .. } => expr.clone(),
        spec::Expr::UnresolvedFunction(f)
            if matches!(f.function_name.parts(), [op] if matches!(op.as_ref(), "+" | "-"))
                && matches!(f.arguments.as_slice(), [spec::Expr::Literal(_)]) =>
        {
            expr.clone()
        }
        _ => {
            return Err(DataFusionError::Plan(format!(
                "static partition {} requires a literal",
                target_field.name()
            )));
        }
    };
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut strict_config = config.clone();
    strict_config.ansi_mode = true;
    let cast_to_utf8 = spec::Expr::Cast {
        expr: Box::new(literal_spec),
        cast_to_type: spec::DataType::Utf8,
        naming: spec::CastNaming::Cast,
        is_try: false,
    };
    let df_str_expr = crate::services::dml::resolve_row_level_expr(
        session_ctx,
        &strict_config,
        Arc::clone(&kernels),
        &cast_to_utf8,
        &empty_schema,
        None,
        None,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let str_scalar =
        sail_common_datafusion::literal::LiteralEvaluator::new().evaluate(&df_str_expr)?;
    if str_scalar.is_null() {
        return ScalarValue::try_from(target_field.data_type());
    }
    if is_listing && str_scalar.try_as_str() == Some(Some("")) {
        return Err(DataFusionError::Plan(format!(
            "static partition column {} cannot have an empty string value",
            target_field.name()
        )));
    }
    if matches!(
        target_field.data_type(),
        arrow_schema::DataType::Utf8
            | arrow_schema::DataType::LargeUtf8
            | arrow_schema::DataType::Utf8View
    ) {
        if target_field.data_type() == &str_scalar.data_type() {
            return Ok(str_scalar);
        }
        let s = str_scalar.try_as_str().flatten().map(str::to_string);
        return Ok(match target_field.data_type() {
            arrow_schema::DataType::LargeUtf8 => ScalarValue::LargeUtf8(s),
            arrow_schema::DataType::Utf8View => ScalarValue::Utf8View(s),
            _ => ScalarValue::Utf8(s),
        });
    }
    let text = str_scalar
        .try_as_str()
        .flatten()
        .unwrap_or_default()
        .to_string();
    if matches!(
        target_field.data_type(),
        arrow_schema::DataType::Boolean
            | arrow_schema::DataType::Float32
            | arrow_schema::DataType::Float64
    ) && text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
    {
        let ansi = config.store_assignment_policy != crate::config::StoreAssignmentPolicy::Legacy;
        return sail_data_source::listing::cast_catalog_partition_value(
            text,
            target_field.data_type(),
            ansi,
            &config.session_timezone,
        );
    }
    let target_spec_type = arrow_to_spec_type_for_partition(target_field.data_type())?;
    let cast_to_target = spec::Expr::Cast {
        expr: Box::new(spec::Expr::Literal(spec::Literal::Utf8 {
            value: Some(text),
        })),
        cast_to_type: target_spec_type,
        naming: spec::CastNaming::Cast,
        is_try: false,
    };
    let df_target_expr = crate::services::dml::resolve_row_level_expr(
        session_ctx,
        &strict_config,
        kernels,
        &cast_to_target,
        &empty_schema,
        None,
        None,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let df_schema = datafusion_common::DFSchema::empty();
    let phys_expr = session_ctx
        .state()
        .create_physical_expr(df_target_expr, &df_schema)?;
    let one_row = RecordBatch::try_new_with_options(
        empty_schema,
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let cv = phys_expr.evaluate(&one_row)?;
    match cv {
        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0)
        }
        _ => ScalarValue::try_from(target_field.data_type()),
    }
}

fn arrow_to_spec_type_for_partition(
    dt: &arrow_schema::DataType,
) -> datafusion_common::Result<spec::DataType> {
    use arrow_schema::DataType;
    match dt {
        DataType::Boolean => Ok(spec::DataType::Boolean),
        DataType::Int8 => Ok(spec::DataType::Int8),
        DataType::Int16 => Ok(spec::DataType::Int16),
        DataType::Int32 => Ok(spec::DataType::Int32),
        DataType::Int64 => Ok(spec::DataType::Int64),
        DataType::UInt8 => Ok(spec::DataType::UInt8),
        DataType::UInt16 => Ok(spec::DataType::UInt16),
        DataType::UInt32 => Ok(spec::DataType::UInt32),
        DataType::UInt64 => Ok(spec::DataType::UInt64),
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
        other => Err(DataFusionError::Plan(format!(
            "unsupported static partition column type: {other}"
        ))),
    }
}

#[expect(clippy::too_many_arguments)]
async fn enforce_delta_write_constraints(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    input: Arc<dyn ExecutionPlan>,
    format: &str,
    path: &str,
    sink_mode: &SinkMode,
    table_props: &[(String, String)],
    options: &[(String, String)],
    partition_by: &[CatalogPartitionField],
    lakehouse_table: Option<LakehouseExecutionContext>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if !format.eq_ignore_ascii_case("delta") {
        return Ok(input);
    }
    let overwrite_schema = matches!(sink_mode, SinkMode::Overwrite)
        && find_option_ci(options, &["overwriteSchema", "overwrite_schema"])
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let live_meta = if overwrite_schema {
        None
    } else {
        infer_lake_path_metadata_with_ctx(
            session_ctx,
            state,
            config,
            format,
            path,
            lakehouse_table,
            table_props,
        )
        .await
    };
    let (schema_fields, effective_props, effective_parts): (
        Vec<arrow_schema::Field>,
        Vec<(String, String)>,
        Vec<String>,
    ) = if let Some((live_cols, live_parts, live_props)) = live_meta {
        let mut props = live_props;
        // Include any newly supplied CHECK constraint options.
        for (k, v) in options {
            if crate::services::dml::strip_delta_check_constraint_prefix(k).is_some() {
                props.push((k.clone(), v.clone()));
            }
        }
        let parts = if live_parts.is_empty() {
            partition_by.iter().map(|p| p.column.clone()).collect()
        } else {
            live_parts.into_iter().map(|p| p.column).collect()
        };
        (
            live_cols.into_iter().map(|c| c.field()).collect(),
            props,
            parts,
        )
    } else {
        let mut props = table_props.to_vec();
        props.extend(options.iter().cloned());
        let fields = input
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        (
            fields,
            props,
            partition_by.iter().map(|p| p.column.clone()).collect(),
        )
    };
    let raw_constraints = crate::services::dml::delta_constraints_from_schema_and_properties(
        schema_fields.iter(),
        &effective_props,
    )
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    if raw_constraints.is_empty() {
        return Ok(input);
    }
    let orig_schema = input.schema();
    let names_equal = |left: &str, right: &str| {
        if config.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut padded_fields: Vec<Arc<arrow_schema::Field>> = orig_schema.fields().to_vec();
    let mut padded_exprs: Vec<ProjectionExpr> = orig_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
        .collect();
    let mut added_padding = false;
    for target_field in &schema_fields {
        if !orig_schema
            .fields()
            .iter()
            .any(|f| names_equal(f.name(), target_field.name()))
        {
            added_padding = true;
            let null_val = ScalarValue::try_from(target_field.data_type())?;
            padded_exprs.push(ProjectionExpr::new(
                Arc::new(Literal::new(null_val)),
                target_field.name().clone(),
            ));
            padded_fields.push(Arc::new(target_field.clone().with_nullable(true)));
        }
    }
    let (check_input, check_schema) = if added_padding {
        let padded_schema = Arc::new(arrow_schema::Schema::new(padded_fields));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(padded_exprs, input)?);
        (proj, padded_schema)
    } else {
        (input, Arc::clone(&orig_schema))
    };
    let resolved_constraints = crate::services::dml::resolve_delta_check_constraints(
        session_ctx,
        config,
        Arc::clone(&kernels),
        raw_constraints,
        &check_schema,
        &effective_parts,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let filtered = crate::services::dml::apply_delta_check_constraints_physical(
        session_ctx,
        state,
        config,
        kernels,
        check_input,
        &resolved_constraints,
    )
    .await?;
    if added_padding {
        let restore_exprs: Vec<ProjectionExpr> = orig_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
            .collect();
        Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            restore_exprs,
            filtered,
            orig_schema.as_ref(),
        )?))
    } else {
        Ok(filtered)
    }
}

async fn resolve_clone_temporal_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    temporal: Option<&spec::TableTemporal>,
) -> PlanServiceResult<(Option<i64>, Option<String>)> {
    let Some(temporal) = temporal else {
        return Ok((None, None));
    };
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    match temporal {
        spec::TableTemporal::Version { value } => {
            let df_expr = crate::services::dml::resolve_row_level_expr(
                context,
                config,
                kernels,
                value,
                &empty_schema,
                None,
                None,
            )
            .await?;
            let scalar = eval_constant_df_expr(context, df_expr)?;
            let version = match scalar {
                ScalarValue::Int8(Some(n)) => i64::from(n),
                ScalarValue::Int16(Some(n)) => i64::from(n),
                ScalarValue::Int32(Some(n)) => i64::from(n),
                ScalarValue::Int64(Some(n)) => n,
                ScalarValue::UInt8(Some(n)) => i64::from(n),
                ScalarValue::UInt16(Some(n)) => i64::from(n),
                ScalarValue::UInt32(Some(n)) => i64::from(n),
                ScalarValue::UInt64(Some(n)) => i64::try_from(n).map_err(|_| {
                    PlanServiceError::InvalidInput(
                        "Invalid time travel spec: version is out of range".to_string(),
                    )
                })?,
                other => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Invalid time travel spec: version must be an integer, got {other:?}"
                    )));
                }
            };
            Ok((Some(version), None))
        }
        spec::TableTemporal::Timestamp { value } => {
            // Use Spark LTZ cast for DST gaps and overlaps even when the default is NTZ.
            let cast_expr = spec::Expr::Cast {
                expr: Box::new(value.clone()),
                cast_to_type: spec::DataType::Timestamp {
                    time_unit: spec::TimeUnit::Microsecond,
                    timestamp_type: spec::TimestampType::WithLocalTimeZone,
                },
                naming: spec::CastNaming::Cast,
                is_try: true,
            };
            let df_expr = crate::services::dml::resolve_row_level_expr(
                context,
                config,
                kernels,
                &cast_expr,
                &empty_schema,
                None,
                None,
            )
            .await?;
            let scalar = eval_constant_df_expr(context, df_expr)?;
            if scalar.is_null() {
                return Err(PlanServiceError::InvalidInput(
                    "[DELTA_TIMESTAMP_INVALID] The provided timestamp cannot be converted to a valid timestamp."
                        .to_string(),
                ));
            }
            let ts_str = match scalar {
                ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                    let dt = chrono::DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                        PlanServiceError::InvalidInput(
                            "[DELTA_TIMESTAMP_INVALID] Timestamp is out of range.".to_string(),
                        )
                    })?;
                    dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                }
                other => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_TIMESTAMP_INVALID] Timestamp expression evaluated to {other:?}"
                    )));
                }
            };
            Ok((None, Some(ts_str)))
        }
    }
}

fn eval_constant_df_expr(
    context: &SessionContext,
    df_expr: datafusion_expr::Expr,
) -> PlanServiceResult<ScalarValue> {
    if let Ok(scalar) = sail_common_datafusion::literal::LiteralEvaluator::new().evaluate(&df_expr)
    {
        return Ok(scalar);
    }
    let df_schema = datafusion_common::DFSchema::empty();
    let phys_expr = context.state().create_physical_expr(df_expr, &df_schema)?;
    let one_row = RecordBatch::try_new_with_options(
        Arc::new(arrow_schema::Schema::empty()),
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(DataFusionError::from)?;
    let cv = phys_expr.evaluate(&one_row)?;
    let scalar = match cv {
        datafusion_expr::ColumnarValue::Scalar(s) => s,
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0)?
        }
        _ => ScalarValue::Null,
    };
    Ok(scalar)
}

async fn resolve_delta_add_check_constraint(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    table: &spec::ObjectName,
    if_exists: bool,
    name: String,
    expression: &spec::ExprWithSource,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    if name.eq_ignore_ascii_case("__CHAR_VARCHAR_STRING_LENGTH_CHECK__") {
        return Err(PlanServiceError::InvalidInput(
            "Cannot use reserved constraint name `__CHAR_VARCHAR_STRING_LENGTH_CHECK__`"
                .to_string(),
        ));
    }
    let manager = context.extension::<CatalogManager>()?;
    let table_parts: Vec<String> = table.clone().into();
    let status = match manager.get_table(&table_parts).await {
        Ok(status) => status,
        Err(sail_catalog::error::CatalogError::NotFound(_, _)) if if_exists => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(EmptyCommandBuilder {
                schema: Arc::clone(&schema),
            });
            return Ok((schema, CommandEffect::CatalogMetadata, builder));
        }
        Err(sail_catalog::error::CatalogError::NotFound(_, _)) => {
            return Err(PlanServiceError::InvalidInput(format!(
                "table does not exist: {}",
                table_parts.join(".")
            )));
        }
        Err(e) => return Err(e.into()),
    };
    let TableKind::Table {
        columns,
        location,
        format,
        properties,
        ..
    } = &status.kind
    else {
        return Err(PlanServiceError::InvalidInput(
            "ALTER TABLE ADD CONSTRAINT is only supported for tables".to_string(),
        ));
    };
    if !format.eq_ignore_ascii_case("delta") {
        return Err(PlanServiceError::Unsupported(
            "ALTER TABLE ADD CONSTRAINT is only supported for Delta Lake tables".to_string(),
        ));
    }
    let Some(location) = location.as_deref() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Delta table `{}` does not have a storage location",
            table_parts.join(".")
        )));
    };
    let expression_source = expression.source.clone().ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
        ))
    })?;
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts).await;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(format)?;
    let probe_source_info = SourceInfo {
        paths: vec![location.to_string()],
        lakehouse_table: lakehouse_table.clone(),
        schema: None,
        constraints: Default::default(),
        partition_by: Vec::new(),
        bucket_by: None,
        sort_order: Vec::new(),
        options: vec![OptionLayer::TablePropertyList {
            items: properties.clone(),
        }],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let effective_properties = match lake_source
        .table_properties(&context.state(), probe_source_info.clone())
        .await
    {
        Ok(props) => props,
        Err(_) => properties.clone(),
    };
    if crate::services::dml::delta_check_constraints_from_properties(&effective_properties)
        .iter()
        .any(|c| crate::services::dml::delta_constraint_names_equal(&c.name, &name))
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_CONSTRAINT_ALREADY_EXISTS] Delta constraint `{name}` already exists"
        )));
    }
    let live_schema = match lake_source
        .infer_metadata(&context.state(), probe_source_info.clone())
        .await
    {
        Ok(meta) => meta.schema,
        Err(_) => Arc::new(arrow_schema::Schema::new(
            columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
        )),
    };
    let resolved_expr = crate::services::dml::resolve_delta_check_expression(
        context,
        config,
        Arc::clone(&kernels),
        &name,
        &expression_source,
        &expression.expr,
        &live_schema,
    )
    .await?;
    let validated_version = lake_source
        .current_table_version(&context.state(), probe_source_info.clone())
        .await
        .ok()
        .flatten();
    let raise_msg = format!(
        "[DELTA_NEW_CHECK_CONSTRAINT_VIOLATION] CHECK constraint `{name}` (expression: {expression_source}) would be violated by existing data."
    );
    let raise_spec = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
        function_name: spec::ObjectName::bare("raise_error"),
        arguments: vec![spec::Expr::Literal(spec::Literal::Utf8 {
            value: Some(raise_msg),
        })],
        named_arguments: Vec::new(),
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
        ignore_nulls: None,
        filter: None,
        order_by: None,
    });
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let validation_error_expr = crate::services::dml::resolve_row_level_expr(
        context,
        config,
        kernels,
        &raise_spec,
        &empty_schema,
        None,
        None,
    )
    .await?;
    let command = CatalogCommand::AlterTable {
        table: table_parts.clone(),
        if_exists,
        options: AlterTableOptions::AddCheckConstraint {
            name,
            expression: expression_source,
            validated_version,
        },
    };
    let output_schema = Arc::new(arrow_schema::Schema::empty());
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeltaAddCheckConstraintBuilder {
        lake_source,
        source_info: probe_source_info,
        table_name: table_parts
            .last()
            .cloned()
            .unwrap_or_else(|| "t".to_string()),
        resolved_expr,
        validation_error_expr,
        command,
        output_schema: Arc::clone(&output_schema),
    });
    Ok((output_schema, CommandEffect::CatalogMetadata, builder))
}

struct EmptyCommandBuilder {
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for EmptyCommandBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(Arc::clone(&self.schema))))
    }
}

struct DeltaAddCheckConstraintBuilder {
    lake_source: Arc<dyn sail_common_datafusion::lakesource::LakeSource>,
    source_info: SourceInfo,
    table_name: String,
    resolved_expr: datafusion_expr::Expr,
    validation_error_expr: datafusion_expr::Expr,
    command: CatalogCommand,
    output_schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for DeltaAddCheckConstraintBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let table_source = self
            .lake_source
            .create_source(state, self.source_info.clone())
            .await?;
        let validation_logical =
            datafusion_expr::LogicalPlanBuilder::scan(self.table_name.clone(), table_source, None)?
                .filter(datafusion_expr::Expr::IsNotTrue(Box::new(
                    self.resolved_expr.clone(),
                )))?
                .limit(0, Some(1))?
                .project(vec![
                    self.validation_error_expr
                        .clone()
                        .alias("__delta_constraint_validation"),
                ])?
                .build()?;
        let validation_phys = state.create_physical_plan(&validation_logical).await?;
        let cmd_phys: Arc<dyn ExecutionPlan> = Arc::new(CatalogCommandExec::new(
            self.command.clone(),
            Arc::clone(&self.output_schema),
        ));
        Ok(Arc::new(sail_physical_plan::barrier::BarrierExec::new(
            vec![validation_phys],
            cmd_phys,
        )))
    }
}

fn is_column_omittable(col: &TableColumnStatus) -> bool {
    col.generated_always_as.is_some()
        || col.identity.is_some()
        || col.default.is_some()
        || ColumnFeatures::from_metadata_map(&col.metadata)
            .current_default_value()
            .ok()
            .flatten()
            .is_some()
}

/// Aligns, renames, and casts streaming input columns to match the target table schema
/// without buffering batches in memory, returning the aligned plan and any omitted identity
/// columns to track on commit.
#[expect(clippy::too_many_arguments)]
async fn align_input_to_table_columns(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    mode: &spec::InsertMode,
    resolved_partitions: &ResolvedInsertPartitions,
    format: &str,
    case_sensitive: bool,
    ansi_mode: bool,
    session_timezone: &str,
    extra_tail_columns: &[(usize, String)],
) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };

    // Map static partition expressions (e.g. `PARTITION (p = 'x')`) by target column index.
    let mut static_partitions: std::collections::HashMap<usize, Arc<dyn PhysicalExpr>> =
        std::collections::HashMap::new();
    let mut static_partition_names: Vec<&str> = Vec::new();
    for (idx, name, scalar) in &resolved_partitions.static_values {
        static_partition_names.push(name.as_str());
        // Delta normalizes empty string partition values to NULL on write.
        let write_scalar =
            if format.eq_ignore_ascii_case("delta") && scalar.try_as_str() == Some(Some("")) {
                ScalarValue::try_from(scalar.data_type())?
            } else {
                scalar.clone()
            };
        static_partitions.insert(*idx, Arc::new(Literal::new(write_scalar)));
    }

    let mut exprs: Vec<ProjectionExpr> = Vec::with_capacity(target_columns.len());
    let mut user_gen_exprs: std::collections::HashMap<usize, Arc<dyn PhysicalExpr>> =
        std::collections::HashMap::new();
    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<sail_physical_plan::identity_generate::IdentityGenerateColumn> =
        Vec::new();
    let mut identity_gen_slot_by_target: std::collections::HashMap<usize, (usize, String)> =
        std::collections::HashMap::new();
    let mut schedule_identity_gen = |target_idx: usize, target: &TableColumnStatus| {
        if let Some(identity) = &target.identity {
            let gen_name = format!("__sail_identity_{target_idx}");
            let gen_idx = input_fields.len() + identity_gen_cols.len();
            identity_columns_to_track.push(target.name.clone());
            identity_gen_cols.push(
                sail_physical_plan::identity_generate::IdentityGenerateColumn {
                    output: gen_name.clone(),
                    column_name: target.name.clone(),
                    mask: None,
                    start: identity.start,
                    step: identity.step,
                    high_water_mark: identity.high_water_mark,
                },
            );
            identity_gen_slot_by_target.insert(target_idx, (gen_idx, gen_name));
            true
        } else {
            false
        }
    };
    let check_not_generated_always_identity =
        |target: &TableColumnStatus| -> datafusion_common::Result<()> {
            if target
                .identity
                .as_ref()
                .is_some_and(|i| !i.allow_explicit_insert)
            {
                return Err(DataFusionError::Plan(format!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    target.name
                )));
            }
            Ok(())
        };
    match mode {
        spec::InsertMode::InsertByPosition { .. }
        | spec::InsertMode::ReplaceUsing { by_name: false, .. }
        | spec::InsertMode::ReplaceOn { by_name: false, .. } => {
            let non_static_indices: Vec<usize> = (0..target_columns.len())
                .filter(|idx| !static_partitions.contains_key(idx))
                .collect();
            let required_indices: Vec<usize> = non_static_indices
                .iter()
                .copied()
                .filter(|&idx| !is_column_omittable(&target_columns[idx]))
                .collect();
            let mut input_slot_for_target: Vec<Option<usize>> = vec![None; target_columns.len()];
            if input_fields.len() == non_static_indices.len() {
                for (in_idx, &target_idx) in non_static_indices.iter().enumerate() {
                    check_not_generated_always_identity(&target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if !format.eq_ignore_ascii_case("iceberg")
                && input_fields.len() == required_indices.len()
            {
                for (in_idx, &target_idx) in required_indices.iter().enumerate() {
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if !format.eq_ignore_ascii_case("iceberg")
                && input_fields.len() < non_static_indices.len()
                && non_static_indices[input_fields.len()..]
                    .iter()
                    .all(|&idx| is_column_omittable(&target_columns[idx]))
            {
                for (in_idx, &target_idx) in non_static_indices
                    .iter()
                    .take(input_fields.len())
                    .enumerate()
                {
                    check_not_generated_always_identity(&target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if !static_partitions.is_empty() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    non_static_indices.len()
                )));
            } else {
                return Err(DataFusionError::Plan(format!(
                    "input schema for INSERT has {} fields, expected {}",
                    input_fields.len(),
                    non_static_indices.len()
                )));
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if !static_partitions.contains_key(&target_idx)
                    && input_slot_for_target[target_idx].is_none()
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                let expr: Arc<dyn PhysicalExpr> =
                    if let Some(static_expr) = static_partitions.get(&target_idx) {
                        Arc::clone(static_expr)
                    } else if let Some(in_idx) = input_slot_for_target[target_idx] {
                        let src_field = &input_fields[in_idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), in_idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    } else if let Some((gen_idx, gen_name)) =
                        identity_gen_slot_by_target.get(&target_idx)
                    {
                        Arc::new(Column::new(gen_name, *gen_idx))
                    } else {
                        eval_omitted_column_physical_expr(
                            session_ctx,
                            config,
                            Arc::clone(&kernels),
                            target,
                            input_schema.as_ref(),
                        )
                        .await?
                    };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::InsertByName { .. }
        | spec::InsertMode::ReplaceUsing { by_name: true, .. }
        | spec::InsertMode::ReplaceOn { by_name: true, .. } => {
            // Reject duplicate input columns and static partition column overlaps.
            let mut seen_input_names: Vec<&str> = Vec::with_capacity(input_fields.len());
            for field in input_fields {
                if seen_input_names
                    .iter()
                    .any(|prev| names_equal(prev, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate column in INSERT input: {}",
                        field.name()
                    )));
                }
                seen_input_names.push(field.name().as_str());
                if static_partition_names
                    .iter()
                    .any(|p| names_equal(p, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "static partition column {} also specified in INSERT input",
                        field.name()
                    )));
                }
                if !target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "column not found in target table: {}",
                        field.name()
                    )));
                }
            }
            let allow_nullable_omission = format.eq_ignore_ascii_case("iceberg")
                || (format.eq_ignore_ascii_case("delta")
                    && matches!(
                        mode,
                        spec::InsertMode::ReplaceUsing { by_name: true, .. }
                            | spec::InsertMode::ReplaceOn { by_name: true, .. }
                    ));
            for (target_idx, target) in target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                if matched.is_none()
                    && (is_column_omittable(target) || (allow_nullable_omission && target.nullable))
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match matched {
                    Some((idx, src_field)) => {
                        check_not_generated_always_identity(target)?;
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None if is_column_omittable(target)
                        || (allow_nullable_omission && target.nullable) =>
                    {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                session_ctx,
                                config,
                                Arc::clone(&kernels),
                                target,
                                input_schema.as_ref(),
                            )
                            .await?
                        }
                    }
                    None => {
                        return Err(DataFusionError::Plan(format!(
                            "missing value for required column: {}",
                            target.name
                        )));
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::InsertByColumns { columns, .. } => {
            if input_fields.len() != columns.len() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    columns.len()
                )));
            }
            let mut seen_col_names: Vec<&str> = Vec::with_capacity(columns.len());
            for col in columns {
                let name = col.as_ref();
                if seen_col_names.iter().any(|prev| names_equal(prev, name)) {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate column in INSERT column list: {name}"
                    )));
                }
                seen_col_names.push(name);
                if static_partition_names.iter().any(|p| names_equal(p, name)) {
                    return Err(DataFusionError::Plan(format!(
                        "static partition column {name} also specified in INSERT input"
                    )));
                }
                if !target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, name))
                {
                    return Err(DataFusionError::Plan(format!(
                        "column not found in target table: {name}"
                    )));
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_ref(), &target.name));
                if pos.is_none() {
                    if !is_column_omittable(target) && !target.nullable {
                        return Err(DataFusionError::Plan(format!(
                            "missing value for required column: {}",
                            target.name
                        )));
                    }
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_ref(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match pos {
                    Some(idx) => {
                        check_not_generated_always_identity(target)?;
                        let src_field = &input_fields[idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None => {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                session_ctx,
                                config,
                                Arc::clone(&kernels),
                                target,
                                input_schema.as_ref(),
                            )
                            .await?
                        }
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::Replace { .. } => {
            if input_fields.len() == target_columns.len() {
                for (idx, target) in target_columns.iter().enumerate() {
                    let src_field = &input_fields[idx];
                    let target_field = target.field();
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), idx));
                    let expr = cast_if_needed(
                        col,
                        src_field.as_ref(),
                        &target_field,
                        ansi_mode,
                        session_timezone,
                        input_schema.as_ref(),
                    )?;
                    if target.generated_always_as.is_some() {
                        user_gen_exprs.insert(idx, Arc::clone(&expr));
                    }
                    exprs.push(ProjectionExpr::new(expr, target.name.clone()));
                }
            } else {
                return Ok((input, Vec::new()));
            }
        }
    }

    let proj_input: Arc<dyn ExecutionPlan> = if identity_gen_cols.is_empty() {
        input
    } else {
        Arc::new(
            sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                input,
                identity_gen_cols,
                None,
            )?,
        )
    };
    let mut target_fields: Vec<Arc<arrow_schema::Field>> =
        target_columns.iter().map(|c| Arc::new(c.field())).collect();
    for (raw_idx, orig_name) in extra_tail_columns {
        let src_field = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(src_field.name(), *raw_idx)),
            orig_name.clone(),
        ));
        target_fields.push(Arc::new(
            src_field.as_ref().clone().with_name(orig_name.clone()),
        ));
    }
    let target_meta_schema = arrow_schema::Schema::new(target_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &target_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        session_ctx,
        config,
        kernels,
        projected,
        target_columns,
        &user_gen_exprs.keys().copied().collect(),
        &target_meta_schema,
    )
    .await?;
    Ok((final_plan, identity_columns_to_track))
}

async fn eval_omitted_column_physical_expr(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    target: &TableColumnStatus,
    input_schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    if let Some(default_val) =
        ColumnFeatures::from_metadata_map(&target.metadata).current_default_value()?
    {
        return Ok(Arc::new(Literal::new(default_val)));
    }
    if let Some(default_sql) = target.default.as_deref() {
        let ast = sail_sql_analyzer::parser::parse_expression(default_sql)
            .map_err(|e| DataFusionError::Plan(format!("invalid default expression: {e}")))?;
        let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast)
            .map_err(|e| DataFusionError::Plan(format!("invalid default expression: {e}")))?;
        let empty_schema = Arc::new(arrow_schema::Schema::empty());
        let df_expr = crate::services::dml::resolve_row_level_expr(
            session_ctx,
            config,
            kernels,
            &spec_expr,
            &empty_schema,
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        let df_schema = datafusion_common::DFSchema::try_from(input_schema.clone())?;
        let phys = session_ctx
            .state()
            .create_physical_expr(df_expr, &df_schema)?;
        let src_field = phys.return_field(input_schema)?;
        let target_field = target.field();
        return cast_if_needed(
            phys,
            src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            input_schema,
        );
    }
    let null_val = ScalarValue::try_from(&target.data_type)?;
    Ok(Arc::new(Literal::new(null_val)))
}

async fn apply_generated_columns_if_needed(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    projected: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    user_provided_gen_indices: &std::collections::HashSet<usize>,
    target_meta_schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if !target_columns
        .iter()
        .any(|c| c.generated_always_as.is_some())
    {
        return Ok(projected);
    }
    let cur_schema = projected.schema();
    let df_schema = datafusion_common::DFSchema::try_from(cur_schema.as_ref().clone())?;
    let mut final_exprs: Vec<ProjectionExpr> = Vec::with_capacity(cur_schema.fields().len());
    for (idx, field) in cur_schema.fields().iter().enumerate() {
        let Some(target) = target_columns.get(idx) else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let Some(gen_sql) = target.generated_always_as.as_deref() else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let ast = sail_sql_analyzer::parser::parse_expression(gen_sql)
            .map_err(|e| DataFusionError::Plan(format!("invalid generation expression: {e}")))?;
        let spec_expr = sail_sql_analyzer::expression::from_ast_expression(ast)
            .map_err(|e| DataFusionError::Plan(format!("invalid generation expression: {e}")))?;
        let df_expr = crate::services::dml::resolve_row_level_expr(
            session_ctx,
            config,
            Arc::clone(&kernels),
            &spec_expr,
            &cur_schema,
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        let raw_gen = session_ctx
            .state()
            .create_physical_expr(df_expr, &df_schema)?;
        let gen_src_field = raw_gen.return_field(cur_schema.as_ref())?;
        let target_field = target.field();
        let gen_expr = cast_if_needed(
            raw_gen,
            gen_src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            cur_schema.as_ref(),
        )?;
        let final_col_expr: Arc<dyn PhysicalExpr> = if user_provided_gen_indices.contains(&idx) {
            let user_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            let matches_expr: Arc<dyn PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
                    user_col,
                    datafusion_expr::Operator::IsNotDistinctFrom,
                    Arc::clone(&gen_expr),
                ));
            let msg = format!(
                "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] Generated column `{}` value does not match generation expression `{}`",
                target.name, gen_sql
            );
            let raise_spec = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("raise_error"),
                arguments: vec![spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some(msg),
                })],
                named_arguments: Vec::new(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            let raise_df = crate::services::dml::resolve_row_level_expr(
                session_ctx,
                config,
                Arc::clone(&kernels),
                &raise_spec,
                &cur_schema,
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let raise_call = session_ctx
                .state()
                .create_physical_expr(raise_df, &df_schema)?;
            let raise_cast: Arc<dyn PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::CastExpr::new(
                    raise_call,
                    target.data_type.clone(),
                    None,
                ));
            Arc::new(datafusion::physical_expr::expressions::CaseExpr::try_new(
                None,
                vec![(matches_expr, gen_expr)],
                Some(raise_cast),
            )?)
        } else {
            gen_expr
        };
        final_exprs.push(ProjectionExpr::new(final_col_expr, target.name.clone()));
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        final_exprs,
        projected,
        target_meta_schema,
    )?))
}

async fn align_delta_save_as_table_input(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    merge_schema: bool,
    has_replace_where: bool,
    extra_tail_columns: &[(usize, String)],
) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    // Delta assigns columns by name case-insensitively even in case-sensitive sessions.
    let names_equal = |left: &str, right: &str| spark_case_insensitive_name_eq(left, right);
    let mut matched_input_indices = std::collections::HashSet::new();
    let mut matched_slot_by_target: Vec<Option<usize>> = vec![None; target_columns.len()];
    for (target_idx, target) in target_columns.iter().enumerate() {
        let mut matches = input_fields
            .iter()
            .enumerate()
            .filter(|(_, f)| names_equal(f.name(), &target.name));
        if let Some((in_idx, _)) = matches.next() {
            if matches.next().is_some() {
                return Err(DataFusionError::Plan(format!(
                    "ambiguous column for table write: {}",
                    target.name
                )));
            }
            matched_slot_by_target[target_idx] = Some(in_idx);
            matched_input_indices.insert(in_idx);
        }
    }
    let extra_input_indices: Vec<usize> = (0..input_fields.len())
        .filter(|i| !matched_input_indices.contains(i))
        .collect();
    if !extra_input_indices.is_empty() && !merge_schema {
        // Leave schema mismatch handling to Delta when unknown columns appear without mergeSchema,
        // unless `replaceWhere` is active where unknown columns are explicitly rejected.
        if has_replace_where {
            return Err(DataFusionError::Plan(format!(
                "column not found in target table: {}",
                input_fields[extra_input_indices[0]].name()
            )));
        }
        return Ok((input, Vec::new()));
    }

    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<sail_physical_plan::identity_generate::IdentityGenerateColumn> =
        Vec::new();
    let mut identity_gen_slot_by_target: std::collections::HashMap<usize, (usize, String)> =
        std::collections::HashMap::new();
    let mut user_provided_gen_indices = std::collections::HashSet::new();

    for (target_idx, target) in target_columns.iter().enumerate() {
        if matched_slot_by_target[target_idx].is_none()
            && let Some(identity) = &target.identity
        {
            let gen_name = format!("__sail_identity_{target_idx}");
            let gen_idx = input_fields.len() + identity_gen_cols.len();
            identity_columns_to_track.push(target.name.clone());
            identity_gen_cols.push(
                sail_physical_plan::identity_generate::IdentityGenerateColumn {
                    output: gen_name.clone(),
                    column_name: target.name.clone(),
                    mask: None,
                    start: identity.start,
                    step: identity.step,
                    high_water_mark: identity.high_water_mark,
                },
            );
            identity_gen_slot_by_target.insert(target_idx, (gen_idx, gen_name));
        }
    }

    let mut exprs: Vec<ProjectionExpr> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    let mut out_fields: Vec<Arc<arrow_schema::Field>> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    for (target_idx, target) in target_columns.iter().enumerate() {
        let expr: Arc<dyn PhysicalExpr> = if let Some(in_idx) = matched_slot_by_target[target_idx] {
            if target
                .identity
                .as_ref()
                .is_some_and(|i| !i.allow_explicit_insert)
            {
                return Err(DataFusionError::Plan(format!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    target.name
                )));
            }
            let src_field = &input_fields[in_idx];
            let target_field = target.field();
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), in_idx));
            if target.generated_always_as.is_some() {
                user_provided_gen_indices.insert(target_idx);
            }
            if src_field.data_type() == target_field.data_type() {
                out_fields.push(Arc::new(target_field));
            } else {
                // Do not silently cast type mismatches on saveAsTable; let Delta validate
                // schema compatibility / reject unsupported type changes.
                out_fields.push(Arc::new(
                    src_field.as_ref().clone().with_name(target.name.clone()),
                ));
            }
            col
        } else if let Some((gen_idx, gen_name)) = identity_gen_slot_by_target.get(&target_idx) {
            out_fields.push(Arc::new(target.field()));
            Arc::new(Column::new(gen_name, *gen_idx))
        } else if has_replace_where || target.nullable || is_column_omittable(target) {
            out_fields.push(Arc::new(target.field()));
            eval_omitted_column_physical_expr(
                session_ctx,
                config,
                Arc::clone(&kernels),
                target,
                input_schema.as_ref(),
            )
            .await?
        } else {
            return Ok((input, Vec::new()));
        };
        exprs.push(ProjectionExpr::new(expr, target.name.clone()));
    }
    for extra_idx in extra_input_indices {
        let f = &input_fields[extra_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), extra_idx)),
            f.name().clone(),
        ));
        out_fields.push(Arc::clone(f));
    }
    for (raw_idx, orig_name) in extra_tail_columns {
        let f = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), *raw_idx)),
            orig_name.clone(),
        ));
        out_fields.push(Arc::new(f.as_ref().clone().with_name(orig_name.clone())));
    }

    let proj_input: Arc<dyn ExecutionPlan> = if identity_gen_cols.is_empty() {
        input
    } else {
        Arc::new(
            sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                input,
                identity_gen_cols,
                None,
            )?,
        )
    };
    let out_meta_schema = arrow_schema::Schema::new(out_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &out_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        session_ctx,
        config,
        kernels,
        projected,
        target_columns,
        &user_provided_gen_indices,
        &out_meta_schema,
    )
    .await?;
    Ok((final_plan, identity_columns_to_track))
}

pub(crate) async fn resolve_truncate_partition_scalar(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    value_expr: &spec::Expr,
    field: &arrow_schema::Field,
    is_listing: bool,
) -> PlanServiceResult<ScalarValue> {
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let df_expr = crate::services::dml::resolve_row_level_expr(
        context,
        config,
        kernels,
        value_expr,
        &empty_schema,
        None,
        None,
    )
    .await?;
    let df_schema = datafusion_common::DFSchema::empty();
    let phys = context
        .state()
        .create_physical_expr(df_expr, &df_schema)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let one_row = RecordBatch::new_empty(Arc::clone(&empty_schema));
    let one_row = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .unwrap_or(one_row);
    let evaluated = phys
        .evaluate(&one_row)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let raw_scalar = match evaluated {
        datafusion_expr::ColumnarValue::Scalar(s) => s,
        datafusion_expr::ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
    };
    if is_listing && raw_scalar.try_as_str() == Some(Some("")) {
        return Err(PlanServiceError::InvalidInput(format!(
            "static partition column {} cannot have an empty string value",
            field.name()
        )));
    }
    let legacy = config.store_assignment_policy == crate::config::StoreAssignmentPolicy::Legacy;
    let use_catalog_cast = |ty: &arrow_schema::DataType| {
        matches!(
            ty,
            arrow_schema::DataType::Boolean
                | arrow_schema::DataType::Float32
                | arrow_schema::DataType::Float64
                | arrow_schema::DataType::Date32
                | arrow_schema::DataType::Time32(_)
                | arrow_schema::DataType::Time64(_)
                | arrow_schema::DataType::Timestamp(_, _)
        ) || ty.is_signed_integer()
            || ty.is_decimal()
    };
    let coerced = match (field.data_type(), raw_scalar) {
        (ty, ScalarValue::Utf8(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (ty, ScalarValue::Utf8View(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (ty, ScalarValue::LargeUtf8(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (
            arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
            | arrow_schema::DataType::Duration(arrow_schema::TimeUnit::Microsecond),
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
        ) if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME => {
            sail_data_source::listing::cast_interval_partition_value(&text, field)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (_, other) => other,
    };
    if coerced.is_null() {
        return ScalarValue::try_from(field.data_type())
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()));
    }
    if coerced.data_type() == *field.data_type() {
        return Ok(coerced);
    }
    let lit_expr: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(coerced));
    let casted = build_physical_cast(
        lit_expr,
        field,
        false,
        true,
        &config.session_timezone,
        empty_schema.as_ref(),
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let eval_cast = casted
        .evaluate(&one_row)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    match eval_cast {
        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
        datafusion_expr::ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string())),
    }
}

async fn resolve_file_truncate_partition(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    table_name: &str,
    columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    properties: &[(String, String)],
    partition: &[(spec::Identifier, Option<spec::Expr>)],
) -> PlanServiceResult<Vec<(String, Option<String>)>> {
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
        )));
    }
    let matches_col = |left: &str, right: &str| {
        left == right || (!config.case_sensitive && spark_case_insensitive_name_eq(left, right))
    };
    let partition_time_zone = properties
        .iter()
        .rev()
        .find_map(|(k, v)| {
            k.eq_ignore_ascii_case("option.timeZone")
                .then_some(v.as_str())
        })
        .unwrap_or(&config.session_timezone);
    let mut seen = std::collections::HashSet::new();
    let mut resolved = Vec::with_capacity(partition.len());
    for (name, value) in partition {
        let req_name = name.as_ref();
        let mut part_matches = partition_by
            .iter()
            .filter(|f| matches_col(&f.column, req_name));
        let Some(part_field) = part_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "`{req_name}` is not a valid partition column in table `{table_name}`."
            )));
        };
        if part_matches.next().is_some() {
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
        let Some(value_expr) = value else {
            return Err(PlanServiceError::InvalidInput(format!(
                "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                part_field.column
            )));
        };
        let mut col_matches = columns
            .iter()
            .filter(|c| matches_col(&c.name, &part_field.column));
        let Some(col_status) = col_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{}` missing from table schema",
                part_field.column
            )));
        };
        if col_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{}`",
                part_field.column
            )));
        }
        let field = col_status.field();
        let scalar = resolve_truncate_partition_scalar(
            context,
            config,
            Arc::clone(&kernels),
            value_expr,
            &field,
            true,
        )
        .await?;
        let hive_val = if scalar.is_null() {
            None
        } else {
            Some(
                format_partition_scalar_value(
                    &field,
                    &scalar,
                    Some(partition_time_zone),
                    config.ansi_mode,
                )
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
            )
        };
        resolved.push((part_field.column.clone(), hive_val));
    }
    Ok(resolved)
}

/// Looks up target columns (including storage default/identity metadata when available) for an
/// `INSERT INTO` target table or format path.
pub(crate) async fn lookup_insert_target_columns(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
) -> Vec<TableColumnStatus> {
    let table_parts: Vec<String> = table.clone().into();
    let state = session_ctx.state();
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Some((cols, _, _)) =
            infer_lake_path_metadata(session_ctx, &state, config, &format, path_part).await
        {
            return cols;
        }
    }
    let Ok(manager) = session_ctx.extension::<CatalogManager>() else {
        return Vec::new();
    };
    let Ok(status) = manager.get_table_or_view(&table_parts).await else {
        return Vec::new();
    };
    match status.kind {
        TableKind::Table {
            columns,
            location,
            format,
            properties,
            ..
        } => {
            if let Some(loc) = location {
                let lakehouse_table =
                    resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts)
                        .await;
                if let Some((refreshed, _, _)) = infer_lake_path_metadata_with_ctx(
                    session_ctx,
                    &state,
                    config,
                    &format.to_ascii_lowercase(),
                    &loc,
                    lakehouse_table,
                    &properties,
                )
                .await
                    && !refreshed.is_empty()
                {
                    return merge_refreshed_target_columns(
                        refreshed,
                        &columns,
                        config.case_sensitive,
                    );
                }
            }
            columns
        }
        TableKind::TemporaryView {
            columns, source, ..
        }
        | TableKind::GlobalTemporaryView {
            columns, source, ..
        } => {
            if let Some(src) = source
                && let Some(path) = src
                    .options
                    .iter()
                    .rev()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                    .map(|(_, v)| v.as_str())
                && let Some((refreshed, _, _)) = infer_lake_path_metadata(
                    session_ctx,
                    &state,
                    config,
                    &src.format.to_ascii_lowercase(),
                    path,
                )
                .await
                && !refreshed.is_empty()
            {
                return merge_refreshed_target_columns(refreshed, &columns, config.case_sensitive);
            }
            columns
        }
        _ => Vec::new(),
    }
}

/// Returns `true` when `plan` is a driver-only unified command node (possibly wrapped in
/// `CooperativeExec`) that must execute on the driver instead of being serialized to cluster
/// workers.
pub(crate) fn is_driver_local_command_plan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut current = plan.as_ref();
    while let Some(coop) = current.downcast_ref::<CooperativeExec>() {
        current = coop.input().as_ref();
    }
    current.is::<CreateUnifiedTempViewExec>()
        || current.is::<DeferredWriteExec>()
        || current.is::<ShowTablePropertiesExec>()
        || current.is::<CreateTableLikeExec>()
        || current.is::<SetVariableExec>()
}

fn cast_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    src_field: &arrow_schema::Field,
    target_field: &arrow_schema::Field,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    let source_is_variant = sail_common_datafusion::variant::is_variant_storage_field(src_field);
    let target_is_variant = sail_common_datafusion::variant::is_variant_storage_field(target_field);
    if source_is_variant && target_is_variant {
        return Ok(expr);
    }
    let needs_variant = source_is_variant != target_is_variant;
    let needs_uuid = sail_common_datafusion::uuid::contains_uuid(src_field)
        || sail_common_datafusion::uuid::contains_uuid(target_field);
    if src_field.data_type() == target_field.data_type() && !needs_uuid && !needs_variant {
        Ok(expr)
    } else {
        let relaxed_dt =
            relax_cast_target_nullability(src_field.data_type(), target_field.data_type());
        let cast_field = if &relaxed_dt == target_field.data_type() {
            target_field.clone()
        } else {
            target_field.clone().with_data_type(relaxed_dt)
        };
        build_physical_cast(
            expr,
            &cast_field,
            false,
            ansi_mode,
            session_timezone,
            schema,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))
    }
}

fn relax_cast_target_nullability(
    from: &arrow_schema::DataType,
    to: &arrow_schema::DataType,
) -> arrow_schema::DataType {
    if sail_common_datafusion::variant::is_marked_variant_storage_type(from)
        && sail_common_datafusion::variant::is_marked_variant_storage_type(to)
    {
        return from.clone();
    }
    match (from, to) {
        (arrow_schema::DataType::Struct(src), arrow_schema::DataType::Struct(dst)) => {
            let fields = dst
                .iter()
                .map(|t| {
                    if let Some(s) = src.iter().find(|sf| sf.name() == t.name()) {
                        let dt = relax_cast_target_nullability(s.data_type(), t.data_type());
                        let nullable = s.is_nullable() || t.is_nullable();
                        Arc::new(
                            t.as_ref()
                                .clone()
                                .with_data_type(dt)
                                .with_nullable(nullable),
                        )
                    } else {
                        Arc::new(t.as_ref().clone().with_nullable(true))
                    }
                })
                .collect();
            arrow_schema::DataType::Struct(fields)
        }
        (arrow_schema::DataType::List(s), arrow_schema::DataType::List(t)) => {
            let dt = relax_cast_target_nullability(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            arrow_schema::DataType::List(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (arrow_schema::DataType::LargeList(s), arrow_schema::DataType::LargeList(t)) => {
            let dt = relax_cast_target_nullability(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            arrow_schema::DataType::LargeList(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (arrow_schema::DataType::Map(s, sorted), arrow_schema::DataType::Map(t, _)) => {
            let dt = relax_cast_target_nullability(s.data_type(), t.data_type());
            arrow_schema::DataType::Map(Arc::new(t.as_ref().clone().with_data_type(dt)), *sorted)
        }
        _ => to.clone(),
    }
}

// ---------------------------------------------------------------------------
// RemoteCheckpoint & SetVariable / ResetVariable
// ---------------------------------------------------------------------------

struct RemoteCheckpointBuilder {
    relation_id: String,
}

#[async_trait]
impl PinnedPlanBuilder for RemoteCheckpointBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "RemoteCheckpoint requires one input plan".to_string(),
            ));
        };
        let registry = state
            .extension::<RemoteCheckpointRegistry>()
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        let (object_store_url, prefix) = registry
            .resolve_relation(state.runtime_env().as_ref(), &self.relation_id)
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        let logical_schema = input.schema();
        let storage_schema = checkpoint_storage_schema(&logical_schema);
        let output_partitioning = input.output_partitioning().clone();
        let output_ordering = input.output_ordering().cloned();
        let writer: Arc<dyn ExecutionPlan> = Arc::new(
            RemoteCheckpointWriteExec::try_new(
                Arc::clone(&input),
                object_store_url.clone(),
                prefix.clone(),
                Arc::clone(&storage_schema),
                output_ordering.clone(),
            )
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?,
        );
        Ok(Arc::new(RemoteCheckpointCommitExec::new(
            writer,
            self.relation_id.clone(),
            object_store_url,
            prefix,
            logical_schema,
            storage_schema,
            output_partitioning,
            output_ordering,
        )))
    }
}

struct SetVariableBuilder {
    variable: String,
    value: Option<String>,
}

#[async_trait]
impl PinnedPlanBuilder for SetVariableBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(SetVariableExec::new(
            self.variable.clone(),
            self.value.clone(),
        )))
    }
}

#[derive(Debug)]
struct SetVariableExec {
    variable: String,
    value: Option<String>,
    properties: Arc<PlanProperties>,
}

impl SetVariableExec {
    fn new(variable: String, value: Option<String>) -> Self {
        let schema = Arc::new(arrow_schema::Schema::empty());
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            variable,
            value,
            properties,
        }
    }
}

impl DisplayAs for SetVariableExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.value {
            Some(v) => write!(f, "SetVariableExec: {} = {v}", self.variable),
            None => write!(f, "ResetVariableExec: {}", self.variable),
        }
    }
}

impl ExecutionPlan for SetVariableExec {
    fn name(&self) -> &str {
        "SetVariableExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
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
        _context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let empty = Arc::new(arrow_schema::Schema::empty());
        let stream = futures::stream::once(async move { Ok(RecordBatch::new_empty(empty)) });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(arrow_schema::Schema::empty()),
            stream,
        )))
    }
}

fn parse_cluster_by_identifiers(
    columns: &[spec::Identifier],
) -> datafusion_common::Result<Option<Vec<Vec<String>>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let parsed = columns
        .iter()
        .map(|ident| {
            let ast = sail_sql_analyzer::parser::parse_object_name(ident.as_ref())
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let obj = sail_sql_analyzer::expression::from_ast_object_name(ast)
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            Ok(obj.into())
        })
        .collect::<datafusion_common::Result<Vec<Vec<String>>>>()?;
    Ok(Some(parsed))
}

fn extract_partition_fields(columns: &[spec::Expr]) -> Vec<CatalogPartitionField> {
    fn extract_col_name(expr: &spec::Expr) -> Option<String> {
        match expr {
            spec::Expr::UnresolvedAttribute { name, .. } => {
                let parts: Vec<String> = name.clone().into();
                if parts.is_empty() {
                    None
                } else {
                    Some(parts.join("."))
                }
            }
            _ => None,
        }
    }

    fn extract_u32_lit(expr: &spec::Expr) -> Option<u32> {
        match expr {
            spec::Expr::Literal(spec::Literal::Int32 { value: Some(v) }) if *v > 0 => {
                u32::try_from(*v).ok()
            }
            spec::Expr::Literal(spec::Literal::Int64 { value: Some(v) }) if *v > 0 => {
                u32::try_from(*v).ok()
            }
            _ => None,
        }
    }

    columns
        .iter()
        .filter_map(|expr| match expr {
            spec::Expr::UnresolvedAttribute { name, .. } => {
                let parts: Vec<String> = name.clone().into();
                if parts.is_empty() {
                    None
                } else {
                    Some(CatalogPartitionField {
                        column: parts.join("."),
                        transform: None,
                    })
                }
            }
            spec::Expr::UnresolvedFunction(func) => {
                let func_name = func.function_name.parts().last()?.as_ref().to_lowercase();
                match func_name.as_str() {
                    "years" => Some(CatalogPartitionField {
                        column: extract_col_name(func.arguments.first()?)?,
                        transform: Some(PartitionTransform::Year),
                    }),
                    "months" => Some(CatalogPartitionField {
                        column: extract_col_name(func.arguments.first()?)?,
                        transform: Some(PartitionTransform::Month),
                    }),
                    "days" => Some(CatalogPartitionField {
                        column: extract_col_name(func.arguments.first()?)?,
                        transform: Some(PartitionTransform::Day),
                    }),
                    "hours" => Some(CatalogPartitionField {
                        column: extract_col_name(func.arguments.first()?)?,
                        transform: Some(PartitionTransform::Hour),
                    }),
                    "bucket" => {
                        let num_buckets = extract_u32_lit(func.arguments.first()?)?;
                        let column = extract_col_name(func.arguments.get(1)?)?;
                        Some(CatalogPartitionField {
                            column,
                            transform: Some(PartitionTransform::Bucket(num_buckets)),
                        })
                    }
                    "truncate" => {
                        let (column, width) = if let (Some(c), Some(w)) = (
                            extract_col_name(func.arguments.first()?),
                            extract_u32_lit(func.arguments.get(1)?),
                        ) {
                            (c, w)
                        } else {
                            (
                                extract_col_name(func.arguments.get(1)?)?,
                                extract_u32_lit(func.arguments.first()?)?,
                            )
                        };
                        Some(CatalogPartitionField {
                            column,
                            transform: Some(PartitionTransform::Truncate(width)),
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        })
        .collect()
}

fn save_mode_to_sink_mode(mode: Option<&spec::SaveMode>) -> SinkMode {
    match mode.unwrap_or(&spec::SaveMode::ErrorIfExists) {
        spec::SaveMode::Append => SinkMode::Append,
        spec::SaveMode::Overwrite => SinkMode::Overwrite,
        spec::SaveMode::ErrorIfExists => SinkMode::ErrorIfExists,
        spec::SaveMode::IgnoreIfExists => SinkMode::IgnoreIfExists,
    }
}

fn table_file_format_string(
    format: Option<&spec::TableFileFormat>,
    default_format: &str,
) -> String {
    match format {
        Some(spec::TableFileFormat::General { format }) => format.to_ascii_lowercase(),
        Some(spec::TableFileFormat::Table { output_format, .. }) => {
            output_format.to_ascii_lowercase()
        }
        None => default_format.to_ascii_lowercase(),
    }
}

fn convert_alter_table_operation(
    operation: &spec::AlterTableOperation,
    case_sensitive: bool,
) -> PlanServiceResult<AlterTableOptions> {
    match operation {
        spec::AlterTableOperation::AlterSnapshotReference { operation } => {
            Ok(AlterTableOptions::AlterSnapshotReference {
                operation: operation.clone(),
            })
        }
        spec::AlterTableOperation::AlterIdentifierFields { names, drop } => {
            Ok(AlterTableOptions::AlterIdentifierFields {
                names: names.iter().cloned().map(Into::into).collect(),
                drop: *drop,
            })
        }
        spec::AlterTableOperation::AlterPartitionSpec { add, drop } => {
            let add_field = add
                .as_ref()
                .map(|(expr, name)| {
                    let field = parse_alter_partition_expr(expr)?;
                    Ok::<_, PlanServiceError>((field, name.clone()))
                })
                .transpose()?;
            let drop_field = drop.as_ref().map(parse_alter_partition_expr).transpose()?;
            Ok(AlterTableOptions::AlterPartitionSpec {
                add: add_field,
                drop: drop_field,
            })
        }
        spec::AlterTableOperation::SetWriteOrder {
            order,
            distribution,
        } => {
            let mut sort_fields = Vec::with_capacity(order.len());
            for item in order {
                let field = parse_alter_partition_expr(&item.child)?;
                let ascending = !matches!(item.direction, spec::SortDirection::Descending);
                let nulls_first = match item.null_ordering {
                    spec::NullOrdering::NullsFirst => true,
                    spec::NullOrdering::NullsLast => false,
                    spec::NullOrdering::Unspecified => ascending,
                };
                sort_fields.push(sail_common_datafusion::catalog::CatalogSortField {
                    field,
                    ascending,
                    nulls_first,
                });
            }
            Ok(AlterTableOptions::SetWriteOrder {
                order: sort_fields,
                distribution: distribution.clone(),
                case_sensitive,
            })
        }
        spec::AlterTableOperation::SetLocation { location } => Ok(AlterTableOptions::SetLocation {
            location: normalize_table_location_url(location)?,
        }),
        spec::AlterTableOperation::ReplaceColumns { columns } => {
            let resolver = sail_common_datafusion::data_type::DataTypeResolver {
                session_timezone: Arc::from("UTC"),
                default_timestamp_ltz: true,
                use_large_var_types: false,
            };
            let mut fields = Vec::with_capacity(columns.len());
            for col in columns {
                let spec::ColumnChange::Add {
                    path,
                    data_type,
                    metadata,
                    nullable,
                    comment,
                    ..
                } = col
                else {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE COLUMNS only supports column definitions".to_string(),
                    ));
                };
                let name = path.last().cloned().ok_or_else(|| {
                    PlanServiceError::InvalidInput(
                        "empty column name in REPLACE COLUMNS".to_string(),
                    )
                })?;
                let spec_field = spec::Field {
                    name: name.clone(),
                    data_type: data_type.clone(),
                    nullable: *nullable,
                    metadata: metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                };
                let resolved_field = resolver.resolve_field(&spec_field)?;
                let mut field_meta = resolved_field.metadata().clone();
                if let Some(c) = comment {
                    field_meta.insert("comment".to_string(), c.clone());
                }
                fields.push(Arc::new(resolved_field.with_metadata(field_meta)));
            }
            Ok(AlterTableOptions::ReplaceColumns {
                fields: fields.into(),
                case_sensitive,
            })
        }
        spec::AlterTableOperation::AlterColumns { changes } => {
            let resolver = sail_common_datafusion::data_type::DataTypeResolver {
                session_timezone: Arc::from("UTC"),
                default_timestamp_ltz: true,
                use_large_var_types: false,
            };
            let mut mapped = Vec::with_capacity(changes.len());
            for change in changes.iter().cloned() {
                let converted = match change {
                    spec::ColumnChange::Add {
                        path,
                        data_type,
                        mut metadata,
                        nullable,
                        comment,
                        default,
                        position,
                    } => {
                        let col_name = path.last().cloned().unwrap_or_default();
                        let spec_field = spec::Field {
                            name: col_name,
                            data_type,
                            nullable,
                            metadata: metadata
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        };
                        let resolved = resolver.resolve_field(&spec_field)?;
                        for (k, v) in resolved.metadata() {
                            metadata.insert(k.clone(), v.clone());
                        }
                        spec::ColumnChange::Add {
                            path,
                            data_type: resolved.data_type().clone(),
                            metadata,
                            nullable,
                            comment,
                            default,
                            position,
                        }
                    }
                    other => other.try_map_type(|dt| {
                        resolver
                            .resolve_data_type(&dt)
                            .map_err(PlanServiceError::from)
                    })?,
                };
                mapped.push(converted);
            }
            Ok(AlterTableOptions::AlterColumns {
                changes: mapped,
                case_sensitive,
            })
        }
        spec::AlterTableOperation::SetTableProperties { properties } => {
            Ok(AlterTableOptions::SetTableProperties {
                properties: properties.clone(),
            })
        }
        spec::AlterTableOperation::UnsetTableProperties { keys, if_exists } => {
            Ok(AlterTableOptions::UnsetTableProperties {
                keys: keys.clone(),
                if_exists: *if_exists,
            })
        }
        spec::AlterTableOperation::AlterColumnType { name, data_type } => {
            let resolver = sail_common_datafusion::data_type::DataTypeResolver {
                session_timezone: Arc::from("UTC"),
                default_timestamp_ltz: true,
                use_large_var_types: false,
            };
            let col_name = name
                .parts()
                .last()
                .map(|p| p.as_ref().to_string())
                .unwrap_or_default();
            let spec_field = spec::Field {
                name: col_name,
                data_type: data_type.clone(),
                nullable: true,
                metadata: Vec::new(),
            };
            let resolved = resolver.resolve_field(&spec_field)?;
            let metadata: Vec<(String, String)> = resolved
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            Ok(AlterTableOptions::AlterColumnType {
                name: name.clone().into(),
                data_type: resolved.data_type().clone(),
                metadata,
                case_sensitive,
            })
        }
        spec::AlterTableOperation::AlterColumnDefault { name, default } => {
            Ok(AlterTableOptions::AlterColumnDefault {
                name: name.clone().into(),
                default: default.clone(),
            })
        }
        spec::AlterTableOperation::SyncIdentity { name } => Ok(AlterTableOptions::SyncIdentity {
            name: name.clone().into(),
            case_sensitive,
        }),
        spec::AlterTableOperation::DropCheckConstraint { name, if_exists } => {
            Ok(AlterTableOptions::DropCheckConstraint {
                name: name.as_ref().to_string(),
                if_exists: *if_exists,
            })
        }
        spec::AlterTableOperation::AddCheckConstraint { name, expression } => {
            Ok(AlterTableOptions::AddCheckConstraint {
                name: name.as_ref().to_string(),
                expression: expression.source.clone().unwrap_or_default(),
                validated_version: None,
            })
        }
        spec::AlterTableOperation::ClusterBy { columns } => Ok(AlterTableOptions::ClusterBy {
            columns: columns.iter().cloned().map(Into::into).collect(),
            case_sensitive,
        }),
        spec::AlterTableOperation::RenameTable { .. } => Err(PlanServiceError::InvalidInput(
            "RenameTable handled separately".to_string(),
        )),
        spec::AlterTableOperation::Unknown => Err(PlanServiceError::Unsupported(
            "unknown ALTER TABLE operation".to_string(),
        )),
    }
}

fn parse_alter_partition_expr(expr: &spec::Expr) -> PlanServiceResult<CatalogPartitionField> {
    if let Some(field) = parse_partition_expr(expr) {
        return Ok(field);
    }
    Err(PlanServiceError::InvalidInput(format!(
        "unsupported partition expression: {expr:?}"
    )))
}
