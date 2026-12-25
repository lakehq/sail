// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{BooleanArray, StringArray};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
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
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    AlterTableOptions, CreateDatabaseOptions, CreateTableColumnOptions, CreateTableOptions,
    CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropTemporaryViewOptions,
    DropViewOptions,
};
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, LakehouseOperation, PartitionTransform,
    TableColumnStatus, TableKind, TemporaryViewPlan,
};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, PhysicalSinkInfo, SinkMode,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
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
            let columns = definition
                .columns
                .as_ref()
                .map(|cols| {
                    cols.iter()
                        .map(|c| CreateViewColumnOptions {
                            name: c.name.clone(),
                            data_type: arrow_schema::DataType::Null,
                            nullable: true,
                            comment: c.comment.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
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
            let schema = bool_result_schema();
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTempViewBuilder {
                view_name: view.as_ref().to_string(),
                is_global: *is_global,
                definition: definition.clone(),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::CreateTable { table, definition } => {
            let format = table_file_format_string(
                definition.file_format.as_ref(),
                &config.default_table_file_format,
            );
            let mut columns = convert_table_columns(&definition.columns)?;
            let (partition_by, extra_part_cols) =
                convert_partition_columns(&definition.partition_by)?;
            columns.extend(extra_part_cols);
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
                    mode: definition.mode,
                    partition_by,
                    properties,
                    options: definition.options.clone(),
                });
                (schema, CommandEffect::DataPublication, builder)
            } else {
                let location = match definition.location.clone() {
                    Some(loc) => Some(normalize_table_location_url(&loc)?),
                    None => Some(resolve_default_table_location(context, config, table).await?),
                };
                let is_external = definition.external
                    || spec::has_path_or_location(
                        definition.location.as_deref(),
                        &definition.options,
                    );
                catalog_builder(
                    context,
                    CatalogCommand::CreateTable {
                        table: table.clone().into(),
                        options: CreateTableOptions {
                            columns,
                            comment: definition.comment.clone(),
                            constraints: Vec::new(),
                            location,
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
            let manager = context.extension::<CatalogManager>()?;
            let target = if let Some(delta_path) = manager.delta_table_path(table.parts()).await? {
                CloneTarget::Path(delta_path.to_string())
            } else {
                let default_location =
                    resolve_default_table_location(context, config, table).await?;
                CloneTarget::Table {
                    name: table.clone().into(),
                    default_location,
                }
            };
            let location = definition.location.clone();
            let (version_as_of, timestamp_as_of) = match temporal.as_deref() {
                Some(spec::TableTemporal::Version { value }) => {
                    let v = match value {
                        spec::Expr::Literal(spec::Literal::Int64 { value: Some(n) }) => Some(*n),
                        spec::Expr::Literal(spec::Literal::Int32 { value: Some(n) }) => {
                            Some(i64::from(*n))
                        }
                        _ => None,
                    };
                    (v, None)
                }
                Some(spec::TableTemporal::Timestamp { value }) => {
                    let ts = match value {
                        spec::Expr::Literal(spec::Literal::Utf8 { value: Some(s) }) => {
                            Some(s.clone())
                        }
                        _ => None,
                    };
                    (None, ts)
                }
                _ => (None, None),
            };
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
            if partition.is_empty()
                && let [format_part, _] = table.parts()
                && let Ok(registry) = context.extension::<DataSourceRegistry>()
                && registry
                    .get_lake_source(&format_part.as_ref().to_ascii_lowercase())
                    .is_ok()
            {
                crate::services::dml::resolve_truncate_lake_table(context, config, table).await?
            } else {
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
                        table: table.clone().into(),
                        partition: partition_specs,
                        case_sensitive: config.case_sensitive,
                    },
                    CommandEffect::DataPublication,
                )?
            }
        }
        spec::CommandNode::ShowTableProperties { table, property } => {
            let schema = if property.is_some() {
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "value",
                    arrow_schema::DataType::Utf8,
                    false,
                )]))
            } else {
                Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("key", arrow_schema::DataType::Utf8, false),
                    arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
                ]))
            };
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(ShowTablePropertiesBuilder {
                table: table.clone().into(),
                property: property.clone(),
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffect::ReadOnly, builder)
        }
        spec::CommandNode::CreateTableAsSelect {
            table,
            definition,
            query: _,
        } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::CreateTableAsSelect {
                    table: table.clone(),
                    definition: definition.clone(),
                },
                config: config.clone(),
                context: context.clone(),
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::InsertInto {
            input: _,
            table,
            mode,
            partition: _,
            if_not_exists: _,
        } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::InsertInto {
                    table: table.clone(),
                    mode: mode.clone(),
                },
                config: config.clone(),
                context: context.clone(),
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
            });
            (schema, CommandEffect::DataPublication, builder)
        }
        spec::CommandNode::ShowTableExtended { database, pattern } => catalog_builder(
            context,
            CatalogCommand::ShowTableExtended {
                redaction: Default::default(),
                database: database.clone().map(Into::into).unwrap_or_default(),
                pattern: pattern.clone(),
            },
            CommandEffect::ReadOnly,
        )?,
        spec::CommandNode::ShowCreateTable { table, as_serde } => catalog_builder(
            context,
            CatalogCommand::ShowCreateTable {
                case_sensitive: config.case_sensitive,
                redaction: Default::default(),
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
                redaction: Default::default(),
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
    let schema = command.schema(context)?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(StaticCatalogCommandBuilder {
        command,
        schema: Arc::clone(&schema),
    });
    Ok((schema, effect, builder))
}

struct StaticCatalogCommandBuilder {
    command: CatalogCommand,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for StaticCatalogCommandBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(CatalogCommandExec::new(
            self.command.clone(),
            Arc::clone(&self.schema),
        )))
    }
}

/// Pure, read-only default warehouse location computation for managed tables.
pub(crate) async fn resolve_default_table_location(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table: &spec::ObjectName,
) -> PlanServiceResult<String> {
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
    let catalog_manager = context.extension::<CatalogManager>()?;
    let database = catalog_manager.get_database_by_qualifier(qualifier).await?;
    let base = database
        .location
        .as_deref()
        .unwrap_or(&config.default_warehouse_directory);
    let location = format!("{}/{}", base.trim_end_matches('/'), name);
    let location = if database.location.is_none() {
        format!("{location}-{}", uuid::Uuid::new_v4())
    } else {
        location
    };
    normalize_table_location_url(&location)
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
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => {
            name.parts().last().map(|p| CatalogPartitionField {
                column: p.as_ref().to_string(),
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
                spec::Expr::UnresolvedAttribute { name, .. } => {
                    name.parts().last().map(|p| p.as_ref().to_string())
                }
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

struct CreateTempViewBuilder {
    view_name: String,
    is_global: bool,
    definition: spec::TemporaryViewDefinition,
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
            (orig_schema, Vec::new())
        };
        let plan = Arc::new(spec::Plan::Query(*self.definition.input.clone()));
        Ok(Arc::new(CreateUnifiedTempViewExec::new(
            self.view_name.clone(),
            self.is_global,
            plan,
            schema,
            column_options,
            self.definition.if_not_exists,
            self.definition.replace,
            self.definition.comment.clone(),
            self.definition.properties.clone(),
        )))
    }
}

#[derive(Debug)]
struct CreateUnifiedTempViewExec {
    view_name: String,
    is_global: bool,
    plan: Arc<spec::Plan>,
    view_schema: Arc<arrow_schema::Schema>,
    columns: Vec<CreateTemporaryViewColumnOptions>,
    if_not_exists: bool,
    replace: bool,
    comment: Option<String>,
    properties: Vec<(String, String)>,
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
        columns: Vec<CreateTemporaryViewColumnOptions>,
        if_not_exists: bool,
        replace: bool,
        comment: Option<String>,
        properties: Vec<(String, String)>,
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
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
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
            },
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment.clone(),
            properties: self.properties.clone(),
            source: None,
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

struct ShowTablePropertiesBuilder {
    table: Vec<String>,
    property: Option<String>,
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
            self.table.clone(),
            self.property.clone(),
            Arc::clone(&self.schema),
        )))
    }
}

#[derive(Debug)]
struct ShowTablePropertiesExec {
    table: Vec<String>,
    property: Option<String>,
    schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl ShowTablePropertiesExec {
    fn new(
        table: Vec<String>,
        property: Option<String>,
        schema: Arc<arrow_schema::Schema>,
    ) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            table,
            property,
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
        let table = self.table.clone();
        let property = self.property.clone();
        let schema = Arc::clone(&self.schema);
        let stream_schema = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let manager = context.extension::<CatalogManager>()?;
            let status = manager
                .get_table_or_view(&table)
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            let props = status.kind.properties();
            let batch = if let Some(key) = property {
                let value = props
                    .iter()
                    .find(|(k, _)| k == &key)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| {
                        format!("Table {} does not have property: {key}", table.join("."))
                    });
                RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![value]))])?
            } else {
                let mut sorted: Vec<(String, String)> = props.to_vec();
                sorted.sort_by(|a, b| a.0.cmp(&b.0));
                let keys: Vec<String> = sorted.iter().map(|(k, _)| k.clone()).collect();
                let vals: Vec<String> = sorted.iter().map(|(_, v)| v.clone()).collect();
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(keys)),
                        Arc::new(StringArray::from(vals)),
                    ],
                )?
            };
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

struct CreateTableLikeBuilder {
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
            self.table.clone(),
            self.source.clone(),
            self.definition.clone(),
            self.config.clone(),
        )))
    }
}

#[derive(Debug)]
struct CreateTableLikeExec {
    table: spec::ObjectName,
    source: spec::ObjectName,
    definition: spec::TableDefinition,
    config: ServicePlanConfig,
    output_schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl CreateTableLikeExec {
    fn new(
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
        let table = self.table.clone();
        let source = self.source.clone();
        let definition = self.definition.clone();
        let config = self.config.clone();
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let manager = context.extension::<CatalogManager>()?;
            let source_parts: Vec<String> = source.into();
            let source_status = manager
                .get_table_or_view(&source_parts)
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            let columns: Vec<CreateTableColumnOptions> = source_status
                .kind
                .columns()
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
            let (source_format, source_partition_by, source_properties, source_comment) =
                match &source_status.kind {
                    TableKind::Table {
                        format,
                        partition_by,
                        properties,
                        comment,
                        ..
                    } => (
                        Some(format.clone()),
                        partition_by.clone(),
                        properties.clone(),
                        comment.clone(),
                    ),
                    _ => (None, Vec::new(), Vec::new(), None),
                };
            let format = match definition.file_format.as_ref() {
                Some(fmt) => table_file_format_string(Some(fmt), &config.default_table_file_format),
                None => source_format
                    .unwrap_or_else(|| config.default_table_file_format.clone())
                    .to_ascii_lowercase(),
            };
            let [qualifier @ .., last] = table.parts() else {
                return Err(DataFusionError::Plan("missing table name".to_string()));
            };
            let location = match definition.location.clone() {
                Some(loc) => Some(
                    normalize_table_location_url(&loc)
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                ),
                None => {
                    let db = manager
                        .get_database_by_qualifier(qualifier)
                        .await
                        .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                    let base = db
                        .location
                        .as_deref()
                        .unwrap_or(&config.default_warehouse_directory);
                    let base_loc = format!("{}/{}", base.trim_end_matches('/'), last.as_ref());
                    let raw = if db.location.is_none() {
                        format!("{base_loc}-{}", uuid::Uuid::new_v4())
                    } else {
                        base_loc
                    };
                    Some(
                        normalize_table_location_url(&raw)
                            .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                    )
                }
            };
            let mut properties: Vec<(String, String)> = source_properties
                .into_iter()
                .filter(|(k, _)| {
                    !k.eq_ignore_ascii_case("path")
                        && !definition
                            .properties
                            .iter()
                            .any(|(dk, _)| dk.eq_ignore_ascii_case(k))
                        && !definition.options.iter().any(|(ok, _)| {
                            k.strip_prefix("option.")
                                .is_some_and(|stripped| stripped.eq_ignore_ascii_case(ok))
                        })
                })
                .collect();
            properties.extend(definition.properties);
            properties.extend(
                definition
                    .options
                    .into_iter()
                    .map(|(k, v)| (format!("option.{k}"), v)),
            );
            let is_lakehouse =
                format.eq_ignore_ascii_case("delta") || format.eq_ignore_ascii_case("iceberg");
            let table_parts: Vec<String> = table.into();
            let cmd = CatalogCommand::CreateTable {
                table: table_parts,
                options: CreateTableOptions {
                    columns,
                    comment: definition.comment.or(source_comment),
                    constraints: Vec::new(),
                    location: location.clone(),
                    format,
                    partition_by: source_partition_by,
                    sort_by: Vec::new(),
                    bucket_by: None,
                    cluster_by: None,
                    mode: definition.mode,
                    properties,
                    is_external: definition.external,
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
    },
}

struct DeferredWriteBuilder {
    action: WriteAction,
    config: ServicePlanConfig,
    context: SessionContext,
}

struct CreateDeltaPathTableBuilder {
    context: SessionContext,
    path: String,
    columns: Vec<CreateTableColumnOptions>,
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
                SinkMode::Overwrite
            }
        };
        let writer = build_streaming_writer(
            &self.context,
            state,
            empty_input,
            "delta".to_string(),
            self.path.clone(),
            sink_mode,
            self.properties.clone(),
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
    properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for DeferredWriteExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredWriteExec")
            .field("action", &self.action)
            .finish()
    }
}

impl DeferredWriteExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        action: WriteAction,
        config: ServicePlanConfig,
        context: SessionContext,
    ) -> Self {
        let schema = Arc::new(arrow_schema::Schema::empty());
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
        let empty_schema = Arc::new(arrow_schema::Schema::empty());
        let stream_schema = Arc::clone(&empty_schema);
        let stream = futures::stream::once(async move {
            let writer_plan =
                prepare_physical_writer(&session_ctx, &task_ctx, &config, input, action).await?;
            let writer_plan = crate::execute::optimize_required_physical_plan(
                writer_plan,
                task_ctx.session_config().options().as_ref(),
            )?;
            let mut writer_stream = execute_stream(writer_plan, task_ctx)?;
            while writer_stream.try_next().await?.is_some() {}
            Ok(RecordBatch::new_empty(empty_schema))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

async fn prepare_physical_writer(
    session_ctx: &SessionContext,
    task_ctx: &Arc<TaskContext>,
    config: &ServicePlanConfig,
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
            let location = match definition.location.clone() {
                Some(loc) => normalize_table_location_url(&loc)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                None => resolve_default_table_location(session_ctx, config, &table)
                    .await
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
            };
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
            let (partition_by, _) = convert_partition_columns(&definition.partition_by)
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let cluster_by = definition.cluster_by.as_ref().map(|cols| {
                cols.iter()
                    .map(|name| name.clone().into())
                    .collect::<Vec<Vec<String>>>()
            });
            let properties: Vec<(String, String)> = definition
                .properties
                .into_iter()
                .chain(
                    definition
                        .options
                        .iter()
                        .map(|(k, v)| (format!("option.{k}"), v.clone())),
                )
                .collect();
            let table_parts: Vec<String> = table.into();
            let manager = task_ctx.extension::<CatalogManager>()?;
            let create_cmd = CatalogCommand::CreateTable {
                table: table_parts.clone(),
                options: CreateTableOptions {
                    columns,
                    comment: definition.comment,
                    constraints: Vec::new(),
                    location: Some(location.clone()),
                    format: format.clone(),
                    partition_by: partition_by.clone(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    cluster_by,
                    mode: definition.mode,
                    properties: properties.clone(),
                    is_external: definition.external,
                    is_write_precondition: false,
                },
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
                _ => (format, location, partition_by, properties),
            };
            let lakehouse_table =
                resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts).await;
            build_streaming_writer(
                session_ctx,
                &state,
                input,
                out_format,
                out_path,
                SinkMode::Overwrite,
                out_props,
                definition.options,
                out_parts,
                lakehouse_table,
                false,
            )
            .await
        }
        WriteAction::InsertInto { table, mode } => {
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
            let sink_mode = if overwrite {
                SinkMode::Overwrite
            } else {
                SinkMode::Append
            };
            if let [format_part, path_part] = table_parts.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                    && registry.get_data_source(&format).is_ok()
                {
                    return build_streaming_writer(
                        session_ctx,
                        &state,
                        input,
                        format,
                        path_part.clone(),
                        sink_mode,
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                        None,
                        true,
                    )
                    .await;
                }
            }
            let manager = task_ctx.extension::<CatalogManager>()?;
            let status = manager
                .get_table_or_view(&table_parts)
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let (format, path, target_columns, partition_by, table_props, extra_options) =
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
            let aligned_input = align_input_to_table_columns(
                input,
                &target_columns,
                &mode,
                config.case_sensitive,
                config.ansi_mode,
                &config.session_timezone,
            )?;
            let lakehouse_table =
                resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts).await;
            build_streaming_writer(
                session_ctx,
                &state,
                aligned_input,
                format,
                path,
                sink_mode,
                table_props,
                extra_options,
                partition_by,
                lakehouse_table,
                true,
            )
            .await
        }
        WriteAction::Write(write) => {
            let partition_by = extract_partition_fields(&write.partitioning_columns);
            let sink_mode = save_mode_to_sink_mode(write.mode.as_ref());
            match &write.save_type {
                spec::SaveType::Path(p) => {
                    let format = write
                        .source
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    build_streaming_writer(
                        session_ctx,
                        &state,
                        input,
                        format,
                        p.clone(),
                        sink_mode,
                        Vec::new(),
                        write.options,
                        partition_by,
                        None,
                        false,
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
                            return build_streaming_writer(
                                session_ctx,
                                &state,
                                input,
                                format,
                                path_part.clone(),
                                sink_mode,
                                Vec::new(),
                                write.options,
                                partition_by,
                                None,
                                matches!(save_method, spec::TableSaveMethod::InsertInto),
                            )
                            .await;
                        }
                    }
                    let manager = task_ctx.extension::<CatalogManager>()?;
                    match save_method {
                        spec::TableSaveMethod::InsertInto => {
                            let status = manager
                                .get_table_or_view(&table_parts)
                                .await
                                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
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
                                    _ => {
                                        return Err(DataFusionError::Plan(
                                            "table does not have a writable location".to_string(),
                                        ));
                                    }
                                };
                            let aligned = align_input_to_table_columns(
                                input,
                                &target_columns,
                                &spec::InsertMode::InsertByPosition { overwrite: false },
                                config.case_sensitive,
                                config.ansi_mode,
                                &config.session_timezone,
                            )?;
                            let lakehouse_table = resolve_write_lakehouse_table(
                                session_ctx,
                                manager.as_ref(),
                                &table_parts,
                            )
                            .await;
                            build_streaming_writer(
                                session_ctx,
                                &state,
                                aligned,
                                format,
                                path,
                                sink_mode,
                                table_props,
                                write.options,
                                table_parts_cols,
                                lakehouse_table,
                                true,
                            )
                            .await
                        }
                        spec::TableSaveMethod::SaveAsTable => {
                            if matches!(write.mode, Some(spec::SaveMode::IgnoreIfExists))
                                && manager.get_table(&table_parts).await.is_ok()
                            {
                                return Ok(Arc::new(EmptyExec::new(Arc::new(
                                    arrow_schema::Schema::empty(),
                                ))));
                            }
                            let create_mode = match write
                                .mode
                                .as_ref()
                                .unwrap_or(&spec::SaveMode::ErrorIfExists)
                            {
                                spec::SaveMode::Overwrite => spec::CreateTableMode::Replace,
                                spec::SaveMode::IgnoreIfExists | spec::SaveMode::Append => {
                                    spec::CreateTableMode::CreateIfNotExists
                                }
                                spec::SaveMode::ErrorIfExists => spec::CreateTableMode::Create,
                            };
                            let fmt = write
                                .source
                                .as_deref()
                                .unwrap_or(&config.default_table_file_format)
                                .to_ascii_lowercase();
                            let explicit_path = write
                                .options
                                .iter()
                                .rev()
                                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                                .map(|(_, v)| v.clone());
                            let location = match explicit_path {
                                Some(p) => normalize_table_location_url(&p)
                                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                                None => resolve_default_table_location(session_ctx, config, table)
                                    .await
                                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                            };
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
                            let create_cmd = CatalogCommand::CreateTable {
                                table: table_parts.clone(),
                                options: CreateTableOptions {
                                    columns,
                                    comment: None,
                                    constraints: Vec::new(),
                                    location: Some(location.clone()),
                                    format: fmt.clone(),
                                    partition_by: partition_by.clone(),
                                    sort_by: Vec::new(),
                                    bucket_by: None,
                                    cluster_by: None,
                                    mode: create_mode,
                                    properties: Vec::new(),
                                    is_external: false,
                                    is_write_precondition: false,
                                },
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
                                _ => (fmt, location, partition_by, Vec::new()),
                            };
                            let lakehouse_table = resolve_write_lakehouse_table(
                                session_ctx,
                                manager.as_ref(),
                                &table_parts,
                            )
                            .await;
                            build_streaming_writer(
                                session_ctx,
                                &state,
                                input,
                                out_fmt,
                                out_path,
                                sink_mode,
                                out_props,
                                write.options,
                                out_parts,
                                lakehouse_table,
                                false,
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
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default();
                    build_streaming_writer(
                        session_ctx,
                        &state,
                        input,
                        format,
                        path,
                        sink_mode,
                        Vec::new(),
                        write.options,
                        partition_by,
                        None,
                        false,
                    )
                    .await
                }
            }
        }
        WriteAction::WriteTo(write_to) => {
            let table_parts: Vec<String> = write_to.table.clone().into();
            let partition_by = extract_partition_fields(&write_to.partitioning_columns);
            if let [format_part, path_part] = table_parts.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                    && registry.get_data_source(&format).is_ok()
                {
                    let sink_mode = match write_to.mode {
                        spec::WriteToMode::Append => SinkMode::Append,
                        spec::WriteToMode::OverwritePartitions => SinkMode::OverwritePartitions,
                        spec::WriteToMode::Create => SinkMode::ErrorIfExists,
                        _ => SinkMode::Overwrite,
                    };
                    return build_streaming_writer(
                        session_ctx,
                        &state,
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
            let cluster_by = if write_to.clustering_columns.is_empty() {
                None
            } else {
                Some(
                    write_to
                        .clustering_columns
                        .iter()
                        .map(|c| vec![c.as_ref().to_string()])
                        .collect(),
                )
            };
            match &write_to.mode {
                spec::WriteToMode::Create
                | spec::WriteToMode::CreateOrReplace
                | spec::WriteToMode::Replace => {
                    let create_mode = match write_to.mode {
                        spec::WriteToMode::Create => spec::CreateTableMode::Create,
                        spec::WriteToMode::CreateOrReplace | spec::WriteToMode::Replace => {
                            spec::CreateTableMode::Replace
                        }
                        _ => unreachable!(),
                    };
                    let fmt = write_to
                        .provider
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    let explicit_path = write_to
                        .options
                        .iter()
                        .rev()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                        .map(|(_, v)| v.clone());
                    let location = match explicit_path {
                        Some(p) => normalize_table_location_url(&p)
                            .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                        None => {
                            resolve_default_table_location(session_ctx, config, &write_to.table)
                                .await
                                .map_err(|e| DataFusionError::Plan(e.to_string()))?
                        }
                    };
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
                    let create_cmd = CatalogCommand::CreateTable {
                        table: table_parts.clone(),
                        options: CreateTableOptions {
                            columns,
                            comment: None,
                            constraints: Vec::new(),
                            location: Some(location.clone()),
                            format: fmt.clone(),
                            partition_by: partition_by.clone(),
                            sort_by: Vec::new(),
                            bucket_by: None,
                            cluster_by,
                            mode: create_mode,
                            properties: write_to.table_properties.clone(),
                            is_external: false,
                            is_write_precondition: false,
                        },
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
                        _ => (fmt, location, partition_by, write_to.table_properties),
                    };
                    let lakehouse_table =
                        resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts)
                            .await;
                    build_streaming_writer(
                        session_ctx,
                        &state,
                        input,
                        out_fmt,
                        out_path,
                        SinkMode::Overwrite,
                        out_props,
                        write_to.options,
                        out_parts,
                        lakehouse_table,
                        false,
                    )
                    .await
                }
                spec::WriteToMode::Append
                | spec::WriteToMode::OverwritePartitions
                | spec::WriteToMode::Overwrite { .. } => {
                    let status = manager
                        .get_table(&table_parts)
                        .await
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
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
                            _ => {
                                return Err(DataFusionError::Plan(
                                    "target table does not have a writable location".to_string(),
                                ));
                            }
                        };
                    let aligned = align_input_to_table_columns(
                        Arc::clone(&input),
                        &target_columns,
                        &spec::InsertMode::InsertByName { overwrite: false },
                        config.case_sensitive,
                        config.ansi_mode,
                        &config.session_timezone,
                    )
                    .or_else(|_| {
                        align_input_to_table_columns(
                            input,
                            &target_columns,
                            &spec::InsertMode::InsertByPosition { overwrite: false },
                            config.case_sensitive,
                            config.ansi_mode,
                            &config.session_timezone,
                        )
                    })?;
                    let sink_mode = match write_to.mode {
                        spec::WriteToMode::Append => SinkMode::Append,
                        spec::WriteToMode::OverwritePartitions => SinkMode::OverwritePartitions,
                        spec::WriteToMode::Overwrite { .. } => SinkMode::Overwrite,
                        _ => unreachable!(),
                    };
                    let lakehouse_table =
                        resolve_write_lakehouse_table(session_ctx, manager.as_ref(), &table_parts)
                            .await;
                    build_streaming_writer(
                        session_ctx,
                        &state,
                        aligned,
                        format,
                        path,
                        sink_mode,
                        table_props,
                        write_to.options,
                        table_parts_cols,
                        lakehouse_table,
                        false,
                    )
                    .await
                }
            }
        }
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
    option_layers.push(OptionLayer::OptionList { items: options });
    let sink_info = PhysicalSinkInfo {
        input,
        identity_columns_to_track: Vec::new(),
        sql_insert,
        metadata_only: false,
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

/// Aligns, renames, and casts streaming input columns to match the target table schema
/// without buffering batches in memory.
fn align_input_to_table_columns(
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    mode: &spec::InsertMode,
    case_sensitive: bool,
    ansi_mode: bool,
    session_timezone: &str,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if target_columns.is_empty() {
        return Ok(input);
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();

    let mut exprs: Vec<ProjectionExpr> = Vec::with_capacity(target_columns.len());
    match mode {
        spec::InsertMode::InsertByPosition { .. } => {
            if input_fields.len() != target_columns.len() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT INTO column count mismatch: expected {}, got {}",
                    target_columns.len(),
                    input_fields.len()
                )));
            }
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
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::InsertByName { .. } => {
            for target in target_columns {
                let matched = input_fields.iter().enumerate().find(|(_, f)| {
                    if case_sensitive {
                        f.name() == &target.name
                    } else {
                        spark_case_insensitive_name_eq(f.name(), &target.name)
                    }
                });
                let Some((idx, src_field)) = matched else {
                    return Err(DataFusionError::Plan(format!(
                        "INSERT BY NAME missing input column '{}'",
                        target.name
                    )));
                };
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
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::InsertByColumns { columns, .. } => {
            if input_fields.len() != columns.len() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT column list count ({}) does not match query output ({})",
                    columns.len(),
                    input_fields.len()
                )));
            }
            for target in target_columns {
                let pos = columns.iter().position(|c| {
                    if case_sensitive {
                        c.as_ref() == target.name
                    } else {
                        spark_case_insensitive_name_eq(c.as_ref(), &target.name)
                    }
                });
                let expr: Arc<dyn PhysicalExpr> = match pos {
                    Some(idx) => {
                        let src_field = &input_fields[idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?
                    }
                    None => {
                        let null_val = ScalarValue::try_from(&target.data_type)?;
                        Arc::new(Literal::new(null_val))
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        spec::InsertMode::Replace { .. }
        | spec::InsertMode::ReplaceUsing { .. }
        | spec::InsertMode::ReplaceOn { .. } => {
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
                    exprs.push(ProjectionExpr::new(expr, target.name.clone()));
                }
            } else {
                return Ok(input);
            }
        }
    }

    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}

fn cast_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    src_field: &arrow_schema::Field,
    target_field: &arrow_schema::Field,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    let needs_uuid = sail_common_datafusion::uuid::contains_uuid(src_field)
        || sail_common_datafusion::uuid::contains_uuid(target_field);
    if src_field.data_type() == target_field.data_type() && !needs_uuid {
        Ok(expr)
    } else {
        build_physical_cast(
            expr,
            target_field,
            false,
            ansi_mode,
            session_timezone,
            schema,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))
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

fn extract_partition_fields(columns: &[spec::Expr]) -> Vec<CatalogPartitionField> {
    columns
        .iter()
        .filter_map(|expr| match expr {
            spec::Expr::UnresolvedAttribute { name, .. } => {
                name.parts().last().map(|p| CatalogPartitionField {
                    column: p.as_ref().to_string(),
                    transform: None,
                })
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
