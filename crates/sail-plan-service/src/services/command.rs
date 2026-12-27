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
use sail_common::table::{
    ColumnChange, ColumnPosition, CreateTableMode, SaveMode, SnapshotReferenceCreateMode,
    SnapshotReferenceOperation, SnapshotReferenceType, has_path_or_location,
};
use sail_common::udf::PySparkUdfType;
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
use sail_plan_backend::arrow::{
    data_type_to_arrow, metadata_to_arrow, relation_schema_to_arrow, require_symbol,
    schema_from_arrow,
};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::{
    build_datafusion_expression, build_physical_cast, build_physical_expression,
};
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder};
use sail_plan_core::graph::{
    AlterTableOpCmd, BinaryOperator, CastExpression, CastNaming,
    CatalogCommand as GraphCatalogCommand, ColumnChangeCmd, ColumnPositionCmd, ColumnReference,
    Command, CommandEffect, CommandId, CommandKind, CommandOption, CommandPartitionItem,
    CommandTemporal, CreateTableModeCmd, Deferred, Expression, ExpressionFragment, ExpressionId,
    ExpressionKind, InsertModeCmd, MaintenanceCommand, Origin, PartitionColumnCmd,
    PartitionTransformCmd, PlanContext, PlanGraph, PlanRoot, Relation, RelationId, RelationKind,
    SaveModeCmd, SaveTypeCmd, Scan, SelectItem, SessionCommand, SiteId,
    SnapshotReferenceCreateModeCmd, SnapshotReferenceOpCmd, SnapshotReferenceTypeCmd,
    SnapshotSelector, SourceSyntax, SymbolId, SymbolTable, TableColumnDefCmd, TableDefinitionCmd,
    TableFileFormatCmd, TableSaveMethodCmd, TemporalLiteralKind, TypedValue, UnaryOperator,
    UnresolvedColumn, Value, ViewColumnDefCmd, WriteCommand, WriteStreamSinkCmd, WriteToModeCmd,
};
use sail_plan_engine::schedule::PhysicalPlan;
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    EvaluationContext, FunctionRegistrationHandle, HostFunctionRegistration, HostUdfKind,
    PendingTempViewCapture, PlanningOperation, SqlFrontend, parse_multipart_identifier,
};

fn sym_str(graph: &PlanGraph, sym: SymbolId) -> PlanServiceResult<String> {
    Ok(require_symbol(graph.symbols(), sym)?)
}

fn sym_opt(graph: &PlanGraph, sym: Option<SymbolId>) -> PlanServiceResult<Option<String>> {
    sym.map(|s| sym_str(graph, s)).transpose()
}

fn sym_vec(graph: &PlanGraph, syms: &[SymbolId]) -> PlanServiceResult<Vec<String>> {
    syms.iter().map(|&s| sym_str(graph, s)).collect()
}

fn opt_sym_vec(graph: &PlanGraph, syms: Option<&[SymbolId]>) -> PlanServiceResult<Vec<String>> {
    match syms {
        Some(list) => sym_vec(graph, list),
        None => Ok(Vec::new()),
    }
}

fn cmd_options(
    graph: &PlanGraph,
    opts: &[CommandOption],
) -> PlanServiceResult<Vec<(String, String)>> {
    opts.iter()
        .map(|opt| Ok((sym_str(graph, opt.key)?, sym_str(graph, opt.value)?)))
        .collect()
}

fn convert_create_table_mode(mode: CreateTableModeCmd) -> CreateTableMode {
    match mode {
        CreateTableModeCmd::Create => CreateTableMode::Create,
        CreateTableModeCmd::CreateIfNotExists => CreateTableMode::CreateIfNotExists,
        CreateTableModeCmd::Replace => CreateTableMode::Replace,
        CreateTableModeCmd::CreateOrReplace => CreateTableMode::CreateOrReplace,
    }
}

fn convert_save_mode(mode: SaveModeCmd) -> SaveMode {
    match mode {
        SaveModeCmd::Append => SaveMode::Append,
        SaveModeCmd::Overwrite | SaveModeCmd::OverwritePartitions => SaveMode::Overwrite,
        SaveModeCmd::ErrorIfExists => SaveMode::ErrorIfExists,
        SaveModeCmd::Ignore => SaveMode::IgnoreIfExists,
    }
}

fn convert_partition_transform_cmd(
    graph: &PlanGraph,
    transform: &PartitionTransformCmd,
) -> PlanServiceResult<CatalogPartitionField> {
    let join_col = |syms: &[SymbolId]| -> PlanServiceResult<String> {
        let parts = sym_vec(graph, syms)?;
        if parts.is_empty() {
            return Err(PlanServiceError::InvalidInput(
                "empty partition column name".to_string(),
            ));
        }
        Ok(parts.join("."))
    };
    match transform {
        PartitionTransformCmd::Identity(cols) => Ok(CatalogPartitionField {
            column: join_col(cols)?,
            transform: None,
        }),
        PartitionTransformCmd::Year(cols) => Ok(CatalogPartitionField {
            column: join_col(cols)?,
            transform: Some(PartitionTransform::Year),
        }),
        PartitionTransformCmd::Month(cols) => Ok(CatalogPartitionField {
            column: join_col(cols)?,
            transform: Some(PartitionTransform::Month),
        }),
        PartitionTransformCmd::Day(cols) => Ok(CatalogPartitionField {
            column: join_col(cols)?,
            transform: Some(PartitionTransform::Day),
        }),
        PartitionTransformCmd::Hour(cols) => Ok(CatalogPartitionField {
            column: join_col(cols)?,
            transform: Some(PartitionTransform::Hour),
        }),
        PartitionTransformCmd::Bucket {
            num_buckets,
            column,
        } => Ok(CatalogPartitionField {
            column: join_col(column)?,
            transform: Some(PartitionTransform::Bucket(*num_buckets)),
        }),
        PartitionTransformCmd::Truncate { width, column } => Ok(CatalogPartitionField {
            column: join_col(column)?,
            transform: Some(PartitionTransform::Truncate(*width)),
        }),
        PartitionTransformCmd::Unsupported { name } => {
            let fn_name = sym_str(graph, *name)?;
            Err(PlanServiceError::Unsupported(format!(
                "unsupported partition transform: {fn_name}"
            )))
        }
    }
}

fn convert_table_file_format_cmd(
    graph: &PlanGraph,
    format: Option<&TableFileFormatCmd>,
    default_format: &str,
) -> PlanServiceResult<String> {
    match format {
        Some(TableFileFormatCmd::General { format }) => {
            Ok(sym_str(graph, *format)?.to_ascii_lowercase())
        }
        Some(TableFileFormatCmd::Table { output_format, .. }) => {
            Ok(sym_str(graph, *output_format)?.to_ascii_lowercase())
        }
        None => Ok(default_format.to_ascii_lowercase()),
    }
}

fn convert_table_definition_cmd(
    graph: &PlanGraph,
    def: &TableDefinitionCmd,
    default_format: &str,
) -> PlanServiceResult<NativeTableDefinition> {
    let columns = convert_table_columns_cmd(graph, &def.columns)?;
    let (partition_by, extra_part_cols) = convert_partition_columns_cmd(graph, &def.partition_by)?;
    let cluster_by = match &def.cluster_by {
        Some(cols) => Some(
            cols.iter()
                .map(|c| sym_vec(graph, c))
                .collect::<PlanServiceResult<Vec<_>>>()?,
        ),
        None => None,
    };
    let explicit_format = def
        .file_format
        .as_ref()
        .map(|f| convert_table_file_format_cmd(graph, Some(f), default_format))
        .transpose()?;
    Ok(NativeTableDefinition {
        external: def.external,
        columns,
        extra_partition_columns: extra_part_cols,
        comment: sym_opt(graph, def.comment)?,
        has_constraints: !def.constraints.is_empty(),
        location: sym_opt(graph, def.location)?,
        file_format: explicit_format,
        has_row_format: def.row_format.is_some(),
        partition_by,
        has_sort_by: !def.sort_by.is_empty(),
        has_bucket_by: def.bucket_by.is_some(),
        cluster_by,
        mode: convert_create_table_mode(def.mode),
        options: cmd_options(graph, &def.options)?,
        properties: cmd_options(graph, &def.properties)?,
    })
}

async fn lookup_target_arrow_schema(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
) -> Option<Arc<arrow_schema::Schema>> {
    let cols = lookup_insert_target_columns(context, config, table_parts).await;
    if cols.is_empty() {
        None
    } else {
        Some(Arc::new(arrow_schema::Schema::new(
            cols.into_iter().map(|c| c.field()).collect::<Vec<_>>(),
        )))
    }
}

fn make_schema_desc(
    arrow_schema: &arrow_schema::Schema,
    expression_target_arrow: Option<&arrow_schema::Schema>,
    effect: CommandEffect,
    requires_driver_handle: bool,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema)?;
    let expression_target_schema = expression_target_arrow
        .map(|target| schema_from_arrow(&mut symbols, &mut data_types, target))
        .transpose()?;
    Ok(ExternalSchemaDescription {
        symbols,
        data_types,
        schema,
        expression_target_schema,
        effect,
        requires_driver_handle,
    })
}

/// Stage 1: resolves any native `Session`, `Catalog`, `Write`, or `Maintenance` command directly
/// from `PlanGraph` without touching Sail spec.
///
/// Commands whose physical builders do not depend on analyzed input schemas or bound command
/// expressions register their lazy `PinnedPlanBuilder` immediately. Commands that consume
/// analyzed input schemas or bound command expressions validate targets upfront and register
/// their builder during Stage 2 (`finalize_native_command_builder`).
pub(crate) async fn resolve_native_command(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &OriginMap,
    command_id: CommandId,
    scope_id: u32,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing command node {}", command_id.0))
    })?;
    let site = command
        .site()
        .ok_or_else(|| PlanServiceError::InvalidInput("command missing site id".to_string()))?
        .0;
    let context = &op.context;
    let config = &op.config;
    let kernels = Arc::clone(&op.kernels);

    match &command.kind {
        CommandKind::Session(session_cmd) => {
            let (arrow_schema, effect, builder) = match session_cmd {
                SessionCommand::CurrentCatalog { .. } => catalog_builder(
                    context,
                    CatalogCommand::CurrentCatalog,
                    CommandEffect::ReadOnly,
                )?,
                SessionCommand::SetCurrentCatalog { catalog, .. } => catalog_builder(
                    context,
                    CatalogCommand::SetCurrentCatalog {
                        catalog: sym_str(graph, *catalog)?,
                    },
                    CommandEffect::SessionState,
                )?,
                SessionCommand::CurrentDatabase { .. } => catalog_builder(
                    context,
                    CatalogCommand::CurrentDatabase,
                    CommandEffect::ReadOnly,
                )?,
                SessionCommand::SetCurrentDatabase { database, .. } => catalog_builder(
                    context,
                    CatalogCommand::SetCurrentDatabase {
                        database: sym_vec(graph, database)?,
                    },
                    CommandEffect::SessionState,
                )?,
                SessionCommand::SetCurrentNamespace { name, .. } => catalog_builder(
                    context,
                    CatalogCommand::SetCurrentNamespace {
                        name: sym_vec(graph, name)?,
                    },
                    CommandEffect::SessionState,
                )?,
                SessionCommand::SetVariable {
                    variable, value, ..
                } => {
                    let schema = Arc::new(arrow_schema::Schema::empty());
                    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                        variable: sym_str(graph, *variable)?,
                        value: Some(sym_str(graph, *value)?),
                    });
                    (schema, CommandEffect::SessionState, builder)
                }
                SessionCommand::ResetVariable { variable, .. } => {
                    let schema = Arc::new(arrow_schema::Schema::empty());
                    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                        variable: sym_opt(graph, *variable)?.unwrap_or_default(),
                        value: None,
                    });
                    (schema, CommandEffect::SessionState, builder)
                }
            };
            let requires_driver_handle = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            make_schema_desc(&arrow_schema, None, effect, requires_driver_handle)
        }
        CommandKind::Catalog(catalog_cmd) => match catalog_cmd {
            GraphCatalogCommand::ListCatalogs { pattern, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListCatalogs {
                        pattern: sym_opt(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CreateCatalog { .. } => Err(PlanServiceError::Unsupported(
                "CREATE CATALOG is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::DescribeCatalog { .. } => Err(PlanServiceError::Unsupported(
                "DESCRIBE CATALOG is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::CommentOnCatalog { .. } => Err(PlanServiceError::Unsupported(
                "COMMENT ON CATALOG is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::ListDatabases {
                qualifier, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListDatabases {
                        qualifier: opt_sym_vec(graph, qualifier.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::GetDatabase { database, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::GetDatabase {
                        database: sym_vec(graph, database)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DatabaseExists { database, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DatabaseExists {
                        database: sym_vec(graph, database)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CreateDatabase {
                database,
                if_not_exists,
                comment,
                location,
                properties,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::CreateDatabase {
                        database: sym_vec(graph, database)?,
                        options: CreateDatabaseOptions {
                            comment: sym_opt(graph, *comment)?,
                            location: sym_opt(graph, *location)?,
                            if_not_exists: *if_not_exists,
                            properties: cmd_options(graph, properties)?,
                        },
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DropDatabase {
                database,
                if_exists,
                cascade,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DropDatabase {
                        database: sym_vec(graph, database)?,
                        options: DropDatabaseOptions {
                            if_exists: *if_exists,
                            cascade: *cascade,
                        },
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DescribeDatabase {
                database, extended, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DescribeDatabase {
                        database: sym_vec(graph, database)?,
                        extended: *extended,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CommentOnDatabase { .. } => Err(PlanServiceError::Unsupported(
                "COMMENT ON DATABASE is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::ShowTables {
                database, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ShowTables {
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ShowTableExtended {
                database, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ShowTableExtended {
                        redaction: config.property_redaction.clone(),
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_str(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ListTables {
                database, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListTables {
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::GetTable { table, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::GetTable {
                        table: sym_vec(graph, table)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::TableExists { table, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::TableExists {
                        table: sym_vec(graph, table)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ListColumns { table, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListColumns {
                        table: sym_vec(graph, table)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ShowPartitions {
                table, partition, ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let part_cols: Vec<(String, bool)> = partition
                    .iter()
                    .map(|item| Ok((sym_str(graph, item.column)?, item.value.is_some())))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let (_, part_schema) =
                    validate_show_partitions_target(context, config, &table_parts, &part_cols)
                        .await?;
                make_schema_desc(&part_schema, None, CommandEffect::ReadOnly, false)
            }
            GraphCatalogCommand::ShowTableProperties {
                table, property, ..
            } => {
                let schema = Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("key", arrow_schema::DataType::Utf8, false),
                    arrow_schema::Field::new("value", arrow_schema::DataType::Utf8, false),
                ]));
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(ShowTablePropertiesBuilder {
                    context: context.clone(),
                    table: sym_vec(graph, table)?,
                    property: sym_opt(graph, *property)?,
                    case_sensitive: config.case_sensitive,
                    property_redaction: config.property_redaction.clone(),
                    schema: Arc::clone(&schema),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::ReadOnly, req)
            }
            GraphCatalogCommand::ShowCreateTable {
                table, as_serde, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ShowCreateTable {
                        case_sensitive: config.case_sensitive,
                        redaction: config.property_redaction.clone(),
                        table: sym_vec(graph, table)?,
                        as_serde: *as_serde,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DescribeTable {
                table, extended, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DescribeTable {
                        redaction: config.property_redaction.clone(),
                        table: sym_vec(graph, table)?,
                        extended: *extended,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DescribeQuery { .. } => Err(PlanServiceError::Unsupported(
                "DESCRIBE QUERY is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::CreateTable {
                table, definition, ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let native_def = convert_table_definition_cmd(
                    graph,
                    definition,
                    &config.default_table_file_format,
                )?;
                let raw_format = native_def
                    .file_format
                    .clone()
                    .unwrap_or_else(|| config.default_table_file_format.to_ascii_lowercase());
                let format = context
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .and_then(|reg| reg.get_data_source(&raw_format).ok())
                    .map(|ds| ds.name().to_string())
                    .unwrap_or(raw_format);
                let mut columns = native_def.columns;
                let partition_by = native_def.partition_by;
                for part_col in native_def.extra_partition_columns {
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
                let properties: Vec<(String, String)> = native_def
                    .properties
                    .iter()
                    .cloned()
                    .chain(
                        native_def
                            .options
                            .iter()
                            .map(|(k, v)| (format!("option.{k}"), v.clone())),
                    )
                    .collect();
                let manager = context.extension::<CatalogManager>()?;
                if format.eq_ignore_ascii_case("delta") && !columns.is_empty() {
                    let skip_if_exists = native_def.mode == CreateTableMode::CreateIfNotExists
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
                            op,
                            check_constraints,
                            &check_schema,
                            &part_names,
                        )
                        .await?;
                    }
                }
                let (schema, effect, builder) =
                    if let Some(delta_path) = manager.delta_table_path(&table_parts).await? {
                        if native_def.location.is_some() {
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
                        let builder: Arc<dyn PinnedPlanBuilder> =
                            Arc::new(CreateDeltaPathTableBuilder {
                                context: context.clone(),
                                path: delta_path.to_string(),
                                columns,
                                comment: native_def.comment,
                                mode: native_def.mode,
                                partition_by,
                                properties,
                                options: native_def.options,
                            });
                        (schema, CommandEffect::DataPublication, builder)
                    } else {
                        let (resolved_loc, reservation) =
                            resolve_create_or_replace_location_with_reservation(
                                context,
                                manager.as_ref(),
                                config,
                                &table_parts,
                                native_def.location.as_deref(),
                                native_def.mode.is_replace(),
                            )
                            .await?;
                        let is_external = native_def.external
                            || has_path_or_location(
                                native_def.location.as_deref(),
                                &native_def.options,
                            );
                        catalog_builder_with_reservation(
                            context,
                            CatalogCommand::CreateTable {
                                table: table_parts,
                                options: CreateTableOptions {
                                    columns,
                                    comment: native_def.comment,
                                    constraints: Vec::new(),
                                    location: Some(resolved_loc),
                                    format,
                                    partition_by,
                                    sort_by: Vec::new(),
                                    bucket_by: None,
                                    cluster_by: native_def.cluster_by,
                                    mode: native_def.mode,
                                    properties,
                                    is_external,
                                    is_write_precondition: false,
                                },
                            },
                            CommandEffect::CatalogMetadata,
                            reservation,
                        )?
                    };
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CreateTableAsSelect {
                table, definition, ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let native_def = convert_table_definition_cmd(
                    graph,
                    definition,
                    &config.default_table_file_format,
                )?;
                if !native_def.columns.is_empty() {
                    return Err(PlanServiceError::InvalidInput(
                        "Schema may not be specified in a Create Table As Select".to_string(),
                    ));
                }
                if native_def.has_row_format {
                    return Err(PlanServiceError::InvalidInput(
                        "ROW FORMAT in CREATE TABLE AS SELECT statement is not supported"
                            .to_string(),
                    ));
                }
                if native_def.has_sort_by {
                    return Err(PlanServiceError::InvalidInput(
                        "SORT_BY in CREATE TABLE AS SELECT statement is not supported".to_string(),
                    ));
                }
                if native_def.has_bucket_by {
                    return Err(PlanServiceError::InvalidInput(
                        "BUCKET_BY in CREATE TABLE AS SELECT statement is not supported"
                            .to_string(),
                    ));
                }
                let format = native_def
                    .file_format
                    .clone()
                    .unwrap_or_else(|| config.default_table_file_format.to_ascii_lowercase());
                if native_def.cluster_by.is_some() && !format.eq_ignore_ascii_case("delta") {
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
                        table: table_parts,
                        definition: native_def,
                    },
                    config: config.clone(),
                    context: context.clone(),
                    eval_context: op.eval_context.clone(),
                    kernels,
                    sql_frontend: op.sql_frontend.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::DataPublication, req)
            }
            GraphCatalogCommand::CreateTableLike {
                table,
                source,
                definition,
                ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let source_parts = sym_vec(graph, source)?;
                let native_def = convert_table_definition_cmd(
                    graph,
                    definition,
                    &config.default_table_file_format,
                )?;
                let schema = bool_result_schema();
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTableLikeBuilder {
                    context: context.clone(),
                    table: table_parts,
                    source: source_parts,
                    definition: native_def,
                    config: config.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::CatalogMetadata, req)
            }
            GraphCatalogCommand::CloneTable { definition, .. } => {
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
                let props = cmd_options(graph, &definition.properties)?;
                let mut seen_keys = std::collections::HashSet::new();
                for (key, _) in &props {
                    if !seen_keys.insert(key.as_str()) {
                        let escaped = key.replace('`', "``").replace('.', "`.`");
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DUPLICATE_KEY] Found duplicate keys `{escaped}`."
                        )));
                    }
                }
                let schema = CatalogCommand::CloneTable {
                    target: CloneTarget::Path(String::new()),
                    source: Vec::new(),
                    version_as_of: None,
                    timestamp_as_of: None,
                    properties: Vec::new(),
                    location: None,
                    mode: CreateTableMode::Create,
                    is_external: false,
                }
                .schema(context)?;
                make_schema_desc(&schema, None, CommandEffect::DataPublication, false)
            }
            GraphCatalogCommand::ConvertToDelta {
                table,
                collect_stats,
                partition_by,
                ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let part_cols = convert_table_columns_cmd(graph, partition_by)?;
                let target = match table_parts.as_slice() {
                    [fmt, path] if fmt.eq_ignore_ascii_case("parquet") => {
                        ConvertTarget::Path(path.clone())
                    }
                    _ => ConvertTarget::Table(table_parts),
                };
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ConvertToDelta {
                        target,
                        collect_stats: *collect_stats,
                        partition_by: part_cols,
                    },
                    CommandEffect::DataPublication,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DropTable {
                table,
                if_exists,
                purge,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DropTable {
                        table: sym_vec(graph, table)?,
                        options: DropTableOptions {
                            if_exists: *if_exists,
                            purge: *purge,
                        },
                        case_sensitive: config.case_sensitive,
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::TruncateTable { table, .. } => {
                let table_parts = sym_vec(graph, table)?;
                let registry = context.extension::<DataSourceRegistry>()?;
                let manager = context.extension::<CatalogManager>()?;
                if let Some(view) = manager
                    .find_ddl_temporary_view(&table_parts, config.case_sensitive)
                    .await?
                {
                    return Err(PlanServiceError::Unsupported(format!(
                        "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                        view.name
                    )));
                }
                let is_lake = match manager.get_table_or_view(&table_parts).await {
                    Ok(status) => match &status.kind {
                        TableKind::Table { format, .. } => registry
                            .get_lake_source(&format.to_ascii_lowercase())
                            .is_ok(),
                        _ => {
                            return Err(PlanServiceError::Unsupported(format!(
                                "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                                status.name
                            )));
                        }
                    },
                    Err(sail_catalog::error::CatalogError::NotFound(_, _)) => {
                        matches!(
                            table_parts.as_slice(),
                            [fmt, _] if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
                        )
                    }
                    Err(_) => false,
                };
                let schema = if is_lake {
                    Arc::new(arrow_schema::Schema::empty())
                } else {
                    CatalogCommand::TruncateTable {
                        table: table_parts,
                        partition: Vec::new(),
                        case_sensitive: config.case_sensitive,
                    }
                    .schema(context)?
                };
                make_schema_desc(&schema, None, CommandEffect::DataPublication, false)
            }
            GraphCatalogCommand::AlterTable {
                table,
                if_exists,
                operation,
                ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                match operation {
                    AlterTableOpCmd::RenameTable { name } => {
                        let (schema, effect, builder) = catalog_builder(
                            context,
                            CatalogCommand::RenameTable {
                                table: table_parts,
                                destination: sym_vec(graph, name)?,
                                if_exists: *if_exists,
                            },
                            CommandEffect::CatalogMetadata,
                        )?;
                        let req = builder.requires_driver_handle();
                        op.registry.register_site_builder(scope_id, site, builder);
                        make_schema_desc(&schema, None, effect, req)
                    }
                    AlterTableOpCmd::AddCheckConstraint {
                        name,
                        expression,
                        source,
                    } => {
                        let name_str = sym_str(graph, *name)?;
                        let source_str = sym_opt(graph, *source)?;
                        let target_schema = validate_delta_add_check_constraint_stage1(
                            context,
                            config,
                            graph,
                            &table_parts,
                            *if_exists,
                            &name_str,
                            *expression,
                            source_str.as_deref(),
                        )
                        .await?;
                        let output_schema = Arc::new(arrow_schema::Schema::empty());
                        if target_schema.is_none() {
                            let builder: Arc<dyn PinnedPlanBuilder> =
                                Arc::new(EmptyCommandBuilder {
                                    schema: Arc::clone(&output_schema),
                                });
                            op.registry.register_site_builder(scope_id, site, builder);
                        }
                        make_schema_desc(
                            &output_schema,
                            target_schema.as_deref(),
                            CommandEffect::CatalogMetadata,
                            false,
                        )
                    }
                    other => {
                        let alter_options =
                            convert_alter_table_op_cmd(graph, other, config.case_sensitive)?;
                        let (schema, effect, builder) = catalog_builder(
                            context,
                            CatalogCommand::AlterTable {
                                table: table_parts,
                                if_exists: *if_exists,
                                options: alter_options,
                            },
                            CommandEffect::CatalogMetadata,
                        )?;
                        let req = builder.requires_driver_handle();
                        op.registry.register_site_builder(scope_id, site, builder);
                        make_schema_desc(&schema, None, effect, req)
                    }
                }
            }
            GraphCatalogCommand::CommentOnTable { table, value, .. } => {
                let table_parts = sym_vec(graph, table)?;
                let value_str = sym_opt(graph, *value)?;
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
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::AlterTable {
                        table: table_parts,
                        if_exists: false,
                        options,
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CommentOnColumn { column, value, .. } => {
                let mut table_parts = sym_vec(graph, column)?;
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
                        comment: sym_opt(graph, *value)?,
                    }],
                    case_sensitive: config.case_sensitive,
                };
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::AlterTable {
                        table: table_parts,
                        if_exists: false,
                        options,
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ListViews {
                database, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListViews {
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::CreateView { .. } => {
                let schema = bool_result_schema();
                make_schema_desc(&schema, None, CommandEffect::CatalogMetadata, false)
            }
            GraphCatalogCommand::DropView {
                view, if_exists, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DropView {
                        view: sym_vec(graph, view)?,
                        options: DropViewOptions {
                            if_exists: *if_exists,
                        },
                    },
                    CommandEffect::CatalogMetadata,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::AlterView { .. } => Err(PlanServiceError::Unsupported(
                "ALTER VIEW is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::CreateTemporaryView {
                is_global, input, ..
            } => {
                let manager = context.extension::<CatalogManager>()?;
                let source = match graph.relation(*input).map(|r| &r.kind) {
                    Some(RelationKind::Scan(scan)) => match &scan.source {
                        Deferred::Pending(SourceSyntax::DataSource {
                            format, options, ..
                        }) => format
                            .and_then(|s| graph.symbols().get(s).map(ToString::to_string))
                            .map(|fmt| TemporaryViewSource {
                                format: fmt,
                                options: options
                                    .iter()
                                    .filter_map(|opt| {
                                        Some((
                                            graph.symbols().get(opt.key)?.to_string(),
                                            graph.symbols().get(opt.value)?.to_string(),
                                        ))
                                    })
                                    .collect(),
                            }),
                        _ => None,
                    },
                    _ => None,
                };
                let mut captured_sources = Vec::new();
                let stored_view = prepare_temp_view_graph_native(
                    op,
                    manager.as_ref(),
                    graph,
                    origins,
                    *input,
                    *is_global,
                    &mut captured_sources,
                )
                .await?;
                op.catalog_state.pin_pending_temp_view(
                    SiteId(site),
                    PendingTempViewCapture {
                        stored_view,
                        captured_sources,
                        source,
                    },
                );
                let schema = bool_result_schema();
                make_schema_desc(&schema, None, CommandEffect::SessionState, true)
            }
            GraphCatalogCommand::DropTemporaryView {
                view,
                is_global,
                if_exists,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DropTemporaryView {
                        view: sym_str(graph, *view)?,
                        is_global: *is_global,
                        options: DropTemporaryViewOptions {
                            if_exists: *if_exists,
                        },
                    },
                    CommandEffect::SessionState,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ShowFunctions {
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                        system_functions: kernels.list_built_in_function_statuses(),
                        show_user_functions: *show_user_functions,
                        show_system_functions: *show_system_functions,
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::ListFunctions {
                database, pattern, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::ListFunctions {
                        database: opt_sym_vec(graph, database.as_deref())?,
                        pattern: sym_opt(graph, *pattern)?,
                        system_functions: kernels.list_built_in_function_statuses(),
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::GetFunction { function, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::GetFunction {
                        function: sym_vec(graph, function)?,
                        system_functions: kernels.list_built_in_function_statuses(),
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::FunctionExists { function, .. } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::FunctionExists {
                        function: sym_vec(graph, function)?,
                        system_functions: kernels.list_built_in_function_statuses(),
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::DescribeFunction {
                function, extended, ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DescribeFunction {
                        function: sym_vec(graph, function)?,
                        extended: *extended,
                        system_functions: kernels.list_built_in_function_statuses(),
                    },
                    CommandEffect::ReadOnly,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
            GraphCatalogCommand::RegisterFunction {
                name,
                deterministic,
                registration_handle,
                ..
            } => {
                let fn_name = sym_str(graph, *name)?.to_ascii_lowercase();
                let reg = op
                    .catalog_state
                    .function_registration(FunctionRegistrationHandle(*registration_handle))
                    .ok_or_else(|| {
                        PlanServiceError::InvalidInput(format!(
                            "missing function registration handle {registration_handle} for '{fn_name}'"
                        ))
                    })?;
                let udf = build_python_function_descriptor_from_reg(&fn_name, *deterministic, reg)?;
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                    udf,
                    schema: Arc::clone(&schema),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::SessionState, req)
            }
            GraphCatalogCommand::RegisterTableFunction {
                name,
                deterministic,
                registration_handle,
                ..
            } => {
                let fn_name = sym_str(graph, *name)?.to_ascii_lowercase();
                let reg = op
                    .catalog_state
                    .function_registration(FunctionRegistrationHandle(*registration_handle))
                    .ok_or_else(|| {
                        PlanServiceError::InvalidInput(format!(
                            "missing table function registration handle {registration_handle} for '{fn_name}'"
                        ))
                    })?;
                let udf = build_python_function_descriptor_from_reg(&fn_name, *deterministic, reg)?;
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                    udf,
                    schema: Arc::clone(&schema),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::SessionState, req)
            }
            GraphCatalogCommand::RefreshFunction { .. } => Err(PlanServiceError::Unsupported(
                "REFRESH FUNCTION is not yet supported in unified planner".to_string(),
            )),
            GraphCatalogCommand::DropFunction {
                function,
                if_exists,
                is_temporary,
                ..
            } => {
                let (schema, effect, builder) = catalog_builder(
                    context,
                    CatalogCommand::DropFunction {
                        function: sym_vec(graph, function)?,
                        if_exists: *if_exists,
                        is_temporary: *is_temporary,
                    },
                    CommandEffect::SessionState,
                )?;
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, effect, req)
            }
        },
        CommandKind::Write(write_cmd) => match write_cmd {
            WriteCommand::Write {
                input,
                source,
                save_type,
                mode,
                partitioning_columns,
                clustering_columns,
                options,
                ..
            } => {
                let native_write = NativeWrite {
                    source: sym_opt(graph, *source)?,
                    save_type: match save_type {
                        SaveTypeCmd::Path(p) => NativeSaveType::Path(sym_str(graph, *p)?),
                        SaveTypeCmd::Sink => NativeSaveType::Sink,
                        SaveTypeCmd::Table { table, save_method } => NativeSaveType::Table {
                            table: sym_vec(graph, table)?,
                            save_method: *save_method,
                        },
                    },
                    mode: mode.map(convert_save_mode),
                    partitioning_columns: partitioning_columns
                        .iter()
                        .map(|t| convert_partition_transform_cmd(graph, t))
                        .collect::<PlanServiceResult<Vec<_>>>()?,
                    clustering_columns: sym_vec(graph, clustering_columns)?,
                    options: cmd_options(graph, options)?,
                    source_alias: extract_source_qualifier_in_graph(graph, *input),
                };
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                    action: WriteAction::Write(native_write),
                    config: config.clone(),
                    context: context.clone(),
                    eval_context: op.eval_context.clone(),
                    kernels,
                    sql_frontend: op.sql_frontend.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::DataPublication, req)
            }
            WriteCommand::WriteStream {
                format,
                options,
                partitioning_column_names,
                has_foreach_writer,
                has_foreach_batch,
                clustering_column_names,
                sink_destination,
                ..
            } => {
                if *has_foreach_writer {
                    return Err(PlanServiceError::Unsupported(
                        "foreach sink in write stream".to_string(),
                    ));
                }
                if *has_foreach_batch {
                    return Err(PlanServiceError::Unsupported(
                        "foreach batch is not supported in write stream".to_string(),
                    ));
                }
                let fmt = sym_str(graph, *format)?;
                let mut opts = cmd_options(graph, options)?;
                let part_cols: Vec<CatalogPartitionField> =
                    sym_vec(graph, partitioning_column_names)?
                        .into_iter()
                        .map(|column| CatalogPartitionField {
                            column,
                            transform: None,
                        })
                        .collect();
                let cluster_cols = sym_vec(graph, clustering_column_names)?;
                let save_type = match sink_destination {
                    None => NativeSaveType::Sink,
                    Some(WriteStreamSinkCmd::Path(p)) => {
                        let path = sym_str(graph, *p)?;
                        opts.push(("path".to_string(), path.clone()));
                        NativeSaveType::Path(path)
                    }
                    Some(WriteStreamSinkCmd::Table(t)) => NativeSaveType::Table {
                        table: sym_vec(graph, t)?,
                        save_method: TableSaveMethodCmd::InsertInto,
                    },
                };
                let native_write = NativeWrite {
                    source: Some(fmt),
                    save_type,
                    mode: Some(SaveMode::Append),
                    partitioning_columns: part_cols,
                    clustering_columns: cluster_cols,
                    options: opts,
                    source_alias: None,
                };
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                    action: WriteAction::Write(native_write),
                    config: config.clone(),
                    context: context.clone(),
                    eval_context: op.eval_context.clone(),
                    kernels,
                    sql_frontend: op.sql_frontend.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::DataPublication, req)
            }
            WriteCommand::WriteTo {
                input,
                provider,
                table,
                mode,
                partitioning_columns,
                clustering_columns,
                options,
                table_properties,
                ..
            } => {
                let table_parts = sym_vec(graph, table)?;
                let schema = Arc::new(arrow_schema::Schema::empty());
                if matches!(mode, WriteToModeCmd::Overwrite { .. }) {
                    let source_alias = extract_source_qualifier_in_graph(graph, *input);
                    op.catalog_state
                        .insert_command_source_alias(SiteId(site), source_alias);
                    let target_schema =
                        lookup_target_arrow_schema(context, config, &table_parts).await;
                    return make_schema_desc(
                        &schema,
                        target_schema.as_deref(),
                        CommandEffect::DataPublication,
                        true,
                    );
                }
                let native_write_to = NativeWriteTo {
                    provider: sym_opt(graph, *provider)?,
                    table: table_parts,
                    mode: match mode {
                        WriteToModeCmd::Append => NativeWriteToMode::Append,
                        WriteToModeCmd::Create => NativeWriteToMode::Create,
                        WriteToModeCmd::CreateOrReplace => NativeWriteToMode::CreateOrReplace,
                        WriteToModeCmd::OverwritePartitions => {
                            NativeWriteToMode::OverwritePartitions
                        }
                        WriteToModeCmd::Replace => NativeWriteToMode::Replace,
                        WriteToModeCmd::Overwrite { .. } => unreachable!(),
                    },
                    partitioning_columns: partitioning_columns
                        .iter()
                        .map(|t| convert_partition_transform_cmd(graph, t))
                        .collect::<PlanServiceResult<Vec<_>>>()?,
                    clustering_columns: sym_vec(graph, clustering_columns)?,
                    options: cmd_options(graph, options)?,
                    table_properties: cmd_options(graph, table_properties)?,
                    source_alias: extract_source_qualifier_in_graph(graph, *input),
                };
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                    action: WriteAction::WriteTo(native_write_to),
                    config: config.clone(),
                    context: context.clone(),
                    eval_context: op.eval_context.clone(),
                    kernels,
                    sql_frontend: op.sql_frontend.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::DataPublication, req)
            }
            WriteCommand::InsertInto {
                input, table, mode, ..
            } => {
                let source_alias = extract_source_qualifier_in_graph(graph, *input);
                op.catalog_state
                    .insert_command_source_alias(SiteId(site), source_alias);
                let table_parts = sym_vec(graph, table)?;
                let target_schema = if matches!(mode, InsertModeCmd::Replace { .. }) {
                    lookup_target_arrow_schema(context, config, &table_parts).await
                } else {
                    None
                };
                let schema = Arc::new(arrow_schema::Schema::empty());
                make_schema_desc(
                    &schema,
                    target_schema.as_deref(),
                    CommandEffect::DataPublication,
                    true,
                )
            }
            WriteCommand::InsertOverwriteDirectory {
                location,
                file_format,
                options,
                ..
            } => {
                let Some(location) = sym_opt(graph, *location)? else {
                    return Err(PlanServiceError::InvalidInput(
                        "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                    ));
                };
                let format = convert_table_file_format_cmd(
                    graph,
                    file_format.as_ref(),
                    &config.default_table_file_format,
                )?;
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                    action: WriteAction::Path {
                        path: location,
                        format,
                        mode: SinkMode::Overwrite,
                        options: cmd_options(graph, options)?,
                        partition_by: Vec::new(),
                        sql_insert: true,
                    },
                    config: config.clone(),
                    context: context.clone(),
                    eval_context: op.eval_context.clone(),
                    kernels,
                    sql_frontend: op.sql_frontend.clone(),
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::DataPublication, req)
            }
            WriteCommand::RemoteCheckpoint { relation_id, .. } => {
                let schema = Arc::new(arrow_schema::Schema::empty());
                let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RemoteCheckpointBuilder {
                    relation_id: sym_str(graph, *relation_id)?,
                });
                let req = builder.requires_driver_handle();
                op.registry.register_site_builder(scope_id, site, builder);
                make_schema_desc(&schema, None, CommandEffect::SessionState, req)
            }
        },
        CommandKind::Maintenance(maint_cmd) => {
            let label = match maint_cmd {
                MaintenanceCommand::RecoverPartitions { .. } => "RECOVER PARTITIONS",
                MaintenanceCommand::IsCached { .. } => "IS CACHED",
                MaintenanceCommand::CacheTable { .. } => "CACHE TABLE",
                MaintenanceCommand::UncacheTable { .. } => "UNCACHE TABLE",
                MaintenanceCommand::ClearCache { .. } => "CLEAR CACHE",
                MaintenanceCommand::RefreshTable { .. } => "REFRESH TABLE",
                MaintenanceCommand::RefreshByPath { .. } => "REFRESH BY PATH",
                MaintenanceCommand::LoadData { .. } => "LOAD DATA",
                MaintenanceCommand::AnalyzeTable { .. } => "ANALYZE TABLE",
                MaintenanceCommand::AnalyzeTables { .. } => "ANALYZE TABLES",
            };
            Err(PlanServiceError::Unsupported(format!(
                "{label} is not yet supported in unified planner"
            )))
        }
        CommandKind::Explain { .. }
        | CommandKind::Noop
        | CommandKind::ShowString { .. }
        | CommandKind::HtmlString { .. }
        | CommandKind::Dml(_)
        | CommandKind::Procedure(_) => Err(PlanServiceError::InvalidInput(
            "unexpected command variant dispatched to resolve_native_command".to_string(),
        )),
    }
}

/// Stage 2: finalizes physical builders for native commands that consume analyzed input relation
/// schemas or bound command expressions from `physical.graph()`.
pub(crate) async fn finalize_native_command_builder(
    op: &mut PlanningOperation,
    physical: &PhysicalPlan,
    command_id: CommandId,
) -> PlanServiceResult<()> {
    let graph = physical.graph();
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing command node {}", command_id.0))
    })?;
    let site = command
        .site()
        .ok_or_else(|| PlanServiceError::InvalidInput("command missing site id".to_string()))?
        .0;
    let context = &op.context;
    let config = &op.config;
    let kernels = Arc::clone(&op.kernels);

    match &command.kind {
        CommandKind::Catalog(GraphCatalogCommand::CreateView {
            view,
            definition_sql,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
            ..
        }) => {
            let rel_schema = graph.relation_schema(*input).ok_or_else(|| {
                PlanServiceError::InvalidInput("CREATE VIEW query schema not ready".to_string())
            })?;
            let arrow_schema =
                relation_schema_to_arrow(graph.symbols(), graph.data_types(), rel_schema)?;
            let view_cols = if let Some(cols) = columns.as_ref() {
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
                    .map(|(c, field)| {
                        Ok(CreateViewColumnOptions {
                            name: sym_str(graph, c.name)?,
                            data_type: field.data_type().clone(),
                            nullable: field.is_nullable(),
                            comment: sym_opt(graph, c.comment)?,
                        })
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?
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
            let (_, _, builder) = catalog_builder(
                context,
                CatalogCommand::CreateView {
                    view: sym_vec(graph, view)?,
                    options: CreateViewOptions {
                        definition: sym_str(graph, *definition_sql)?,
                        columns: view_cols,
                        if_not_exists: *if_not_exists,
                        replace: *replace,
                        comment: sym_opt(graph, *comment)?,
                        properties: cmd_options(graph, properties)?,
                    },
                },
                CommandEffect::CatalogMetadata,
            )?;
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Catalog(GraphCatalogCommand::CreateTemporaryView {
            view,
            is_global,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
            ..
        }) => {
            let rel_schema = graph.relation_schema(*input).ok_or_else(|| {
                PlanServiceError::InvalidInput(
                    "CREATE TEMPORARY VIEW query schema not ready".to_string(),
                )
            })?;
            let orig_schema = Arc::new(relation_schema_to_arrow(
                graph.symbols(),
                graph.data_types(),
                rel_schema,
            )?);
            let capture = op
                .catalog_state
                .pending_temp_view(SiteId(site))
                .cloned()
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "missing captured temporary view definition for site {site}"
                    ))
                })?;
            let view_columns = columns
                .as_ref()
                .map(|cols| {
                    cols.iter()
                        .map(|c: &ViewColumnDefCmd| {
                            Ok(NativeViewColumn {
                                name: sym_str(graph, c.name)?,
                                comment: sym_opt(graph, c.comment)?,
                            })
                        })
                        .collect::<PlanServiceResult<Vec<_>>>()
                })
                .transpose()?;
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTempViewBuilder {
                view_name: sym_str(graph, *view)?,
                is_global: *is_global,
                columns: view_columns,
                if_not_exists: *if_not_exists,
                replace: *replace,
                comment: sym_opt(graph, *comment)?,
                properties: cmd_options(graph, properties)?,
                orig_schema,
                stored_view: capture.stored_view,
                captured_sources: capture.captured_sources,
                source: capture.source,
            });
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Catalog(GraphCatalogCommand::CloneTable {
            table,
            source,
            temporal,
            definition,
            ..
        }) => {
            let table_parts = sym_vec(graph, table)?;
            let source_parts = sym_vec(graph, source)?;
            let location = sym_opt(graph, definition.location)?;
            let properties = cmd_options(graph, &definition.properties)?;
            let mode = convert_create_table_mode(definition.mode);
            let (version_as_of, timestamp_as_of) =
                resolve_clone_temporal_target_from_graph(op, graph, temporal.as_ref())?;
            let manager = context.extension::<CatalogManager>()?;
            let target = if let Some(delta_path) = manager.delta_table_path(&table_parts).await? {
                CloneTarget::Path(delta_path.to_string())
            } else {
                let default_location = match &location {
                    Some(loc) => loc.clone(),
                    None => resolve_default_table_location(context, config, &table_parts).await?,
                };
                CloneTarget::Table {
                    name: table_parts,
                    default_location,
                }
            };
            let (_, _, builder) = catalog_builder(
                context,
                CatalogCommand::CloneTable {
                    target,
                    source: source_parts,
                    version_as_of,
                    timestamp_as_of,
                    properties,
                    location,
                    mode,
                    is_external: definition.external,
                },
                CommandEffect::DataPublication,
            )?;
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Catalog(GraphCatalogCommand::ShowPartitions {
            table, partition, ..
        }) => {
            let table_parts = sym_vec(graph, table)?;
            let part_items = decode_partition_items(graph, partition)?;
            let (_, _, builder) =
                resolve_show_partitions_from_graph(op, graph, &table_parts, &part_items).await?;
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Catalog(GraphCatalogCommand::DescribeTable { .. }) => {
            // Builder already pinned in Stage 1.
        }
        CommandKind::Catalog(GraphCatalogCommand::TruncateTable {
            table, partition, ..
        }) => {
            let table_parts = sym_vec(graph, table)?;
            let part_items = decode_partition_items(graph, partition)?;
            let registry = context.extension::<DataSourceRegistry>()?;
            let manager = context.extension::<CatalogManager>()?;
            let path_is_lake = matches!(
                table_parts.as_slice(),
                [fmt, _] if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
            );
            let (_, _, builder) = match manager.get_table_or_view(&table_parts).await {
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
                                op,
                                graph,
                                &table_parts,
                                &part_items,
                            )
                            .await?
                        } else {
                            let partition_specs = if part_items.is_empty() {
                                Vec::new()
                            } else {
                                if *is_external {
                                    return Err(PlanServiceError::Unsupported(format!(
                                        "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: `{}`.",
                                        status.name
                                    )));
                                }
                                resolve_file_truncate_partition_from_graph(
                                    op,
                                    graph,
                                    &status.name,
                                    columns,
                                    partition_by,
                                    properties,
                                    &part_items,
                                )?
                            };
                            catalog_builder(
                                context,
                                CatalogCommand::TruncateTable {
                                    table: table_parts,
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
                        op,
                        graph,
                        &table_parts,
                        &part_items,
                    )
                    .await?
                }
                Err(_) => {
                    let partition_specs = part_items
                        .iter()
                        .map(|(col, expr_opt)| {
                            let val = expr_opt
                                .and_then(|eid| extract_literal_string_in_graph(graph, eid));
                            (col.clone(), val)
                        })
                        .collect();
                    catalog_builder(
                        context,
                        CatalogCommand::TruncateTable {
                            table: table_parts,
                            partition: partition_specs,
                            case_sensitive: config.case_sensitive,
                        },
                        CommandEffect::DataPublication,
                    )?
                }
            };
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Catalog(GraphCatalogCommand::AlterTable {
            table,
            if_exists,
            operation:
                AlterTableOpCmd::AddCheckConstraint {
                    name,
                    expression,
                    source,
                },
            ..
        }) => {
            if command.expression_target_schema.is_some() {
                let table_parts = sym_vec(graph, table)?;
                let name_str = sym_str(graph, *name)?;
                let source_str = sym_opt(graph, *source)?;
                let builder = finalize_delta_add_check_constraint(
                    op,
                    graph,
                    command,
                    &table_parts,
                    *if_exists,
                    name_str,
                    *expression,
                    source_str,
                )
                .await?;
                op.registry.register_site_builder(0, site, builder);
            }
        }
        CommandKind::Write(WriteCommand::WriteTo {
            input,
            provider,
            table,
            mode: WriteToModeCmd::Overwrite { condition },
            partitioning_columns,
            clustering_columns,
            options,
            table_properties,
            ..
        }) => {
            let table_parts = sym_vec(graph, table)?;
            let opts = cmd_options(graph, options)?;
            let target_rel_schema = command
                .expression_target_schema
                .as_ref()
                .or_else(|| graph.relation(*input).and_then(|r| r.schema.as_ready()));
            let resolved_cond = lower_command_target_expr_if_ready(
                op,
                graph,
                *condition,
                target_rel_schema,
                "OVERWRITE",
            )?;
            let cond_frag = if resolved_cond.is_some() {
                None
            } else {
                Some(
                    graph
                        .extract_expression_fragment(&[*condition], None, Vec::new())
                        .map_err(PlanBackendError::from)?,
                )
            };
            let native_write_to = NativeWriteTo {
                provider: sym_opt(graph, *provider)?,
                table: table_parts,
                mode: NativeWriteToMode::Overwrite {
                    condition: cond_frag.map(Box::new),
                    resolved: resolved_cond.map(Box::new),
                },
                partitioning_columns: partitioning_columns
                    .iter()
                    .map(|t| convert_partition_transform_cmd(graph, t))
                    .collect::<PlanServiceResult<Vec<_>>>()?,
                clustering_columns: sym_vec(graph, clustering_columns)?,
                options: opts,
                table_properties: cmd_options(graph, table_properties)?,
                source_alias: op
                    .catalog_state
                    .command_source_alias(SiteId(site))
                    .or_else(|| extract_source_qualifier_in_graph(graph, *input)),
            };
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::WriteTo(native_write_to),
                config: config.clone(),
                context: context.clone(),
                eval_context: op.eval_context.clone(),
                kernels,
                sql_frontend: op.sql_frontend.clone(),
            });
            op.registry.register_site_builder(0, site, builder);
        }
        CommandKind::Write(WriteCommand::InsertInto {
            input,
            table,
            mode,
            partition,
            ..
        }) => {
            let table_parts = sym_vec(graph, table)?;
            let source_alias = op
                .catalog_state
                .command_source_alias(SiteId(site))
                .or_else(|| extract_source_qualifier_in_graph(graph, *input));
            let native_mode = match mode {
                InsertModeCmd::InsertByPosition { overwrite } => {
                    NativeInsertMode::InsertByPosition {
                        overwrite: *overwrite,
                    }
                }
                InsertModeCmd::InsertByName { overwrite } => NativeInsertMode::InsertByName {
                    overwrite: *overwrite,
                },
                InsertModeCmd::InsertByColumns { columns, overwrite } => {
                    NativeInsertMode::InsertByColumns {
                        columns: sym_vec(graph, columns)?,
                        overwrite: *overwrite,
                    }
                }
                InsertModeCmd::Replace {
                    condition,
                    condition_source,
                } => {
                    let cond_src = sym_opt(graph, *condition_source)?;
                    let target_rel_schema = command
                        .expression_target_schema
                        .as_ref()
                        .or_else(|| graph.relation(*input).and_then(|r| r.schema.as_ready()));
                    let resolved_cond = lower_command_target_expr_if_ready(
                        op,
                        graph,
                        *condition,
                        target_rel_schema,
                        "OVERWRITE",
                    )?;
                    let cond_frag = if resolved_cond.is_some() {
                        None
                    } else {
                        Some(
                            graph
                                .extract_expression_fragment(&[*condition], None, Vec::new())
                                .map_err(PlanBackendError::from)?,
                        )
                    };
                    NativeInsertMode::Replace {
                        condition: cond_frag.map(Box::new),
                        source: cond_src,
                        resolved: resolved_cond.map(Box::new),
                    }
                }
                InsertModeCmd::ReplaceOn {
                    condition,
                    condition_source,
                    target_alias,
                    by_name,
                } => {
                    if crate::services::dml::expr_has_subquery_in_graph(graph, *condition) {
                        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
                            DataFusionError::Plan(
                                "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                                    .to_string(),
                            ),
                        )));
                    }
                    let cond_frag = graph
                        .extract_expression_fragment(&[*condition], None, Vec::new())
                        .map_err(PlanBackendError::from)?;
                    NativeInsertMode::ReplaceOn {
                        condition: Box::new(cond_frag),
                        source: sym_opt(graph, *condition_source)?,
                        target_alias: sym_opt(graph, *target_alias)?,
                        by_name: *by_name,
                    }
                }
                InsertModeCmd::ReplaceUsing { columns, by_name } => {
                    NativeInsertMode::ReplaceUsing {
                        columns: sym_vec(graph, columns)?,
                        by_name: *by_name,
                    }
                }
            };
            let mut native_partition = Vec::with_capacity(partition.len());
            for item in partition {
                let col_name = sym_str(graph, item.column)?;
                let frag = match item.value {
                    Some(expr_id) => Some(
                        graph
                            .extract_expression_fragment(&[expr_id], None, Vec::new())
                            .map_err(PlanBackendError::from)?,
                    ),
                    None => None,
                };
                native_partition.push((col_name, frag));
            }
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                action: WriteAction::InsertInto {
                    table: table_parts,
                    mode: native_mode,
                    partition: native_partition,
                    source_alias,
                },
                config: config.clone(),
                context: context.clone(),
                eval_context: op.eval_context.clone(),
                kernels,
                sql_frontend: op.sql_frontend.clone(),
            });
            op.registry.register_site_builder(0, site, builder);
        }
        _ => {}
    }
    Ok(())
}

fn decode_partition_items(
    graph: &PlanGraph,
    partition: &[CommandPartitionItem],
) -> PlanServiceResult<Vec<(String, Option<ExpressionId>)>> {
    partition
        .iter()
        .map(|item| Ok((sym_str(graph, item.column)?, item.value)))
        .collect()
}

fn lower_command_target_expr_if_ready(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    target_rel_schema: Option<&sail_plan_core::graph::RelationSchema>,
    label: &str,
) -> PlanServiceResult<Option<datafusion_expr::Expr>> {
    let Some(rel_schema) = target_rel_schema else {
        return Ok(None);
    };
    let expr = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing {label} condition expression"))
    })?;
    if expr.properties.as_ready().is_some_and(|p| p.volatile) {
        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
            DataFusionError::Plan(format!(
                "Non-deterministic expressions are not allowed in {label} conditions"
            )),
        )));
    }
    let target_arrow = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        rel_schema,
    )?);
    let lowered = build_datafusion_expression(
        graph,
        expr_id,
        &target_arrow,
        op.kernels.as_ref(),
        &op.registry,
    )?;
    if let Some(ref df_expr) = lowered
        && df_expr.is_volatile()
    {
        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
            DataFusionError::Plan(format!(
                "Non-deterministic expressions are not allowed in {label} conditions"
            )),
        )));
    }
    Ok(lowered)
}

fn extract_literal_string_in_graph(graph: &PlanGraph, expr_id: ExpressionId) -> Option<String> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let vid = tv.value?;
    match graph.values().get(vid)? {
        Value::Utf8(sym) => graph.symbols().get(*sym).map(ToString::to_string),
        Value::Int64(n) => Some(n.to_string()),
        Value::Int32(n) => Some(n.to_string()),
        Value::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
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
    fn requires_driver_handle(&self) -> bool {
        true
    }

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
    table: &[String],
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
    table: &[String],
    explicit_location: Option<&str>,
    is_replace: bool,
) -> PlanServiceResult<(
    String,
    Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
)> {
    if let Some(loc) = explicit_location {
        if is_replace
            && let Ok(status) = manager.get_table(table).await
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
        && let Ok(status) = manager.get_table(table).await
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
    table: &[String],
) -> PlanServiceResult<String> {
    let manager = context.extension::<CatalogManager>()?;
    let (loc, _) =
        resolve_default_table_location_with_reservation(manager.as_ref(), config, table).await?;
    Ok(loc)
}

async fn resolve_default_table_location_with_reservation(
    catalog_manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &[String],
) -> PlanServiceResult<(
    String,
    Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
)> {
    let [qualifier @ .., last] = table else {
        return Err(PlanServiceError::InvalidInput(
            "missing table name".to_string(),
        ));
    };
    let name: String = last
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
    match provider.get_table(&namespace, last.as_str()).await {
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
            last.as_str(),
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

fn convert_table_column_cmd(
    graph: &PlanGraph,
    col: &TableColumnDefCmd,
) -> PlanServiceResult<CreateTableColumnOptions> {
    let name = sym_str(graph, col.name)?;
    let data_type = data_type_to_arrow(graph.symbols(), graph.data_types(), col.data_type)?;
    let arrow_meta = metadata_to_arrow(graph.symbols(), &col.metadata)?;
    let metadata: std::collections::BTreeMap<String, String> = arrow_meta.into_iter().collect();
    let identity =
        col.identity.map(
            |id| sail_common_datafusion::catalog::CatalogTableColumnIdentity {
                start: id.start.unwrap_or(1),
                step: id.step.unwrap_or(1),
                allow_explicit_insert: id.allow_explicit_insert,
                high_water_mark: None,
            },
        );
    Ok(CreateTableColumnOptions {
        metadata,
        name,
        data_type,
        nullable: col.nullable,
        comment: sym_opt(graph, col.comment)?,
        default: sym_opt(graph, col.default_sql)?,
        generated_always_as: sym_opt(graph, col.generated_always_as)?,
        identity,
    })
}

fn convert_table_columns_cmd(
    graph: &PlanGraph,
    columns: &[TableColumnDefCmd],
) -> PlanServiceResult<Vec<CreateTableColumnOptions>> {
    columns
        .iter()
        .map(|col| convert_table_column_cmd(graph, col))
        .collect()
}

fn convert_partition_columns_cmd(
    graph: &PlanGraph,
    partition_by: &[PartitionColumnCmd],
) -> PlanServiceResult<(Vec<CatalogPartitionField>, Vec<CreateTableColumnOptions>)> {
    let mut fields = Vec::with_capacity(partition_by.len());
    let mut extra_columns = Vec::new();
    for p in partition_by {
        match p {
            PartitionColumnCmd::Definition(col_def) => {
                let col_opt = convert_table_column_cmd(graph, col_def)?;
                fields.push(CatalogPartitionField {
                    column: col_opt.name.clone(),
                    transform: None,
                });
                extra_columns.push(col_opt);
            }
            PartitionColumnCmd::Transform(transform) => {
                fields.push(convert_partition_transform_cmd(graph, transform)?);
            }
        }
    }
    Ok((fields, extra_columns))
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

/// Extracts `input` from `source_graph` into a reusable portable `PlanGraph` with captured
/// host-owned resources, expanding references to existing temporary views via `PlanGraph`
/// fragment import and qualifying base catalog tables so subsequent `USE <db>` or view
/// replacements preserve Spark view semantics.
async fn prepare_temp_view_graph_native(
    op: &PlanningOperation,
    manager: &CatalogManager,
    source_graph: &PlanGraph,
    origins: &OriginMap,
    input: RelationId,
    is_global: bool,
    captured: &mut Vec<UnifiedViewCapturedSource>,
) -> PlanServiceResult<crate::operation::StoredUnifiedView> {
    use sail_plan_analyzer::analysis::{
        ExternalViewDescription, ImportResolvedSources, ResolvedSourceEntry, ResolvedSourcePayload,
    };
    use sail_plan_core::graph::SourceOption;
    use sail_plan_core::rule::Rule;

    // Fast path for the common single-view wrapper (`SELECT ... FROM prev_view` or direct table
    // view read): append the wrapper relation directly onto a clone of the inner view `PlanGraph`
    // in O(wrapper) time rather than re-importing the entire inner graph into a tiny outer graph.
    if let Some(fast) = try_prepare_wrapped_temp_view_graph_native(
        op,
        manager,
        source_graph,
        origins,
        input,
        is_global,
        captured,
    )
    .await?
    {
        return Ok(fast);
    }

    let context = &op.context;
    let config = &op.config;
    let mut graph = source_graph
        .extract_relation_subgraph(input)
        .map_err(PlanBackendError::from)?;
    let mut view_catalog = crate::operation::CatalogLookupState::new();
    let initial_resources = op.catalog_state.export_captured_resources_for_graph(&graph);
    view_catalog.import_captured_resources_into_graph(0, &initial_resources, &mut graph)?;

    let mut sampled_inputs = std::collections::HashSet::new();
    for rel in graph.relations() {
        if let RelationKind::Sample(sample) = &rel.kind {
            sampled_inputs.insert(sample.input);
        }
    }

    let mut view_entries: Vec<ResolvedSourceEntry> = Vec::new();
    let rel_count = graph.relations().len();
    for idx in 0..rel_count {
        let rel_id = RelationId(idx as u32);
        let scan_snapshot = match graph.relation(rel_id).map(|r| &r.kind) {
            Some(RelationKind::Scan(scan)) => match &scan.source {
                Deferred::Pending(syntax) => {
                    Some((scan.site, scan.snapshot.clone(), syntax.clone()))
                }
                Deferred::Ready(_) => None,
            },
            _ => None,
        };
        let Some((site, snapshot, syntax)) = scan_snapshot else {
            continue;
        };

        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                let parts: Vec<String> = name
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s).map(ToString::to_string))
                    .collect();
                let opt_pairs: Vec<(String, String)> = options
                    .iter()
                    .filter_map(|opt| {
                        Some((
                            graph.symbols().get(opt.key)?.to_string(),
                            graph.symbols().get(opt.value)?.to_string(),
                        ))
                    })
                    .collect();
                let is_latest = matches!(snapshot, Deferred::Pending(SnapshotSelector::Latest));
                let is_sampled = sampled_inputs.contains(&rel_id);

                if is_latest
                    && !is_sampled
                    && opt_pairs.is_empty()
                    && let Ok(Some(status)) = manager.find_temporary_view(&parts).await
                {
                    let stored = match status.kind {
                        TableKind::TemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    definition,
                                    captured_sources,
                                    ..
                                },
                            ..
                        }
                        | TableKind::GlobalTemporaryView {
                            plan:
                                TemporaryViewPlan::Unified {
                                    definition,
                                    captured_sources,
                                    ..
                                },
                            ..
                        } => definition
                            .downcast_ref::<crate::operation::StoredUnifiedView>()
                            .cloned()
                            .map(|v| (v, captured_sources)),
                        _ => None,
                    };
                    if let Some((inner_view, inner_sources)) = stored {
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
                        let mut inner_graph = (*inner_view.graph).clone();
                        view_catalog.import_captured_resources_into_graph(
                            0,
                            &inner_view.resources,
                            &mut inner_graph,
                        )?;
                        if let PlanRoot::Relation(inner_root) = inner_graph.root()
                            && let Some(RelationKind::SubqueryAlias(sub)) =
                                inner_graph.relation(inner_root).map(|r| &r.kind)
                        {
                            let unwrapped = sub.input;
                            inner_graph
                                .set_relation_root(unwrapped)
                                .map_err(PlanBackendError::from)?;
                        }
                        let leaf = parts.last().map(String::as_str).unwrap_or("view");
                        let leaf_sym = inner_graph
                            .intern_symbol(leaf)
                            .map_err(PlanBackendError::from)?;
                        view_entries.push(ResolvedSourceEntry {
                            relation: Some(rel_id),
                            command: None,
                            site,
                            payload: ResolvedSourcePayload::View(ExternalViewDescription {
                                fragment: Box::new(inner_graph),
                                alias: Some(leaf_sym),
                                column_names: Vec::new(),
                                view_identity: None,
                            }),
                        });
                        continue;
                    }
                }

                let is_pinned = !is_latest || has_time_travel_option_pairs(&opt_pairs);
                if let [fmt_part, path_part] = parts.as_slice()
                    && let Ok(registry) = context.extension::<DataSourceRegistry>()
                    && registry
                        .get_lake_source(&fmt_part.to_ascii_lowercase())
                        .is_ok()
                {
                    if !is_pinned
                        && !has_cdf_option_pairs(&opt_pairs)
                        && let Some(src) = capture_live_lake_path_source(
                            context,
                            config,
                            fmt_part,
                            std::slice::from_ref(path_part),
                            &opt_pairs,
                        )
                        .await
                    {
                        captured.push(src);
                    }
                } else if manager.get_table_or_view(&parts).await.is_ok()
                    && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&parts)
                {
                    if parts.len() <= 2 {
                        let fqn_syms = fqn
                            .iter()
                            .map(|p| graph.intern_symbol(p))
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(PlanBackendError::from)?;
                        if let Some(rel) = graph.relation_mut(rel_id)
                            && let RelationKind::Scan(ref mut scan) = rel.kind
                            && let Deferred::Pending(SourceSyntax::NamedTable {
                                ref mut name, ..
                            }) = scan.source
                        {
                            *name = fqn_syms;
                        }
                    }
                    if !is_pinned
                        && !has_cdf_option_pairs(&opt_pairs)
                        && let Some(src) = capture_live_catalog_table_source(
                            context, config, manager, &fqn, None, &opt_pairs, is_global,
                        )
                        .await
                    {
                        captured.push(src);
                    }
                }
            }
            SourceSyntax::DataSource {
                format: fmt_sym,
                paths: path_syms,
                options,
                ..
            } => {
                let format = fmt_sym
                    .and_then(|s| graph.symbols().get(s).map(ToString::to_string))
                    .unwrap_or_else(|| config.default_table_file_format.clone())
                    .to_ascii_lowercase();
                let opt_pairs: Vec<(String, String)> = options
                    .iter()
                    .filter_map(|opt| {
                        Some((
                            graph.symbols().get(opt.key)?.to_string(),
                            graph.symbols().get(opt.value)?.to_string(),
                        ))
                    })
                    .collect();
                let is_pinned = has_time_travel_option_pairs(&opt_pairs);
                let mut paths: Vec<String> = path_syms
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s).map(ToString::to_string))
                    .collect();
                if paths.is_empty()
                    && let Some((_, p)) = opt_pairs
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                {
                    paths.push(p.clone());
                }
                if format == "iceberg"
                    && let [path] = paths.as_slice()
                    && !path.contains(['/', '\\'])
                    && !looks_like_url_str(path)
                    && let Ok(name_parts) = parse_multipart_identifier(path)
                {
                    if manager.get_table_or_view(&name_parts).await.is_ok()
                        && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&name_parts)
                    {
                        let mut remaining_opts = opt_pairs.clone();
                        if name_parts.len() <= 2 {
                            let qualified = fqn
                                .iter()
                                .map(|part| sail_catalog::utils::quote_name_if_needed(part))
                                .collect::<Vec<_>>()
                                .join(".");
                            remaining_opts.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
                            let qualified_sym = graph
                                .intern_symbol(&qualified)
                                .map_err(PlanBackendError::from)?;
                            let new_opts: Vec<SourceOption> = remaining_opts
                                .iter()
                                .map(|(k, v)| {
                                    Ok(SourceOption {
                                        key: graph.intern_symbol(k)?,
                                        value: graph.intern_symbol(v)?,
                                    })
                                })
                                .collect::<Result<Vec<_>, sail_plan_core::error::PlanError>>()
                                .map_err(PlanBackendError::from)?;
                            if let Some(rel) = graph.relation_mut(rel_id)
                                && let RelationKind::Scan(ref mut scan) = rel.kind
                                && let Deferred::Pending(SourceSyntax::DataSource {
                                    ref mut paths,
                                    ref mut options,
                                    ..
                                }) = scan.source
                            {
                                *paths = vec![qualified_sym];
                                *options = new_opts;
                            }
                        }
                        if !is_pinned
                            && !has_cdf_option_pairs(&remaining_opts)
                            && let Some(src) = capture_live_catalog_table_source(
                                context,
                                config,
                                manager,
                                &fqn,
                                Some(format.clone()),
                                &remaining_opts,
                                is_global,
                            )
                            .await
                        {
                            captured.push(src);
                        }
                    }
                } else if !is_pinned && !has_cdf_option_pairs(&opt_pairs) && !paths.is_empty() {
                    let non_path_opts: Vec<(String, String)> = opt_pairs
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
            }
            _ => {}
        }
    }

    let graph = if !view_entries.is_empty() {
        let imported = ImportResolvedSources {
            resolved: view_entries,
        }
        .apply(graph)
        .map_err(PlanBackendError::from)?;
        imported.compact().map_err(PlanBackendError::from)?
    } else {
        graph
    };
    let resources = view_catalog.export_captured_resources_for_graph(&graph);
    Ok(crate::operation::StoredUnifiedView {
        graph: Arc::new(graph),
        resources,
        origins: origins.clone(),
    })
}

async fn try_prepare_wrapped_temp_view_graph_native(
    op: &PlanningOperation,
    manager: &CatalogManager,
    source_graph: &PlanGraph,
    origins: &OriginMap,
    input: RelationId,
    is_global: bool,
    captured: &mut Vec<UnifiedViewCapturedSource>,
) -> PlanServiceResult<Option<crate::operation::StoredUnifiedView>> {
    use sail_plan_core::graph::SubqueryAlias;

    let (scan_rel_id, project_items) = match source_graph.relation(input).map(|r| &r.kind) {
        Some(RelationKind::Scan(_)) => (input, None),
        Some(RelationKind::Project(project)) => {
            let all_simple = project.items.iter().all(|item| match item {
                SelectItem::Expression { expression, .. } => {
                    !graph_expr_has_subquery_simple(source_graph, *expression)
                }
                _ => false,
            });
            if !all_simple {
                return Ok(None);
            }
            if !matches!(
                source_graph.relation(project.input).map(|r| &r.kind),
                Some(RelationKind::Scan(_))
            ) {
                return Ok(None);
            }
            (project.input, Some(project.items.clone()))
        }
        _ => return Ok(None),
    };
    let Some(RelationKind::Scan(scan)) = source_graph.relation(scan_rel_id).map(|r| &r.kind) else {
        return Ok(None);
    };
    if !matches!(scan.snapshot, Deferred::Pending(SnapshotSelector::Latest)) {
        return Ok(None);
    }
    let Deferred::Pending(SourceSyntax::NamedTable { name, options }) = &scan.source else {
        return Ok(None);
    };
    if !options.is_empty() {
        return Ok(None);
    }
    let parts = sym_vec(source_graph, name)?;
    let Ok(Some(status)) = manager.find_temporary_view(&parts).await else {
        return Ok(None);
    };
    let stored = match status.kind {
        TableKind::TemporaryView {
            plan:
                TemporaryViewPlan::Unified {
                    definition,
                    captured_sources,
                    ..
                },
            ..
        }
        | TableKind::GlobalTemporaryView {
            plan:
                TemporaryViewPlan::Unified {
                    definition,
                    captured_sources,
                    ..
                },
            ..
        } => definition
            .downcast_ref::<crate::operation::StoredUnifiedView>()
            .cloned()
            .map(|v| (v, captured_sources)),
        _ => None,
    };
    let Some((inner_view, inner_sources)) = stored else {
        return Ok(None);
    };
    for mut src in inner_sources {
        if is_global
            && src.session_catalog.is_none()
            && let Some(cat_name) = src.table_name.as_ref().and_then(|n| n.first())
            && let Ok(Some(provider)) = manager.session_local_catalog_provider(cat_name)
        {
            src.session_catalog = Some(Arc::new(provider) as Arc<dyn std::any::Any + Send + Sync>);
        }
        captured.push(src);
    }

    let mut view_catalog = crate::operation::CatalogLookupState::new();
    let mut final_graph = (*inner_view.graph).clone();
    view_catalog.import_captured_resources_into_graph(
        0,
        &inner_view.resources,
        &mut final_graph,
    )?;
    let PlanRoot::Relation(mut inner_root) = final_graph.root() else {
        return Ok(None);
    };
    if let Some(RelationKind::SubqueryAlias(sub)) =
        final_graph.relation(inner_root).map(|r| &r.kind)
    {
        inner_root = sub.input;
    }
    let leaf = parts.last().map(String::as_str).unwrap_or("view");
    let leaf_sym = final_graph
        .intern_symbol(leaf)
        .map_err(PlanBackendError::from)?;
    let aliased_root = final_graph
        .add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: inner_root,
                alias: leaf_sym,
                qualifier: Vec::new(),
                columns: Vec::new(),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;

    if let Some(items) = project_items {
        let mut expr_roots = Vec::with_capacity(items.len());
        let mut item_meta = Vec::with_capacity(items.len());
        for item in &items {
            let SelectItem::Expression {
                expression,
                alias,
                metadata,
            } = item
            else {
                return Ok(None);
            };
            expr_roots.push(*expression);
            let alias_str = alias.map(|s| sym_str(source_graph, s)).transpose()?;
            let meta_pairs: Option<Vec<(String, String)>> = match metadata {
                Some(m) => {
                    let mut pairs = Vec::with_capacity(m.entries.len());
                    for entry in &m.entries {
                        pairs.push((
                            sym_str(source_graph, entry.key)?,
                            sym_str(source_graph, entry.value)?,
                        ));
                    }
                    Some(pairs)
                }
                None => None,
            };
            item_meta.push((alias_str, meta_pairs));
        }
        let frag = source_graph
            .extract_expression_fragment(&expr_roots, None, Vec::new())
            .map_err(PlanBackendError::from)?;
        let frag_resources = op
            .catalog_state
            .export_captured_resources_for_graph(source_graph);
        let imported = final_graph
            .import_expression_fragment(&frag, &[], None)
            .map_err(PlanBackendError::from)?;
        if !frag_resources.is_empty() {
            view_catalog.import_captured_resources_into_graph(
                0,
                &frag_resources,
                &mut final_graph,
            )?;
        }
        let mut new_items = Vec::with_capacity(imported.len());
        for (expression, (alias_str, meta_pairs)) in imported.into_iter().zip(item_meta) {
            let alias = alias_str
                .map(|s| final_graph.intern_symbol(&s))
                .transpose()
                .map_err(PlanBackendError::from)?;
            let metadata = match meta_pairs {
                Some(pairs) => {
                    let mut entries = Vec::with_capacity(pairs.len());
                    for (k, v) in pairs {
                        entries.push(sail_plan_core::graph::MetadataEntry {
                            key: final_graph
                                .intern_symbol(&k)
                                .map_err(PlanBackendError::from)?,
                            value: final_graph
                                .intern_symbol(&v)
                                .map_err(PlanBackendError::from)?,
                        });
                    }
                    Some(sail_plan_core::graph::Metadata { entries })
                }
                None => None,
            };
            new_items.push(SelectItem::Expression {
                expression,
                alias,
                metadata,
            });
        }
        let proj_id = final_graph
            .add_relation_detached(Relation::new(
                RelationKind::Project(sail_plan_core::graph::Project {
                    input: aliased_root,
                    items: new_items,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        final_graph
            .set_relation_root(proj_id)
            .map_err(PlanBackendError::from)?;
    } else {
        final_graph
            .set_relation_root(aliased_root)
            .map_err(PlanBackendError::from)?;
    }

    let resources = view_catalog.export_captured_resources_for_graph(&final_graph);
    Ok(Some(crate::operation::StoredUnifiedView {
        graph: Arc::new(final_graph),
        resources,
        origins: origins.clone(),
    }))
}

fn graph_expr_has_subquery_simple(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

fn graph_may_change_output_columns(graph: &sail_plan_core::graph::PlanGraph) -> bool {
    use sail_plan_core::graph::{
        ExpressionKind, PlanRoot, RelationKind, SelectItem, SurfaceRelationOp,
    };

    let PlanRoot::Relation(mut cur) = graph.root() else {
        return false;
    };
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(cur) else {
            return false;
        };
        match &rel.kind {
            RelationKind::Scan(_) => return true,
            RelationKind::Project(project) => {
                return project.items.iter().any(|item| match item {
                    SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => true,
                    SelectItem::Expression { expression, .. } => matches!(
                        graph.expression(*expression).map(|e| &e.kind),
                        Some(ExpressionKind::Wildcard { .. })
                    ),
                });
            }
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::SubqueryAlias(s) => cur = s.input,
            RelationKind::Sort(s) => cur = s.input,
            RelationKind::Limit(l) => cur = l.input,
            RelationKind::Tail(t) => cur = t.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::Sample(s) => cur = s.input,
            RelationKind::Distinct(d) => cur = d.input,
            RelationKind::WithCtes(w) => cur = w.input,
            RelationKind::WithRelations(w) => cur = w.root,
            RelationKind::SurfaceOp(
                SurfaceRelationOp::TableSample { input, .. }
                | SurfaceRelationOp::Deduplicate { input, .. },
            ) => cur = *input,
            _ => return false,
        }
    }
}

fn has_unique_case_insensitive_fields(schema: &arrow_schema::Schema) -> bool {
    let mut seen = std::collections::HashSet::with_capacity(schema.fields().len());
    schema
        .fields()
        .iter()
        .all(|f| seen.insert(f.name().to_ascii_lowercase()))
}

#[derive(Debug, Clone)]
struct NativeViewColumn {
    name: String,
    comment: Option<String>,
}

struct CreateTempViewBuilder {
    view_name: String,
    is_global: bool,
    columns: Option<Vec<NativeViewColumn>>,
    if_not_exists: bool,
    replace: bool,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    orig_schema: Arc<arrow_schema::Schema>,
    stored_view: crate::operation::StoredUnifiedView,
    captured_sources: Vec<UnifiedViewCapturedSource>,
    source: Option<TemporaryViewSource>,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTempViewBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let orig_schema = Arc::clone(&self.orig_schema);
        let (schema, column_options) = if let Some(cols) = &self.columns {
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
        let stored_view = if !orig_schema.fields().is_empty()
            && has_unique_case_insensitive_fields(orig_schema.as_ref())
            && (graph_may_change_output_columns(&self.stored_view.graph)
                || !self.captured_sources.is_empty()
                || self.columns.is_some())
        {
            let mut graph = (*self.stored_view.graph).clone();
            if let sail_plan_core::graph::PlanRoot::Relation(root_rel) = graph.root() {
                let mut items = Vec::with_capacity(orig_schema.fields().len());
                for (orig_f, out_f) in orig_schema.fields().iter().zip(schema.fields().iter()) {
                    let orig_sym = graph.intern_symbol(orig_f.name())?;
                    let out_sym = graph.intern_symbol(out_f.name())?;
                    let col_expr = graph.add_expression(sail_plan_core::graph::Expression::new(
                        sail_plan_core::graph::ExpressionKind::Column(
                            sail_plan_core::graph::ColumnReference::Unresolved(
                                sail_plan_core::graph::UnresolvedColumn {
                                    qualifier: Vec::new(),
                                    name: orig_sym,
                                    plan_id: None,
                                    is_metadata_column: false,
                                    resolved_index: None,
                                },
                            ),
                        ),
                        sail_plan_core::graph::Origin::none(),
                    ))?;
                    let metadata = if out_f.metadata().is_empty() {
                        None
                    } else {
                        let mut entries = Vec::with_capacity(out_f.metadata().len());
                        for (k, v) in out_f.metadata() {
                            entries.push(sail_plan_core::graph::MetadataEntry {
                                key: graph.intern_symbol(k)?,
                                value: graph.intern_symbol(v)?,
                            });
                        }
                        Some(sail_plan_core::graph::Metadata { entries })
                    };
                    items.push(sail_plan_core::graph::SelectItem::Expression {
                        expression: col_expr,
                        alias: Some(out_sym),
                        metadata,
                    });
                }
                let proj_id = graph.add_relation_detached(sail_plan_core::graph::Relation::new(
                    sail_plan_core::graph::RelationKind::Project(sail_plan_core::graph::Project {
                        input: root_rel,
                        items,
                    }),
                    sail_plan_core::graph::Origin::none(),
                ))?;
                graph.set_relation_root(proj_id)?;
                graph = graph.compact()?;
            }
            crate::operation::StoredUnifiedView {
                graph: Arc::new(graph),
                resources: self.stored_view.resources.clone(),
                origins: self.stored_view.origins.clone(),
            }
        } else {
            self.stored_view.clone()
        };
        let definition: Arc<dyn std::any::Any + Send + Sync> = Arc::new(stored_view);
        Ok(Arc::new(CreateUnifiedTempViewExec::new(
            self.view_name.clone(),
            self.is_global,
            definition,
            schema,
            self.captured_sources.clone(),
            column_options,
            self.if_not_exists,
            self.replace,
            self.comment.clone(),
            self.properties.clone(),
            self.source.clone(),
        )))
    }
}

struct CreateUnifiedTempViewExec {
    view_name: String,
    is_global: bool,
    definition: Arc<dyn std::any::Any + Send + Sync>,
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

impl std::fmt::Debug for CreateUnifiedTempViewExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateUnifiedTempViewExec")
            .field("view_name", &self.view_name)
            .field("is_global", &self.is_global)
            .finish()
    }
}

impl CreateUnifiedTempViewExec {
    #[expect(clippy::too_many_arguments)]
    fn new(
        view_name: String,
        is_global: bool,
        definition: Arc<dyn std::any::Any + Send + Sync>,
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
            definition,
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
                definition: Arc::clone(&self.definition),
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
    eval_type: PySparkUdfType,
    command: Vec<u8>,
    output_type: Option<arrow_schema::DataType>,
    deterministic: bool,
}

fn build_python_function_descriptor_from_reg(
    function_name: &str,
    deterministic: bool,
    reg: &HostFunctionRegistration,
) -> PlanServiceResult<PythonFunctionDescriptor> {
    match reg {
        HostFunctionRegistration::Scalar(udf) => match &udf.kind {
            HostUdfKind::Python {
                output_type,
                eval_type,
                command,
                python_version,
            } => Ok(PythonFunctionDescriptor {
                name: function_name.to_string(),
                python_version: python_version.clone(),
                eval_type: *eval_type,
                command: command.clone(),
                output_type: Some(output_type.clone()),
                deterministic,
            }),
            HostUdfKind::Unsupported { description } => Err(PlanServiceError::Unsupported(
                format!("unsupported function definition for {function_name}: {description}"),
            )),
        },
        HostFunctionRegistration::Table(udtf) => Ok(PythonFunctionDescriptor {
            name: function_name.to_string(),
            python_version: udtf.python_version.clone(),
            eval_type: udtf.eval_type,
            command: udtf.command.clone(),
            output_type: udtf.return_type.clone(),
            deterministic,
        }),
    }
}

struct RegisterPythonFunctionBuilder {
    udf: PythonFunctionDescriptor,
    schema: Arc<arrow_schema::Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for RegisterPythonFunctionBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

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

async fn validate_show_partitions_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
    partition_cols: &[(String, bool)],
) -> PlanServiceResult<(Vec<String>, Arc<arrow_schema::Schema>)> {
    let is_path_table = matches!(
        table_parts,
        [fmt, path]
            if fmt.eq_ignore_ascii_case("delta")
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
                if fmt == "delta"
                    && let Some(loc) = location
                {
                    let lakehouse_table =
                        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts).await;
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

async fn resolve_show_partitions_from_graph(
    op: &PlanningOperation,
    source_graph: &PlanGraph,
    table_parts: &[String],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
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
    let mut cur_rel = q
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

    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let one_row = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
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
        let phys = build_physical_expression(
            source_graph,
            val_expr_id,
            &empty_schema,
            op.kernels.as_ref(),
            &op.registry,
        )?;
        let scalar = match phys.evaluate(&one_row)? {
            datafusion_expr::ColumnarValue::Scalar(s) => s,
            datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
                ScalarValue::try_from_array(arr.as_ref(), 0)?
            }
            _ => ScalarValue::Null,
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
        let lit_expr = crate::compile::scalar_value_to_graph_expr(&mut q, &scalar)?;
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
        cur_rel = q
            .add_relation_detached(Relation::new(
                RelationKind::Filter(sail_plan_core::graph::Filter {
                    input: cur_rel,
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
    cur_rel = q
        .add_relation_detached(Relation::new(
            RelationKind::Project(sail_plan_core::graph::Project {
                input: cur_rel,
                items: proj_items,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    cur_rel = q
        .add_relation_detached(Relation::new(
            RelationKind::Distinct(sail_plan_core::graph::Distinct {
                input: cur_rel,
                on_exprs: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    q.set_relation_root(cur_rel)
        .map_err(PlanBackendError::from)?;

    let compiled = Box::pin(crate::compile::compile(op.child(), q)).await?;
    let output_schema = Arc::clone(compiled.output_schema());
    let plan = sail_plan_backend::datafusion::build_execution_plan(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &op.context.state(),
    )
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
    table: Vec<String>,
    source: Vec<String>,
    definition: NativeTableDefinition,
    config: ServicePlanConfig,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTableLikeBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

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
    table: Vec<String>,
    source: Vec<String>,
    definition: NativeTableDefinition,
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
        table: Vec<String>,
        source: Vec<String>,
        definition: NativeTableDefinition,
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
            if definition.has_constraints {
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
                CreateTableMode::CreateOrReplace | CreateTableMode::Replace
            ) {
                return Err(DataFusionError::Plan(
                    "OR REPLACE is not allowed with CREATE TABLE ... LIKE".to_string(),
                ));
            }

            let manager = context.extension::<CatalogManager>()?;
            let registry = context.extension::<DataSourceRegistry>()?;
            let source_kind = sail_catalog::command::resolve_table_like_source(
                context.as_ref(),
                manager.as_ref(),
                &source,
                config.case_sensitive,
            )
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

            let format = if let Some(raw) = definition.file_format.as_ref() {
                let target_fqn = manager
                    .resolve_fully_qualified_object_name(&table)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                if let Some(catalog) = target_fqn.first()
                    && manager
                        .session_local_catalog_provider(catalog)
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?
                        .is_some()
                {
                    let ds = registry.get_data_source(raw)?;
                    ds.name().to_string()
                } else {
                    registry
                        .get_data_source_if_registered(raw)?
                        .map(|ds| ds.name().to_string())
                        .unwrap_or_else(|| raw.clone())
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
                .delta_table_path(&table)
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
                || has_path_or_location(definition.location.as_deref(), &definition.options);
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
            let cmd = CatalogCommand::CreateTable {
                table,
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
struct NativeTableDefinition {
    external: bool,
    columns: Vec<CreateTableColumnOptions>,
    extra_partition_columns: Vec<CreateTableColumnOptions>,
    comment: Option<String>,
    has_constraints: bool,
    location: Option<String>,
    file_format: Option<String>,
    has_row_format: bool,
    partition_by: Vec<CatalogPartitionField>,
    has_sort_by: bool,
    has_bucket_by: bool,
    cluster_by: Option<Vec<Vec<String>>>,
    mode: CreateTableMode,
    options: Vec<(String, String)>,
    properties: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
enum NativeSaveType {
    Path(String),
    Sink,
    Table {
        table: Vec<String>,
        save_method: TableSaveMethodCmd,
    },
}

#[derive(Debug, Clone)]
struct NativeWrite {
    source: Option<String>,
    save_type: NativeSaveType,
    mode: Option<SaveMode>,
    partitioning_columns: Vec<CatalogPartitionField>,
    clustering_columns: Vec<String>,
    options: Vec<(String, String)>,
    source_alias: Option<String>,
}

#[derive(Debug, Clone)]
enum NativeWriteToMode {
    Append,
    Create,
    CreateOrReplace,
    Overwrite {
        condition: Option<Box<ExpressionFragment>>,
        resolved: Option<Box<datafusion_expr::Expr>>,
    },
    OverwritePartitions,
    Replace,
}

#[derive(Debug, Clone)]
struct NativeWriteTo {
    provider: Option<String>,
    table: Vec<String>,
    mode: NativeWriteToMode,
    partitioning_columns: Vec<CatalogPartitionField>,
    clustering_columns: Vec<String>,
    options: Vec<(String, String)>,
    table_properties: Vec<(String, String)>,
    source_alias: Option<String>,
}

#[derive(Debug, Clone)]
enum NativeInsertMode {
    InsertByPosition {
        overwrite: bool,
    },
    InsertByName {
        overwrite: bool,
    },
    InsertByColumns {
        columns: Vec<String>,
        overwrite: bool,
    },
    Replace {
        condition: Option<Box<ExpressionFragment>>,
        source: Option<String>,
        resolved: Option<Box<datafusion_expr::Expr>>,
    },
    ReplaceOn {
        condition: Box<ExpressionFragment>,
        source: Option<String>,
        target_alias: Option<String>,
        by_name: bool,
    },
    ReplaceUsing {
        columns: Vec<String>,
        by_name: bool,
    },
}

#[derive(Debug, Clone)]
enum WriteAction {
    Path {
        path: String,
        format: String,
        mode: SinkMode,
        options: Vec<(String, String)>,
        partition_by: Vec<CatalogPartitionField>,
        sql_insert: bool,
    },
    Write(NativeWrite),
    WriteTo(NativeWriteTo),
    CreateTableAsSelect {
        table: Vec<String>,
        definition: NativeTableDefinition,
    },
    InsertInto {
        table: Vec<String>,
        mode: NativeInsertMode,
        partition: Vec<(String, Option<ExpressionFragment>)>,
        source_alias: Option<String>,
    },
}

struct DeferredWriteBuilder {
    action: WriteAction,
    config: ServicePlanConfig,
    context: SessionContext,
    eval_context: EvaluationContext,
    kernels: Arc<dyn FunctionKernels>,
    sql_frontend: Option<Arc<dyn SqlFrontend>>,
}

struct CreateDeltaPathTableBuilder {
    context: SessionContext,
    path: String,
    columns: Vec<CreateTableColumnOptions>,
    comment: Option<String>,
    mode: CreateTableMode,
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
            CreateTableMode::Create => SinkMode::ErrorIfExists,
            CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace => {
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
    fn requires_driver_handle(&self) -> bool {
        true
    }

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
                NativeSaveType::Path(_)
                    | NativeSaveType::Sink
                    | NativeSaveType::Table {
                        save_method: TableSaveMethodCmd::InsertInto,
                        ..
                    }
            ),
            WriteAction::WriteTo(write_to) => matches!(
                write_to.mode,
                NativeWriteToMode::Append
                    | NativeWriteToMode::OverwritePartitions
                    | NativeWriteToMode::Overwrite { .. }
            ),
            WriteAction::CreateTableAsSelect { .. } => false,
        };
        if direct_serializable {
            let task_ctx = self.context.task_ctx();
            let op = PlanningOperation::with_snapshot(
                &self.context,
                &self.config,
                Arc::clone(&self.kernels),
                self.eval_context.clone(),
                crate::operation::CatalogLookupState::new(),
                self.sql_frontend.clone(),
            );
            let writer =
                prepare_physical_writer(&op, &task_ctx, input, self.action.clone()).await?;
            return Ok(writer);
        }
        Ok(Arc::new(DeferredWriteExec::new(
            input,
            self.action.clone(),
            self.config.clone(),
            self.context.clone(),
            self.eval_context.clone(),
            Arc::clone(&self.kernels),
            self.sql_frontend.clone(),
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
    eval_context: EvaluationContext,
    kernels: Arc<dyn FunctionKernels>,
    sql_frontend: Option<Arc<dyn SqlFrontend>>,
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
        let format = definition
            .file_format
            .as_deref()
            .unwrap_or(&config.default_table_file_format);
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
        eval_context: EvaluationContext,
        kernels: Arc<dyn FunctionKernels>,
        sql_frontend: Option<Arc<dyn SqlFrontend>>,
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
            eval_context,
            kernels,
            sql_frontend,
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
            self.eval_context.clone(),
            Arc::clone(&self.kernels),
            self.sql_frontend.clone(),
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
        let eval_context = self.eval_context.clone();
        let kernels = Arc::clone(&self.kernels);
        let sql_frontend = self.sql_frontend.clone();
        let output_schema = Arc::clone(self.properties.equivalence_properties().schema());
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let op = PlanningOperation::with_snapshot(
                &session_ctx,
                &config,
                kernels,
                eval_context,
                crate::operation::CatalogLookupState::new(),
                sql_frontend,
            );
            let writer_plan = prepare_physical_writer(&op, &task_ctx, input, action).await?;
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

fn extract_source_qualifier_in_graph(graph: &PlanGraph, start: RelationId) -> Option<String> {
    let mut cur = start;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        let rel = graph.relation(cur)?;
        match &rel.kind {
            RelationKind::WithRelations(w) => cur = w.root,
            RelationKind::SubqueryAlias(s) => {
                return graph.symbols().get(s.alias).map(ToString::to_string);
            }
            RelationKind::Scan(scan) => {
                return match &scan.source {
                    Deferred::Pending(SourceSyntax::NamedTable { name, .. }) => name
                        .last()
                        .and_then(|s| graph.symbols().get(*s).map(ToString::to_string)),
                    Deferred::Ready(src_id) => graph.resources().source(*src_id).and_then(|s| {
                        let ident = graph.symbols().get(s.key.identifier)?;
                        ident.rsplit('.').next().map(ToString::to_string)
                    }),
                    _ => None,
                };
            }
            RelationKind::Project(p) => cur = p.input,
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::Sort(s) => cur = s.input,
            RelationKind::Limit(l) => cur = l.input,
            RelationKind::Tail(t) => cur = t.input,
            RelationKind::Distinct(d) => cur = d.input,
            RelationKind::Sample(s) => cur = s.input,
            RelationKind::Hint(h) => cur = h.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::PlanIdScope(p) => cur = p.input,
            RelationKind::WithCtes(w) => cur = w.input,
            RelationKind::WithParameters(w) => cur = w.input,
            RelationKind::NamedWindows(w) => cur = w.input,
            _ => return None,
        }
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

fn parse_replace_using_columns(
    op: &PlanningOperation,
    value: &str,
) -> datafusion_common::Result<Vec<String>> {
    let mut columns = Vec::new();
    for name in value.split(',').map(str::trim) {
        if name.is_empty() {
            return Err(DataFusionError::Plan(
                "[DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES] replaceUsing requires non-empty column names"
                    .to_string(),
            ));
        }
        for part in name.split('.') {
            let digit_identifier_ok = if !part.starts_with(|c: char| c.is_ascii_digit()) {
                true
            } else if let Some(frontend) = op.sql_frontend.as_ref() {
                let mut dummy_catalog = op.catalog_state.clone();
                match frontend.translate_sql_expr(part, op.plan_context(), &mut dummy_catalog) {
                    Ok(frag) => frag
                        .roots
                        .first()
                        .and_then(|root| frag.expressions.get(root.0 as usize))
                        .is_some_and(|expr| {
                            matches!(
                                expr.kind,
                                ExpressionKind::Column(ColumnReference::Unresolved(_))
                            )
                        }),
                    Err(_) => false,
                }
            } else {
                false
            };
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

fn parse_replace_on_expression(
    op: &PlanningOperation,
    value: &str,
) -> datafusion_common::Result<ExpressionFragment> {
    let frontend = op
        .require_sql_frontend()
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let mut child_catalog = op.catalog_state.clone();
    frontend
        .translate_replace_on_expr(value, op.plan_context(), &mut child_catalog)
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
    full_name: &[String],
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
    fn resolve_target(&self, name: &[String]) -> datafusion_common::Result<SideMatch> {
        let parts: Vec<&str> = name.iter().map(String::as_str).collect();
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

    fn resolve_source(&self, name: &[String]) -> datafusion_common::Result<SideMatch> {
        let parts: Vec<&str> = name.iter().map(String::as_str).collect();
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

fn disambiguate_replace_on_expr_in_graph(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    scope: &ReplaceOnScope<'_>,
    lambda_vars: &[String],
    missing: &mut Option<Vec<String>>,
) -> datafusion_common::Result<ExpressionId> {
    let expr = graph
        .expression(expr_id)
        .ok_or_else(|| DataFusionError::Plan("missing REPLACE ON expression node".to_string()))?
        .clone();
    match &expr.kind {
        ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. } => {
            return Err(DataFusionError::Plan(
                "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition"
                    .to_string(),
            ));
        }
        ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::SubqueryRef { .. }
        | ExpressionKind::Window(_) => {
            return Err(DataFusionError::Plan(
                "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                    .to_string(),
            ));
        }
        ExpressionKind::Column(ColumnReference::Unresolved(col)) => {
            let mut parts = col
                .qualifier
                .iter()
                .map(|&s| {
                    graph
                        .symbols()
                        .get(s)
                        .map(ToString::to_string)
                        .ok_or_else(|| DataFusionError::Plan("missing symbol".to_string()))
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            let col_name = graph
                .symbols()
                .get(col.name)
                .map(ToString::to_string)
                .ok_or_else(|| DataFusionError::Plan("missing symbol".to_string()))?;
            parts.push(col_name);
            if let Some(first) = parts.first()
                && lambda_vars
                    .iter()
                    .any(|v| replace_on_names_eq(v, first.as_str(), scope.case_sensitive))
            {
                return Ok(expr_id);
            }
            let replacement_parts = match (
                scope.resolve_target(&parts)?,
                scope.resolve_source(&parts)?,
            ) {
                (SideMatch::Missing, SideMatch::Missing) => {
                    missing.get_or_insert(parts);
                    return Ok(expr_id);
                }
                (SideMatch::Matched(new_parts), SideMatch::Missing)
                | (SideMatch::Missing, SideMatch::Matched(new_parts)) => new_parts,
                (SideMatch::Matched(_), SideMatch::Matched(src_parts)) => {
                    if !lambda_vars.is_empty() {
                        // Inside lambda expressions, Spark resolves captured attributes against
                        // the source relation before the outer target.
                        src_parts
                    } else {
                        return Err(DataFusionError::Plan(format!(
                            "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {parts:?}"
                        )));
                    }
                }
            };
            let mut new_syms = replacement_parts
                .iter()
                .map(|part| {
                    graph
                        .intern_symbol(part)
                        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))
                })
                .collect::<datafusion_common::Result<Vec<_>>>()?;
            let new_name = new_syms
                .pop()
                .ok_or_else(|| DataFusionError::Plan("empty disambiguated column".to_string()))?;
            let plan_id = col.plan_id;
            let is_metadata_column = col.is_metadata_column;
            let resolved_index = col.resolved_index;
            let mut new_expr = expr;
            new_expr.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: new_syms,
                name: new_name,
                plan_id,
                is_metadata_column,
                resolved_index,
            }));
            return graph
                .add_expression(new_expr)
                .map_err(|e| DataFusionError::Plan(format!("{e:?}")));
        }
        ExpressionKind::Lambda(lambda) => {
            let mut next_vars = lambda_vars.to_vec();
            for param in &lambda.parameters {
                if let Some(&last_sym) = param.name.last()
                    && let Some(name) = graph.symbols().get(last_sym)
                {
                    next_vars.push(name.to_string());
                }
            }
            let old_body = lambda.body;
            let new_body =
                disambiguate_replace_on_expr_in_graph(graph, old_body, scope, &next_vars, missing)?;
            if new_body == old_body {
                return Ok(expr_id);
            }
            let mut new_expr = expr;
            new_expr.remap_children_from_pairs(&[(old_body, new_body)]);
            return graph
                .add_expression(new_expr)
                .map_err(|e| DataFusionError::Plan(format!("{e:?}")));
        }
        _ => {}
    }

    let mut children = Vec::new();
    expr.push_children(&mut children);
    if children.is_empty() {
        return Ok(expr_id);
    }
    let mut remapped = Vec::new();
    let mut changed = false;
    for child in children {
        let next_child =
            disambiguate_replace_on_expr_in_graph(graph, child, scope, lambda_vars, missing)?;
        if next_child != child {
            changed = true;
            remapped.push((child, next_child));
        }
    }
    if !changed {
        return Ok(expr_id);
    }
    let mut new_expr = expr;
    new_expr.remap_children_from_pairs(&remapped);
    graph
        .add_expression(new_expr)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))
}

fn disambiguate_replace_on_fragment(
    plan_context: PlanContext,
    fragment: &ExpressionFragment,
    scope: &ReplaceOnScope<'_>,
) -> datafusion_common::Result<(ExpressionFragment, Option<Vec<String>>)> {
    let mut graph = PlanGraph::from_empty(plan_context, false, Origin::none());
    let roots = graph
        .import_expression_fragment(fragment, &[], None)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let Some(&root) = roots.first() else {
        return Err(DataFusionError::Plan(
            "empty REPLACE ON condition expression".to_string(),
        ));
    };
    let mut missing = None;
    let rewritten =
        disambiguate_replace_on_expr_in_graph(&mut graph, root, scope, &[], &mut missing)?;
    let out = graph
        .extract_expression_fragment(&[rewritten], None, Vec::new())
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    Ok((out, missing))
}

struct ResolvedReplaceOn {
    sink_mode: SinkMode,
    originals: Vec<(usize, String)>,
}

async fn resolve_replace_on_plan(
    op: &PlanningOperation,
    cond: &ExpressionFragment,
    cond_source: Option<&str>,
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    target_schema: &Arc<arrow_schema::Schema>,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    by_name: bool,
) -> datafusion_common::Result<ResolvedReplaceOn> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_common::{Column as DfColumn, DFSchema, TableReference};
    use datafusion_expr::{Expr as DfExpr, ExprSchemable, Operator};

    let config = &op.config;
    let scope = ReplaceOnScope {
        target_schema: target_schema.as_ref(),
        raw_input_schema: raw_input_schema.as_ref(),
        target_alias,
        source_alias,
        case_sensitive: config.case_sensitive,
    };
    let (disambiguated, missing) =
        disambiguate_replace_on_fragment(op.plan_context(), cond, &scope)?;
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
    let resolved = crate::services::dml::resolve_scoped_merge_expr_fragment_in_op(
        op,
        &disambiguated,
        Some(target_schema),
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
            condition: Box::new(ExprWithSource::new(
                rewritten,
                cond_source.map(str::to_string),
            )),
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

async fn resolve_effective_overwrite_mode(
    op: &PlanningOperation,
    sink_mode: SinkMode,
    target_schema: &Arc<arrow_schema::Schema>,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    source_alias: Option<&str>,
    by_name: bool,
    options: &[(String, String)],
    explicit_condition: Option<(Option<&ExpressionFragment>, Option<&datafusion_expr::Expr>)>,
) -> datafusion_common::Result<(SinkMode, Vec<(usize, String)>)> {
    let config = &op.config;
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
            let cols = parse_replace_using_columns(op, raw_cols)?;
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
            let cond_frag = parse_replace_on_expression(op, raw_cond)?;
            if is_overwrite {
                let target_alias = find_option_ci(options, &["targetAlias", "target_alias"]);
                let resolved = resolve_replace_on_plan(
                    op,
                    &cond_frag,
                    Some(raw_cond),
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

    if let Some((cond_frag_opt, resolved_opt)) = explicit_condition {
        let resolved = if let Some(df_expr) = resolved_opt {
            df_expr.clone()
        } else if let Some(cond_frag) = cond_frag_opt {
            let (expr, is_volatile) = crate::services::dml::resolve_row_level_expr_fragment(
                op,
                cond_frag,
                None,
                target_schema,
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            if is_volatile {
                return Err(DataFusionError::Plan(
                    "Non-deterministic expressions are not allowed in OVERWRITE conditions"
                        .to_string(),
                ));
            }
            expr
        } else {
            return Err(DataFusionError::Plan(
                "missing OVERWRITE condition expression".to_string(),
            ));
        };
        return Ok((
            SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(resolved, None)),
            },
            Vec::new(),
        ));
    }
    if is_overwrite {
        if let Some(raw) = find_option_ci(options, &["replaceWhere", "replace_where"]) {
            let frontend = op
                .require_sql_frontend()
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let mut child_catalog = op.catalog_state.clone();
            let frag = frontend
                .translate_sql_expr(raw, op.plan_context(), &mut child_catalog)
                .map_err(|e| DataFusionError::Plan(format!("invalid replaceWhere: {e}")))?;
            let target_alias = find_option_ci(options, &["targetAlias", "target_alias"]);
            let (resolved, is_volatile) = crate::services::dml::resolve_row_level_expr_fragment(
                op,
                &frag,
                Some(child_catalog),
                target_schema,
                target_alias,
                None,
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            if is_volatile {
                return Err(DataFusionError::Plan(
                    "Non-deterministic expressions are not allowed in OVERWRITE conditions"
                        .to_string(),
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
    op: &PlanningOperation,
    partition: &[(String, Option<ExpressionFragment>)],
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
    let config = &op.config;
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
            .position(|p| names_equal(&p.column, ident.as_str()))
        else {
            return Err(DataFusionError::Plan(format!(
                "PARTITION clause cannot contain the non-partition column: {ident}"
            )));
        };
        if !seen.insert(part_idx) {
            return Err(DataFusionError::Plan(format!(
                "duplicate partition column: {ident}"
            )));
        }
        if let Some(value_frag) = value_opt {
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
            let scalar =
                eval_static_partition_scalar_fragment(op, value_frag, &target_field, is_listing)
                    .await?;
            static_values.push((col_idx, target.name.clone(), scalar));
        }
    }
    Ok(ResolvedInsertPartitions { static_values })
}

enum PathOrSinkTarget<'a> {
    Path(&'a str),
    Sink(&'a str),
}

impl<'a> PathOrSinkTarget<'a> {
    fn path(&self) -> &'a str {
        match self {
            Self::Path(p) | Self::Sink(p) => p,
        }
    }

    fn is_path(&self) -> bool {
        matches!(self, Self::Path(_))
    }
}

/// Shared write preparation path for `SaveType::Path` and `SaveType::Sink`: infers existing
/// Delta target metadata when needed, validates `REPLACE ON`, resolves effective overwrite mode,
/// aligns input columns (selective overwrite, generated columns, or case-insensitive alignment),
/// enforces Delta constraints, and constructs the streaming writer.
#[expect(clippy::too_many_arguments)]
async fn prepare_and_build_path_or_sink_write(
    op: &PlanningOperation,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    target: PathOrSinkTarget<'_>,
    sink_mode: SinkMode,
    source_alias: Option<&str>,
    partition_by: Vec<CatalogPartitionField>,
    options: Vec<(String, String)>,
    clustering_columns: Vec<String>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
    let path = target.path();
    let raw_input_schema = input.schema();
    let merge_schema = find_option_ci(&options, &["mergeSchema", "merge_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let overwrite_schema = find_option_ci(&options, &["overwriteSchema", "overwrite_schema"])
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let has_selective_overwrite = has_replace_matching_options(&options)
        || find_option_ci(&options, &["replaceWhere", "replace_where"]).is_some();
    let should_infer = format.eq_ignore_ascii_case("delta")
        && match target {
            PathOrSinkTarget::Path(_) => {
                has_selective_overwrite
                    || (!overwrite_schema
                        && matches!(sink_mode, SinkMode::Append | SinkMode::Overwrite))
            }
            PathOrSinkTarget::Sink(p) => !p.is_empty() && has_selective_overwrite,
        };
    let inferred = if should_infer {
        infer_lake_path_metadata(session_ctx, state, config, &format, path).await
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
        && find_option_ci(&options, &["replaceOn", "replace_on"]).is_some()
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
        op,
        sink_mode,
        &target_schema,
        &raw_input_schema,
        source_alias,
        true,
        &options,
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
        prepare_delta_selective_overwrite_input(
            op,
            state,
            input,
            target_columns,
            &inferred_props,
            &inferred_parts,
            &raw_input_schema,
            &mut sink_mode,
            merge_schema,
            &replace_on_originals,
        )
        .await?
    } else if target.is_path()
        && let Some(target_columns) = inferred_cols.as_deref()
        && !overwrite_schema
        && target_columns
            .iter()
            .any(|c| c.generated_always_as.is_some())
    {
        let (aligned, _) = align_delta_save_as_table_input(
            op,
            input,
            target_columns,
            merge_schema,
            has_selective_overwrite,
            &replace_on_originals,
        )
        .await?;
        aligned
    } else if let Some(target_columns) = inferred_cols.as_deref()
        && (!target.is_path() || has_selective_overwrite)
    {
        align_delta_path_input_case_insensitive(input, target_columns, &replace_on_originals)?
    } else {
        input
    };
    let input = if target.is_path() || !path.is_empty() {
        enforce_delta_write_constraints(
            op,
            state,
            input,
            &format,
            path,
            &sink_mode,
            &[],
            &options,
            &partition_by,
            None,
        )
        .await?
    } else {
        input
    };
    let write_cluster_by = parse_cluster_by_identifiers(&clustering_columns)?;
    build_streaming_writer_with_cluster(
        session_ctx,
        state,
        config,
        input,
        format,
        path.to_string(),
        sink_mode,
        Vec::new(),
        options,
        partition_by,
        None,
        false,
        write_cluster_by,
    )
    .await
}

async fn resolve_insert_overwrite_mode(
    op: &PlanningOperation,
    overwrite: bool,
    replace_condition: Option<(
        Option<&ExpressionFragment>,
        Option<&str>,
        Option<&datafusion_expr::Expr>,
    )>,
    resolved_partitions: &ResolvedInsertPartitions,
    target_schema: &Arc<arrow_schema::Schema>,
) -> datafusion_common::Result<SinkMode> {
    if let Some((cond_frag_opt, cond_src, resolved_opt)) = replace_condition {
        let resolved = if let Some(df_expr) = resolved_opt {
            df_expr.clone()
        } else if let Some(cond_frag) = cond_frag_opt {
            let (expr, is_volatile) = crate::services::dml::resolve_row_level_expr_fragment(
                op,
                cond_frag,
                None,
                target_schema,
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            if is_volatile {
                return Err(DataFusionError::Plan(
                    "Non-deterministic expressions are not allowed in OVERWRITE conditions"
                        .to_string(),
                ));
            }
            expr
        } else {
            return Err(DataFusionError::Plan(
                "missing OVERWRITE condition expression".to_string(),
            ));
        };
        return Ok(SinkMode::OverwriteIf {
            condition: Box::new(ExprWithSource::new(resolved, cond_src.map(str::to_string))),
        });
    }
    if !overwrite {
        return Ok(SinkMode::Append);
    }
    if op.config.dynamic_partition_overwrite {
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
    op: &PlanningOperation,
    task_ctx: &Arc<TaskContext>,
    input: Arc<dyn ExecutionPlan>,
    action: WriteAction,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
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
            let format = definition
                .file_format
                .as_deref()
                .unwrap_or(&config.default_table_file_format)
                .to_ascii_lowercase();
            let manager = task_ctx.extension::<CatalogManager>()?;
            if let Some(delta_path) = manager
                .delta_table_path(&table)
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?
            {
                let sink_mode = match definition.mode {
                    CreateTableMode::Create => SinkMode::ErrorIfExists,
                    CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
                    CreateTableMode::Replace | CreateTableMode::CreateOrReplace => {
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
                    definition.partition_by,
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
            let mut partition_by = definition.partition_by;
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
            let cluster_by = definition.cluster_by;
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
            let table_parts = table;
            let manager = task_ctx.extension::<CatalogManager>()?;
            if definition.mode == CreateTableMode::CreateIfNotExists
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
                    || has_path_or_location(definition.location.as_deref(), &ctas_options),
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
                        mode: SaveMode::Overwrite,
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
            let table_parts = table;
            let overwrite = matches!(
                &mode,
                NativeInsertMode::InsertByPosition { overwrite: true }
                    | NativeInsertMode::InsertByName { overwrite: true }
                    | NativeInsertMode::InsertByColumns {
                        overwrite: true,
                        ..
                    }
            );
            let replace_condition = match &mode {
                NativeInsertMode::Replace {
                    condition,
                    source,
                    resolved,
                } => Some((condition.as_deref(), source.as_deref(), resolved.as_deref())),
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
                    let pre_replace_on = if let NativeInsertMode::ReplaceOn {
                        condition,
                        source,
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
                                op,
                                condition,
                                source.as_deref(),
                                target_alias.as_deref(),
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
                            op,
                            &partition,
                            &format,
                            &target_columns,
                            &part_by,
                            false,
                        )
                        .await?;
                        let (input, target_columns) = if format.eq_ignore_ascii_case("delta")
                            && let NativeInsertMode::ReplaceUsing { columns, by_name } = &mode
                        {
                            let rm_ctx =
                                crate::services::replace_matching::ReplaceMatchingContext {
                                    session_ctx,
                                    state: &state,
                                    config,
                                    target_columns: &target_columns,
                                    table_properties: &props,
                                    partition_by: &part_by,
                                    columns,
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
                            op,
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
                    } else if let NativeInsertMode::ReplaceUsing { columns, by_name } = &mode {
                        if !format.eq_ignore_ascii_case("delta") {
                            return Err(DataFusionError::Plan(
                                "REPLACE USING requires a Delta table".to_string(),
                            ));
                        }
                        let source_keys = if *by_name {
                            crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                                columns,
                                raw_input_schema.as_ref(),
                                aligned_input.schema().as_ref(),
                                config.case_sensitive,
                            )?
                        } else {
                            Vec::new()
                        };
                        SinkMode::OverwriteUsing {
                            columns: columns.clone(),
                            case_sensitive: config.case_sensitive,
                            source_keys,
                        }
                    } else {
                        resolve_insert_overwrite_mode(
                            op,
                            overwrite,
                            replace_condition,
                            &resolved_parts,
                            &target_schema,
                        )
                        .await?
                    };
                    let aligned_input = enforce_delta_write_constraints(
                        op,
                        &state,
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
            let pre_replace_on = if let NativeInsertMode::ReplaceOn {
                condition,
                source,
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
                        op,
                        condition,
                        source.as_deref(),
                        target_alias.as_deref(),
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
                op,
                &partition,
                &format,
                &target_columns,
                &partition_by,
                is_listing_table,
            )
            .await?;
            let (input, target_columns) = if format.eq_ignore_ascii_case("delta")
                && let NativeInsertMode::ReplaceUsing { columns, by_name } = &mode
            {
                let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
                    session_ctx,
                    state: &state,
                    config,
                    target_columns: &target_columns,
                    table_properties: &table_props,
                    partition_by: &partition_by,
                    columns,
                    by_name: *by_name,
                    sql_insert: true,
                    merge_schema: false,
                };
                crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
            } else {
                (input, target_columns)
            };
            let (aligned_input, identity_to_track) = align_input_to_table_columns(
                op,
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
            } else if let NativeInsertMode::ReplaceUsing { columns, by_name } = &mode {
                if !format.eq_ignore_ascii_case("delta") {
                    return Err(DataFusionError::Plan(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                let source_keys = if *by_name {
                    crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                        columns,
                        raw_input_schema.as_ref(),
                        aligned_input.schema().as_ref(),
                        config.case_sensitive,
                    )?
                } else {
                    Vec::new()
                };
                (
                    SinkMode::OverwriteUsing {
                        columns: columns.clone(),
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
                    op,
                    overwrite,
                    replace_condition,
                    &resolved_parts,
                    &target_schema,
                )
                .await?;
                (sm, Vec::new())
            };
            let aligned_input = enforce_delta_write_constraints(
                op,
                &state,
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
            let partition_by = write.partitioning_columns;
            let sink_mode = save_mode_to_sink_mode(write.mode.as_ref());
            let source_alias = write.source_alias;
            match &write.save_type {
                NativeSaveType::Path(path_arg) => {
                    let format = write
                        .source
                        .as_deref()
                        .unwrap_or(&config.default_table_file_format)
                        .to_ascii_lowercase();
                    prepare_and_build_path_or_sink_write(
                        op,
                        &state,
                        input,
                        format,
                        PathOrSinkTarget::Path(path_arg.as_str()),
                        sink_mode,
                        source_alias.as_deref(),
                        partition_by,
                        write.options,
                        write.clustering_columns,
                    )
                    .await
                }
                NativeSaveType::Table { table, save_method } => {
                    let table_parts = table.clone();
                    if let [format_part, path_part] = table_parts.as_slice() {
                        let format = format_part.to_ascii_lowercase();
                        if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                            && registry.get_data_source(&format).is_ok()
                        {
                            let is_insert = matches!(save_method, TableSaveMethodCmd::InsertInto);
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
                                    op,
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
                                        op,
                                        pre_input,
                                        &effective_cols,
                                        &NativeInsertMode::InsertByPosition { overwrite: false },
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
                                            op,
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
                                op,
                                &state,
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
                        TableSaveMethodCmd::InsertInto => {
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
                                    op,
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
                                op,
                                input,
                                &target_columns,
                                &NativeInsertMode::InsertByPosition { overwrite: false },
                                &empty_parts,
                                &format,
                                config.case_sensitive,
                                config.ansi_mode,
                                &config.session_timezone,
                                &replace_on_originals,
                            )
                            .await?;
                            let aligned = enforce_delta_write_constraints(
                                op,
                                &state,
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
                        TableSaveMethodCmd::SaveAsTable => {
                            let existing_table = manager.get_table(&table_parts).await.ok();
                            if matches!(write.mode, Some(SaveMode::IgnoreIfExists))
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
                            if matches!(write.mode, Some(SaveMode::Overwrite))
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
                                            op,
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
                                        op,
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
                                    op,
                                    &state,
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
                            let create_mode =
                                match write.mode.as_ref().unwrap_or(&SaveMode::ErrorIfExists) {
                                    SaveMode::Overwrite => CreateTableMode::CreateOrReplace,
                                    SaveMode::IgnoreIfExists | SaveMode::Append => {
                                        CreateTableMode::CreateIfNotExists
                                    }
                                    SaveMode::ErrorIfExists => CreateTableMode::Create,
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
                                        mode: SaveMode::Overwrite,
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
                            let input = if matches!(write.mode, Some(SaveMode::Append))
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
                                    op,
                                    input,
                                    &target_cols,
                                    &NativeInsertMode::InsertByName { overwrite: false },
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
                                op,
                                &state,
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
                NativeSaveType::Sink => {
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
                    prepare_and_build_path_or_sink_write(
                        op,
                        &state,
                        input,
                        format,
                        PathOrSinkTarget::Sink(path.as_str()),
                        sink_mode,
                        source_alias.as_deref(),
                        partition_by,
                        write.options,
                        write.clustering_columns,
                    )
                    .await
                }
            }
        }
        WriteAction::WriteTo(write_to) => {
            let table_parts = write_to.table.clone();
            let partition_by = write_to.partitioning_columns;
            let source_alias = write_to.source_alias;
            if let [format_part, path_part] = table_parts.as_slice() {
                let format = format_part.to_ascii_lowercase();
                if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                    && registry.get_data_source(&format).is_ok()
                {
                    let (base_sink_mode, explicit_cond) = match &write_to.mode {
                        NativeWriteToMode::Append => (SinkMode::Append, None),
                        NativeWriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        NativeWriteToMode::Create => (SinkMode::ErrorIfExists, None),
                        NativeWriteToMode::Overwrite {
                            condition,
                            resolved,
                        } => (
                            SinkMode::Overwrite,
                            Some((condition.as_deref(), resolved.as_deref())),
                        ),
                        _ => (SinkMode::Overwrite, None),
                    };
                    let target_schema = input.schema();
                    let (sink_mode, _) = resolve_effective_overwrite_mode(
                        op,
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
                NativeWriteToMode::Create
                | NativeWriteToMode::CreateOrReplace
                | NativeWriteToMode::Replace => {
                    let create_mode = match write_to.mode {
                        NativeWriteToMode::Create => CreateTableMode::Create,
                        NativeWriteToMode::Replace => CreateTableMode::Replace,
                        NativeWriteToMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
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
                                mode: SaveMode::Overwrite,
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
                                NativeWriteToMode::Create => SinkMode::Append,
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
                NativeWriteToMode::Append
                | NativeWriteToMode::OverwritePartitions
                | NativeWriteToMode::Overwrite { .. } => {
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
                        NativeWriteToMode::Append => (SinkMode::Append, None),
                        NativeWriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        NativeWriteToMode::Overwrite {
                            condition,
                            resolved,
                        } => (
                            SinkMode::Overwrite,
                            Some((condition.as_deref(), resolved.as_deref())),
                        ),
                        _ => unreachable!(),
                    };
                    let (sink_mode, replace_on_originals) = resolve_effective_overwrite_mode(
                        op,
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
                            op,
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
                            op,
                            input,
                            &target_columns,
                            &NativeInsertMode::InsertByName { overwrite: false },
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
                            op,
                            Arc::clone(&input),
                            &target_columns,
                            &NativeInsertMode::InsertByName { overwrite: false },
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
                                    op,
                                    input,
                                    &target_columns,
                                    &NativeInsertMode::InsertByPosition { overwrite: false },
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
                        op,
                        &state,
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
    partition: &[(String, Option<ExpressionFragment>)],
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

async fn eval_static_partition_scalar_fragment(
    op: &PlanningOperation,
    fragment: &ExpressionFragment,
    target_field: &arrow_schema::Field,
    is_listing: bool,
) -> datafusion_common::Result<ScalarValue> {
    let session_ctx = &op.context;
    let config = &op.config;
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let roots = graph
        .import_expression_fragment(fragment, &[], None)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let Some(&root_id) = roots.first() else {
        return Err(DataFusionError::Plan(format!(
            "static partition {} requires a literal",
            target_field.name()
        )));
    };
    let root_expr = graph
        .expression(root_id)
        .ok_or_else(|| DataFusionError::Plan("missing static partition expression".to_string()))?
        .clone();
    let adjusted_root = match &root_expr.kind {
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            let effective_kind = match kind {
                TemporalLiteralKind::TimestampDefault
                    if graph
                        .symbols()
                        .get(*value)
                        .is_some_and(has_explicit_timezone_suffix) =>
                {
                    TemporalLiteralKind::TimestampLtz
                }
                other => *other,
            };
            if effective_kind != *kind {
                let value_sym = *value;
                let mut updated = root_expr;
                updated.kind = ExpressionKind::UnresolvedTemporal {
                    kind: effective_kind,
                    value: value_sym,
                };
                graph
                    .add_expression(updated)
                    .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?
            } else {
                root_id
            }
        }
        ExpressionKind::Literal(_) => root_id,
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } if graph
            .expression(*expression)
            .is_some_and(|child| matches!(child.kind, ExpressionKind::Literal(_))) =>
        {
            root_id
        }
        ExpressionKind::FunctionCall(fc)
            if fc.arguments.len() == 1
                && graph
                    .expression(fc.arguments[0].expression)
                    .is_some_and(|child| matches!(child.kind, ExpressionKind::Literal(_)))
                && fc
                    .function
                    .as_pending()
                    .and_then(|syntax| match syntax.name.as_slice() {
                        [sym] => graph.symbols().get(*sym),
                        _ => None,
                    })
                    .is_some_and(|name| matches!(name, "+" | "-")) =>
        {
            root_id
        }
        _ => {
            return Err(DataFusionError::Plan(format!(
                "static partition {} requires a literal",
                target_field.name()
            )));
        }
    };

    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut strict_op = op.child_with_pinned_resources();
    strict_op.config.ansi_mode = true;

    let utf8_ty = graph
        .add_data_type(sail_plan_core::graph::DataType::Utf8)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let cast_to_utf8 = graph
        .add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: adjusted_root,
                target_type: utf8_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let utf8_frag = graph
        .extract_expression_fragment(&[cast_to_utf8], None, Vec::new())
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let (df_str_expr, _) = crate::services::dml::resolve_row_level_expr_fragment(
        &strict_op,
        &utf8_frag,
        None,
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

    let mut target_graph = PlanGraph::from_empty(strict_op.plan_context(), false, Origin::none());
    let target_ty =
        crate::services::dml::import_arrow_data_type(&mut target_graph, target_field.data_type())
            .map_err(|e| {
            DataFusionError::Plan(format!(
                "unsupported static partition column type: {} ({e})",
                target_field.data_type()
            ))
        })?;
    let lit_utf8_ty = target_graph
        .add_data_type(sail_plan_core::graph::DataType::Utf8)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let text_sym = target_graph
        .intern_symbol(&text)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let text_val = target_graph
        .add_value(Value::Utf8(text_sym))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let lit_expr = target_graph
        .add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: lit_utf8_ty,
                value: Some(text_val),
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let cast_to_target = target_graph
        .add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: lit_expr,
                target_type: target_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let target_frag = target_graph
        .extract_expression_fragment(&[cast_to_target], None, Vec::new())
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let (df_target_expr, _) = crate::services::dml::resolve_row_level_expr_fragment(
        &strict_op,
        &target_frag,
        None,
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

#[expect(clippy::too_many_arguments)]
async fn enforce_delta_write_constraints(
    op: &PlanningOperation,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: &str,
    path: &str,
    sink_mode: &SinkMode,
    table_props: &[(String, String)],
    options: &[(String, String)],
    partition_by: &[CatalogPartitionField],
    lakehouse_table: Option<LakehouseExecutionContext>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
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
        (
            Vec::new(),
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
        op,
        raw_constraints,
        &check_schema,
        &effective_parts,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let filtered = crate::services::dml::apply_delta_check_constraints_physical(
        op,
        state,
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

fn resolve_clone_temporal_target_from_graph(
    op: &PlanningOperation,
    graph: &PlanGraph,
    temporal: Option<&CommandTemporal>,
) -> PlanServiceResult<(Option<i64>, Option<String>)> {
    let Some(temporal) = temporal else {
        return Ok((None, None));
    };
    let context = &op.context;
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    match temporal {
        CommandTemporal::Version { value } => {
            let df_expr = build_datafusion_expression(
                graph,
                *value,
                &empty_schema,
                op.kernels.as_ref(),
                &op.registry,
            )?
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(
                    "Invalid time travel spec: unable to lower version expression".to_string(),
                )
            })?;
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
        CommandTemporal::Timestamp { value } => {
            let df_expr = build_datafusion_expression(
                graph,
                *value,
                &empty_schema,
                op.kernels.as_ref(),
                &op.registry,
            )?
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(
                    "[DELTA_TIMESTAMP_INVALID] Unable to lower timestamp expression.".to_string(),
                )
            })?;
            let df_schema = datafusion_common::DFSchema::empty();
            let raw_phys = context.state().create_physical_expr(df_expr, &df_schema)?;
            // Use Spark LTZ try_cast for DST gaps and overlaps even when the default is NTZ.
            let tz: Arc<str> = Arc::from(op.config.session_timezone.as_str());
            let target_field = arrow_schema::Field::new(
                "ts",
                arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(tz)),
                true,
            );
            let cast_phys = build_physical_cast(
                raw_phys,
                &target_field,
                true,
                op.config.ansi_mode,
                &op.config.session_timezone,
                empty_schema.as_ref(),
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let one_row = RecordBatch::try_new_with_options(
                empty_schema,
                vec![],
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
            )
            .map_err(DataFusionError::from)?;
            let cv = cast_phys.evaluate(&one_row)?;
            let scalar = match cv {
                datafusion_expr::ColumnarValue::Scalar(s) => s,
                datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
                    ScalarValue::try_from_array(&arr, 0)?
                }
                _ => ScalarValue::Null,
            };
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

async fn validate_delta_add_check_constraint_stage1(
    context: &SessionContext,
    config: &ServicePlanConfig,
    graph: &PlanGraph,
    table_parts: &[String],
    if_exists: bool,
    name: &str,
    expression: ExpressionId,
    source: Option<&str>,
) -> PlanServiceResult<Option<Arc<arrow_schema::Schema>>> {
    if name.eq_ignore_ascii_case("__CHAR_VARCHAR_STRING_LENGTH_CHECK__") {
        return Err(PlanServiceError::InvalidInput(
            "Cannot use reserved constraint name `__CHAR_VARCHAR_STRING_LENGTH_CHECK__`"
                .to_string(),
        ));
    }
    let manager = context.extension::<CatalogManager>()?;
    let status = match manager.get_table(table_parts).await {
        Ok(status) => status,
        Err(sail_catalog::error::CatalogError::NotFound(_, _)) if if_exists => {
            return Ok(None);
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
    if source.is_none() {
        return Err(PlanServiceError::InvalidInput(format!(
            "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
        )));
    }
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts).await;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(format)?;
    let probe_source_info = SourceInfo {
        paths: vec![location.to_string()],
        lakehouse_table,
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
        .any(|c| crate::services::dml::delta_constraint_names_equal(&c.name, name))
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_CONSTRAINT_ALREADY_EXISTS] Delta constraint `{name}` already exists"
        )));
    }
    let live_schema = match lake_source
        .infer_metadata(&context.state(), probe_source_info)
        .await
    {
        Ok(meta) => meta.schema,
        Err(_) => Arc::new(arrow_schema::Schema::new(
            columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
        )),
    };
    let table_columns: Vec<String> = live_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    crate::services::dml::validate_check_graph_expr(
        context,
        graph,
        expression,
        name,
        &table_columns,
        &[],
        config.case_sensitive,
    )?;
    Ok(Some(live_schema))
}

async fn finalize_delta_add_check_constraint(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command: &Command,
    table_parts: &[String],
    if_exists: bool,
    name: String,
    expression: ExpressionId,
    source: Option<String>,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let context = &op.context;
    let config = &op.config;
    let manager = context.extension::<CatalogManager>()?;
    let status = manager.get_table(table_parts).await?;
    let TableKind::Table {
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
    let Some(location) = location.as_deref() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Delta table `{}` does not have a storage location",
            table_parts.join(".")
        )));
    };
    let expression_source = source.ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
        ))
    })?;
    let rel_schema = command.expression_target_schema.as_ref().ok_or_else(|| {
        PlanServiceError::InvalidInput(
            "missing target schema for ALTER TABLE ADD CONSTRAINT".to_string(),
        )
    })?;
    let live_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        rel_schema,
    )?);
    let resolved_expr = build_datafusion_expression(
        graph,
        expression,
        &live_schema,
        op.kernels.as_ref(),
        &op.registry,
    )?
    .ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] Unable to lower CHECK constraint `{name}`"
        ))
    })?;
    crate::services::dml::validate_resolved_delta_check_df_expr(
        &name,
        &expression_source,
        &resolved_expr,
        &live_schema,
    )?;
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts).await;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(format)?;
    let probe_source_info = SourceInfo {
        paths: vec![location.to_string()],
        lakehouse_table,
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
    let validated_version = lake_source
        .current_table_version(&context.state(), probe_source_info.clone())
        .await
        .ok()
        .flatten();
    let raise_msg = format!(
        "[DELTA_NEW_CHECK_CONSTRAINT_VIOLATION] CHECK constraint `{name}` (expression: {expression_source}) would be violated by existing data."
    );
    let raise_frag =
        crate::services::dml::build_raise_error_fragment(op.plan_context(), &raise_msg)?;
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let (validation_error_expr, _) = crate::services::dml::resolve_row_level_expr_fragment(
        op,
        &raise_frag,
        None,
        &empty_schema,
        None,
        None,
    )
    .await?;
    let catalog_command = CatalogCommand::AlterTable {
        table: table_parts.to_vec(),
        if_exists,
        options: AlterTableOptions::AddCheckConstraint {
            name,
            expression: expression_source,
            validated_version,
        },
    };
    let output_schema = Arc::new(arrow_schema::Schema::empty());
    Ok(Arc::new(DeltaAddCheckConstraintBuilder {
        lake_source,
        source_info: probe_source_info,
        table_name: table_parts
            .last()
            .cloned()
            .unwrap_or_else(|| "t".to_string()),
        resolved_expr,
        validation_error_expr,
        command: catalog_command,
        output_schema,
    }))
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
    op: &PlanningOperation,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    mode: &NativeInsertMode,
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
        NativeInsertMode::InsertByPosition { .. }
        | NativeInsertMode::ReplaceUsing { by_name: false, .. }
        | NativeInsertMode::ReplaceOn { by_name: false, .. } => {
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
                        eval_omitted_column_physical_expr(op, target, input_schema.as_ref()).await?
                    };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        NativeInsertMode::InsertByName { .. }
        | NativeInsertMode::ReplaceUsing { by_name: true, .. }
        | NativeInsertMode::ReplaceOn { by_name: true, .. } => {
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
                        NativeInsertMode::ReplaceUsing { by_name: true, .. }
                            | NativeInsertMode::ReplaceOn { by_name: true, .. }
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
                            eval_omitted_column_physical_expr(op, target, input_schema.as_ref())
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
        NativeInsertMode::InsertByColumns { columns, .. } => {
            if input_fields.len() != columns.len() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    columns.len()
                )));
            }
            let mut seen_col_names: Vec<&str> = Vec::with_capacity(columns.len());
            for col in columns {
                let name = col.as_str();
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
                    .position(|c| names_equal(c.as_str(), &target.name));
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
                    .position(|c| names_equal(c.as_str(), &target.name));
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
                            eval_omitted_column_physical_expr(op, target, input_schema.as_ref())
                                .await?
                        }
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        NativeInsertMode::Replace { .. } => {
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
        op,
        projected,
        target_columns,
        &user_gen_exprs.keys().copied().collect(),
        &target_meta_schema,
    )
    .await?;
    Ok((final_plan, identity_columns_to_track))
}

async fn eval_omitted_column_physical_expr(
    op: &PlanningOperation,
    target: &TableColumnStatus,
    input_schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    let session_ctx = &op.context;
    let config = &op.config;
    if let Some(default_val) =
        ColumnFeatures::from_metadata_map(&target.metadata).current_default_value()?
    {
        return Ok(Arc::new(Literal::new(default_val)));
    }
    if let Some(default_sql) = target.default.as_deref() {
        let frontend = op
            .require_sql_frontend()
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        let mut child_catalog = op.catalog_state.clone();
        let frag = frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut child_catalog)
            .map_err(|e| DataFusionError::Plan(format!("invalid default expression: {e}")))?;
        let empty_schema = Arc::new(arrow_schema::Schema::empty());
        let (df_expr, _) = crate::services::dml::resolve_row_level_expr_fragment(
            op,
            &frag,
            Some(child_catalog),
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
    op: &PlanningOperation,
    projected: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    user_provided_gen_indices: &std::collections::HashSet<usize>,
    target_meta_schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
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
        let frontend = op
            .require_sql_frontend()
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        let mut child_catalog = op.catalog_state.clone();
        let frag = frontend
            .translate_sql_expr(gen_sql, op.plan_context(), &mut child_catalog)
            .map_err(|e| DataFusionError::Plan(format!("invalid generation expression: {e}")))?;
        let (df_expr, _) = crate::services::dml::resolve_row_level_expr_fragment(
            op,
            &frag,
            Some(child_catalog),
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
            let raise_frag =
                crate::services::dml::build_raise_error_fragment(op.plan_context(), &msg)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let (raise_df, _) = crate::services::dml::resolve_row_level_expr_fragment(
                op,
                &raise_frag,
                None,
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

#[expect(clippy::too_many_arguments)]
async fn prepare_delta_selective_overwrite_input(
    op: &PlanningOperation,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    table_properties: &[(String, String)],
    partition_by: &[CatalogPartitionField],
    raw_input_schema: &Arc<arrow_schema::Schema>,
    sink_mode: &mut SinkMode,
    merge_schema: bool,
    replace_on_originals: &[(usize, String)],
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
    let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } = &*sink_mode
    {
        let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
            session_ctx,
            state,
            config,
            target_columns,
            table_properties,
            partition_by,
            columns,
            by_name: true,
            sql_insert: false,
            merge_schema,
        };
        crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, target_columns.to_vec())
    };
    let (aligned, _) = align_delta_save_as_table_input(
        op,
        pre_input,
        &effective_cols,
        merge_schema,
        true,
        replace_on_originals,
    )
    .await?;
    if let SinkMode::OverwriteUsing {
        columns,
        case_sensitive,
        source_keys,
    } = sink_mode
    {
        *source_keys =
            crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                columns,
                raw_input_schema.as_ref(),
                aligned.schema().as_ref(),
                *case_sensitive,
            )?;
    }
    Ok(aligned)
}

async fn align_delta_save_as_table_input(
    op: &PlanningOperation,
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
            eval_omitted_column_physical_expr(op, target, input_schema.as_ref()).await?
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
        op,
        projected,
        target_columns,
        &user_provided_gen_indices,
        &out_meta_schema,
    )
    .await?;
    Ok((final_plan, identity_columns_to_track))
}

pub(crate) fn resolve_truncate_partition_scalar_from_graph(
    op: &PlanningOperation,
    graph: &PlanGraph,
    value_expr: ExpressionId,
    field: &arrow_schema::Field,
    is_listing: bool,
) -> PlanServiceResult<ScalarValue> {
    let context = &op.context;
    let config = &op.config;
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let df_expr = build_datafusion_expression(
        graph,
        value_expr,
        &empty_schema,
        op.kernels.as_ref(),
        &op.registry,
    )?
    .ok_or_else(|| {
        PlanServiceError::InvalidInput("unable to lower truncate partition expression".to_string())
    })?;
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

fn resolve_file_truncate_partition_from_graph(
    op: &PlanningOperation,
    graph: &PlanGraph,
    table_name: &str,
    columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    properties: &[(String, String)],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<Vec<(String, Option<String>)>> {
    let config = &op.config;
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
        let req_name = name.as_str();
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
        let scalar =
            resolve_truncate_partition_scalar_from_graph(op, graph, *value_expr, &field, true)?;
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
    table_parts: &[String],
) -> Vec<TableColumnStatus> {
    let state = session_ctx.state();
    if let [format_part, path_part] = table_parts {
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
    let Ok((status, effective_table_parts, _)) =
        resolve_writable_table_or_lake_relation(session_ctx, manager.as_ref(), table_parts, true)
            .await
    else {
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
                let lakehouse_table = resolve_write_lakehouse_table(
                    session_ctx,
                    manager.as_ref(),
                    &effective_table_parts,
                )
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
    fn requires_driver_handle(&self) -> bool {
        true
    }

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
    columns: &[String],
) -> datafusion_common::Result<Option<Vec<Vec<String>>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let parsed = columns
        .iter()
        .map(|ident| {
            parse_multipart_identifier(ident).map_err(|e| DataFusionError::Plan(e.to_string()))
        })
        .collect::<datafusion_common::Result<Vec<Vec<String>>>>()?;
    Ok(Some(parsed))
}

fn save_mode_to_sink_mode(mode: Option<&SaveMode>) -> SinkMode {
    match mode.unwrap_or(&SaveMode::ErrorIfExists) {
        SaveMode::Append => SinkMode::Append,
        SaveMode::Overwrite => SinkMode::Overwrite,
        SaveMode::ErrorIfExists => SinkMode::ErrorIfExists,
        SaveMode::IgnoreIfExists => SinkMode::IgnoreIfExists,
    }
}

fn convert_snapshot_reference_op_cmd(
    graph: &PlanGraph,
    op: SnapshotReferenceOpCmd,
) -> PlanServiceResult<SnapshotReferenceOperation> {
    let conv_type = |t: SnapshotReferenceTypeCmd| match t {
        SnapshotReferenceTypeCmd::Branch => SnapshotReferenceType::Branch,
        SnapshotReferenceTypeCmd::Tag => SnapshotReferenceType::Tag,
    };
    match op {
        SnapshotReferenceOpCmd::Create {
            name,
            reference_type,
            mode,
            snapshot_id,
            max_ref_age_ms,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
        } => Ok(SnapshotReferenceOperation::Create {
            name: sym_str(graph, name)?,
            kind: conv_type(reference_type),
            mode: match mode {
                SnapshotReferenceCreateModeCmd::Create => SnapshotReferenceCreateMode::Create,
                SnapshotReferenceCreateModeCmd::CreateIfNotExists => {
                    SnapshotReferenceCreateMode::CreateIfNotExists
                }
                SnapshotReferenceCreateModeCmd::CreateOrReplace => {
                    SnapshotReferenceCreateMode::CreateOrReplace
                }
                SnapshotReferenceCreateModeCmd::Replace => SnapshotReferenceCreateMode::Replace,
            },
            snapshot_id,
            max_ref_age_ms,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
        }),
        SnapshotReferenceOpCmd::Drop {
            name,
            reference_type,
            if_exists,
        } => Ok(SnapshotReferenceOperation::Drop {
            name: sym_str(graph, name)?,
            kind: conv_type(reference_type),
            if_exists,
        }),
    }
}

fn convert_column_position_cmd(
    graph: &PlanGraph,
    pos: ColumnPositionCmd,
) -> PlanServiceResult<ColumnPosition> {
    match pos {
        ColumnPositionCmd::First => Ok(ColumnPosition::First),
        ColumnPositionCmd::After(sym) => Ok(ColumnPosition::After(sym_str(graph, sym)?)),
    }
}

fn convert_alter_table_op_cmd(
    graph: &PlanGraph,
    operation: &AlterTableOpCmd,
    case_sensitive: bool,
) -> PlanServiceResult<AlterTableOptions> {
    match operation {
        AlterTableOpCmd::AlterSnapshotReference { operation } => {
            Ok(AlterTableOptions::AlterSnapshotReference {
                operation: convert_snapshot_reference_op_cmd(graph, *operation)?,
            })
        }
        AlterTableOpCmd::AlterIdentifierFields { names, drop } => {
            let mapped = names
                .iter()
                .map(|n| sym_vec(graph, n))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            Ok(AlterTableOptions::AlterIdentifierFields {
                names: mapped,
                drop: *drop,
            })
        }
        AlterTableOpCmd::AlterPartitionSpec { add, drop } => {
            let add_field = add
                .as_ref()
                .map(|(transform, name)| {
                    let field = convert_partition_transform_cmd(graph, transform)?;
                    Ok::<_, PlanServiceError>((field, sym_opt(graph, *name)?))
                })
                .transpose()?;
            let drop_field = drop
                .as_ref()
                .map(|transform| convert_partition_transform_cmd(graph, transform))
                .transpose()?;
            Ok(AlterTableOptions::AlterPartitionSpec {
                add: add_field,
                drop: drop_field,
            })
        }
        AlterTableOpCmd::SetWriteOrder {
            order,
            distribution,
        } => {
            let mut sort_fields = Vec::with_capacity(order.len());
            for item in order {
                let field = convert_partition_transform_cmd(graph, &item.field)?;
                sort_fields.push(sail_common_datafusion::catalog::CatalogSortField {
                    field,
                    ascending: item.ascending,
                    nulls_first: item.nulls_first,
                });
            }
            Ok(AlterTableOptions::SetWriteOrder {
                order: sort_fields,
                distribution: sym_opt(graph, *distribution)?,
                case_sensitive,
            })
        }
        AlterTableOpCmd::SetLocation { location } => Ok(AlterTableOptions::SetLocation {
            location: normalize_table_location_url(&sym_str(graph, *location)?)?,
        }),
        AlterTableOpCmd::ReplaceColumns { columns } => {
            let mut fields = Vec::with_capacity(columns.len());
            for col in columns {
                let ColumnChangeCmd::Add {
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
                let path_strs = sym_vec(graph, path)?;
                let name = path_strs.last().cloned().ok_or_else(|| {
                    PlanServiceError::InvalidInput(
                        "empty column name in REPLACE COLUMNS".to_string(),
                    )
                })?;
                let arrow_dt = data_type_to_arrow(graph.symbols(), graph.data_types(), *data_type)?;
                let mut field_meta = metadata_to_arrow(graph.symbols(), metadata)?;
                if let Some(c) = sym_opt(graph, *comment)? {
                    field_meta.insert("comment".to_string(), c);
                }
                fields.push(Arc::new(
                    arrow_schema::Field::new(name, arrow_dt, *nullable).with_metadata(field_meta),
                ));
            }
            Ok(AlterTableOptions::ReplaceColumns {
                fields: fields.into(),
                case_sensitive,
            })
        }
        AlterTableOpCmd::AlterColumns { changes } => {
            let mut mapped = Vec::with_capacity(changes.len());
            for change in changes {
                let converted = match change {
                    ColumnChangeCmd::Add {
                        path,
                        data_type,
                        metadata,
                        nullable,
                        comment,
                        default_sql,
                        position,
                    } => {
                        let arrow_dt =
                            data_type_to_arrow(graph.symbols(), graph.data_types(), *data_type)?;
                        let arrow_meta = metadata_to_arrow(graph.symbols(), metadata)?;
                        let btree_meta: std::collections::BTreeMap<String, String> =
                            arrow_meta.into_iter().collect();
                        ColumnChange::Add {
                            path: sym_vec(graph, path)?,
                            data_type: arrow_dt,
                            metadata: btree_meta,
                            nullable: *nullable,
                            comment: sym_opt(graph, *comment)?,
                            default: sym_opt(graph, *default_sql)?,
                            position: position
                                .map(|p| convert_column_position_cmd(graph, p))
                                .transpose()?,
                        }
                    }
                    ColumnChangeCmd::Drop { path, if_exists } => ColumnChange::Drop {
                        path: sym_vec(graph, path)?,
                        if_exists: *if_exists,
                    },
                    ColumnChangeCmd::Rename { path, new_name } => ColumnChange::Rename {
                        path: sym_vec(graph, path)?,
                        name: sym_str(graph, *new_name)?,
                    },
                    ColumnChangeCmd::UpdateComment { path, comment } => ColumnChange::Comment {
                        path: sym_vec(graph, path)?,
                        comment: sym_opt(graph, *comment)?,
                    },
                    ColumnChangeCmd::UpdateNullability { path, nullable } => {
                        ColumnChange::Nullability {
                            path: sym_vec(graph, path)?,
                            nullable: *nullable,
                        }
                    }
                    ColumnChangeCmd::UpdatePosition { path, position } => ColumnChange::Position {
                        path: sym_vec(graph, path)?,
                        position: convert_column_position_cmd(graph, *position)?,
                    },
                    ColumnChangeCmd::UpdateType { .. } | ColumnChangeCmd::UpdateDefault { .. } => {
                        return Err(PlanServiceError::Unsupported(
                            "column type or default change inside ALTER COLUMNS".to_string(),
                        ));
                    }
                };
                mapped.push(converted);
            }
            Ok(AlterTableOptions::AlterColumns {
                changes: mapped,
                case_sensitive,
            })
        }
        AlterTableOpCmd::SetTableProperties { properties } => {
            Ok(AlterTableOptions::SetTableProperties {
                properties: cmd_options(graph, properties)?,
            })
        }
        AlterTableOpCmd::UnsetTableProperties { keys, if_exists } => {
            Ok(AlterTableOptions::UnsetTableProperties {
                keys: sym_vec(graph, keys)?,
                if_exists: *if_exists,
            })
        }
        AlterTableOpCmd::AlterColumnType {
            name,
            data_type,
            metadata,
        } => {
            let arrow_dt = data_type_to_arrow(graph.symbols(), graph.data_types(), *data_type)?;
            let arrow_meta = metadata_to_arrow(graph.symbols(), metadata)?;
            let metadata_pairs: Vec<(String, String)> = arrow_meta.into_iter().collect();
            Ok(AlterTableOptions::AlterColumnType {
                name: sym_vec(graph, name)?,
                data_type: arrow_dt,
                metadata: metadata_pairs,
                case_sensitive,
            })
        }
        AlterTableOpCmd::AlterColumnDefault { name, default_sql } => {
            Ok(AlterTableOptions::AlterColumnDefault {
                name: sym_vec(graph, name)?,
                default: sym_opt(graph, *default_sql)?,
            })
        }
        AlterTableOpCmd::SyncIdentity { name } => Ok(AlterTableOptions::SyncIdentity {
            name: sym_vec(graph, name)?,
            case_sensitive,
        }),
        AlterTableOpCmd::DropCheckConstraint { name, if_exists } => {
            Ok(AlterTableOptions::DropCheckConstraint {
                name: sym_str(graph, *name)?,
                if_exists: *if_exists,
            })
        }
        AlterTableOpCmd::AddCheckConstraint { name, source, .. } => {
            Ok(AlterTableOptions::AddCheckConstraint {
                name: sym_str(graph, *name)?,
                expression: sym_opt(graph, *source)?.unwrap_or_default(),
                validated_version: None,
            })
        }
        AlterTableOpCmd::ClusterBy { columns } => Ok(AlterTableOptions::ClusterBy {
            columns: columns
                .iter()
                .map(|c| sym_vec(graph, c))
                .collect::<PlanServiceResult<Vec<_>>>()?,
            case_sensitive,
        }),
        AlterTableOpCmd::RenameTable { .. } => Err(PlanServiceError::InvalidInput(
            "RenameTable handled separately".to_string(),
        )),
        AlterTableOpCmd::Unknown => Err(PlanServiceError::Unsupported(
            "unknown ALTER TABLE operation".to_string(),
        )),
    }
}
