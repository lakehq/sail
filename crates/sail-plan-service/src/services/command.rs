// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionState;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_expr::LogicalPlanBuilder;
use sail_catalog::command::CatalogCommand;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CreateDatabaseOptions, CreateTableColumnOptions, CreateTableOptions,
    CreateTemporaryViewOptions, CreateViewColumnOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropTemporaryViewOptions, DropViewOptions,
};
use sail_common::spec;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SinkInfo, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder, ResourceRegistry};
use sail_plan_core::graph::{CommandEffect, CommandId, PlanGraph, SymbolTable};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::{TranslationAttachments, spec_data_type_to_arrow};

/// Resolves a `CommandKind::Action` by computing its output schema, effect policy, and registering
/// its `PinnedPlanBuilder` in `registry`.
pub async fn resolve_command_action(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: &dyn FunctionKernels,
    attachments: &TranslationAttachments,
    registry: &mut ResourceRegistry,
    site: u32,
    _command_id: CommandId,
    _graph_snapshot: &PlanGraph,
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
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "value",
                arrow_schema::DataType::Boolean,
                false,
            )]));
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTempViewBuilder {
                view_name: view.as_ref().to_string(),
                is_global: *is_global,
                columns: definition
                    .columns
                    .as_ref()
                    .map(|cols| cols.iter().map(|c| c.name.clone()).collect()),
                replace: definition.replace,
                comment: definition.comment.clone(),
                properties: definition.properties.clone(),
                context: context.clone(),
            });
            (schema, CommandEffect::SessionState, builder)
        }
        spec::CommandNode::CreateTable { table, definition } => {
            let format = table_file_format_string(
                definition.file_format.as_ref(),
                &config.default_table_file_format,
            );
            let columns = definition
                .columns
                .iter()
                .map(|c| {
                    let data_type = spec_data_type_to_arrow(&c.data_type)?;
                    Ok(CreateTableColumnOptions {
                        metadata: Default::default(),
                        name: c.name.clone(),
                        data_type,
                        nullable: c.nullable,
                        comment: c.comment.clone(),
                        default: c.default.clone(),
                        generated_always_as: c.generated_always_as.clone(),
                        identity: None,
                    })
                })
                .collect::<PlanServiceResult<Vec<_>>>()?;
            catalog_builder(
                context,
                CatalogCommand::CreateTable {
                    table: table.clone().into(),
                    options: CreateTableOptions {
                        columns,
                        comment: definition.comment.clone(),
                        constraints: Vec::new(),
                        location: definition.location.clone(),
                        format,
                        partition_by: Vec::new(),
                        sort_by: Vec::new(),
                        bucket_by: None,
                        cluster_by: None,
                        mode: definition.mode,
                        properties: definition.properties.clone(),
                        is_external: definition.external,
                        is_write_precondition: false,
                    },
                },
                CommandEffect::CatalogMetadata,
            )?
        }
        spec::CommandNode::CreateTableAsSelect {
            table,
            definition,
            query: _,
        } => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTableAsSelectBuilder {
                table: table.clone(),
                definition: definition.clone(),
                default_format: config.default_table_file_format.clone(),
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
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(InsertIntoBuilder {
                table: table.clone(),
                mode: mode.clone(),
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
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(WritePathBuilder {
                path: location,
                format,
                mode: SinkMode::Overwrite,
                options: options.clone(),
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
            let cmd = build_register_python_udf_command(context, function)?;
            catalog_builder(context, cmd, CommandEffect::SessionState)?
        }
        spec::CommandNode::RegisterTableFunction(function) => {
            let cmd = build_register_python_udtf_command(context, function)?;
            catalog_builder(context, cmd, CommandEffect::SessionState)?
        }
        spec::CommandNode::Write(write) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(WriteCommandBuilder {
                write: write.clone(),
                default_format: config.default_table_file_format.clone(),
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

struct CreateTempViewBuilder {
    view_name: String,
    is_global: bool,
    columns: Option<Vec<String>>,
    replace: bool,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    context: SessionContext,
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
        let batches: Vec<RecordBatch> = collect(input, self.context.task_ctx()).await?;
        let (schema, batches) = if let Some(col_names) = &self.columns
            && col_names.len() == orig_schema.fields().len()
        {
            let renamed_fields: Vec<Arc<arrow_schema::Field>> = orig_schema
                .fields()
                .iter()
                .zip(col_names.iter())
                .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name.clone())))
                .collect();
            let renamed_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
                renamed_fields,
                orig_schema.metadata().clone(),
            ));
            let renamed_batches = batches
                .into_iter()
                .map(|b| RecordBatch::try_new(Arc::clone(&renamed_schema), b.columns().to_vec()))
                .collect::<Result<Vec<_>, _>>()?;
            (renamed_schema, renamed_batches)
        } else {
            (orig_schema, batches)
        };
        let mem_table = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![batches])?);
        let logical = LogicalPlanBuilder::scan(
            self.view_name.as_str(),
            datafusion::datasource::provider_as_source(mem_table),
            None,
        )?
        .build()?;
        let catalog_manager = self
            .context
            .extension::<CatalogManager>()
            .map_err(PlanBackendError::DataFusion)?;
        let options = CreateTemporaryViewOptions {
            input: Arc::new(logical),
            columns: Vec::new(),
            if_not_exists: false,
            replace: self.replace,
            comment: self.comment.clone(),
            properties: self.properties.clone(),
            source: None,
        };
        if self.is_global {
            catalog_manager
                .create_global_temporary_view(&self.view_name, options)
                .await
                .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        } else {
            catalog_manager
                .create_temporary_view(&self.view_name, options)
                .await
                .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        }
        let result_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "value",
            arrow_schema::DataType::Boolean,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&result_schema),
            vec![Arc::new(arrow::array::BooleanArray::from(vec![true]))],
        )?;
        Ok(
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                result_schema,
                None,
            )?,
        )
    }
}

struct WriteCommandBuilder {
    write: spec::Write,
    default_format: String,
    context: SessionContext,
}

#[async_trait]
impl PinnedPlanBuilder for WriteCommandBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "Write requires one input plan".to_string(),
            ));
        };
        let (format, path, mode) = match &self.write.save_type {
            spec::SaveType::Path(p) => {
                let format = self
                    .write
                    .source
                    .as_deref()
                    .unwrap_or(&self.default_format)
                    .to_ascii_lowercase();
                let mode = match self
                    .write
                    .mode
                    .as_ref()
                    .unwrap_or(&spec::SaveMode::ErrorIfExists)
                {
                    spec::SaveMode::Append => SinkMode::Append,
                    spec::SaveMode::Overwrite => SinkMode::Overwrite,
                    spec::SaveMode::ErrorIfExists => SinkMode::ErrorIfExists,
                    spec::SaveMode::IgnoreIfExists => SinkMode::IgnoreIfExists,
                };
                (format, p.clone(), mode)
            }
            spec::SaveType::Table { table, save_method } => {
                let table_parts: Vec<String> = table.clone().into();
                let catalog_manager = self
                    .context
                    .extension::<CatalogManager>()
                    .map_err(PlanBackendError::DataFusion)?;
                let mode = match self
                    .write
                    .mode
                    .as_ref()
                    .unwrap_or(&spec::SaveMode::ErrorIfExists)
                {
                    spec::SaveMode::Append => SinkMode::Append,
                    spec::SaveMode::Overwrite => SinkMode::Overwrite,
                    spec::SaveMode::ErrorIfExists => SinkMode::ErrorIfExists,
                    spec::SaveMode::IgnoreIfExists => SinkMode::IgnoreIfExists,
                };
                let status = match save_method {
                    spec::TableSaveMethod::InsertInto => catalog_manager
                        .get_table(&table_parts)
                        .await
                        .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?,
                    spec::TableSaveMethod::SaveAsTable => {
                        let create_mode = match self
                            .write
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
                        let fmt = self
                            .write
                            .source
                            .as_deref()
                            .unwrap_or(&self.default_format)
                            .to_ascii_lowercase();
                        let schema = input.schema();
                        let columns = schema
                            .fields()
                            .iter()
                            .map(|f| CreateTableColumnOptions {
                                metadata: Default::default(),
                                name: f.name().clone(),
                                data_type: f.data_type().clone(),
                                nullable: f.is_nullable(),
                                comment: None,
                                default: None,
                                generated_always_as: None,
                                identity: None,
                            })
                            .collect();
                        catalog_manager
                            .create_table(
                                &table_parts,
                                CreateTableOptions {
                                    columns,
                                    comment: None,
                                    constraints: Vec::new(),
                                    location: None,
                                    format: fmt,
                                    partition_by: Vec::new(),
                                    sort_by: Vec::new(),
                                    bucket_by: None,
                                    cluster_by: None,
                                    mode: create_mode,
                                    properties: Vec::new(),
                                    is_external: false,
                                    is_write_precondition: false,
                                },
                            )
                            .await
                            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?
                    }
                };
                match status.kind {
                    TableKind::Table {
                        location: Some(loc),
                        format,
                        ..
                    } => (format.to_ascii_lowercase(), loc, mode),
                    _ => {
                        return Err(PlanBackendError::Unsupported(
                            "table does not have a writable location".to_string(),
                        ));
                    }
                }
            }
            spec::SaveType::Sink => {
                return Err(PlanBackendError::Unsupported(
                    "sink write save_type is not yet supported".to_string(),
                ));
            }
        };
        let registry = self
            .context
            .extension::<DataSourceRegistry>()
            .map_err(PlanBackendError::DataFusion)?;
        let data_source = registry
            .get_data_source(&format)
            .map_err(PlanBackendError::DataFusion)?;
        let schema = input.schema();
        let batches: Vec<RecordBatch> = collect(input, self.context.task_ctx()).await?;
        let mem_table = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![batches])?);
        let logical_input = LogicalPlanBuilder::scan(
            "write_input",
            datafusion::datasource::provider_as_source(mem_table),
            None,
        )?
        .build()?;
        let mut write_options = self.write.options.clone();
        write_options.push(("path".to_string(), path.clone()));
        let partition_by = self
            .write
            .partitioning_columns
            .iter()
            .filter_map(|expr| match expr {
                spec::Expr::UnresolvedAttribute { name, .. } => name.parts().last().map(|p| {
                    sail_common_datafusion::catalog::CatalogPartitionField {
                        column: p.as_ref().to_string(),
                        transform: None,
                    }
                }),
                _ => None,
            })
            .collect();
        let sink_info = SinkInfo {
            input: logical_input,
            identity_columns_to_track: Vec::new(),
            sql_insert: false,
            metadata_only: false,
            mode,
            delta_append_predicate: None,
            partition_by,
            bucket_by: None,
            sort_order: Vec::new(),
            cluster_by: None,
            options: vec![
                OptionLayer::TableLocation { value: path },
                OptionLayer::OptionList {
                    items: write_options,
                },
            ],
            lakehouse_table: None,
            snapshot_pins: None,
            overwrite_static_partition: Vec::new(),
            catalog_commit: None,
        };
        let writer = data_source
            .create_writer(state, sink_info)
            .await
            .map_err(PlanBackendError::DataFusion)?;
        let physical = state
            .create_physical_plan(&writer)
            .await
            .map_err(PlanBackendError::DataFusion)?;
        Ok(Arc::new(DiscardOutputExec::new(physical)))
    }
}

/// Executes a child writer plan to completion while presenting an empty 0-column output schema,
/// matching Spark Connect `WriteOperation` semantics.
#[derive(Debug)]
struct DiscardOutputExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl DiscardOutputExec {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let schema = Arc::new(arrow_schema::Schema::empty());
        let properties = Arc::new(datafusion::physical_plan::PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
            datafusion::physical_plan::execution_plan::EmissionType::Final,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Self { input, properties }
    }
}

impl datafusion::physical_plan::DisplayAs for DiscardOutputExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "DiscardOutputExec")
    }
}

impl ExecutionPlan for DiscardOutputExec {
    fn name(&self) -> &str {
        "DiscardOutputExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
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
            datafusion_common::DataFusionError::Plan("DiscardOutputExec requires 1 child".into())
        })?;
        Ok(Arc::new(Self::new(child)))
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion_common::Result<datafusion::execution::SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let schema = Arc::new(arrow_schema::Schema::empty());
        let stream = futures::stream::once(async move {
            let _ = collect(input, context).await?;
            Ok(RecordBatch::new_empty(Arc::new(
                arrow_schema::Schema::empty(),
            )))
        });
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, stream),
        ))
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

fn build_register_python_udf_command(
    context: &SessionContext,
    function: &spec::CommonInlineUserDefinedFunction,
) -> PlanServiceResult<CatalogCommand> {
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
    let udf = PySparkUnresolvedUDF::new(
        function_name,
        python_version.clone(),
        *eval_type,
        command.clone(),
        Some(arrow_output_type),
        function.deterministic,
    );
    let manager = context.extension::<CatalogManager>()?;
    let udf = manager
        .track_function(datafusion_expr::ScalarUDF::from(udf))
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    Ok(CatalogCommand::RegisterFunction { udf })
}

fn build_register_python_udtf_command(
    context: &SessionContext,
    function: &spec::CommonInlineUserDefinedTableFunction,
) -> PlanServiceResult<CatalogCommand> {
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
    let udtf = PySparkUnresolvedUDF::new(
        function_name,
        python_version.clone(),
        *eval_type,
        command.clone(),
        arrow_return_type,
        function.deterministic,
    );
    let manager = context.extension::<CatalogManager>()?;
    let udf = manager
        .track_function(datafusion_expr::ScalarUDF::from(udtf))
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    Ok(CatalogCommand::RegisterFunction { udf })
}

async fn write_batches_to_location(
    context: &SessionContext,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    mut options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let registry = context
        .extension::<DataSourceRegistry>()
        .map_err(PlanBackendError::DataFusion)?;
    let data_source = registry
        .get_data_source(&format)
        .map_err(PlanBackendError::DataFusion)?;
    let schema = input.schema();
    let batches: Vec<RecordBatch> = collect(input, context.task_ctx()).await?;
    let mem_table = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![batches])?);
    let logical_input = LogicalPlanBuilder::scan(
        "write_input",
        datafusion::datasource::provider_as_source(mem_table),
        None,
    )?
    .build()?;
    options.push(("path".to_string(), path.clone()));
    let sink_info = SinkInfo {
        input: logical_input,
        identity_columns_to_track: Vec::new(),
        sql_insert: true,
        metadata_only: false,
        mode,
        delta_append_predicate: None,
        partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by: None,
        options: vec![
            OptionLayer::TableLocation { value: path },
            OptionLayer::OptionList { items: options },
        ],
        lakehouse_table: None,
        snapshot_pins: None,
        overwrite_static_partition: Vec::new(),
        catalog_commit: None,
    };
    let writer = data_source
        .create_writer(state, sink_info)
        .await
        .map_err(PlanBackendError::DataFusion)?;
    let physical = state
        .create_physical_plan(&writer)
        .await
        .map_err(PlanBackendError::DataFusion)?;
    Ok(Arc::new(DiscardOutputExec::new(physical)))
}

struct CreateTableAsSelectBuilder {
    table: spec::ObjectName,
    definition: spec::TableDefinition,
    default_format: String,
    context: SessionContext,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTableAsSelectBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "CreateTableAsSelect requires one input plan".to_string(),
            ));
        };
        let format =
            table_file_format_string(self.definition.file_format.as_ref(), &self.default_format);
        let schema = input.schema();
        let columns = schema
            .fields()
            .iter()
            .map(|f| CreateTableColumnOptions {
                metadata: Default::default(),
                name: f.name().clone(),
                data_type: f.data_type().clone(),
                nullable: f.is_nullable(),
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            })
            .collect();
        let table_parts: Vec<String> = self.table.clone().into();
        let catalog_manager = self
            .context
            .extension::<CatalogManager>()
            .map_err(PlanBackendError::DataFusion)?;
        let status = catalog_manager
            .create_table(
                &table_parts,
                CreateTableOptions {
                    columns,
                    comment: self.definition.comment.clone(),
                    constraints: Vec::new(),
                    location: self.definition.location.clone(),
                    format: format.clone(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    cluster_by: None,
                    mode: self.definition.mode,
                    properties: self.definition.properties.clone(),
                    is_external: self.definition.external,
                    is_write_precondition: false,
                },
            )
            .await
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        let (path, out_format) = match status.kind {
            TableKind::Table {
                location: Some(loc),
                format,
                ..
            } => (loc, format.to_ascii_lowercase()),
            _ => {
                return Err(PlanBackendError::Unsupported(
                    "created table does not have a writable location".to_string(),
                ));
            }
        };
        write_batches_to_location(
            &self.context,
            state,
            input,
            out_format,
            path,
            SinkMode::Overwrite,
            self.definition.options.clone(),
            Vec::new(),
        )
        .await
    }
}

struct InsertIntoBuilder {
    table: spec::ObjectName,
    mode: spec::InsertMode,
    context: SessionContext,
}

#[async_trait]
impl PinnedPlanBuilder for InsertIntoBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "InsertInto requires one input plan".to_string(),
            ));
        };
        let table_parts: Vec<String> = self.table.clone().into();
        let catalog_manager = self
            .context
            .extension::<CatalogManager>()
            .map_err(PlanBackendError::DataFusion)?;
        let status = catalog_manager
            .get_table(&table_parts)
            .await
            .map_err(|e| PlanBackendError::Unsupported(e.to_string()))?;
        let (format, path, partition_by) = match status.kind {
            TableKind::Table {
                location: Some(loc),
                format,
                partition_by,
                ..
            } => (format.to_ascii_lowercase(), loc, partition_by),
            _ => {
                return Err(PlanBackendError::Unsupported(
                    "target table does not have a writable location".to_string(),
                ));
            }
        };
        let overwrite = matches!(
            &self.mode,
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
        write_batches_to_location(
            &self.context,
            state,
            input,
            format,
            path,
            sink_mode,
            Vec::new(),
            partition_by,
        )
        .await
    }
}

struct WritePathBuilder {
    path: String,
    format: String,
    mode: SinkMode,
    options: Vec<(String, String)>,
    context: SessionContext,
}

#[async_trait]
impl PinnedPlanBuilder for WritePathBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "WritePath requires one input plan".to_string(),
            ));
        };
        write_batches_to_location(
            &self.context,
            state,
            input,
            self.format.clone(),
            self.path.clone(),
            self.mode.clone(),
            self.options.clone(),
            Vec::new(),
        )
        .await
    }
}
