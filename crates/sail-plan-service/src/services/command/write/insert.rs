// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use futures::TryStreamExt;
use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, ResolveLakehouseTableRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions};
use sail_catalog::storage_credentials::install_replacement_storage_credentials;
use sail_common::table::{CreateTableMode, SaveMode, has_path_or_location};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, LakehouseOperation, TableColumnStatus,
    TableKind,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, PhysicalSinkInfo, SinkMode, SourceInfo, TableDefinitionReplace,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceCreateTableColumn;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::session::job::JobService;
use sail_data_source::listing::partition_write::format_partition_scalar_value;
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalSchemaDescription, graph_has_default_column_value,
};
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::build_datafusion_expression;
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder};
use sail_plan_core::graph::{
    ColumnMapping, ColumnReference, CommandEffects, CommandId, CommandResultContract, Deferred,
    ExpressionFragment, ExpressionId, ExpressionKind, Insert, InsertMode, Origin, PlanContext,
    PlanGraph, RelationId, RelationKind, SiteId, SourceSyntax, UnresolvedColumn,
    WriteExistencePolicy, WriteSaveMode, WriteTarget,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    EvaluationContext, PlanningOperation, SqlFrontend, parse_multipart_identifier,
};
use crate::services::command::catalog::table::create::{
    PlannedTableDefinition, convert_table_file_format, resolve_create_or_replace_location,
};
use crate::services::command::write::constraint::enforce_delta_write_constraints;
use crate::services::command::write::expr_has_subquery;
use crate::services::command::write::input::{
    align_delta_save_as_table_input, align_input_to_table_columns,
    compute_insert_default_fragments, prepare_delta_selective_overwrite_input,
};
use crate::services::command::write::partition::{
    ResolvedInsertPartitions, convert_partition_transform, resolve_insert_partition_clause,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata, infer_lake_path_metadata_with_ctx, lookup_target_arrow_schema,
    merge_refreshed_target_columns, resolve_writable_table_or_lake_relation,
    resolve_write_lakehouse_table,
};
use crate::services::command::{
    cmd_options, make_schema_desc_with_contract, name_parts, noop_prepare_response, sym_opt,
    sym_str, sym_vec,
};

fn write_save_mode_to_save_mode(mode: WriteSaveMode) -> SaveMode {
    match mode {
        WriteSaveMode::Append => SaveMode::Append,
        WriteSaveMode::Overwrite => SaveMode::Overwrite,
        WriteSaveMode::ErrorIfExists => SaveMode::ErrorIfExists,
        WriteSaveMode::IgnoreIfExists => SaveMode::IgnoreIfExists,
    }
}

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    _command_id: CommandId,
    site: u32,
    _scope_id: u32,
    cmd: &Insert,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let schema = Arc::new(arrow_schema::Schema::empty());
    let source_alias = extract_source_qualifier_in_graph(graph, cmd.input.relation);
    op.catalog_state
        .insert_command_source_alias(SiteId(site), source_alias);

    match &cmd.target {
        WriteTarget::Path(path) => {
            if path.is_directory_insert && path.location.is_none() {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            }
            make_schema_desc_with_contract(
                &schema,
                Some(CommandResultContract::empty()),
                None,
                CommandEffects::data_only(),
                true,
            )
        }
        WriteTarget::Sink(_) => make_schema_desc_with_contract(
            &schema,
            Some(CommandResultContract::empty()),
            None,
            CommandEffects::data_only(),
            true,
        ),
        WriteTarget::Table(name) => {
            let table_parts = name_parts(graph, name)?;

            // Scheduled snapshot qualification and existence resolution for `saveAsTable`.
            if let WriteExistencePolicy::TableSave { save_mode } = cmd.existence {
                let mut qualified = table_parts.clone();
                let mut action = CommandResolutionAction::Keep;
                if let Ok(manager) = op.context.extension::<CatalogManager>() {
                    let is_path_table = manager
                        .delta_table_path(&table_parts)
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                        || (table_parts.len() == 2
                            && op
                                .context
                                .extension::<DataSourceRegistry>()
                                .ok()
                                .and_then(|reg| {
                                    reg.get_lake_source(&table_parts[0].to_ascii_lowercase())
                                        .ok()
                                })
                                .is_some());
                    if !is_path_table
                        && let Some(fqn) = op
                            .eval_context
                            .qualify_object_name(&table_parts)
                            .or_else(|| {
                                manager
                                    .resolve_fully_qualified_object_name(&table_parts)
                                    .ok()
                            })
                    {
                        qualified = fqn;
                    }
                    let target_exists = manager.get_table(&qualified).await.is_ok();
                    if matches!(save_mode, Some(WriteSaveMode::IgnoreIfExists)) && target_exists {
                        let mut desc = make_schema_desc_with_contract(
                            &schema,
                            Some(CommandResultContract::empty()),
                            None,
                            CommandEffects::read_only(),
                            false,
                        )?;
                        desc.action = CommandResolutionAction::Skip;
                        desc.skipped = true;
                        desc.executable_inputs = Some(Vec::new());
                        return Ok(desc);
                    }
                    let effects =
                        if target_exists && matches!(save_mode, Some(WriteSaveMode::Append)) {
                            CommandEffects::data_only()
                        } else {
                            CommandEffects::catalog_and_data()
                        };
                    let mut desc = make_schema_desc_with_contract(
                        &schema,
                        Some(CommandResultContract::empty()),
                        None,
                        effects,
                        true,
                    )?;
                    if qualified != table_parts {
                        let mut syms = Vec::with_capacity(qualified.len());
                        for part in &qualified {
                            syms.push(desc.symbols.intern(part).map_err(PlanBackendError::from)?);
                        }
                        action = CommandResolutionAction::QualifyInsertTarget(syms);
                    }
                    desc.action = action;
                    return Ok(desc);
                }
                let mut desc = make_schema_desc_with_contract(
                    &schema,
                    Some(CommandResultContract::empty()),
                    None,
                    CommandEffects::catalog_and_data(),
                    true,
                )?;
                if qualified != table_parts {
                    let mut syms = Vec::with_capacity(qualified.len());
                    for part in &qualified {
                        syms.push(desc.symbols.intern(part).map_err(PlanBackendError::from)?);
                    }
                    action = CommandResolutionAction::QualifyInsertTarget(syms);
                }
                desc.action = action;
                return Ok(desc);
            }

            let target_schema = if matches!(cmd.mode, InsertMode::ReplaceWhere(_)) {
                lookup_target_arrow_schema(&op.context, &op.config, &table_parts).await
            } else {
                None
            };
            let insert_defaults = if cmd.is_sql_insert && graph_has_default_column_value(graph) {
                compute_insert_default_fragments(op, graph, &table_parts, cmd).await?
            } else {
                None
            };
            let mut desc = make_schema_desc_with_contract(
                &schema,
                Some(CommandResultContract::empty()),
                target_schema.as_deref(),
                CommandEffects::data_only(),
                true,
            )?;
            desc.insert_defaults = insert_defaults;
            Ok(desc)
        }
    }
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    _for_explain: bool,
    cmd: &Insert,
) -> PlanServiceResult<CommandPrepareResponse> {
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing insert command {}", command_id.0))
    })?;
    let source_alias = op
        .catalog_state
        .command_source_alias(SiteId(site))
        .or_else(|| extract_source_qualifier_in_graph(graph, cmd.input.relation));

    let action = match &cmd.target {
        WriteTarget::Path(path_target) if path_target.is_directory_insert => {
            let Some(location) = sym_opt(graph, path_target.location)? else {
                return Err(PlanServiceError::InvalidInput(
                    "missing location for INSERT OVERWRITE DIRECTORY".to_string(),
                ));
            };
            let format = convert_table_file_format(
                graph,
                path_target.file_format.as_ref(),
                &op.config.default_table_file_format,
            )?;
            WriteAction::Path {
                path: location,
                format,
                mode: SinkMode::Overwrite,
                options: cmd_options(graph, &cmd.input.options.options)?,
                partition_by: Vec::new(),
                sql_insert: true,
            }
        }
        WriteTarget::Path(path_target) => {
            let location = sym_opt(graph, path_target.location)?.unwrap_or_default();
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let provider = sym_opt(graph, path_target.provider.or(cmd.input.options.provider))?;
            let partitioning_columns = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            WriteAction::Write(PlannedWrite {
                source: provider,
                save_target: WriteSaveTarget::Path(location),
                mode: save_mode,
                partitioning_columns,
                clustering_columns: sym_vec(graph, &cmd.input.options.clustering_columns)?,
                options: cmd_options(graph, &cmd.input.options.options)?,
                source_alias,
            })
        }
        WriteTarget::Sink(sink_target) => {
            let save_mode = match (&cmd.mode, cmd.existence) {
                (_, WriteExistencePolicy::Default) => None,
                (_, WriteExistencePolicy::ErrorIfExists) => Some(SaveMode::ErrorIfExists),
                (_, WriteExistencePolicy::IgnoreIfExists) => Some(SaveMode::IgnoreIfExists),
                (InsertMode::Overwrite, _) => Some(SaveMode::Overwrite),
                _ => Some(SaveMode::Append),
            };
            let provider = sym_opt(graph, sink_target.provider.or(cmd.input.options.provider))?;
            let partitioning_columns = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            WriteAction::Write(PlannedWrite {
                source: provider,
                save_target: WriteSaveTarget::Sink,
                mode: save_mode,
                partitioning_columns,
                clustering_columns: sym_vec(graph, &cmd.input.options.clustering_columns)?,
                options: cmd_options(graph, &cmd.input.options.options)?,
                source_alias,
            })
        }
        WriteTarget::Table(name) if cmd.is_sql_insert => {
            let table_parts = name_parts(graph, name)?;
            let planned_mode = match &cmd.mode {
                InsertMode::Append => match &cmd.input.mapping {
                    ColumnMapping::ByPosition => {
                        PlannedInsertMode::InsertByPosition { overwrite: false }
                    }
                    ColumnMapping::ByName => PlannedInsertMode::InsertByName { overwrite: false },
                    ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                        columns: sym_vec(graph, cols)?,
                        overwrite: false,
                    },
                },
                InsertMode::Overwrite | InsertMode::OverwritePartitions => {
                    match &cmd.input.mapping {
                        ColumnMapping::ByPosition => {
                            PlannedInsertMode::InsertByPosition { overwrite: true }
                        }
                        ColumnMapping::ByName => {
                            PlannedInsertMode::InsertByName { overwrite: true }
                        }
                        ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                            columns: sym_vec(graph, cols)?,
                            overwrite: true,
                        },
                    }
                }
                InsertMode::ReplaceWhere(replace) => {
                    let cond_src = sym_opt(graph, replace.condition_source)?;
                    let target_rel_schema = command
                        .schema_bindings
                        .first()
                        .map(|b| &b.schema)
                        .or_else(|| {
                            graph
                                .relation(cmd.input.relation)
                                .and_then(|r| r.schema.as_ready())
                        });
                    let resolved_cond = build_command_target_expr_if_ready(
                        op,
                        graph,
                        replace.condition,
                        target_rel_schema,
                        "OVERWRITE",
                    )?;
                    let cond_frag = if resolved_cond.is_some() {
                        None
                    } else {
                        Some(
                            graph
                                .extract_expression_fragment(&[replace.condition], None, Vec::new())
                                .map_err(PlanBackendError::from)?,
                        )
                    };
                    PlannedInsertMode::Replace {
                        condition: cond_frag.map(Box::new),
                        source: cond_src,
                        resolved: resolved_cond.map(Box::new),
                    }
                }
                InsertMode::ReplaceOn(replace) => {
                    if expr_has_subquery(graph, replace.condition) {
                        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
                            DataFusionError::Plan(
                                "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                                    .to_string(),
                            ),
                        )));
                    }
                    let cond_frag = graph
                        .extract_expression_fragment(&[replace.condition], None, Vec::new())
                        .map_err(PlanBackendError::from)?;
                    PlannedInsertMode::ReplaceOn {
                        condition: Box::new(cond_frag),
                        source: sym_opt(graph, replace.condition_source)?,
                        target_alias: sym_opt(graph, replace.target_alias)?,
                        by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
                    }
                }
                InsertMode::ReplaceUsing(replace) => PlannedInsertMode::ReplaceUsing {
                    columns: sym_vec(graph, &replace.columns)?,
                    by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
                },
            };
            let mut planned_partition = Vec::with_capacity(cmd.partition.items.len());
            for item in &cmd.partition.items {
                let col_name = sym_str(graph, item.column)?;
                let frag = match item.value {
                    Some(expr_id) => Some(
                        graph
                            .extract_expression_fragment(&[expr_id], None, Vec::new())
                            .map_err(PlanBackendError::from)?,
                    ),
                    None => None,
                };
                planned_partition.push((col_name, frag));
            }
            WriteAction::InsertInto {
                table: table_parts,
                mode: planned_mode,
                partition: planned_partition,
                source_alias,
            }
        }
        WriteTarget::Table(name) => {
            let table_parts = name_parts(graph, name)?;
            let partitioning_columns = cmd
                .input
                .options
                .partitioning_columns
                .iter()
                .map(|t| convert_partition_transform(graph, t))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            let clustering_columns = sym_vec(graph, &cmd.input.options.clustering_columns)?;
            let options = cmd_options(graph, &cmd.input.options.options)?;
            let table_properties = cmd_options(graph, &cmd.input.options.table_properties)?;
            let provider = sym_opt(graph, cmd.input.options.provider)?;

            match cmd.existence {
                WriteExistencePolicy::TableSave { save_mode } => WriteAction::Write(PlannedWrite {
                    source: provider,
                    save_target: WriteSaveTarget::Table {
                        table: table_parts,
                        insert_into: false,
                    },
                    mode: save_mode.map(write_save_mode_to_save_mode),
                    partitioning_columns,
                    clustering_columns,
                    options,
                    source_alias,
                }),
                _ if matches!(cmd.input.mapping, ColumnMapping::ByPosition)
                    && matches!(cmd.mode, InsertMode::Append | InsertMode::Overwrite) =>
                {
                    let save_mode = match cmd.mode {
                        InsertMode::Overwrite => Some(SaveMode::Overwrite),
                        _ => Some(SaveMode::Append),
                    };
                    WriteAction::Write(PlannedWrite {
                        source: provider,
                        save_target: WriteSaveTarget::Table {
                            table: table_parts,
                            insert_into: true,
                        },
                        mode: save_mode,
                        partitioning_columns,
                        clustering_columns,
                        options,
                        source_alias,
                    })
                }
                _ => {
                    let wt_mode = match &cmd.mode {
                        InsertMode::Append => PlannedWriteToMode::Append,
                        InsertMode::OverwritePartitions => PlannedWriteToMode::OverwritePartitions,
                        InsertMode::ReplaceWhere(replace) => {
                            let target_rel_schema = command
                                .schema_bindings
                                .first()
                                .map(|b| &b.schema)
                                .or_else(|| {
                                    graph
                                        .relation(cmd.input.relation)
                                        .and_then(|r| r.schema.as_ready())
                                });
                            let resolved_cond = build_command_target_expr_if_ready(
                                op,
                                graph,
                                replace.condition,
                                target_rel_schema,
                                "OVERWRITE",
                            )?;
                            let cond_frag = if resolved_cond.is_some() {
                                None
                            } else {
                                Some(
                                    graph
                                        .extract_expression_fragment(
                                            &[replace.condition],
                                            None,
                                            Vec::new(),
                                        )
                                        .map_err(PlanBackendError::from)?,
                                )
                            };
                            PlannedWriteToMode::Overwrite {
                                condition: cond_frag.map(Box::new),
                                resolved: resolved_cond.map(Box::new),
                            }
                        }
                        InsertMode::Overwrite => PlannedWriteToMode::Replace,
                        InsertMode::ReplaceOn(_) | InsertMode::ReplaceUsing(_) => {
                            return Err(PlanServiceError::InvalidInput(
                                "REPLACE ON/USING requires SQL INSERT target".to_string(),
                            ));
                        }
                    };
                    WriteAction::WriteTo(PlannedWriteTo {
                        provider,
                        table: table_parts,
                        mode: wt_mode,
                        partitioning_columns,
                        clustering_columns,
                        options,
                        table_properties,
                        source_alias,
                    })
                }
            }
        }
    };

    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
        action,
        config: op.config.clone(),
        context: op.context.clone(),
        eval_context: op.eval_context.clone(),
        kernels: Arc::clone(&op.kernels),
        sql_frontend: op.sql_frontend.clone(),
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

fn build_command_target_expr_if_ready(
    op: &mut PlanningOperation,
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

#[derive(Debug, Clone)]
pub(crate) enum WriteSaveTarget {
    Path(String),
    Sink,
    Table {
        table: Vec<String>,
        insert_into: bool,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedWrite {
    pub source: Option<String>,
    pub save_target: WriteSaveTarget,
    pub mode: Option<SaveMode>,
    pub partitioning_columns: Vec<CatalogPartitionField>,
    pub clustering_columns: Vec<String>,
    pub options: Vec<(String, String)>,
    pub source_alias: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) enum PlannedWriteToMode {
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
pub(crate) struct PlannedWriteTo {
    provider: Option<String>,
    table: Vec<String>,
    mode: PlannedWriteToMode,
    pub partitioning_columns: Vec<CatalogPartitionField>,
    pub clustering_columns: Vec<String>,
    pub options: Vec<(String, String)>,
    table_properties: Vec<(String, String)>,
    pub source_alias: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) enum PlannedInsertMode {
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
pub(crate) enum WriteAction {
    Path {
        path: String,
        format: String,
        mode: SinkMode,
        options: Vec<(String, String)>,
        partition_by: Vec<CatalogPartitionField>,
        sql_insert: bool,
    },
    Write(PlannedWrite),
    WriteTo(PlannedWriteTo),
    CreateTableAsSelect {
        table: Vec<String>,
        definition: PlannedTableDefinition,
    },
    InsertInto {
        table: Vec<String>,
        mode: PlannedInsertMode,
        partition: Vec<(String, Option<ExpressionFragment>)>,
        source_alias: Option<String>,
    },
    CreateTableQuery {
        table: Vec<String>,
        definition: PlannedTableDefinition,
    },
}

pub(crate) struct DeferredWriteBuilder {
    pub action: WriteAction,
    pub config: ServicePlanConfig,
    pub context: SessionContext,
    pub eval_context: EvaluationContext,
    pub kernels: Arc<dyn FunctionKernels>,
    pub sql_frontend: Option<Arc<dyn SqlFrontend>>,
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
                write.save_target,
                WriteSaveTarget::Path(_)
                    | WriteSaveTarget::Sink
                    | WriteSaveTarget::Table {
                        insert_into: true,
                        ..
                    }
            ),
            WriteAction::WriteTo(write_to) => matches!(
                write_to.mode,
                PlannedWriteToMode::Append
                    | PlannedWriteToMode::OverwritePartitions
                    | PlannedWriteToMode::Overwrite { .. }
            ),
            WriteAction::CreateTableAsSelect { .. } | WriteAction::CreateTableQuery { .. } => false,
        };
        if direct_serializable {
            let task_ctx = self.context.task_ctx();
            let mut op = PlanningOperation::with_snapshot(
                &self.context,
                &self.config,
                Arc::clone(&self.kernels),
                self.eval_context.clone(),
                crate::operation::CatalogLookupState::new(),
                self.sql_frontend.clone(),
            );
            let writer =
                prepare_physical_writer(&mut op, &task_ctx, input, self.action.clone()).await?;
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
            WriteAction::CreateTableQuery { .. } => "CreateTableQuery".to_string(),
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
            let mut op = PlanningOperation::with_snapshot(
                &session_ctx,
                &config,
                kernels,
                eval_context,
                crate::operation::CatalogLookupState::new(),
                sql_frontend,
            );
            let writer_plan = prepare_physical_writer(&mut op, &task_ctx, input, action).await?;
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

pub(crate) fn find_option_ci<'a>(
    options: &'a [(String, String)],
    keys: &[&str],
) -> Option<&'a str> {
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
    op: &mut PlanningOperation,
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
    op: &mut PlanningOperation,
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
    op: &mut PlanningOperation,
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

    let config_owned = op.config.clone();
    let config = &config_owned;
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
    let resolved = crate::services::command::write::analyze_scoped_merge_expr_fragment(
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
    op: &mut PlanningOperation,
    sink_mode: SinkMode,
    target_schema: &Arc<arrow_schema::Schema>,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    source_alias: Option<&str>,
    by_name: bool,
    options: &[(String, String)],
    explicit_condition: Option<(Option<&ExpressionFragment>, Option<&datafusion_expr::Expr>)>,
) -> datafusion_common::Result<(SinkMode, Vec<(usize, String)>)> {
    let config_owned = op.config.clone();
    let config = &config_owned;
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
            let (expr, is_volatile) =
                crate::services::command::write::analyze_row_level_expr_fragment(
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
            let (resolved, is_volatile) =
                crate::services::command::write::analyze_row_level_expr_fragment(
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
    op: &mut PlanningOperation,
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
    let session_ctx_owned = op.context.clone();
    let session_ctx = &session_ctx_owned;
    let config_owned = op.config.clone();
    let config = &config_owned;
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
    op: &mut PlanningOperation,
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
            let (expr, is_volatile) =
                crate::services::command::write::analyze_row_level_expr_fragment(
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
    op: &mut PlanningOperation,
    task_ctx: &Arc<TaskContext>,
    input: Arc<dyn ExecutionPlan>,
    action: WriteAction,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx_owned = op.context.clone();
    let session_ctx = &session_ctx_owned;
    let config_owned = op.config.clone();
    let config = &config_owned;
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
        WriteAction::CreateTableQuery { table, definition } => {
            let clustering_columns = definition
                .cluster_by
                .unwrap_or_default()
                .into_iter()
                .map(|parts| parts.join("."))
                .collect();
            let wt_mode = match definition.mode {
                CreateTableMode::Create | CreateTableMode::CreateIfNotExists => {
                    PlannedWriteToMode::Create
                }
                CreateTableMode::Replace => PlannedWriteToMode::Replace,
                CreateTableMode::CreateOrReplace => PlannedWriteToMode::CreateOrReplace,
            };
            let wt = PlannedWriteTo {
                provider: definition.file_format,
                table,
                mode: wt_mode,
                partitioning_columns: definition.partition_by,
                clustering_columns,
                options: definition.options,
                table_properties: definition.properties,
                source_alias: None,
            };
            return Box::pin(prepare_physical_writer(
                op,
                task_ctx,
                input,
                WriteAction::WriteTo(wt),
            ))
            .await;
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
            let create_cmd = HostCatalogCommand::CreateTable {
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
                PlannedInsertMode::InsertByPosition { overwrite: true }
                    | PlannedInsertMode::InsertByName { overwrite: true }
                    | PlannedInsertMode::InsertByColumns {
                        overwrite: true,
                        ..
                    }
            );
            let replace_condition = match &mode {
                PlannedInsertMode::Replace {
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
                    let pre_replace_on = if let PlannedInsertMode::ReplaceOn {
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
                            && let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode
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
                    } else if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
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
            let pre_replace_on = if let PlannedInsertMode::ReplaceOn {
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
                && let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode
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
            } else if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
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
            match &write.save_target {
                WriteSaveTarget::Path(path_arg) => {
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
                WriteSaveTarget::Table { table, insert_into } => {
                    let table_parts = table.clone();
                    if let [format_part, path_part] = table_parts.as_slice() {
                        let format = format_part.to_ascii_lowercase();
                        if let Ok(registry) = session_ctx.extension::<DataSourceRegistry>()
                            && registry.get_data_source(&format).is_ok()
                        {
                            let is_insert = *insert_into;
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
                                        &PlannedInsertMode::InsertByPosition { overwrite: false },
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
                    match *insert_into {
                        true => {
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
                                &PlannedInsertMode::InsertByPosition { overwrite: false },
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
                        false => {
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
                            let create_cmd = HostCatalogCommand::CreateTable {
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
                                    &PlannedInsertMode::InsertByName { overwrite: false },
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
                WriteSaveTarget::Sink => {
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
                        PlannedWriteToMode::Append => (SinkMode::Append, None),
                        PlannedWriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        PlannedWriteToMode::Create => (SinkMode::ErrorIfExists, None),
                        PlannedWriteToMode::Overwrite {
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
                PlannedWriteToMode::Create
                | PlannedWriteToMode::CreateOrReplace
                | PlannedWriteToMode::Replace => {
                    let create_mode = match write_to.mode {
                        PlannedWriteToMode::Create => CreateTableMode::Create,
                        PlannedWriteToMode::Replace => CreateTableMode::Replace,
                        PlannedWriteToMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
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
                    let create_cmd = HostCatalogCommand::CreateTable {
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
                                PlannedWriteToMode::Create => SinkMode::Append,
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
                PlannedWriteToMode::Append
                | PlannedWriteToMode::OverwritePartitions
                | PlannedWriteToMode::Overwrite { .. } => {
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
                        PlannedWriteToMode::Append => (SinkMode::Append, None),
                        PlannedWriteToMode::OverwritePartitions => {
                            (SinkMode::OverwritePartitions, None)
                        }
                        PlannedWriteToMode::Overwrite {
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
                            &PlannedInsertMode::InsertByName { overwrite: false },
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
                            &PlannedInsertMode::InsertByName { overwrite: false },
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
                                    &PlannedInsertMode::InsertByPosition { overwrite: false },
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
pub(crate) async fn build_streaming_writer_metadata_only(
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
