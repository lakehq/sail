// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{ColumnarValue, Expr, LogicalPlanBuilder};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, LakehouseTableBinding,
    ManagedLocationReservation, TableKind, TableStatus,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureDataType,
    LakeProcedureInvocation, LakeProcedureInvocationId, LakeProcedurePlanningTarget,
    LakeProcedurePredicate, LakeProcedureProvider, LakeProcedureResolution,
    LakeProcedureRootPlacement, LakeProcedureTableTarget, LakeProcedureTarget, LakeProcedureValue,
};
use sail_common_datafusion::lakerelation::LakeRelationWrite;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::arrow::{field_to_arrow, require_symbol, schema_from_arrow};
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::{build_physical_cast, build_physical_expression};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffect, CommandId, CommandKind, Deferred, ExpressionId, LakehouseTargetCmd, Origin,
    PlanGraph, ProcedureCommand, Relation, RelationKind, Scan, SnapshotSelector, SourceSyntax,
    SymbolTable,
};
use sail_plan_engine::schedule::PhysicalPlan;
use uuid::Uuid;

use crate::compile::compile;
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, parse_multipart_identifier};
use crate::services::command::{normalize_table_location_url, resolve_default_table_location};

struct ResolvedLakeProcedure {
    catalog: String,
    namespace: Vec<String>,
    lake_source: String,
    provider: Arc<dyn LakeProcedureProvider>,
    procedure: LakeProcedure,
}

#[derive(Clone)]
enum BoundProcedureArg {
    LiteralString(String),
    Expr(ExpressionId),
}

async fn lookup_procedure_for_command(
    context: &SessionContext,
    graph: &PlanGraph,
    command: &ProcedureCommand,
) -> PlanServiceResult<(
    ResolvedLakeProcedure,
    Vec<BoundProcedureArg>,
    Vec<(String, BoundProcedureArg)>,
)> {
    match command {
        ProcedureCommand::CallProcedure {
            procedure,
            arguments,
            named_arguments,
            ..
        } => {
            let procedure_parts: Vec<String> = procedure
                .iter()
                .map(|sym| require_symbol(graph.symbols(), *sym))
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let part_refs: Vec<&str> = procedure_parts.iter().map(String::as_str).collect();
            let (procedure_catalog, procedure_namespace, procedure_leaf) = match part_refs
                .as_slice()
            {
                [namespace, proc_name] => (None, *namespace, *proc_name),
                [catalog, namespace, proc_name] => (Some(*catalog), *namespace, *proc_name),
                _ => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "procedure name must be <namespace>.<procedure> or <catalog>.<namespace>.<procedure>: {}",
                        procedure_parts.join(".")
                    )));
                }
            };
            let manager = context.extension::<CatalogManager>()?;
            let procedure_catalog = manager.resolve_catalog_reference(procedure_catalog)?;
            let procedure_namespace = vec![procedure_namespace.to_string()];
            let registry = context.extension::<DataSourceRegistry>()?;
            let mut resolved_procedure = None;
            for (lake_source_name, lake_source) in registry.lake_sources()? {
                let Some(provider) = lake_source.procedure_provider() else {
                    continue;
                };
                match provider.resolve_procedure(&procedure_namespace, procedure_leaf) {
                    LakeProcedureResolution::Supported(proc_def) => {
                        resolved_procedure = Some((lake_source_name, provider, proc_def));
                        break;
                    }
                    LakeProcedureResolution::Unsupported { reason } => {
                        return Err(PlanServiceError::Unsupported(reason));
                    }
                    LakeProcedureResolution::Unrecognized => {}
                }
            }
            let Some((lake_source_name, provider, proc_def)) = resolved_procedure else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure not found: {}",
                    procedure_parts.join(".")
                )));
            };
            let positional = arguments
                .iter()
                .copied()
                .map(BoundProcedureArg::Expr)
                .collect();
            let mut named = Vec::with_capacity(named_arguments.len());
            for &(name_sym, expr_id) in named_arguments {
                let name = require_symbol(graph.symbols(), name_sym)?;
                named.push((name, BoundProcedureArg::Expr(expr_id)));
            }
            Ok((
                ResolvedLakeProcedure {
                    catalog: procedure_catalog.to_string(),
                    namespace: procedure_namespace,
                    lake_source: lake_source_name,
                    provider,
                    procedure: proc_def,
                },
                positional,
                named,
            ))
        }
        ProcedureCommand::CallTableProcedure {
            format,
            procedure,
            target,
            arguments,
            ..
        } => {
            let format = require_symbol(graph.symbols(), *format)?;
            let procedure_name = require_symbol(graph.symbols(), *procedure)?;
            let parts: Vec<String> = match target {
                LakehouseTargetCmd::Table(syms) => syms
                    .iter()
                    .map(|sym| require_symbol(graph.symbols(), *sym))
                    .collect::<PlanBackendResult<Vec<_>>>()?,
                LakehouseTargetCmd::Path(path_sym) => {
                    let path = require_symbol(graph.symbols(), *path_sym)?;
                    let url = normalize_table_location_url(&path)?;
                    vec![format.clone(), url]
                }
            };
            let manager = context.extension::<CatalogManager>()?;
            let is_path = matches!(
                parts.as_slice(),
                [source, path] if source.eq_ignore_ascii_case(&format) && is_procedure_path(path)
            );
            let catalog = if is_path {
                manager.resolve_catalog_reference(None)?.to_string()
            } else {
                let status = manager.get_table_or_view(&parts).await?;
                if !matches!(status.kind, TableKind::Table { .. }) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Lakehouse procedure '{procedure_name}' requires a table, but '{}' is a view",
                        parts.join(".")
                    )));
                }
                manager
                    .resolve_table_reference_with_default_catalog(
                        &manager.resolve_catalog_reference(None)?,
                        &parts,
                    )?
                    .catalog()
                    .to_string()
            };
            let registry = context.extension::<DataSourceRegistry>()?;
            let provider = registry
                .get_lake_source(&format)?
                .procedure_provider()
                .ok_or_else(|| {
                    PlanServiceError::Unsupported(format!(
                        "Lake source '{format}' does not provide procedures"
                    ))
                })?;
            let proc_def = match provider.get_procedure(&procedure_name) {
                LakeProcedureResolution::Supported(proc_def) => proc_def,
                LakeProcedureResolution::Unsupported { reason } => {
                    return Err(PlanServiceError::Unsupported(reason));
                }
                LakeProcedureResolution::Unrecognized => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Procedure not found: {format}.{procedure_name}"
                    )));
                }
            };
            let table_arg = parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            let mut named = Vec::with_capacity(arguments.len());
            for &(name_sym, expr_id) in arguments {
                let name = require_symbol(graph.symbols(), name_sym)?;
                named.push((name, BoundProcedureArg::Expr(expr_id)));
            }
            Ok((
                ResolvedLakeProcedure {
                    catalog,
                    namespace: vec![format.clone()],
                    lake_source: format,
                    provider,
                    procedure: proc_def,
                },
                vec![BoundProcedureArg::LiteralString(table_arg)],
                named,
            ))
        }
    }
}

/// Stage 1: validates procedure existence, target, and parameter arity during source collection
/// and returns its output schema and effect metadata.
pub(crate) async fn resolve_native_procedure_command(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    _scope_id: u32,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing procedure command {}", command_id.0))
    })?;
    let CommandKind::Procedure(proc_cmd) = &command.kind else {
        return Err(PlanServiceError::InvalidInput(
            "expected native Procedure command".to_string(),
        ));
    };
    let (resolved, positional, named) =
        lookup_procedure_for_command(&op.context, graph, proc_cmd).await?;
    resolved.procedure.validate()?;
    let _ = bind_procedure_arguments(&resolved.procedure, positional, named)?;
    let output_schema = resolved.procedure.schema();
    let effect = match resolved.procedure.access {
        LakeProcedureAccess::MetadataRead => CommandEffect::ReadOnly,
        LakeProcedureAccess::MetadataCommit => CommandEffect::DataPublication,
    };
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let schema = schema_from_arrow(&mut symbols, &mut data_types, output_schema.as_ref())?;
    Ok(ExternalSchemaDescription {
        symbols,
        data_types,
        schema,
        expression_target_schema: None,
        effect,
        requires_driver_handle: false,
    })
}

/// Stage 2: evaluates already-analyzed and bound procedure argument expressions from `physical`
/// and pins the lazy `LakeProcedureBuilder` in `op.registry`.
pub(crate) async fn finalize_native_procedure_builder(
    op: &mut PlanningOperation,
    physical: &PhysicalPlan,
    command_id: CommandId,
) -> PlanServiceResult<()> {
    let graph = physical.graph();
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing procedure command {}", command_id.0))
    })?;
    let CommandKind::Procedure(proc_cmd) = &command.kind else {
        return Ok(());
    };
    let site = command.site().ok_or_else(|| {
        PlanServiceError::InvalidInput("procedure command missing site id".to_string())
    })?;
    let (resolved, positional, named) =
        lookup_procedure_for_command(&op.context, graph, proc_cmd).await?;
    let builder = plan_lake_procedure_native(op, graph, resolved, positional, named).await?;
    op.registry.register_site_builder(0, site.0, builder);
    Ok(())
}

async fn plan_lake_procedure_native(
    op: &PlanningOperation,
    graph: &PlanGraph,
    resolved: ResolvedLakeProcedure,
    arguments: Vec<BoundProcedureArg>,
    named_arguments: Vec<(String, BoundProcedureArg)>,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let ResolvedLakeProcedure {
        catalog: procedure_catalog,
        namespace: procedure_namespace,
        lake_source: lake_source_name,
        provider,
        procedure,
    } = resolved;
    let context = &op.context;
    let config = &op.config;
    let manager = context.extension::<CatalogManager>()?;
    let registry = context.extension::<DataSourceRegistry>()?;
    procedure.validate()?;

    let bound = bind_procedure_arguments(&procedure, arguments, named_arguments)?;

    let mut values = Vec::with_capacity(bound.len());
    for (parameter, argument) in procedure.parameters.iter().zip(bound) {
        values.push(match argument {
            Some(BoundProcedureArg::LiteralString(text)) => {
                evaluate_literal_string_argument(text, parameter.data_type)?
            }
            Some(BoundProcedureArg::Expr(expr_id)) => {
                let source = expr_arrow_data_type(graph, expr_id)?;
                if lake_source_name == "delta"
                    && procedure.name == "restore"
                    && parameter.data_type == LakeProcedureDataType::TimestampMicros
                    && !matches!(
                        source,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Timestamp(..)
                            | DataType::Date32
                            | DataType::Date64
                    )
                {
                    return Err(PlanServiceError::InvalidInput(
                        "RESTORE TIMESTAMP AS OF requires a string or timestamp expression"
                            .to_string(),
                    ));
                }
                evaluate_procedure_graph_argument(op, graph, expr_id, &source, parameter.data_type)?
            }
            None => LakeProcedureValue::Null,
        });
    }

    let mut invocation = LakeProcedureInvocation {
        arguments: values,
        procedure,
    };
    let location_reservation = if lake_source_name == "iceberg"
        && matches!(
            invocation.procedure.name.as_str(),
            "migrate" | "snapshot" | "register_table"
        ) {
        bind_iceberg_catalog_procedure_tables(
            context,
            config,
            &manager,
            &procedure_catalog,
            &mut invocation,
        )
        .await?
    } else {
        None
    };

    let (target, mut planning_target, relation_options) = match &invocation.procedure.target {
        LakeProcedureTarget::Catalog => (
            None,
            LakeProcedurePlanningTarget::Catalog {
                catalog: procedure_catalog.clone(),
            },
            None,
        ),
        LakeProcedureTarget::Table { parameter }
        | LakeProcedureTarget::TableOrPath { parameter } => {
            let Some(LakeProcedureValue::Utf8(table_name)) = invocation.argument(parameter) else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure target argument '{parameter}' must be a non-null string"
                )));
            };
            let table_reference = parse_multipart_identifier(table_name)?;
            if matches!(
                invocation.procedure.target,
                LakeProcedureTarget::TableOrPath { .. }
            ) && let [format, path] = table_reference.as_slice()
                && format.eq_ignore_ascii_case(&lake_source_name)
                && is_procedure_path(path)
            {
                let info = procedure_path_source(path.clone());
                (
                    Some(LakeProcedureTableTarget::Path {
                        location: path.clone(),
                    }),
                    LakeProcedurePlanningTarget::Table {
                        info: Box::new(info),
                        predicates: vec![],
                        input: None,
                    },
                    None,
                )
            } else {
                let validate_procedure_catalog = |catalog: &str| {
                    if !catalog.eq_ignore_ascii_case(&procedure_catalog) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "Cannot run procedure from catalog '{procedure_catalog}' against table '{}' in catalog '{catalog}'",
                            table_reference.join("."),
                        )));
                    }
                    Ok(())
                };
                let full_lookup = match manager.resolve_table_reference_with_default_catalog(
                    &procedure_catalog,
                    &table_reference,
                ) {
                    Ok(resolved_table) => {
                        validate_procedure_catalog(resolved_table.catalog())?;
                        manager
                            .get_table_by_reference(&resolved_table)
                            .await
                            .map(|status| (resolved_table, status))
                    }
                    Err(error) => Err(error),
                };
                let (resolved_table, table_status, relation_options) = match full_lookup {
                    Ok((resolved_table, status)) => (resolved_table, status, None),
                    Err(
                        error @ (CatalogError::NotFound(_, _)
                        | CatalogError::NotSupported(_)
                        | CatalogError::InvalidNamespace(_)
                        | CatalogError::InvalidArgument(_)),
                    ) => {
                        let [base @ .., suffix] = table_reference.as_slice() else {
                            return Err(error.into());
                        };
                        let Some(relation_write) =
                            provider.table_relation_write(&invocation.procedure.name, suffix)
                        else {
                            return Err(error.into());
                        };
                        if base.is_empty() {
                            return Err(error.into());
                        }
                        let base_table = match manager
                            .resolve_table_reference_with_default_catalog(&procedure_catalog, base)
                        {
                            Ok(base_table) => base_table,
                            Err(
                                CatalogError::NotFound(_, _)
                                | CatalogError::NotSupported(_)
                                | CatalogError::InvalidNamespace(_)
                                | CatalogError::InvalidArgument(_),
                            ) => return Err(error.into()),
                            Err(base_error) => return Err(base_error.into()),
                        };
                        validate_procedure_catalog(base_table.catalog())?;
                        match relation_write {
                            LakeRelationWrite::Options(items) => {
                                let status = manager.get_table_by_reference(&base_table).await?;
                                (base_table, status, Some(items))
                            }
                            LakeRelationWrite::Disallowed { reason } => {
                                let status = match manager.get_table_by_reference(&base_table).await
                                {
                                    Ok(status) => status,
                                    Err(
                                        CatalogError::NotFound(_, _)
                                        | CatalogError::NotSupported(_)
                                        | CatalogError::InvalidNamespace(_)
                                        | CatalogError::InvalidArgument(_),
                                    ) => return Err(error.into()),
                                    Err(base_error) => return Err(base_error.into()),
                                };
                                if matches!(
                                    &status.kind,
                                    TableKind::Table { format, .. }
                                        if format.eq_ignore_ascii_case(&lake_source_name)
                                ) {
                                    return Err(PlanServiceError::InvalidInput(reason));
                                }
                                return Err(error.into());
                            }
                        }
                    }
                    Err(error) => return Err(error.into()),
                };
                let TableKind::Table {
                    location,
                    format,
                    properties,
                    ..
                } = &table_status.kind
                else {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Lakehouse procedure target is not a table: {}",
                        table_name_for_display(&table_status)
                    )));
                };
                if !format.eq_ignore_ascii_case(&lake_source_name) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Procedure '{}' is provided by lake source '{lake_source_name}' and cannot target table '{}' with format '{format}'",
                        invocation.procedure.name,
                        table_name_for_display(&table_status)
                    )));
                }
                let options = vec![OptionLayer::TablePropertyList {
                    items: properties.clone(),
                }];
                let mut canonical_table = vec![resolved_table.catalog().to_string()];
                canonical_table.extend(table_status.database.iter().cloned());
                canonical_table.push(table_status.name.clone());
                let planning = resolve_procedure_table_planning(
                    context,
                    manager.as_ref(),
                    &canonical_table,
                    format,
                    invocation.procedure.access,
                )
                .await?;
                (
                    Some(LakeProcedureTableTarget::Table {
                        binding: Box::new(LakehouseTableBinding::from_execution(&planning.binding)),
                    }),
                    LakeProcedurePlanningTarget::Table {
                        info: Box::new(SourceInfo {
                            paths: location.iter().cloned().collect(),
                            lakehouse_table: Some(planning.access),
                            schema: None,
                            constraints: Default::default(),
                            partition_by: vec![],
                            bucket_by: None,
                            sort_order: vec![],
                            options,
                            read_case_sensitive: config.case_sensitive,
                            snapshot_pins: None,
                        }),
                        predicates: vec![],
                        input: None,
                    },
                    relation_options,
                )
            }
        }
    };

    let call = LakeProcedureCall {
        invocation_id: LakeProcedureInvocationId(Uuid::new_v4().to_string()),
        catalog: procedure_catalog,
        namespace: procedure_namespace,
        lake_source: lake_source_name,
        target,
        invocation,
    };

    if let LakeProcedurePlanningTarget::Table {
        info,
        predicates,
        input,
    } = &mut planning_target
    {
        if !config.lakehouse_options.is_empty() {
            info.options.push(OptionLayer::OptionList {
                items: config.lakehouse_options.clone(),
            });
        }
        if let Some(items) = relation_options {
            info.options.push(OptionLayer::OptionList { items });
        }
        for parameter in &call.invocation.procedure.parameters {
            if parameter.data_type == LakeProcedureDataType::RelationName {
                if let Some(LakeProcedureValue::Utf8(name)) =
                    call.invocation.argument(&parameter.name)
                {
                    if input.is_some() {
                        return Err(PlanServiceError::InvalidInput(
                            "A procedure can have only one relational input".to_string(),
                        ));
                    }
                    let parts = parse_multipart_identifier(name)?;
                    let mut scan_graph =
                        PlanGraph::from_empty(op.plan_context(), false, Origin::none());
                    let site = scan_graph
                        .allocate_site_id()
                        .map_err(PlanBackendError::from)?;
                    let name_syms = parts
                        .iter()
                        .map(|p| scan_graph.intern_symbol(p))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(PlanBackendError::from)?;
                    let rel_id = scan_graph
                        .add_relation_detached(Relation::new(
                            RelationKind::Scan(Scan {
                                site,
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
                    scan_graph
                        .set_relation_root(rel_id)
                        .map_err(PlanBackendError::from)?;

                    let compiled = Box::pin(compile(op.child(), scan_graph)).await?;
                    let state = context.state();
                    let physical = build_execution_plan(
                        &compiled.plan,
                        compiled.lease(),
                        compiled.kernels(),
                        &state,
                    )
                    .await?;
                    let physical = crate::execute::optimize_physical_plan(physical, &state)?;
                    let provider = Arc::new(ExecutionPlanTableProvider { plan: physical });
                    let logical =
                        LogicalPlanBuilder::scan(name.clone(), provider_as_source(provider), None)?
                            .build()?;
                    *input = Some(Box::new(logical));
                }
                continue;
            }
            if parameter.data_type != LakeProcedureDataType::SqlPredicate {
                continue;
            }
            let Some(LakeProcedureValue::Utf8(sql)) = call.invocation.argument(&parameter.name)
            else {
                continue;
            };
            let metadata = registry
                .get_lake_source(&call.lake_source)?
                .infer_metadata(&context.state(), *info.clone())
                .await?;
            let expr = parse_and_resolve_procedure_predicate(op, sql, &metadata.schema).await?;
            predicates.push(LakeProcedurePredicate {
                name: parameter.name.clone(),
                expr,
                schema: metadata.schema,
            });
        }
    }

    Ok(Arc::new(LakeProcedureBuilder {
        provider,
        planning_target,
        call,
        reservation: location_reservation,
    }))
}

struct ExecutionPlanTableProvider {
    plan: Arc<dyn ExecutionPlan>,
}

impl std::fmt::Debug for ExecutionPlanTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionPlanTableProvider")
            .field("schema", &self.plan.schema())
            .finish()
    }
}

#[async_trait]
impl TableProvider for ExecutionPlanTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(indices) = projection {
            let schema = self.plan.schema();
            let exprs = indices
                .iter()
                .map(|&idx| {
                    let field = schema.field(idx);
                    (
                        Arc::new(PhysicalColumn::new(field.name(), idx))
                            as Arc<dyn datafusion::physical_plan::PhysicalExpr>,
                        field.name().clone(),
                    )
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(ProjectionExec::try_new(
                exprs,
                Arc::clone(&self.plan),
            )?))
        } else {
            Ok(Arc::clone(&self.plan))
        }
    }
}

struct LakeProcedureBuilder {
    provider: Arc<dyn LakeProcedureProvider>,
    planning_target: LakeProcedurePlanningTarget,
    call: LakeProcedureCall,
    reservation: Option<ManagedLocationReservation>,
}

#[async_trait]
impl PinnedPlanBuilder for LakeProcedureBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let plan = self
            .provider
            .plan_physical_procedure(state, self.planning_target.clone(), &self.call)
            .await?;
        let mut implementation = plan.implementation;
        if plan.root_placement == LakeProcedureRootPlacement::Coordinator
            && implementation.output_partitioning().partition_count() != 1
        {
            implementation = Arc::new(CoalescePartitionsExec::new(implementation));
        }
        let exec =
            LakeProcedureExec::try_new(self.call.clone(), implementation, plan.root_placement)?
                .with_reservation(self.reservation.clone());
        Ok(Arc::new(exec))
    }
}

fn expr_arrow_data_type(graph: &PlanGraph, expr_id: ExpressionId) -> PlanServiceResult<DataType> {
    let expr = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing procedure argument {}", expr_id.0))
    })?;
    let Deferred::Ready(field) = &expr.field else {
        return Err(PlanServiceError::InvalidInput(
            "unresolved procedure argument type".to_string(),
        ));
    };
    let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), field)?;
    Ok(arrow_field.data_type().clone())
}

fn evaluate_literal_string_argument(
    text: String,
    data_type: LakeProcedureDataType,
) -> PlanServiceResult<LakeProcedureValue> {
    match data_type {
        LakeProcedureDataType::Utf8
        | LakeProcedureDataType::SqlPredicate
        | LakeProcedureDataType::RelationName => Ok(LakeProcedureValue::Utf8(text)),
        other => Err(PlanServiceError::InvalidInput(format!(
            "cannot pass table target string for procedure argument type {other:?}"
        ))),
    }
}

fn procedure_target_arrow_type(data_type: LakeProcedureDataType, timezone: &str) -> DataType {
    match data_type {
        LakeProcedureDataType::Boolean => DataType::Boolean,
        LakeProcedureDataType::Int32 => DataType::Int32,
        LakeProcedureDataType::Int64 => DataType::Int64,
        LakeProcedureDataType::Utf8
        | LakeProcedureDataType::SqlPredicate
        | LakeProcedureDataType::RelationName => DataType::Utf8,
        LakeProcedureDataType::TimestampMicros => {
            let tz_label = sail_common_datafusion::utils::datetime::arrow_timezone_label(timezone);
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(tz_label.as_ref())))
        }
        LakeProcedureDataType::StringArray => {
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
        }
        LakeProcedureDataType::Int64Array => {
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        }
        LakeProcedureDataType::StringMap => DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                false,
            )),
            false,
        ),
    }
}

fn evaluate_procedure_graph_argument(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    source: &DataType,
    data_type: LakeProcedureDataType,
) -> PlanServiceResult<LakeProcedureValue> {
    if matches!(
        data_type,
        LakeProcedureDataType::Boolean
            | LakeProcedureDataType::Utf8
            | LakeProcedureDataType::SqlPredicate
            | LakeProcedureDataType::RelationName
    ) {
        if data_type == LakeProcedureDataType::Boolean {
            if source.is_numeric() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure argument cannot be implicitly cast from {source} to Boolean"
                )));
            }
        } else if source.is_nested() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure argument cannot be implicitly cast from {source} to String"
            )));
        }
    }
    if matches!(
        data_type,
        LakeProcedureDataType::Int64Array | LakeProcedureDataType::StringArray
    ) {
        match source {
            DataType::Null => {}
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => {
                if data_type == LakeProcedureDataType::StringArray && field.data_type().is_nested()
                {
                    return Err(PlanServiceError::InvalidInput(
                        "Procedure string array argument cannot contain nested elements"
                            .to_string(),
                    ));
                }
            }
            _ => {
                return Err(PlanServiceError::InvalidInput(
                    "Procedure array argument must be an array".to_string(),
                ));
            }
        }
    }

    let empty_schema = Arc::new(Schema::empty());
    let phys = build_physical_expression(
        graph,
        expr_id,
        &empty_schema,
        op.kernels.as_ref(),
        &op.registry,
    )
    .map_err(|error| {
        PlanServiceError::InvalidInput(format!(
            "Procedure arguments must be foldable constants: {error}"
        ))
    })?;
    let target_type = procedure_target_arrow_type(data_type, &op.config.session_timezone);
    let target_field = Field::new("arg", target_type, true);
    let casted = build_physical_cast(
        phys,
        &target_field,
        false,
        op.config.ansi_mode,
        &op.config.session_timezone,
        &empty_schema,
    )
    .map_err(|error| {
        PlanServiceError::InvalidInput(format!(
            "Procedure arguments must be foldable constants: {error}"
        ))
    })?;
    let batch = RecordBatch::try_new_with_options(
        empty_schema,
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(PlanBackendError::from)?;
    let value = match casted.evaluate(&batch).map_err(|error| {
        PlanServiceError::InvalidInput(format!(
            "Procedure arguments must be foldable constants: {error}"
        ))
    })? {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(arr) if !arr.is_empty() => ScalarValue::try_from_array(&arr, 0)
            .map_err(|error| {
                PlanServiceError::InvalidInput(format!(
                    "Procedure arguments must be foldable constants: {error}"
                ))
            })?,
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "Procedure argument produced no value".to_string(),
            ));
        }
    };
    scalar_to_procedure_value(value)
}

async fn parse_and_resolve_procedure_predicate(
    op: &PlanningOperation,
    sql: &str,
    schema: &Arc<Schema>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let mut child_catalog = op.catalog_state.clone();
    let fragment = op.require_sql_frontend()?.translate_sql_expr(
        sql,
        op.plan_context(),
        &mut child_catalog,
    )?;
    let (df_expr, is_volatile) = crate::services::dml::resolve_row_level_expr_fragment(
        op,
        &fragment,
        Some(child_catalog),
        schema,
        None,
        None,
    )
    .await?;
    if is_volatile || df_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Procedure predicates must be deterministic".to_string(),
        ));
    }
    Ok(df_expr)
}

async fn bind_iceberg_catalog_procedure_tables(
    context: &SessionContext,
    config: &ServicePlanConfig,
    manager: &CatalogManager,
    procedure_catalog: &str,
    invocation: &mut LakeProcedureInvocation,
) -> PlanServiceResult<Option<ManagedLocationReservation>> {
    let register = invocation.procedure.name == "register_table";
    let mut destination = None;
    for (parameter, value) in invocation
        .procedure
        .parameters
        .iter()
        .zip(&mut invocation.arguments)
    {
        if matches!(parameter.name.as_str(), "source_table" | "table")
            && let LakeProcedureValue::Utf8(name) = value
        {
            if name.is_empty() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot handle an empty identifier for argument {}",
                    parameter.name
                )));
            }
            let parts = parse_multipart_identifier(name)?;
            let parts = if register {
                let reference = manager
                    .resolve_table_reference_with_default_catalog(procedure_catalog, &parts)?;
                if reference.catalog() != procedure_catalog {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot run procedure from catalog '{procedure_catalog}' against table '{name}' in catalog '{}'",
                        reference.catalog()
                    )));
                }
                reference.into_parts()
            } else {
                manager.resolve_fully_qualified_object_name(&parts)?
            };
            *name = parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            if parameter.name == "table" {
                destination = Some(parts);
            }
        }
    }
    if !matches!(
        invocation.argument("location"),
        Some(LakeProcedureValue::Null)
    ) {
        return Ok(None);
    }
    let Some(parts) = destination else {
        return Ok(None);
    };
    let Some(catalog) = parts.first() else {
        return Err(PlanServiceError::InvalidInput(
            "Missing destination catalog".to_string(),
        ));
    };
    let location = match invocation.argument("properties") {
        Some(LakeProcedureValue::StringMap(properties)) => properties.get("location").cloned(),
        _ => None,
    };
    let location = if let Some(location) = location {
        location
    } else if manager
        .catalog_capabilities(catalog)?
        .contains(&sail_catalog::lakehouse::LakehouseCapability::IcebergRestCommit)
    {
        return Ok(None);
    } else {
        resolve_default_table_location(context, config, &parts).await?
    };
    if let Some((_, value)) = invocation
        .procedure
        .parameters
        .iter()
        .zip(&mut invocation.arguments)
        .find(|(param, _)| param.name == "location")
    {
        *value = LakeProcedureValue::Utf8(location);
    }
    Ok(None)
}

struct ProcedureTablePlanning {
    binding: LakehouseExecutionContext,
    access: LakehouseExecutionContext,
}

async fn resolve_procedure_table_planning(
    ctx: &SessionContext,
    manager: &CatalogManager,
    table: &[String],
    format: &str,
    access: LakeProcedureAccess,
) -> PlanServiceResult<ProcedureTablePlanning> {
    let resolved = manager
        .resolve_lakehouse_table(
            table,
            ResolveLakehouseTableRequest {
                catalog_table: table.to_vec(),
                operation: LakehouseOperation::Maintenance,
                requested_format: Some(LakehouseFormat::from_format_name(format)),
                options: vec![],
            },
        )
        .await?;
    let binding = resolved.execution.clone();
    let purpose = match access {
        LakeProcedureAccess::MetadataRead => TableAccessPurpose::MetadataRead,
        LakeProcedureAccess::MetadataCommit => TableAccessPurpose::Commit,
    };
    let access = begin_table_access_and_install_credentials(
        ctx,
        table,
        None,
        binding.clone(),
        purpose,
        resolved.initial_credentials,
    )
    .await?;
    Ok(ProcedureTablePlanning { binding, access })
}

fn bind_procedure_arguments<T>(
    procedure: &LakeProcedure,
    positional: Vec<T>,
    named: Vec<(String, T)>,
) -> PlanServiceResult<Vec<Option<T>>> {
    if positional.len() > procedure.parameters.len() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Too many arguments for procedure '{}': expected at most {}, got {}",
            procedure.name,
            procedure.parameters.len(),
            positional.len()
        )));
    }
    let mut values: Vec<Option<T>> = (0..procedure.parameters.len()).map(|_| None).collect();
    for (index, value) in positional.into_iter().enumerate() {
        values[index] = Some(value);
    }
    for (name, value) in named {
        let index = procedure
            .parameters
            .iter()
            .position(|parameter| parameter.name.eq_ignore_ascii_case(&name))
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "Unknown argument '{name}' for procedure '{}'",
                    procedure.name
                ))
            })?;
        if values[index].is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Duplicate argument '{}' for procedure '{}'",
                procedure.parameters[index].name, procedure.name
            )));
        }
        values[index] = Some(value);
    }

    procedure
        .parameters
        .iter()
        .zip(values)
        .map(|(parameter, value)| match value {
            Some(value) => Ok(Some(value)),
            None if parameter.required => Err(PlanServiceError::InvalidInput(format!(
                "Missing required argument '{}' for procedure '{}'",
                parameter.name, procedure.name
            ))),
            None => Ok(None),
        })
        .collect()
}

fn scalar_to_procedure_value(value: ScalarValue) -> PlanServiceResult<LakeProcedureValue> {
    if value.is_null() {
        return Ok(LakeProcedureValue::Null);
    }
    match value {
        value @ ScalarValue::Map(_) => scalar_to_string_map(&value),
        ScalarValue::List(array) => {
            if array.len() != 1 {
                return Err(PlanServiceError::InvalidInput(
                    "Procedure array argument must be scalar".to_string(),
                ));
            }
            let values = array.value(0);
            if let Some(strings) = values.as_any().downcast_ref::<StringArray>() {
                return Ok(LakeProcedureValue::StringArray(
                    strings
                        .iter()
                        .map(|value| value.map(str::to_owned))
                        .collect(),
                ));
            }
            let values = values
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(
                        "Unsupported procedure array element type".to_string(),
                    )
                })?;
            Ok(LakeProcedureValue::Int64Array(values.iter().collect()))
        }
        ScalarValue::Boolean(Some(value)) => Ok(LakeProcedureValue::Boolean(value)),
        ScalarValue::Int32(Some(value)) => Ok(LakeProcedureValue::Int32(value)),
        ScalarValue::Int64(Some(value)) => Ok(LakeProcedureValue::Int64(value)),
        ScalarValue::Utf8(Some(value)) => Ok(LakeProcedureValue::Utf8(value)),
        ScalarValue::TimestampMicrosecond(Some(value), _) => {
            Ok(LakeProcedureValue::TimestampMicros(value))
        }
        value => Err(PlanServiceError::InvalidInput(format!(
            "Unsupported procedure argument value after cast: {value:?}"
        ))),
    }
}

fn scalar_to_string_map(value: &ScalarValue) -> PlanServiceResult<LakeProcedureValue> {
    let ScalarValue::Map(array) = value else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot cast procedure argument {value:?} to map<string,string>"
        )));
    };
    let mut rows = array.iter();
    let row = rows.next().ok_or_else(|| {
        PlanServiceError::InvalidInput(
            "Procedure map argument must contain exactly one scalar value".to_string(),
        )
    })?;
    if rows.next().is_some() {
        return Err(PlanServiceError::InvalidInput(
            "Procedure map argument must contain exactly one scalar value".to_string(),
        ));
    }
    let Some(entries) = row else {
        return Ok(LakeProcedureValue::Null);
    };
    let [keys, values] = entries.columns() else {
        return Err(PlanServiceError::InvalidInput(
            "Procedure map argument must contain key and value columns".to_string(),
        ));
    };
    let keys = keys.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        PlanServiceError::InvalidInput("Procedure map keys must be strings".to_string())
    })?;
    let values = values
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput("Procedure map values must be strings".to_string())
        })?;
    let mut result = BTreeMap::new();
    for index in 0..keys.len() {
        if keys.is_null(index) || values.is_null(index) {
            return Err(PlanServiceError::InvalidInput(
                "Procedure map keys and values must not be null".to_string(),
            ));
        }
        let key = keys.value(index).to_string();
        if result
            .insert(key.clone(), values.value(index).to_string())
            .is_some()
        {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure map argument contains duplicate key '{key}'"
            )));
        }
    }
    Ok(LakeProcedureValue::StringMap(result))
}

fn table_name_for_display(status: &TableStatus) -> String {
    status
        .catalog
        .iter()
        .chain(status.database.iter())
        .chain(std::iter::once(&status.name))
        .cloned()
        .collect::<Vec<_>>()
        .join(".")
}

fn is_procedure_path(path: &str) -> bool {
    Path::new(path).is_absolute() || path.starts_with('/') || path.contains(":/")
}

fn procedure_path_source(path: String) -> SourceInfo {
    SourceInfo {
        paths: vec![path],
        lakehouse_table: None,
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![],
        read_case_sensitive: true,
        snapshot_pins: None,
    }
}
