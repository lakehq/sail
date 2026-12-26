// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, execute_stream};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, LogicalPlanBuilder};
use futures::TryStreamExt;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::spec;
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
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::kernel::build_datafusion_filter_expression;
use sail_plan_backend::registry::{FunctionKernels, PinnedPlanBuilder};
use sail_plan_core::graph::{CommandEffect, Deferred, PlanRoot, RelationKind};
use uuid::Uuid;

use crate::compile::{analyze_spec, compile_spec};
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::services::command::{normalize_table_location_url, resolve_default_table_location};

struct ResolvedLakeProcedure {
    catalog: String,
    namespace: Vec<String>,
    lake_source: String,
    provider: Arc<dyn LakeProcedureProvider>,
    procedure: LakeProcedure,
}

pub(crate) async fn resolve_call_procedure(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    procedure_name: &spec::ObjectName,
    arguments: &[spec::Expr],
    named_arguments: &[(spec::Identifier, spec::Expr)],
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let procedure_parts: Vec<&str> = procedure_name.parts().iter().map(AsRef::as_ref).collect();
    let (procedure_catalog, procedure_namespace, procedure_leaf) = match procedure_parts.as_slice()
    {
        [namespace, procedure] => (None, *namespace, *procedure),
        [catalog, namespace, procedure] => (Some(*catalog), *namespace, *procedure),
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
            LakeProcedureResolution::Supported(procedure) => {
                resolved_procedure = Some((lake_source_name, provider, procedure));
                break;
            }
            LakeProcedureResolution::Unsupported { reason } => {
                return Err(PlanServiceError::Unsupported(reason));
            }
            LakeProcedureResolution::Unrecognized => {}
        }
    }
    let Some((lake_source_name, provider, procedure)) = resolved_procedure else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Procedure not found: {}",
            procedure_parts.join(".")
        )));
    };
    plan_lake_procedure(
        context,
        config,
        kernels,
        ResolvedLakeProcedure {
            catalog: procedure_catalog.to_string(),
            namespace: procedure_namespace,
            lake_source: lake_source_name,
            provider,
            procedure,
        },
        arguments.to_vec(),
        named_arguments.to_vec(),
    )
    .await
}

pub(crate) async fn resolve_call_table_procedure(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    format: &str,
    procedure_name: &str,
    target: &spec::LakehouseCommandTarget,
    arguments: &[(spec::Identifier, spec::Expr)],
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let table = match target {
        spec::LakehouseCommandTarget::Table(table) => table.clone(),
        spec::LakehouseCommandTarget::Path(path) => {
            let url = normalize_table_location_url(path)?;
            spec::ObjectName::from([format.to_string(), url])
        }
    };
    let manager = context.extension::<CatalogManager>()?;
    let parts: Vec<String> = table.into();
    let is_path = matches!(parts.as_slice(), [source, path] if source.eq_ignore_ascii_case(format) && is_procedure_path(path));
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
        .get_lake_source(format)?
        .procedure_provider()
        .ok_or_else(|| {
            PlanServiceError::Unsupported(format!(
                "Lake source '{format}' does not provide procedures"
            ))
        })?;
    let procedure = match provider.get_procedure(procedure_name) {
        LakeProcedureResolution::Supported(procedure) => procedure,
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
    plan_lake_procedure(
        context,
        config,
        kernels,
        ResolvedLakeProcedure {
            catalog,
            namespace: vec![format.to_string()],
            lake_source: format.to_string(),
            provider,
            procedure,
        },
        vec![spec::Expr::Literal(spec::Literal::Utf8 {
            value: Some(table_arg),
        })],
        arguments.to_vec(),
    )
    .await
}

async fn plan_lake_procedure(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    resolved: ResolvedLakeProcedure,
    arguments: Vec<spec::Expr>,
    named_arguments: Vec<(spec::Identifier, spec::Expr)>,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffect,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let ResolvedLakeProcedure {
        catalog: procedure_catalog,
        namespace: procedure_namespace,
        lake_source: lake_source_name,
        provider,
        procedure,
    } = resolved;
    let manager = context.extension::<CatalogManager>()?;
    let registry = context.extension::<DataSourceRegistry>()?;
    procedure.validate()?;

    let bound = bind_procedure_arguments(
        &procedure,
        arguments,
        named_arguments
            .into_iter()
            .map(|(name, value)| (name.as_ref().to_string(), value))
            .collect(),
    )?;

    let mut values = Vec::with_capacity(bound.len());
    for (parameter, argument) in procedure.parameters.iter().zip(bound) {
        values.push(match argument {
            Some(argument) => {
                if lake_source_name == "delta"
                    && procedure.name == "restore"
                    && parameter.data_type == LakeProcedureDataType::TimestampMicros
                {
                    let source =
                        infer_scalar_expr_type(context, config, Arc::clone(&kernels), &argument)
                            .await?;
                    if !matches!(
                        source,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Timestamp(..)
                            | DataType::Date32
                            | DataType::Date64
                    ) {
                        return Err(PlanServiceError::InvalidInput(
                            "RESTORE TIMESTAMP AS OF requires a string or timestamp expression"
                                .to_string(),
                        ));
                    }
                }
                evaluate_procedure_argument(
                    context,
                    config,
                    Arc::clone(&kernels),
                    argument,
                    parameter.data_type,
                )
                .await?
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
            let table_ast = sail_sql_analyzer::parser::parse_object_name(table_name)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let table_name = sail_sql_analyzer::expression::from_ast_object_name(table_ast)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let table_reference: Vec<String> = table_name.into();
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
                    let ast_name = sail_sql_analyzer::parser::parse_object_name(name)
                        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                    let spec_name = sail_sql_analyzer::expression::from_ast_object_name(ast_name)
                        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                    let table = spec::ReadNamedTable {
                        name: spec_name,
                        temporal: None,
                        sample: None,
                        options: vec![],
                    };
                    let relation = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Read {
                        read_type: spec::ReadType::NamedTable(Box::new(table)),
                        is_streaming: false,
                    }));
                    let compiled = Box::pin(compile_spec(
                        context,
                        config,
                        Arc::clone(&kernels),
                        &relation,
                    ))
                    .await?;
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
            let expr = parse_and_resolve_procedure_predicate(
                context,
                config,
                Arc::clone(&kernels),
                sql,
                Arc::clone(&metadata.schema),
            )
            .await?;
            predicates.push(LakeProcedurePredicate {
                name: parameter.name.clone(),
                expr,
                schema: metadata.schema,
            });
        }
    }

    let output_schema = call.invocation.procedure.schema();
    let effect = match call.invocation.procedure.access {
        LakeProcedureAccess::MetadataRead => CommandEffect::ReadOnly,
        LakeProcedureAccess::MetadataCommit => CommandEffect::DataPublication,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(LakeProcedureBuilder {
        provider,
        planning_target,
        call,
        reservation: location_reservation,
    });
    Ok((output_schema, effect, builder))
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

async fn infer_scalar_expr_type(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: &spec::Expr,
) -> PlanServiceResult<DataType> {
    let query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
        input: None,
        expressions: vec![expr.clone()],
    }));
    let (analyzed, _) = Box::pin(analyze_spec(context, config, kernels, &query)).await?;
    let graph = analyzed.graph();
    let PlanRoot::Relation(root) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "expected relation root when inferring procedure argument type".to_string(),
        ));
    };
    let Some(rel) = graph.relation(root) else {
        return Err(PlanServiceError::InvalidInput(
            "missing analyzed relation".to_string(),
        ));
    };
    let Deferred::Ready(rel_schema) = &rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "unresolved procedure argument schema".to_string(),
        ));
    };
    let arrow_schema = relation_schema_to_arrow(graph.symbols(), graph.data_types(), rel_schema)?;
    let field = arrow_schema.fields().first().ok_or_else(|| {
        PlanServiceError::InvalidInput("empty procedure argument projection".to_string())
    })?;
    Ok(field.data_type().clone())
}

async fn evaluate_scalar_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    expr: spec::Expr,
) -> PlanServiceResult<ScalarValue> {
    let query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
        input: None,
        expressions: vec![expr],
    }));
    let compiled = Box::pin(compile_spec(context, config, kernels, &query)).await?;
    let state = context.state();
    let physical =
        build_execution_plan(&compiled.plan, compiled.lease(), compiled.kernels(), &state).await?;
    let physical = crate::execute::optimize_physical_plan(physical, &state)?;
    let mut stream = execute_stream(physical, context.task_ctx())?;
    let mut result = None;
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() > 0 && batch.num_columns() > 0 {
            result = Some(ScalarValue::try_from_array(batch.column(0), 0)?);
            break;
        }
    }
    result.ok_or_else(|| {
        PlanServiceError::InvalidInput("Procedure argument produced no value".to_string())
    })
}

async fn evaluate_procedure_argument(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    argument: spec::Expr,
    data_type: LakeProcedureDataType,
) -> PlanServiceResult<LakeProcedureValue> {
    if matches!(
        data_type,
        LakeProcedureDataType::Boolean
            | LakeProcedureDataType::Utf8
            | LakeProcedureDataType::SqlPredicate
            | LakeProcedureDataType::RelationName
    ) {
        let source =
            infer_scalar_expr_type(context, config, Arc::clone(&kernels), &argument).await?;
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
        let source =
            infer_scalar_expr_type(context, config, Arc::clone(&kernels), &argument).await?;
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
    let target = match data_type {
        LakeProcedureDataType::Boolean => spec::DataType::Boolean,
        LakeProcedureDataType::Int32 => spec::DataType::Int32,
        LakeProcedureDataType::Int64 => spec::DataType::Int64,
        LakeProcedureDataType::Utf8
        | LakeProcedureDataType::SqlPredicate
        | LakeProcedureDataType::RelationName => spec::DataType::Utf8,
        LakeProcedureDataType::TimestampMicros => spec::DataType::Timestamp {
            time_unit: spec::TimeUnit::Microsecond,
            timestamp_type: spec::TimestampType::WithLocalTimeZone,
        },
        LakeProcedureDataType::StringArray => spec::DataType::List {
            data_type: Box::new(spec::DataType::Utf8),
            nullable: true,
        },
        LakeProcedureDataType::Int64Array => spec::DataType::List {
            data_type: Box::new(spec::DataType::Int64),
            nullable: true,
        },
        LakeProcedureDataType::StringMap => spec::DataType::Map {
            key_type: Box::new(spec::DataType::Utf8),
            value_type: Box::new(spec::DataType::Utf8),
            value_type_nullable: true,
            keys_sorted: false,
        },
    };
    let casted = spec::Expr::Cast {
        expr: Box::new(argument),
        cast_to_type: target,
        naming: spec::CastNaming::Cast,
        is_try: false,
    };
    let value = evaluate_scalar_expr(context, config, kernels, casted)
        .await
        .map_err(|error| {
            PlanServiceError::InvalidInput(format!(
                "Procedure arguments must be foldable constants: {error}"
            ))
        })?;
    scalar_to_procedure_value(value)
}

async fn parse_and_resolve_procedure_predicate(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    sql: &str,
    schema: Arc<arrow_schema::Schema>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let ast = sail_sql_analyzer::parser::parse_expression(sql)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let pred_expr = sail_sql_analyzer::expression::from_ast_expression(ast)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let spec_fields: Vec<spec::Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = arrow_to_spec_type(f.data_type())?;
            Ok(spec::Field {
                name: f.name().clone(),
                data_type: dt,
                nullable: f.is_nullable(),
                metadata: f
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            })
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;
    let local_rel = spec::QueryPlan::new(spec::QueryNode::LocalRelation {
        data: None,
        schema: Some(spec::Schema {
            fields: spec_fields.into(),
        }),
    });
    let filter_query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Filter {
        input: Box::new(local_rel),
        condition: pred_expr,
    }));
    let (analyzed, _) = Box::pin(analyze_spec(context, config, kernels, &filter_query)).await?;
    let graph = analyzed.graph();
    let PlanRoot::Relation(root) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid procedure predicate".to_string(),
        ));
    };
    let Some(rel) = graph.relation(root) else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid procedure predicate".to_string(),
        ));
    };
    let RelationKind::Filter(filter) = &rel.kind else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid procedure predicate".to_string(),
        ));
    };
    let input_rel = graph.relation(filter.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("Invalid procedure predicate input".to_string())
    })?;
    let Deferred::Ready(rel_schema) = &input_rel.schema else {
        return Err(PlanServiceError::InvalidInput(
            "Invalid procedure predicate schema".to_string(),
        ));
    };
    let df_expr = build_datafusion_filter_expression(
        graph,
        filter.predicate,
        schema.as_ref(),
        Some(rel_schema),
    )?
    .ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("Unsupported procedure predicate: {sql}"))
    })?;
    if df_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Procedure predicates must be deterministic".to_string(),
        ));
    }
    Ok(df_expr)
}

fn arrow_to_spec_type(dt: &DataType) -> PlanServiceResult<spec::DataType> {
    match dt {
        DataType::Null => Ok(spec::DataType::Null),
        DataType::Boolean => Ok(spec::DataType::Boolean),
        DataType::Int8 => Ok(spec::DataType::Int8),
        DataType::Int16 => Ok(spec::DataType::Int16),
        DataType::Int32 => Ok(spec::DataType::Int32),
        DataType::Int64 => Ok(spec::DataType::Int64),
        DataType::UInt8 => Ok(spec::DataType::UInt8),
        DataType::UInt16 => Ok(spec::DataType::UInt16),
        DataType::UInt32 => Ok(spec::DataType::UInt32),
        DataType::UInt64 => Ok(spec::DataType::UInt64),
        DataType::Float16 => Ok(spec::DataType::Float16),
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
        DataType::FixedSizeBinary(size) => Ok(spec::DataType::FixedSizeBinary { size: *size }),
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
        DataType::List(f) | DataType::LargeList(f) => Ok(spec::DataType::List {
            data_type: Box::new(arrow_to_spec_type(f.data_type())?),
            nullable: f.is_nullable(),
        }),
        DataType::Struct(fields) => Ok(spec::DataType::Struct {
            fields: fields
                .iter()
                .map(|f| {
                    Ok(spec::Field {
                        name: f.name().clone(),
                        data_type: arrow_to_spec_type(f.data_type())?,
                        nullable: f.is_nullable(),
                        metadata: Vec::new(),
                    })
                })
                .collect::<PlanServiceResult<Vec<_>>>()?
                .into(),
        }),
        _ => Ok(spec::DataType::Utf8),
    }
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
            let parsed = sail_sql_analyzer::expression::from_ast_object_name(
                sail_sql_analyzer::parser::parse_object_name(name)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            let parts = Vec::<String>::from(parsed);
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
        resolve_default_table_location(context, config, &spec::ObjectName::from(parts)).await?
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

fn bind_procedure_arguments(
    procedure: &LakeProcedure,
    positional: Vec<spec::Expr>,
    named: Vec<(String, spec::Expr)>,
) -> PlanServiceResult<Vec<Option<spec::Expr>>> {
    if positional.len() > procedure.parameters.len() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Too many arguments for procedure '{}': expected at most {}, got {}",
            procedure.name,
            procedure.parameters.len(),
            positional.len()
        )));
    }
    let mut values = vec![None; procedure.parameters.len()];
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
