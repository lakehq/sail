// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionContext;
use datafusion_expr::{Expr, LogicalPlanBuilder};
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
    LakeProcedureAccess, LakeProcedureCall, LakeProcedureDataType, LakeProcedureInvocation,
    LakeProcedureInvocationId, LakeProcedurePlanningTarget, LakeProcedurePredicate,
    LakeProcedureProvider, LakeProcedureRootPlacement, LakeProcedureTableTarget,
    LakeProcedureTarget, LakeProcedureValue,
};
use sail_common_datafusion::lakerelation::LakeRelationWrite;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    Deferred, Origin, PlanGraph, Relation, RelationKind, Scan, SnapshotSelector, SourceSyntax,
};
use uuid::Uuid;

use crate::compile::compile;
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, parse_multipart_identifier};
use crate::services::command::catalog::table::create::resolve_default_table_location;
use crate::services::command::procedure::argument::{
    BoundProcedureArg, bind_procedure_arguments, evaluate_literal_string_argument,
    evaluate_procedure_argument, expr_arrow_data_type, parse_and_resolve_procedure_predicate,
};
use crate::services::command::procedure::{ResolvedLakeProcedure, is_procedure_path};

pub(super) async fn plan_lake_procedure(
    op: &mut PlanningOperation,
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
    let context = op.context.clone();
    let config = op.config.clone();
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
                evaluate_procedure_argument(op, graph, expr_id, &source, parameter.data_type)?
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
            &context,
            &config,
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
                    &context,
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
                    let child_op = op.child();
                    let mut scan_graph =
                        PlanGraph::from_empty(child_op.plan_context(), false, Origin::none());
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

                    let compiled = Box::pin(compile(child_op, scan_graph)).await?;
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
