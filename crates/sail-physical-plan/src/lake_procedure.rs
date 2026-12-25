// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{DataFusionError, Result, internal_err};
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::{
    LakehouseFormat, LakehouseOperation, ManagedLocationReservation, TableKind,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureAccess, LakeProcedureCall, LakeProcedureExecutionTarget, LakeProcedureResolution,
    LakeProcedureRootPlacement, LakeProcedureTableTarget, LakeProcedureTarget,
};
use sail_common_datafusion::utils::items::ItemTaker;

/// Engine-owned physical boundary around a provider-planned procedure implementation.
#[derive(Debug, Clone)]
pub struct LakeProcedureExec {
    call: LakeProcedureCall,
    input: Arc<dyn ExecutionPlan>,
    root_placement: LakeProcedureRootPlacement,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    reservation: Option<ManagedLocationReservation>,
}

impl LakeProcedureExec {
    pub fn try_new(
        call: LakeProcedureCall,
        input: Arc<dyn ExecutionPlan>,
        root_placement: LakeProcedureRootPlacement,
    ) -> Result<Self> {
        let schema = call.invocation.procedure.schema();
        let properties = input.properties().clone();
        let procedure = Self {
            call,
            input,
            root_placement,
            schema,
            properties,
            reservation: None,
        };
        procedure.validate()?;
        Ok(procedure)
    }

    pub fn with_reservation(mut self, reservation: Option<ManagedLocationReservation>) -> Self {
        self.reservation = reservation;
        self
    }

    pub fn call(&self) -> &LakeProcedureCall {
        &self.call
    }

    pub fn schema_ref(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn root_placement(&self) -> LakeProcedureRootPlacement {
        self.root_placement
    }

    pub fn validate(&self) -> Result<()> {
        self.call.validate()?;
        if self.schema.as_ref() != self.input.schema().as_ref() {
            return internal_err!(
                "lake procedure implementation schema does not match its descriptor"
            );
        }
        if matches!(self.root_placement, LakeProcedureRootPlacement::Coordinator)
            && self.input.output_partitioning().partition_count() != 1
        {
            return internal_err!(
                "coordinator lake procedure implementation must have exactly one partition"
            );
        }
        Ok(())
    }
}

impl DisplayAs for LakeProcedureExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "LakeProcedureExec: lake_source={}, procedure={}, invocation_id={}",
            self.call.lake_source, self.call.invocation.procedure.name, self.call.invocation_id.0
        )
    }
}

impl ExecutionPlan for LakeProcedureExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<datafusion::physical_expr::Distribution> {
        match self.root_placement {
            LakeProcedureRootPlacement::Coordinator => {
                vec![datafusion::physical_expr::Distribution::SinglePartition]
            }
            LakeProcedureRootPlacement::Distributed => {
                vec![datafusion::physical_expr::Distribution::UnspecifiedDistribution]
            }
        }
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // The provider implementation owns the procedure's distribution shape.
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children.one()?;
        Ok(Arc::new(
            Self::try_new(self.call.clone(), input, self.root_placement)?
                .with_reservation(self.reservation.clone()),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.validate()?;
        let stream = self.input.execute(partition, context)?;
        if let Some(reservation) = self.reservation.clone() {
            let schema = stream.schema();
            let guarded = futures::stream::unfold(
                (stream, Some(reservation)),
                |(mut stream, reservation)| async move {
                    use futures::StreamExt;
                    stream
                        .next()
                        .await
                        .map(|item| (item, (stream, reservation)))
                },
            );
            Ok(Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, guarded),
            ))
        } else {
            Ok(stream)
        }
    }
}

/// Revalidates a bound call and reacquires any table access session immediately before execution.
pub async fn prepare_lake_procedure_execution(
    context: &TaskContext,
    call: &LakeProcedureCall,
) -> Result<LakeProcedureExecutionTarget> {
    call.validate()?;
    let manager = context.extension::<CatalogManager>()?;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(&call.lake_source)?;
    let provider = lake_source.procedure_provider().ok_or_else(|| {
        catalog_error(CatalogError::NotSupported(format!(
            "lake source '{}' does not provide procedures",
            call.lake_source
        )))
    })?;
    match provider.get_procedure(&call.invocation.procedure.name) {
        LakeProcedureResolution::Supported(procedure) if procedure == call.invocation.procedure => {
        }
        LakeProcedureResolution::Supported(_) => {
            return Err(catalog_error(CatalogError::Conflict(format!(
                "lake procedure '{}' changed after planning",
                call.invocation.procedure.name
            ))));
        }
        LakeProcedureResolution::Unsupported { reason } => {
            return Err(catalog_error(CatalogError::NotSupported(reason)));
        }
        LakeProcedureResolution::Unrecognized => {
            return Err(catalog_error(CatalogError::NotFound(
                CatalogObject::Function,
                call.invocation.procedure.name.clone(),
            )));
        }
    }

    Ok(match (&call.invocation.procedure.target, &call.target) {
        (LakeProcedureTarget::Catalog, None) => LakeProcedureExecutionTarget::Catalog {
            catalog: call.catalog.clone(),
        },
        (
            LakeProcedureTarget::Table { .. } | LakeProcedureTarget::TableOrPath { .. },
            Some(LakeProcedureTableTarget::Table { binding }),
        ) => {
            prepare_table_target(
                context,
                manager.as_ref(),
                &call.catalog,
                &call.lake_source,
                call.invocation.procedure.access,
                binding,
            )
            .await?
        }
        (
            LakeProcedureTarget::TableOrPath { .. },
            Some(LakeProcedureTableTarget::Path { location }),
        ) => LakeProcedureExecutionTarget::Table(Box::new(SourceInfo {
            paths: vec![location.clone()],
            lakehouse_table: None,
            schema: None,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![],
            read_case_sensitive: true,
            snapshot_pins: None,
        })),
        _ => {
            return Err(catalog_error(CatalogError::Conflict(format!(
                "procedure target changed after planning for invocation {}",
                call.invocation_id.0
            ))));
        }
    })
}

async fn prepare_table_target(
    context: &TaskContext,
    manager: &CatalogManager,
    catalog: &str,
    lake_source: &str,
    access: LakeProcedureAccess,
    binding: &sail_common_datafusion::catalog::LakehouseTableBinding,
) -> Result<LakeProcedureExecutionTarget> {
    let table = &binding.catalog_table;
    if !table
        .first()
        .is_some_and(|table_catalog| table_catalog.eq_ignore_ascii_case(catalog))
    {
        return Err(catalog_error(CatalogError::InvalidArgument(format!(
            "cannot run procedure from catalog '{catalog}' against table '{}'",
            table.join(".")
        ))));
    }
    let status = manager.get_table(table).await.map_err(catalog_error)?;
    let TableKind::Table {
        location,
        format,
        properties,
        ..
    } = status.kind
    else {
        return Err(catalog_error(CatalogError::InvalidArgument(format!(
            "lakehouse procedure target is not a table: {}",
            table.join(".")
        ))));
    };
    if !format.eq_ignore_ascii_case(lake_source) {
        return Err(catalog_error(CatalogError::Conflict(format!(
            "procedure was bound to lake source '{lake_source}', but table '{}' now has format '{format}'",
            table.join(".")
        ))));
    }

    let resolved = manager
        .resolve_lakehouse_table(
            table,
            ResolveLakehouseTableRequest {
                catalog_table: table.clone(),
                operation: LakehouseOperation::Maintenance,
                requested_format: Some(LakehouseFormat::from_format_name(&format)),
                options: vec![],
            },
        )
        .await
        .map_err(catalog_error)?;
    if !binding.matches_execution(&resolved.execution) {
        return Err(catalog_error(CatalogError::StaleMetadata(format!(
            "procedure target binding changed after planning: {}",
            table.join(".")
        ))));
    }
    let purpose = match access {
        LakeProcedureAccess::MetadataRead => TableAccessPurpose::MetadataRead,
        LakeProcedureAccess::MetadataCommit => TableAccessPurpose::Commit,
    };
    let lakehouse_table =
        sail_catalog::storage_credentials::begin_table_access_and_install_credentials(
            context,
            table,
            None,
            resolved.execution,
            purpose,
            resolved.initial_credentials,
        )
        .await
        .map_err(catalog_error)?;

    Ok(LakeProcedureExecutionTarget::Table(Box::new(SourceInfo {
        paths: location.into_iter().collect(),
        lakehouse_table: Some(lakehouse_table),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![OptionLayer::TablePropertyList { items: properties }],
        read_case_sensitive: true,
        snapshot_pins: None,
    })))
}

fn catalog_error(error: CatalogError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
