// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_physical_plan::remote_checkpoint::{
    RemoteCheckpointCommitExec, RemoteCheckpointWriteExec, checkpoint_storage_schema,
};
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, SessionCommand};

use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{make_schema_desc, name_parts, sym_opt, sym_str};

pub(crate) fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &SessionCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let (arrow_schema, effects, builder) = match cmd {
        SessionCommand::CurrentCatalog => catalog_builder(
            context,
            HostCatalogCommand::CurrentCatalog,
            CommandEffects::read_only(),
        )?,
        SessionCommand::SetCurrentCatalog(c) => catalog_builder(
            context,
            HostCatalogCommand::SetCurrentCatalog {
                catalog: sym_str(graph, c.catalog)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::CurrentDatabase => catalog_builder(
            context,
            HostCatalogCommand::CurrentDatabase,
            CommandEffects::read_only(),
        )?,
        SessionCommand::SetCurrentDatabase(c) => catalog_builder(
            context,
            HostCatalogCommand::SetCurrentDatabase {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::SetCurrentNamespace(c) => catalog_builder(
            context,
            HostCatalogCommand::SetCurrentNamespace {
                name: name_parts(graph, &c.name)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::SetVariable(c) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                variable: sym_str(graph, c.variable)?,
                value: Some(sym_str(graph, c.value)?),
            });
            (schema, CommandEffects::session_only(), builder)
        }
        SessionCommand::ResetVariable(c) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                variable: sym_opt(graph, c.variable)?.unwrap_or_default(),
                value: None,
            });
            (schema, CommandEffects::session_only(), builder)
        }
        SessionCommand::Checkpoint(c) => {
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RemoteCheckpointBuilder {
                relation_id: sym_str(graph, c.relation_id)?,
            });
            (schema, CommandEffects::session_only(), builder)
        }
    };
    let requires_driver_handle = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    make_schema_desc(&arrow_schema, None, effects, requires_driver_handle)
}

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
