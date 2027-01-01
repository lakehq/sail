// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_expr::{LogicalPlan, ResetVariable, SetVariable, Statement};
use educe::Educe;
use sail_cache::remote_checkpoint::RemoteCheckpointRegistry;
use sail_catalog::command;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_physical_plan::remote_checkpoint::{
    RemoteCheckpointCommitExec, RemoteCheckpointWriteExec, checkpoint_storage_schema,
};
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, PlanGraph, SessionCommand};
use sail_sql_analyzer::parser::parse_native_config_value;

use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{
    build_schema_description, name_parts, optional_symbol_string, symbol_string,
};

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
            command::CatalogCommand::CurrentCatalog,
            CommandEffects::read_only(),
        )?,
        SessionCommand::SetCurrentCatalog(c) => catalog_builder(
            context,
            command::CatalogCommand::SetCurrentCatalog {
                catalog: symbol_string(graph, c.catalog)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::CurrentDatabase => catalog_builder(
            context,
            command::CatalogCommand::CurrentDatabase,
            CommandEffects::read_only(),
        )?,
        SessionCommand::SetCurrentDatabase(c) => catalog_builder(
            context,
            command::CatalogCommand::SetCurrentDatabase {
                database: name_parts(graph, &c.database)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::SetCurrentNamespace(c) => catalog_builder(
            context,
            command::CatalogCommand::SetCurrentNamespace {
                name: name_parts(graph, &c.name)?,
            },
            CommandEffects::session_only(),
        )?,
        SessionCommand::SetVariable(c) => {
            let variable = symbol_string(graph, c.variable)?;
            let raw_value = symbol_string(graph, c.value)?;
            let normalized = normalize_session_variable_name(variable.clone());
            if normalized == DATAFUSION_TIME_ZONE_KEY {
                let parsed =
                    parse_native_config_value(&raw_value).unwrap_or_else(|_| raw_value.clone());
                SparkTimeZone::parse(&parsed)?;
            }
            let schema = Arc::new(Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                context: context.clone(),
                variable,
                value: Some(raw_value),
            });
            (schema, CommandEffects::session_only(), builder)
        }
        SessionCommand::ResetVariable(c) => {
            let schema = Arc::new(Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(SetVariableBuilder {
                context: context.clone(),
                variable: optional_symbol_string(graph, c.variable)?.unwrap_or_default(),
                value: None,
            });
            (schema, CommandEffects::session_only(), builder)
        }
        SessionCommand::Checkpoint(c) => {
            let schema = Arc::new(Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RemoteCheckpointBuilder {
                relation_id: symbol_string(graph, c.relation_id)?,
            });
            (schema, CommandEffects::session_only(), builder)
        }
    };
    let requires_driver_handle = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description(&arrow_schema, None, effects, requires_driver_handle)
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
    context: SessionContext,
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
            self.context.clone(),
            self.variable.clone(),
            self.value.clone(),
        )))
    }
}

#[derive(Educe)]
#[educe(Debug)]
struct SetVariableExec {
    #[educe(Debug(ignore))]
    context: SessionContext,
    variable: String,
    value: Option<String>,
    properties: Arc<PlanProperties>,
}

impl SetVariableExec {
    fn new(context: SessionContext, variable: String, value: Option<String>) -> Self {
        let schema = Arc::new(Schema::empty());
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            context,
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
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let session_ctx = self.context.clone();
        let variable = self.variable.clone();
        let value = self.value.clone();
        let empty = Arc::new(Schema::empty());
        let stream = futures::stream::once(async move {
            let logical = match value {
                Some(val) => {
                    let normalized = normalize_session_variable_name(variable);
                    if normalized.starts_with("datafusion.") {
                        let parsed = parse_native_config_value(&val).unwrap_or(val);
                        if normalized == DATAFUSION_TIME_ZONE_KEY {
                            SparkTimeZone::parse(&parsed)
                                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                        }
                        Some(LogicalPlan::Statement(Statement::SetVariable(
                            SetVariable {
                                variable: normalized,
                                value: parsed,
                            },
                        )))
                    } else {
                        None
                    }
                }
                None => {
                    let target = if variable.is_empty() {
                        "ALL".to_string()
                    } else {
                        normalize_session_variable_name(variable)
                    };
                    if target.eq_ignore_ascii_case("ALL") || target.starts_with("datafusion.") {
                        Some(LogicalPlan::Statement(Statement::ResetVariable(
                            ResetVariable { variable: target },
                        )))
                    } else {
                        None
                    }
                }
            };
            if let Some(logical) = logical {
                let df = session_ctx.execute_logical_plan(logical).await?;
                let _ = df.collect().await?;
            }
            Ok(RecordBatch::new_empty(empty))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream,
        )))
    }
}

const DATAFUSION_TIME_ZONE_KEY: &str = "datafusion.execution.time_zone";

fn normalize_session_variable_name(variable: String) -> String {
    if variable.eq_ignore_ascii_case("timezone")
        || variable.eq_ignore_ascii_case("time.zone")
        || variable.eq_ignore_ascii_case(DATAFUSION_TIME_ZONE_KEY)
    {
        DATAFUSION_TIME_ZONE_KEY.to_string()
    } else {
        variable
    }
}
