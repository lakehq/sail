// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions,
};
use datafusion_common::{DataFusionError, exec_err, internal_err};
use sail_catalog::command;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::error::NonRetryableError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CatalogCommand, CommandEffects, PlanGraph};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    FunctionRegistrationHandle, HostFunctionRegistration, HostUdfKind, PlanningOperation,
};
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{
    build_schema_description, name_parts, optional_name_parts, optional_symbol_string,
    symbol_string,
};

pub(crate) fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &CatalogCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let kernels = Arc::clone(&op.kernels);
    let (schema, effects, builder) = match cmd {
        CatalogCommand::ShowFunctions(c) => catalog_builder(
            context,
            command::CatalogCommand::ShowFunctions {
                database: optional_name_parts(graph, c.database.as_ref())?,
                pattern: optional_symbol_string(graph, c.pattern)?,
                system_functions: kernels.list_built_in_function_statuses(),
                show_user_functions: c.show_user_functions,
                show_system_functions: c.show_system_functions,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::ListFunctions(c) => catalog_builder(
            context,
            command::CatalogCommand::ListFunctions {
                database: optional_name_parts(graph, c.database.as_ref())?,
                pattern: optional_symbol_string(graph, c.pattern)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::GetFunction(c) => catalog_builder(
            context,
            command::CatalogCommand::GetFunction {
                function: name_parts(graph, &c.function)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::FunctionExists(c) => catalog_builder(
            context,
            command::CatalogCommand::FunctionExists {
                function: name_parts(graph, &c.function)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::DescribeFunction(c) => catalog_builder(
            context,
            command::CatalogCommand::DescribeFunction {
                function: name_parts(graph, &c.function)?,
                extended: c.extended,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::RegisterFunction(c) => {
            let fn_name = symbol_string(graph, c.name)?.to_ascii_lowercase();
            let reg = op
                .catalog_state
                .function_registration(FunctionRegistrationHandle(c.registration_handle))
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "missing function registration handle {} for '{fn_name}'",
                        c.registration_handle
                    ))
                })?;
            let udf = build_python_function_descriptor(&fn_name, c.deterministic, reg)?;
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                udf,
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffects::session_only(), builder)
        }
        CatalogCommand::RegisterTableFunction(c) => {
            let fn_name = symbol_string(graph, c.name)?.to_ascii_lowercase();
            let reg = op
                .catalog_state
                .function_registration(FunctionRegistrationHandle(c.registration_handle))
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "missing table function registration handle {} for '{fn_name}'",
                        c.registration_handle
                    ))
                })?;
            let udf = build_python_function_descriptor(&fn_name, c.deterministic, reg)?;
            let schema = Arc::new(arrow_schema::Schema::empty());
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(RegisterPythonFunctionBuilder {
                udf,
                schema: Arc::clone(&schema),
            });
            (schema, CommandEffects::session_only(), builder)
        }
        CatalogCommand::RefreshFunction(_) => {
            return Err(PlanServiceError::Unsupported(
                "REFRESH FUNCTION is not yet supported in unified planner".to_string(),
            ));
        }
        CatalogCommand::DropFunction(c) => catalog_builder(
            context,
            command::CatalogCommand::DropFunction {
                function: name_parts(graph, &c.function)?,
                if_exists: c.if_exists,
                is_temporary: c.is_temporary,
            },
            if c.is_temporary {
                CommandEffects::session_only()
            } else {
                CommandEffects::catalog_only()
            },
        )?,
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "unexpected catalog command in function service".to_string(),
            ));
        }
    };
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description(&schema, None, effects, req)
}

#[derive(Debug, Clone)]
struct PythonFunctionDescriptor {
    name: String,
    python_version: String,
    eval_type: PySparkUdfType,
    command: Vec<u8>,
    output_type: Option<arrow_schema::DataType>,
    deterministic: bool,
}

fn build_python_function_descriptor(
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
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RegisterPythonFunctionExec::new(
            self.udf.clone(),
            Arc::clone(&self.schema),
        )))
    }
}

#[derive(Debug, Clone)]
struct RegisterPythonFunctionExec {
    udf: PythonFunctionDescriptor,
    schema: Arc<arrow_schema::Schema>,
    properties: Arc<PlanProperties>,
}

impl RegisterPythonFunctionExec {
    fn new(udf: PythonFunctionDescriptor, schema: Arc<arrow_schema::Schema>) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            udf,
            schema,
            properties,
        }
    }
}

impl DisplayAs for RegisterPythonFunctionExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "RegisterPythonFunctionExec: {}", self.udf.name)
    }
}

impl ExecutionPlan for RegisterPythonFunctionExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(
        deprecated,
        reason = "implements ExecutionPlan::replace_children until removed upstream"
    )]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("{} should not have children", self.name());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let desc = self.udf.clone();
        let schema = Arc::clone(&self.schema);
        let stream = futures::stream::once(async move {
            let manager = context.extension::<CatalogManager>()?;
            let udf = PySparkUnresolvedUDF::new(
                desc.name,
                desc.python_version,
                desc.eval_type,
                desc.command,
                desc.output_type,
                desc.deterministic,
            );
            let tracked = manager
                .track_function(datafusion_expr::ScalarUDF::from(udf))
                .map_err(|e| {
                    NonRetryableError::wrap(datafusion_common::exec_datafusion_err!("{e}"))
                })?;
            let batch = command::CatalogCommand::RegisterFunction { udf: tracked }
                .execute(context.as_ref(), manager.as_ref())
                .await
                .map_err(|e| match e {
                    CatalogError::CommitStateUnknown(_) => DataFusionError::External(Box::new(e)),
                    CatalogError::DataFusionError(e) => NonRetryableError::wrap(e),
                    other => {
                        NonRetryableError::wrap(datafusion_common::exec_datafusion_err!("{other}"))
                    }
                })?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
