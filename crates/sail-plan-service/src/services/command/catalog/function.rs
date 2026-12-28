// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CatalogCommand, CommandEffects, PlanGraph};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    FunctionRegistrationHandle, HostFunctionRegistration, HostUdfKind, PlanningOperation,
};
use crate::services::command::catalog::catalog_builder;
use crate::services::command::{make_schema_desc, name_parts, opt_name_parts, sym_opt, sym_str};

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
            HostCatalogCommand::ShowFunctions {
                database: opt_name_parts(graph, c.database.as_ref())?,
                pattern: sym_opt(graph, c.pattern)?,
                system_functions: kernels.list_built_in_function_statuses(),
                show_user_functions: c.show_user_functions,
                show_system_functions: c.show_system_functions,
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::ListFunctions(c) => catalog_builder(
            context,
            HostCatalogCommand::ListFunctions {
                database: opt_name_parts(graph, c.database.as_ref())?,
                pattern: sym_opt(graph, c.pattern)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::GetFunction(c) => catalog_builder(
            context,
            HostCatalogCommand::GetFunction {
                function: name_parts(graph, &c.function)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::FunctionExists(c) => catalog_builder(
            context,
            HostCatalogCommand::FunctionExists {
                function: name_parts(graph, &c.function)?,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::DescribeFunction(c) => catalog_builder(
            context,
            HostCatalogCommand::DescribeFunction {
                function: name_parts(graph, &c.function)?,
                extended: c.extended,
                system_functions: kernels.list_built_in_function_statuses(),
            },
            CommandEffects::read_only(),
        )?,
        CatalogCommand::RegisterFunction(c) => {
            let fn_name = sym_str(graph, c.name)?.to_ascii_lowercase();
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
            let fn_name = sym_str(graph, c.name)?.to_ascii_lowercase();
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
            HostCatalogCommand::DropFunction {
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
    make_schema_desc(&schema, None, effects, req)
}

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
            HostCatalogCommand::RegisterFunction { udf: tracked },
            Arc::clone(&self.schema),
        )))
    }
}
