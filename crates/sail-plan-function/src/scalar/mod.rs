// SPDX-License-Identifier: Apache-2.0

pub mod conditional;
pub mod math;
pub mod string;

use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion_expr::ScalarUDF;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::{ScalarFunctionKernel, ScalarFunctionKernelContext};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ArgumentCoercion, ArgumentDescriptor, Field, FunctionContext, FunctionDefinition,
    FunctionProperties, Origin, ScalarFunctionResolution,
};

use crate::registry::{FunctionPrimitiveRegistry, ScalarFunctionPrimitive};
use crate::scalar::conditional::register_conditional_scalars;
use crate::scalar::math::register_math_scalars;
use crate::scalar::string::register_string_scalars;

/// Registers the built-in scalar function primitives.
pub fn register_builtin_scalars(registry: &mut FunctionPrimitiveRegistry) {
    register_math_scalars(registry);
    register_string_scalars(registry);
    register_conditional_scalars(registry);
}

/// Parameterized scalar primitive wrapping a unary passthrough DataFusion `ScalarUDF`.
pub struct UnaryUdfPrimitive {
    factory: fn() -> Arc<ScalarUDF>,
}

impl UnaryUdfPrimitive {
    pub const fn new(factory: fn() -> Arc<ScalarUDF>) -> Self {
        Self { factory }
    }
}

impl ScalarFunctionPrimitive for UnaryUdfPrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        resolve_unary_passthrough(definition, arguments)
    }

    fn build_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(build_scalar_udf_kernel((self.factory)(), context))
    }
}

pub(crate) fn build_scalar_udf_kernel(
    udf: Arc<ScalarUDF>,
    context: &ScalarFunctionKernelContext,
) -> ScalarFunctionKernel {
    let name = udf.name().to_string();
    let expression: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        &name,
        udf,
        context.argument_expressions.clone(),
        Arc::clone(&context.return_field),
        Arc::new(ConfigOptions::default()),
    ));
    ScalarFunctionKernel { expression }
}

pub(crate) fn resolve_unary_passthrough(
    definition: &FunctionDefinition,
    arguments: &[ArgumentDescriptor],
) -> PlanResult<ScalarFunctionResolution> {
    if arguments.len() != 1 {
        return Err(PlanError::InvalidArity {
            origin: Origin::none(),
        });
    }
    let argument = &arguments[0];
    Ok(ScalarFunctionResolution {
        coercions: vec![ArgumentCoercion::Identity],
        field: Field::new(
            argument.field.name,
            argument.field.data_type,
            argument.field.nullable,
        ),
        properties: FunctionProperties {
            volatile: !definition.options.deterministic,
            fallible: definition.options.fallible,
            strict: definition.options.strict,
        },
    })
}
