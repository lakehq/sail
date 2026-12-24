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
    FunctionProperties, Origin, ScalarFunctionBinding,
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
    fn bind(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        args: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionBinding> {
        bind_unary_passthrough(definition, args)
    }

    fn build(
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

pub(crate) fn bind_unary_passthrough(
    definition: &FunctionDefinition,
    args: &[ArgumentDescriptor],
) -> PlanResult<ScalarFunctionBinding> {
    if args.len() != 1 {
        return Err(PlanError::InvalidArity {
            origin: Origin::none(),
        });
    }
    let arg = &args[0];
    Ok(ScalarFunctionBinding {
        coercions: vec![ArgumentCoercion::Identity],
        field: Field::new(arg.field.name, arg.field.data_type, arg.field.nullable),
        properties: FunctionProperties {
            volatile: !definition.options.deterministic,
            fallible: definition.options.fallible,
            strict: definition.options.strict,
        },
    })
}
