// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::functions::core;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::{ScalarFunctionKernel, ScalarFunctionKernelContext};
use sail_plan_core::builtin::{BUILTIN_PRIMITIVE_VERSION, PRIMITIVE_COALESCE};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ArgumentCoercion, ArgumentDescriptor, Field, FunctionContext, FunctionDefinition,
    FunctionProperties, Origin, ScalarFunctionResolution,
};

use crate::registry::{FunctionPrimitiveRegistry, ScalarFunctionPrimitive};
use crate::scalar::build_scalar_udf_kernel;

/// Registers built-in conditional scalar function primitives.
pub fn register_conditional_scalars(registry: &mut FunctionPrimitiveRegistry) {
    registry.register_scalar(
        PRIMITIVE_COALESCE,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(CoalescePrimitive),
    );
}

/// Conditional primitive returning the first non-null argument.
pub struct CoalescePrimitive;

impl ScalarFunctionPrimitive for CoalescePrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        if arguments.is_empty() {
            return Err(PlanError::InvalidArity {
                origin: Origin::none(),
            });
        }
        let first = &arguments[0];
        let all_nullable = arguments.iter().all(|argument| argument.field.nullable);
        Ok(ScalarFunctionResolution {
            coercions: vec![ArgumentCoercion::Identity; arguments.len()],
            field: Field::new(first.field.name, first.field.data_type, all_nullable),
            properties: FunctionProperties {
                volatile: !definition.options.deterministic,
                fallible: definition.options.fallible,
                strict: false,
            },
        })
    }

    fn build_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(build_scalar_udf_kernel(core::coalesce(), context))
    }
}
