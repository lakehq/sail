// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::functions::core;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::{ScalarFunctionKernel, ScalarFunctionKernelContext};
use sail_plan_core::builtin::{BUILTIN_PRIMITIVE_VERSION, PrimitiveFunctionNames};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ArgumentCoercion, ArgumentDescriptor, Field, FunctionContext, FunctionDefinition,
    FunctionProperties, Origin, ScalarFunctionBinding,
};

use crate::registry::{FunctionPrimitiveRegistry, ScalarFunctionPrimitive};
use crate::scalar::build_scalar_udf_kernel;

/// Registers built-in conditional scalar function primitives.
pub fn register_conditional_scalars(registry: &mut FunctionPrimitiveRegistry) {
    registry.register_scalar(
        PrimitiveFunctionNames::COALESCE,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(CoalescePrimitive),
    );
}

/// Conditional primitive returning the first non-null argument.
pub struct CoalescePrimitive;

impl ScalarFunctionPrimitive for CoalescePrimitive {
    fn bind(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        args: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionBinding> {
        if args.is_empty() {
            return Err(PlanError::InvalidArity {
                origin: Origin::none(),
            });
        }
        let first = &args[0];
        let all_nullable = args.iter().all(|arg| arg.field.nullable);
        Ok(ScalarFunctionBinding {
            coercions: vec![ArgumentCoercion::Identity; args.len()],
            field: Field::new(first.field.name, first.field.data_type, all_nullable),
            properties: FunctionProperties {
                volatile: !definition.options.deterministic,
                fallible: definition.options.fallible,
                strict: false,
            },
        })
    }

    fn build(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(build_scalar_udf_kernel(core::coalesce(), context))
    }
}
