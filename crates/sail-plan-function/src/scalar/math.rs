// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::functions::math;
use sail_plan_core::builtin::{BUILTIN_PRIMITIVE_VERSION, PrimitiveFunctionNames};

use crate::registry::FunctionPrimitiveRegistry;
use crate::scalar::UnaryUdfPrimitive;

/// Registers built-in math scalar function primitives.
pub fn register_math_scalars(registry: &mut FunctionPrimitiveRegistry) {
    registry.register_scalar(
        PrimitiveFunctionNames::ABS,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(UnaryUdfPrimitive::new(math::abs)),
    );
}
