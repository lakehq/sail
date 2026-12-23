// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion::functions::{string, unicode};
use datafusion_physical_expr::expressions::CastExpr;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::{ScalarFunctionKernel, ScalarFunctionKernelContext};
use sail_plan_core::builtin::{
    BUILTIN_PRIMITIVE_VERSION, PRIMITIVE_LENGTH, PRIMITIVE_LOWER, PRIMITIVE_UPPER,
};
use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ArgumentDescriptor, FunctionContext, FunctionDefinition, ScalarFunctionResolution,
};

use crate::registry::{FunctionPrimitiveRegistry, ScalarFunctionPrimitive};
use crate::scalar::{UnaryUdfPrimitive, build_scalar_udf_kernel, resolve_unary_passthrough};

/// Registers built-in string scalar function primitives.
pub fn register_string_scalars(registry: &mut FunctionPrimitiveRegistry) {
    registry.register_scalar(
        PRIMITIVE_LOWER,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(UnaryUdfPrimitive::new(string::lower)),
    );
    registry.register_scalar(
        PRIMITIVE_UPPER,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(UnaryUdfPrimitive::new(string::upper)),
    );
    registry.register_scalar(
        PRIMITIVE_LENGTH,
        BUILTIN_PRIMITIVE_VERSION,
        Arc::new(LengthPrimitive),
    );
}

/// String character length primitive normalizing `LargeUtf8` Int64 output to Spark Int32.
pub struct LengthPrimitive;

impl ScalarFunctionPrimitive for LengthPrimitive {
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
        let udf = unicode::character_length();
        let needs_cast = context
            .argument_fields
            .first()
            .is_some_and(|field| matches!(field.data_type(), arrow_schema::DataType::LargeUtf8));
        if needs_cast {
            let inner_field = Arc::new(arrow_schema::Field::new(
                context.return_field.name(),
                arrow_schema::DataType::Int64,
                context.return_field.is_nullable(),
            ));
            let name = udf.name().to_string();
            let inner: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                &name,
                udf,
                context.argument_expressions.clone(),
                inner_field,
                Arc::new(ConfigOptions::default()),
            ));
            let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
                inner,
                context.return_field.data_type().clone(),
                None,
            ));
            Ok(ScalarFunctionKernel { expression: cast })
        } else {
            Ok(build_scalar_udf_kernel(udf, context))
        }
    }
}
