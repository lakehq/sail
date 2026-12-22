// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};
use datafusion::config::ConfigOptions;
use datafusion::functions::{core, math, string, unicode};
use datafusion_expr::ScalarUDF;
use datafusion_physical_expr::expressions::CastExpr;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::{ScalarFunctionKernel, ScalarFunctionKernelContext};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::Field;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::resources::{
    ArgumentCoercion, ArgumentDescriptor, FunctionContext, FunctionDefinition, FunctionProperties,
    ScalarFunctionResolution,
};

use crate::registry::{FunctionPrimitiveRegistry, ScalarFunctionPrimitive};

/// Registers the built-in scalar function primitives.
pub fn register_builtin_scalars(registry: &mut FunctionPrimitiveRegistry) {
    registry.register_scalar("sail.abs", 1, Arc::new(AbsPrimitive));
    registry.register_scalar("sail.lower", 1, Arc::new(LowerPrimitive));
    registry.register_scalar("sail.upper", 1, Arc::new(UpperPrimitive));
    registry.register_scalar("sail.length", 1, Arc::new(LengthPrimitive));
    registry.register_scalar("sail.coalesce", 1, Arc::new(CoalescePrimitive));
}

fn wrap_scalar_udf_kernel(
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

fn unary_passthrough_resolution(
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

pub struct AbsPrimitive;

impl ScalarFunctionPrimitive for AbsPrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        unary_passthrough_resolution(definition, arguments)
    }

    fn create_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(wrap_scalar_udf_kernel(math::abs(), context))
    }
}

pub struct LowerPrimitive;

impl ScalarFunctionPrimitive for LowerPrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        unary_passthrough_resolution(definition, arguments)
    }

    fn create_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(wrap_scalar_udf_kernel(string::lower(), context))
    }
}

pub struct UpperPrimitive;

impl ScalarFunctionPrimitive for UpperPrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        unary_passthrough_resolution(definition, arguments)
    }

    fn create_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(wrap_scalar_udf_kernel(string::upper(), context))
    }
}

pub struct LengthPrimitive;

impl ScalarFunctionPrimitive for LengthPrimitive {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        _context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution> {
        unary_passthrough_resolution(definition, arguments)
    }

    fn create_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        let udf = unicode::character_length();
        let needs_cast = context
            .argument_fields
            .first()
            .is_some_and(|field| matches!(field.data_type(), ArrowDataType::LargeUtf8));
        if needs_cast {
            let inner_field = Arc::new(ArrowField::new(
                context.return_field.name(),
                ArrowDataType::Int64,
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
            Ok(wrap_scalar_udf_kernel(udf, context))
        }
    }
}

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

    fn create_kernel(
        &self,
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        Ok(wrap_scalar_udf_kernel(core::coalesce(), context))
    }
}
