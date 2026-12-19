// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    FunctionKernels, ScalarFunctionKernel, ScalarFunctionKernelContext,
};
use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::resources::{
    ArgumentDescriptor, FunctionContext, FunctionDefinition, ScalarFunctionResolution,
};

use crate::scalar::register_builtin_scalars;

/// Planning contract and execution kernel factory for one versioned scalar function primitive.
pub trait ScalarFunctionPrimitive: Send + Sync {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution>;

    fn create_kernel(
        &self,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;
}

/// Process-wide immutable registry of versioned function primitives.
pub struct FunctionPrimitiveRegistry {
    scalars: HashMap<(String, u32), Arc<dyn ScalarFunctionPrimitive>>,
}

impl FunctionPrimitiveRegistry {
    pub fn empty() -> Self {
        Self {
            scalars: HashMap::new(),
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::empty();
        register_builtin_scalars(&mut registry);
        registry
    }

    pub fn register_scalar(
        &mut self,
        name: impl Into<String>,
        version: u32,
        primitive: Arc<dyn ScalarFunctionPrimitive>,
    ) {
        self.scalars.insert((name.into(), version), primitive);
    }

    pub fn get_scalar(
        &self,
        name: &str,
        version: u32,
    ) -> Option<&Arc<dyn ScalarFunctionPrimitive>> {
        self.scalars.get(&(name.to_string(), version))
    }
}

impl Default for FunctionPrimitiveRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl FunctionKernels for FunctionPrimitiveRegistry {
    fn supports_primitive(&self, name: &str, version: u32) -> bool {
        self.scalars.contains_key(&(name.to_string(), version))
    }

    fn create_scalar_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        let primitive = self
            .get_scalar(primitive_name, primitive_version)
            .ok_or_else(|| PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            })?;
        primitive.create_kernel(definition, context)
    }
}
