// SPDX-License-Identifier: Apache-2.0

mod constant;
mod kernels;

use std::sync::Arc;

use sail_plan_backend::error::PlanBackendResult;

use crate::resolver::FunctionResolver;

/// Process-wide immutable registry of versioned function primitives and authoritative Rust
/// logical resolver backed by direct physical kernel factories.
pub struct FunctionPrimitiveRegistry {
    resolver: Arc<FunctionResolver>,
}

impl FunctionPrimitiveRegistry {
    pub fn empty() -> Self {
        Self {
            resolver: Arc::new(FunctionResolver::with_builtins()),
        }
    }

    pub fn with_builtins() -> Self {
        Self::empty()
    }

    pub fn with_resolver(mut self, resolver: FunctionResolver) -> Self {
        self.resolver = Arc::new(resolver);
        self
    }

    pub fn resolver(&self) -> &FunctionResolver {
        self.resolver.as_ref()
    }

    /// Registers a new logical alias in the resolver, validating target existence and conflicts.
    pub fn register_alias(
        &mut self,
        alias: &str,
        target: &str,
        is_public: bool,
    ) -> PlanBackendResult<()> {
        Arc::make_mut(&mut self.resolver).register_alias(alias, target, is_public)
    }
}

impl Default for FunctionPrimitiveRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}
