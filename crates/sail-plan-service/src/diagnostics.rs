// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanError;
use sail_plan_core::graph::id::OriginId;
use sail_plan_core::graph::origin::Origin;

/// Source diagnostic metadata stored outside `PlanGraph` for client-facing error reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginEntry {
    pub description: String,
    pub plan_id: Option<i64>,
}

/// Side table mapping compact `Origin` handles in `PlanGraph` to client diagnostic details.
#[derive(Debug, Clone, Default)]
pub struct OriginMap {
    entries: Vec<OriginEntry>,
}

impl OriginMap {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Registers a new diagnostic entry and returns its `Origin` handle.
    pub fn record(&mut self, description: impl Into<String>, plan_id: Option<i64>) -> Origin {
        let id = self.entries.len() as u32;
        self.entries.push(OriginEntry {
            description: description.into(),
            plan_id,
        });
        Origin::new(OriginId(id))
    }

    pub fn get(&self, origin: Origin) -> Option<&OriginEntry> {
        origin.id.and_then(|id| self.entries.get(id.0 as usize))
    }
}

/// Renders a redacted, client-facing diagnostic message from a pure `PlanError` and `OriginMap`.
pub fn format_plan_error(error: &PlanError, origins: &OriginMap) -> String {
    let origin = error.origin();
    let base = match error {
        PlanError::InvalidStorage { .. } => "internal plan storage error",
        PlanError::InvalidIndex { .. } => "invalid plan reference index",
        PlanError::InvalidGraph { .. } => "invalid plan graph structure",
        PlanError::CycleDetected { .. } => "cycle detected in plan graph",
        PlanError::UnsupportedSyntax { .. } => "unsupported syntax in unified query plan",
        PlanError::UnresolvedSource { .. } => "table or data source not found",
        PlanError::UnresolvedSnapshot { .. } => "unable to resolve table snapshot",
        PlanError::UnresolvedColumn { .. } => "unresolved column reference",
        PlanError::AmbiguousColumn { .. } => "ambiguous column reference",
        PlanError::UnresolvedFunction { .. } => "unresolved function reference",
        PlanError::InvalidArity { .. } => "invalid number of function arguments",
        PlanError::TypeMismatch { .. } => "expression data type mismatch",
        PlanError::InvalidPredicate { .. } => "filter condition must evaluate to BOOLEAN",
        PlanError::InvalidProjection { .. } => "invalid projection expression",
        PlanError::InvalidResponse { .. } => "invalid planning service response",
        PlanError::ResourceLimit { .. } => "planning resource limit exceeded",
        PlanError::ConstraintViolation { .. } => "plan invariant constraint violation",
        PlanError::InvalidFragment { .. } => "invalid plan fragment",
        PlanError::NotImplemented { .. } => "feature not yet implemented in unified query plan",
    };
    match origins.get(origin) {
        Some(entry) => match entry.plan_id {
            Some(plan_id) => format!("{base} (at {} [plan_id={plan_id}])", entry.description),
            None => format!("{base} (at {})", entry.description),
        },
        None => base.to_string(),
    }
}
