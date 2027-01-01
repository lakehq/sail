// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{ExpressionId, Origin, OriginId, PlanGraph};

/// Structured diagnostic context attached to an expression origin by an owning command rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiagnosticContext {
    CheckConstraint { name: String },
}

/// Source diagnostic metadata stored outside `PlanGraph` for client-facing error reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginEntry {
    pub description: String,
    pub plan_id: Option<i64>,
    pub identifier: Option<String>,
    pub scope_stack: Vec<String>,
    pub context: Option<DiagnosticContext>,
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

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Registers a new diagnostic entry and returns its `Origin` handle.
    pub fn record(&mut self, description: impl Into<String>, plan_id: Option<i64>) -> Origin {
        self.record_detailed(description, plan_id, None, Vec::new())
    }

    /// Registers a diagnostic entry with optional identifier and nested scope context.
    pub fn record_detailed(
        &mut self,
        description: impl Into<String>,
        plan_id: Option<i64>,
        identifier: Option<String>,
        scope_stack: Vec<String>,
    ) -> Origin {
        let id = self.entries.len() as u32;
        self.entries.push(OriginEntry {
            description: description.into(),
            plan_id,
            identifier,
            scope_stack,
            context: None,
        });
        Origin::new(OriginId(id))
    }

    /// Appends every entry from `other` while annotating each entry with `parent_scopes`
    /// (for example `["view:v_outer", "view:v_inner"]`), returning the `OriginId` offset to
    /// apply via `PlanGraph::remap_origins`.
    pub fn merge_with_scopes(&mut self, other: &OriginMap, parent_scopes: &[String]) -> u32 {
        let offset = self.entries.len() as u32;
        for entry in &other.entries {
            let mut scope_stack = Vec::with_capacity(parent_scopes.len() + entry.scope_stack.len());
            scope_stack.extend(parent_scopes.iter().cloned());
            scope_stack.extend(entry.scope_stack.iter().cloned());
            self.entries.push(OriginEntry {
                description: entry.description.clone(),
                plan_id: entry.plan_id,
                identifier: entry.identifier.clone(),
                scope_stack,
                context: entry.context.clone(),
            });
        }
        offset
    }

    /// Attaches structured diagnostic context to an existing `Origin` entry.
    pub fn attach_context(&mut self, origin: Origin, context: DiagnosticContext) {
        if let Some(id) = origin.id
            && let Some(entry) = self.entries.get_mut(id.0 as usize)
        {
            entry.context = Some(context);
        }
    }

    /// Attaches structured diagnostic context to every origin reachable from `root` in `graph`.
    pub fn attach_expression_tree_context(
        &mut self,
        graph: &PlanGraph,
        root: ExpressionId,
        context: DiagnosticContext,
    ) {
        let mut stack = vec![root];
        let mut visited = HashSet::new();
        while let Some(expr_id) = stack.pop() {
            if !visited.insert(expr_id) {
                continue;
            }
            if let Some(expr) = graph.expression(expr_id) {
                self.attach_context(expr.origin, context.clone());
                expr.push_children(&mut stack);
            }
        }
    }

    pub fn get(&self, origin: Origin) -> Option<&OriginEntry> {
        origin.id.and_then(|id| self.entries.get(id.0 as usize))
    }
}

/// Portable, structured diagnostic carrying stable error classification, source origin,
/// relevant identifiers and types, structured arguments, and nested scope context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StructuredDiagnostic {
    pub code: &'static str,
    pub error: PlanError,
    pub origin: Origin,
    pub location: Option<String>,
    pub plan_id: Option<i64>,
    pub identifier: Option<String>,
    pub data_types: Vec<String>,
    pub arguments: Vec<(String, String)>,
    pub scope_stack: Vec<String>,
    pub context: Option<DiagnosticContext>,
}

impl StructuredDiagnostic {
    pub fn from_plan_error(error: PlanError, origins: &OriginMap) -> Self {
        let origin = error.origin();
        let entry = origins.get(origin);
        Self {
            code: error.code(),
            error,
            origin,
            location: entry.map(|e| e.description.clone()),
            plan_id: entry.and_then(|e| e.plan_id),
            identifier: entry.and_then(|e| e.identifier.clone()),
            data_types: Vec::new(),
            arguments: Vec::new(),
            scope_stack: entry.map(|e| e.scope_stack.clone()).unwrap_or_default(),
            context: entry.and_then(|e| e.context.clone()),
        }
    }

    pub fn with_identifier(mut self, identifier: impl Into<String>) -> Self {
        self.identifier = Some(identifier.into());
        self
    }

    pub fn with_data_types(mut self, data_types: Vec<String>) -> Self {
        self.data_types = data_types;
        self
    }

    pub fn with_argument(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.arguments.push((key.into(), value.into()));
        self
    }

    pub fn with_scope(mut self, scope: impl Into<String>) -> Self {
        let s = scope.into();
        if !self.scope_stack.iter().any(|existing| existing == &s) {
            self.scope_stack.push(s);
        }
        self
    }

    /// Renders a Spark-compatible client diagnostic message from the structured payload.
    pub fn render_spark_message(&self) -> String {
        let base = base_message(&self.error);
        let mut msg = format!("[{}] {base}", self.code);
        if let Some(ident) = &self.identifier {
            msg.push_str(&format!(" `{ident}`"));
        }
        if !self.data_types.is_empty() {
            msg.push_str(&format!(" ({})", self.data_types.join(", ")));
        }
        for (k, v) in &self.arguments {
            if k == "detail" {
                msg.push_str(&format!(": {v}"));
            } else {
                msg.push_str(&format!(" [{k}={v}]"));
            }
        }
        if let Some(loc) = &self.location {
            match self.plan_id {
                Some(plan_id) => msg.push_str(&format!(" (at {loc} [plan_id={plan_id}])")),
                None => msg.push_str(&format!(" (at {loc})")),
            }
        }
        if !self.scope_stack.is_empty() {
            msg.push_str(&format!(" [scope: {}]", self.scope_stack.join(" -> ")));
        }
        match &self.context {
            Some(DiagnosticContext::CheckConstraint { name }) => format!(
                "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: {msg}"
            ),
            None => msg,
        }
    }
}

/// Renders a redacted, client-facing diagnostic message from a pure `PlanError` and `OriginMap`.
pub fn format_plan_error(error: &PlanError, origins: &OriginMap) -> String {
    StructuredDiagnostic::from_plan_error(*error, origins).render_spark_message()
}

fn base_message(error: &PlanError) -> &'static str {
    match error {
        PlanError::InvalidStorage { .. } => "internal plan storage error",
        PlanError::InvalidIndex { .. } => "invalid plan reference index",
        PlanError::InvalidGraph { .. } => "invalid plan graph structure",
        PlanError::CycleDetected { .. } => "cycle detected in plan graph",
        PlanError::UnsupportedSyntax { .. } => "unsupported syntax in unified query plan",
        PlanError::UnresolvedSource { .. } => "table or data source not found",
        PlanError::UnresolvedSnapshot { .. } => "unable to resolve table snapshot",
        PlanError::UnresolvedColumn { .. } => "unresolved column reference",
        PlanError::AmbiguousColumn { .. } => "ambiguous attribute reference",
        PlanError::UnresolvedFunction { .. } => "unresolved function reference",
        PlanError::InvalidArity { .. } => "invalid number of function arguments",
        PlanError::TypeMismatch { .. } => "expression data type mismatch",
        PlanError::InvalidPredicate { .. } => "filter condition must evaluate to BOOLEAN",
        PlanError::InvalidProjection { .. } => "invalid projection expression",
        PlanError::MultiSourcesUnsupported { .. } => {
            "The expression does not support more than one source"
        }
        PlanError::InvalidResponse { .. } => "invalid planning service response",
        PlanError::ResourceLimit { .. } => "planning resource limit exceeded",
        PlanError::ConstraintViolation { .. } => "plan invariant constraint violation",
        PlanError::InvalidFragment { .. } => "invalid plan fragment",
        PlanError::NotImplemented { .. } => "feature not yet implemented in unified query plan",
    }
}
