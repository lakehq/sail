// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::data_type::RelationSchema;
use crate::graph::id::{ExpressionId, RelationId, SymbolId};

/// One schema-only binding stored on an owning command without creating an executable scan.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SchemaBinding {
    pub schema: RelationSchema,
    pub qualifier: Option<SymbolId>,
    pub plan_id: Option<i64>,
}

#[cfg(not(lean))]
impl SchemaBinding {
    pub fn new(schema: RelationSchema, qualifier: Option<SymbolId>) -> Self {
        Self {
            schema,
            qualifier,
            plan_id: None,
        }
    }
}

/// One visible binding input participating in an `ExpressionScope`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ScopeInput {
    /// Existing graph relation whose rows are visible.
    Relation(RelationId),
    /// Schema-only binding on the owning command, indexed into `Command.schema_bindings`.
    Schema { index: u32, alias: Option<SymbolId> },
}

/// Derived expression visibility scope supporting zero, one, or multiple relational and
/// schema-only inputs.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExpressionScope {
    pub inputs: Vec<ScopeInput>,
}

impl ExpressionScope {
    /// Scope with no visible input columns (procedure arguments, static partitions, defaults).
    pub fn empty() -> Self {
        Self { inputs: Vec::new() }
    }

    /// Scope seeing a single graph relation.
    pub fn relation(id: RelationId) -> Self {
        Self {
            inputs: vec![ScopeInput::Relation(id)],
        }
    }

    /// Scope seeing two graph relations in order (for example target then source in MERGE).
    #[cfg(not(lean))]
    pub fn relations(first: RelationId, second: RelationId) -> Self {
        Self {
            inputs: vec![ScopeInput::Relation(first), ScopeInput::Relation(second)],
        }
    }

    /// Scope seeing a single schema-only binding on the owning command.
    pub fn schema(index: u32, alias: Option<SymbolId>) -> Self {
        Self {
            inputs: vec![ScopeInput::Schema { index, alias }],
        }
    }

    /// Scope seeing a schema-only target binding followed by a graph relation input.
    pub fn schema_and_relation(index: u32, alias: Option<SymbolId>, relation: RelationId) -> Self {
        Self {
            inputs: vec![
                ScopeInput::Schema { index, alias },
                ScopeInput::Relation(relation),
            ],
        }
    }
}

/// Semantic context derived from the owning command field for one expression use.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExpressionUseContext {
    /// Whether an unshadowed `DEFAULT` keyword is permitted in this position.
    pub allow_default_keyword: bool,
    /// Whether this expression acts as a boolean filter/match/check predicate.
    pub is_predicate: bool,
    /// Whether this expression supplies an assignment or insert value.
    pub is_assignment_value: bool,
    /// Whether failure on this use must fail the planning operation (`false` for optional
    /// schema-evolution inference proposals on existing columns).
    pub required: bool,
}

impl ExpressionUseContext {
    pub const fn scalar() -> Self {
        Self {
            allow_default_keyword: false,
            is_predicate: false,
            is_assignment_value: false,
            required: true,
        }
    }

    pub const fn predicate() -> Self {
        Self {
            allow_default_keyword: false,
            is_predicate: true,
            is_assignment_value: false,
            required: true,
        }
    }

    pub const fn assignment() -> Self {
        Self {
            allow_default_keyword: true,
            is_predicate: false,
            is_assignment_value: true,
            required: true,
        }
    }

    #[cfg(not(lean))]
    pub const fn optional_proposal() -> Self {
        Self {
            allow_default_keyword: false,
            is_predicate: false,
            is_assignment_value: true,
            required: false,
        }
    }
}

/// Derived view of one command expression use pairing its root expression, visibility scope,
/// semantic context, and ownership slot.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ScopedExpression {
    pub expression: ExpressionId,
    pub scope: ExpressionScope,
    pub context: ExpressionUseContext,
    pub slot: u32,
}

/// Role of a dynamically introduced command expression imported into the authoritative graph.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DynamicExpressionRole {
    /// Column default expression imported from table metadata.
    ColumnDefault,
    /// Generated column expression imported from table metadata.
    GeneratedColumn,
    /// Table check constraint expression imported from table metadata.
    CheckConstraint,
    /// Write replacement predicate parsed from an option such as `replaceWhere` or `replaceOn`.
    OptionPredicate,
    /// Candidate expression analyzed during schema evolution proposal generation.
    SchemaEvolutionProposal,
    /// Standalone expression batch item for `analyze_expressions`.
    Standalone,
}

/// Outcome recorded for an optional dynamic expression use so failures do not abort the
/// authoritative planning operation.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DynamicExpressionStatus {
    Pending,
    Resolved,
    Failed,
}

/// One dynamically introduced expression owned by a command and scheduled through the shared
/// analyzer inside the authoritative `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DynamicExpression {
    pub expression: ExpressionId,
    pub role: DynamicExpressionRole,
    pub label: Option<SymbolId>,
    pub scope: ExpressionScope,
    pub context: ExpressionUseContext,
    pub status: DynamicExpressionStatus,
}
