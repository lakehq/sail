// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::Field;
use crate::graph::deferred::Deferred;
use crate::graph::id::{
    AttributeId, DataTypeId, ExpressionId, FunctionId, InputIndex, SiteId, SymbolId,
};
use crate::graph::metadata::Metadata;
use crate::graph::origin::Origin;
use crate::graph::value::TypedValue;

/// Physical column slot identifying a child input and column position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputSlot {
    pub input: InputIndex,
    pub position: u32,
}

/// Unresolved column name syntax preserved until analysis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedColumn {
    pub qualifier: Vec<SymbolId>,
    pub name: SymbolId,
    pub plan_id: Option<i64>,
    pub is_metadata_column: bool,
}

/// Column reference lifecycle: unresolved syntax, resolved attribute identity, and bound physical slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnReference {
    Unresolved(UnresolvedColumn),
    Resolved(AttributeId),
    Bound {
        attribute: AttributeId,
        slot: InputSlot,
    },
}

/// Unary expression operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    Not,
    Negate,
    IsNull,
    IsNotNull,
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
}

/// Binary expression operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    And,
    Or,
    IsDistinctFrom,
    IsNotDistinctFrom,
}

/// Groups binary operators by their operand and result type rules.
#[derive(Debug)]
pub enum BinaryOperatorKind {
    Logical,
    Comparison,
    NullSafeComparison,
    Arithmetic,
}

impl BinaryOperator {
    pub fn kind(self) -> BinaryOperatorKind {
        match self {
            Self::And | Self::Or => BinaryOperatorKind::Logical,
            Self::Equal
            | Self::NotEqual
            | Self::LessThan
            | Self::LessThanOrEqual
            | Self::GreaterThan
            | Self::GreaterThanOrEqual => BinaryOperatorKind::Comparison,
            Self::IsDistinctFrom | Self::IsNotDistinctFrom => {
                BinaryOperatorKind::NullSafeComparison
            }
            Self::Add | Self::Subtract | Self::Multiply | Self::Divide | Self::Modulo => {
                BinaryOperatorKind::Arithmetic
            }
        }
    }
}

/// Cast expression naming mode preserved independently of ANSI mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastNaming {
    Cast,
    SqlProjectionItem,
    DataFrameProjectionItem,
}

/// Cast expression retaining target type, naming mode, and `is_try` flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CastExpression {
    pub expression: ExpressionId,
    pub target_type: DataTypeId,
    pub naming: CastNaming,
    pub is_try: bool,
}

/// Unresolved function call syntax preserved until function resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionSyntax {
    pub name: Vec<SymbolId>,
    pub is_distinct: bool,
}

/// Argument slot in a function call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallArgument {
    pub name: Option<SymbolId>,
    pub expression: ExpressionId,
}

/// Function call using one variant throughout resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionCall {
    pub site: SiteId,
    pub function: Deferred<FunctionId, FunctionSyntax>,
    pub arguments: Vec<CallArgument>,
}

/// Surface alias syntax desugared during analysis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AliasSyntax {
    pub expression: ExpressionId,
    pub name: SymbolId,
    pub metadata: Option<Metadata>,
}

/// Surface `BETWEEN` syntax rewritten to comparisons during desugaring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BetweenSyntax {
    pub expression: ExpressionId,
    pub low: ExpressionId,
    pub high: ExpressionId,
    pub negated: bool,
}

/// Projection item slot in a `Project` relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectItem {
    Expression {
        expression: ExpressionId,
        alias: Option<SymbolId>,
        metadata: Option<Metadata>,
    },
    Wildcard {
        qualifier: Vec<SymbolId>,
    },
}

/// Expression properties tracked for safe optimization and pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpressionProperties {
    pub volatile: bool,
    pub fallible: bool,
    pub constant: bool,
}

impl ExpressionProperties {
    /// Combines the properties of two inputs before accounting for the operator itself.
    pub fn combine(self, other: Self) -> Self {
        Self {
            volatile: self.volatile || other.volatile,
            fallible: self.fallible || other.fallible,
            constant: self.constant && other.constant,
        }
    }

    pub const fn pure_total() -> Self {
        Self {
            volatile: false,
            fallible: false,
            constant: false,
        }
    }

    pub const fn constant_total() -> Self {
        Self {
            volatile: false,
            fallible: false,
            constant: true,
        }
    }
}

/// Closed set of expression forms in a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpressionKind {
    Literal(TypedValue),
    Column(ColumnReference),
    Unary {
        operator: UnaryOperator,
        expression: ExpressionId,
    },
    Binary {
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
    },
    Cast(CastExpression),
    FunctionCall(FunctionCall),
    Alias(AliasSyntax),
    Between(BetweenSyntax),
}

/// Expression arena entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expression {
    pub kind: ExpressionKind,
    pub field: Deferred<Field>,
    pub properties: Deferred<ExpressionProperties>,
    pub origin: Origin,
}

impl Expression {
    pub fn new(kind: ExpressionKind, origin: Origin) -> Self {
        Self {
            kind,
            field: Deferred::pending(),
            properties: Deferred::pending(),
            origin,
        }
    }

    /// Pushes all direct child expression IDs onto `stack`.
    pub fn push_children(&self, stack: &mut Vec<ExpressionId>) {
        match &self.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
            ExpressionKind::Unary { expression, .. } => stack.push(*expression),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Cast(cast) => stack.push(cast.expression),
            ExpressionKind::FunctionCall(call) => {
                for argument in &call.arguments {
                    stack.push(argument.expression);
                }
            }
            ExpressionKind::Alias(alias) => stack.push(alias.expression),
            ExpressionKind::Between(between) => {
                stack.push(between.expression);
                stack.push(between.low);
                stack.push(between.high);
            }
        }
    }

    /// Pushes direct children onto a post-order work stack in reverse order so the first child
    /// is visited first. Returns `ConstraintViolation` on surface syntax unless `allow_surface_syntax` is true.
    pub fn push_children_post_order(
        &self,
        stack: &mut Vec<(ExpressionId, bool)>,
        allow_surface_syntax: bool,
    ) -> PlanResult<()> {
        match &self.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
            ExpressionKind::Unary { expression, .. } => stack.push((*expression, false)),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push((*right, false));
                stack.push((*left, false));
            }
            ExpressionKind::Cast(cast) => stack.push((cast.expression, false)),
            ExpressionKind::FunctionCall(call) => {
                let count = call.arguments.len();
                for i in 0..count {
                    stack.push((call.arguments[count - 1 - i].expression, false));
                }
            }
            ExpressionKind::Alias(alias) => {
                if !allow_surface_syntax {
                    return Err(PlanError::ConstraintViolation {
                        origin: self.origin,
                    });
                }
                stack.push((alias.expression, false));
            }
            ExpressionKind::Between(between) => {
                if !allow_surface_syntax {
                    return Err(PlanError::ConstraintViolation {
                        origin: self.origin,
                    });
                }
                stack.push((between.high, false));
                stack.push((between.low, false));
                stack.push((between.expression, false));
            }
        }
        Ok(())
    }
}
