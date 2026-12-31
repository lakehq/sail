// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::deferred::Deferred;
#[cfg(not(lean))]
use crate::graph::expression::{
    AliasSyntax, CaseExpression, GetStructField, InListExpression, LikeExpression,
};
use crate::graph::expression::{
    BinaryOperator, CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall,
    GroupingSetExpression, UnaryOperator, UnresolvedColumn, WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::{AttributeId, ExpressionId, RelationId, SymbolId};
use crate::graph::value::TypedValue;

impl ExpressionKind {
    pub fn as_literal(&self) -> Option<TypedValue> {
        match self {
            Self::Literal(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_column(&self) -> Option<&ColumnReference> {
        match self {
            Self::Column(column) => Some(column),
            _ => None,
        }
    }

    pub fn as_unresolved_column(&self) -> Option<&UnresolvedColumn> {
        match self {
            Self::Column(ColumnReference::Unresolved(column)) => Some(column),
            _ => None,
        }
    }

    pub fn as_resolved_column(&self) -> Option<AttributeId> {
        match self {
            Self::Column(ColumnReference::Resolved(attribute)) => Some(*attribute),
            _ => None,
        }
    }

    pub fn as_argument_slot(&self) -> Option<u32> {
        match self {
            Self::ArgumentSlot(slot) => Some(*slot),
            _ => None,
        }
    }

    pub fn as_unresolved_regex(&self) -> Option<(SymbolId, Option<i64>)> {
        match self {
            Self::UnresolvedRegex { pattern, plan_id } => Some((*pattern, *plan_id)),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_alias(&self) -> Option<&AliasSyntax> {
        match self {
            Self::Alias(alias) => Some(alias),
            _ => None,
        }
    }

    pub fn as_function_call(&self) -> Option<&FunctionCall> {
        match self {
            Self::FunctionCall(call) => Some(call),
            _ => None,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "returns the unmatched enum by value to avoid cloning"
    )]
    pub fn into_function_call(self) -> Result<FunctionCall, Self> {
        match self {
            Self::FunctionCall(call) => Ok(call),
            other => Err(other),
        }
    }

    pub fn is_window(&self) -> bool {
        matches!(self, Self::Window(_))
    }

    pub fn is_lambda(&self) -> bool {
        matches!(self, Self::Lambda(_))
    }

    pub fn as_scalar_subquery(&self) -> Option<RelationId> {
        match self {
            Self::ScalarSubquery { subquery } => Some(*subquery),
            _ => None,
        }
    }

    pub fn as_exists(&self) -> Option<(RelationId, bool)> {
        match self {
            Self::Exists { subquery, negated } => Some((*subquery, *negated)),
            _ => None,
        }
    }

    pub fn as_unary(&self) -> Option<(UnaryOperator, ExpressionId)> {
        match self {
            Self::Unary {
                operator,
                expression,
            } => Some((*operator, *expression)),
            _ => None,
        }
    }

    pub fn as_binary(&self) -> Option<(BinaryOperator, ExpressionId, ExpressionId)> {
        match self {
            Self::Binary {
                operator,
                left,
                right,
            } => Some((*operator, *left, *right)),
            _ => None,
        }
    }

    pub fn as_cast(&self) -> Option<&CastExpression> {
        match self {
            Self::Cast(cast) => Some(cast),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_case(&self) -> Option<&CaseExpression> {
        match self {
            Self::Case(case) => Some(case),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_in_list(&self) -> Option<&InListExpression> {
        match self {
            Self::InList(in_list) => Some(in_list),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_like(&self) -> Option<&LikeExpression> {
        match self {
            Self::Like(like) => Some(like),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_get_struct_field(&self) -> Option<&GetStructField> {
        match self {
            Self::GetStructField(field) => Some(field),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_extract_value(&self) -> Option<(ExpressionId, ExpressionId)> {
        match self {
            Self::ExtractValue { child, extraction } => Some((*child, *extraction)),
            _ => None,
        }
    }

    pub fn as_outer_reference(&self) -> Option<AttributeId> {
        match self {
            Self::OuterReference { attribute } => Some(*attribute),
            _ => None,
        }
    }

    pub fn as_in_subquery(&self) -> Option<(ExpressionId, RelationId, bool)> {
        match self {
            Self::InSubquery {
                expression,
                subquery,
                negated,
            } => Some((*expression, *subquery, *negated)),
            _ => None,
        }
    }

    pub fn is_correlated_or_subquery(&self) -> bool {
        matches!(
            self,
            Self::OuterReference { .. }
                | Self::ScalarSubquery { .. }
                | Self::Exists { .. }
                | Self::InSubquery { .. }
        )
    }
}

impl Expression {
    /// Returns whether this expression is a surface syntax form that must be removed before
    /// `Desugared` holds.
    pub fn is_surface_syntax(&self) -> bool {
        matches!(
            self.kind,
            ExpressionKind::Alias(_)
                | ExpressionKind::MultiAlias(_)
                | ExpressionKind::Between(_)
                | ExpressionKind::SubqueryRef { .. }
                | ExpressionKind::UnresolvedRegex { .. }
                | ExpressionKind::Placeholder { .. }
                | ExpressionKind::IdentifierClause { .. }
                | ExpressionKind::UnresolvedTemporal { .. }
                | ExpressionKind::SortOrder(_)
        )
    }

    /// Pushes any direct subquery `RelationId` references owned by this expression onto `stack`.
    pub fn push_subquery_relations(&self, stack: &mut Vec<RelationId>) {
        match &self.kind {
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. }
            | ExpressionKind::InSubquery { subquery, .. } => stack.push(*subquery),
            ExpressionKind::TableArgument { relation } => stack.push(*relation),
            _ => {}
        }
    }

    /// Pushes all direct child expression IDs onto `stack`.
    pub fn push_children(&self, stack: &mut Vec<ExpressionId>) {
        match &self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::Placeholder { .. }
            | ExpressionKind::DefaultColumnValue
            | ExpressionKind::UnresolvedTemporal { .. } => {}
            ExpressionKind::Wildcard { options, .. } => {
                if let Some(opts) = options
                    && let Some(replaces) = &opts.replace_columns
                {
                    let mut i = 0usize;
                    while i < replaces.len() {
                        stack.push(replaces[i].expression);
                        i += 1;
                    }
                }
            }
            ExpressionKind::Unary { expression, .. } => stack.push(*expression),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Cast(cast) => stack.push(cast.expression),
            ExpressionKind::Case(case) => {
                if let Some(operand) = case.operand {
                    stack.push(operand);
                }
                for &(when_expression, then_expression) in &case.when_then {
                    stack.push(when_expression);
                    stack.push(then_expression);
                }
                if let Some(else_expression) = case.else_expression {
                    stack.push(else_expression);
                }
            }
            ExpressionKind::InList(in_list) => {
                stack.push(in_list.expression);
                for &item in &in_list.list {
                    stack.push(item);
                }
            }
            ExpressionKind::Like(like) => {
                stack.push(like.expression);
                stack.push(like.pattern);
            }
            ExpressionKind::GetStructField(get) => stack.push(get.expression),
            ExpressionKind::ExtractValue { child, extraction } => {
                stack.push(*child);
                stack.push(*extraction);
            }
            ExpressionKind::UpdateFields(update) => {
                stack.push(update.struct_expression);
                if let Some(value) = update.value_expression {
                    stack.push(value);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                for argument in &call.arguments {
                    stack.push(argument.expression);
                }
                if let Some(filter) = call.filter {
                    stack.push(filter);
                }
                for order in &call.order_by {
                    stack.push(order.expression);
                }
                if let Deferred::Pending(syntax) = &call.function {
                    if let Some(filter) = syntax.filter {
                        stack.push(filter);
                    }
                    for order in &syntax.order_by {
                        stack.push(order.expression);
                    }
                }
            }
            ExpressionKind::Window(window) => {
                stack.push(window.function);
                push_window_spec_children(&window.spec, stack);
            }
            ExpressionKind::Lambda(lambda) => stack.push(lambda.body),
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
                    for &item in items {
                        stack.push(item);
                    }
                }
                GroupingSetExpression::GroupingSets(sets) => {
                    for set in sets {
                        for &item in set {
                            stack.push(item);
                        }
                    }
                }
            },
            ExpressionKind::InSubquery { expression, .. } => stack.push(*expression),
            ExpressionKind::Alias(alias) => stack.push(alias.expression),
            ExpressionKind::MultiAlias(alias) => stack.push(alias.expression),
            ExpressionKind::Between(between) => {
                stack.push(between.expression);
                stack.push(between.low);
                stack.push(between.high);
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                for &value in in_values {
                    stack.push(value);
                }
            }
            ExpressionKind::IdentifierClause { expression } => stack.push(*expression),
            ExpressionKind::SortOrder(order) => stack.push(order.expression),
        }
    }

    /// Pushes direct children onto a post-order work stack in reverse order so the first child
    /// is visited first. Returns `ConstraintViolation` on surface syntax unless `allow_surface_syntax` is true.
    pub fn push_children_post_order(
        &self,
        stack: &mut Vec<(ExpressionId, bool)>,
        allow_surface_syntax: bool,
    ) -> PlanResult<()> {
        if !allow_surface_syntax && self.is_surface_syntax() {
            return Err(PlanError::ConstraintViolation {
                origin: self.origin,
            });
        }
        let mut children = Vec::new();
        self.push_children(&mut children);
        let count = children.len();
        for i in 0..count {
            stack.push((children[count - 1 - i], false));
        }
        Ok(())
    }
}

pub(crate) fn push_window_spec_children(spec: &WindowSpec, stack: &mut Vec<ExpressionId>) {
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        for &item in cluster_by {
            stack.push(item);
        }
        for &item in partition_by {
            stack.push(item);
        }
        for order in order_by {
            stack.push(order.expression);
        }
        if let Some(frame) = frame {
            push_window_boundary_children(frame.lower, stack);
            push_window_boundary_children(frame.upper, stack);
        }
    }
}

fn push_window_boundary_children(boundary: WindowFrameBoundary, stack: &mut Vec<ExpressionId>) {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => stack.push(id),
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => {}
    }
}
