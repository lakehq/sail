// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::compare::ExpressionComparePolicy;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    BinaryOperator, CallArgument, CaseExpression, CastExpression, ColumnReference, ExpressionKind,
    FunctionCall, GetStructField, InListExpression, LikeExpression, SortOrderExpression,
    UnaryOperator, UnresolvedColumn, WindowExpression, WindowFrame, WindowSpec,
};
use crate::graph::id::{ExpressionId, FunctionId, LambdaId, SymbolId};
use crate::graph::value::TypedValue;

/// Compares two expressions in `graph` according to `policy`, independent of arena positions.
pub fn expressions_equal(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    policy: ExpressionComparePolicy,
) -> bool {
    if left == right {
        return true;
    }
    let context = ExpressionCompareContext { policy, graph };
    let mut stack: Vec<(ExpressionId, ExpressionId, bool)> = vec![(left, right, false)];
    let mut active_left = vec![false; graph.expressions().len()];
    while let Some((left_id, right_id, is_exit)) = stack.pop() {
        let index = left_id.0 as usize;
        if is_exit {
            if index < active_left.len() {
                active_left[index] = false;
            }
            continue;
        }
        if left_id == right_id {
            continue;
        }
        if index >= active_left.len() || active_left[index] {
            return false;
        }
        let Some(left_expression) = graph.expression(left_id) else {
            return false;
        };
        let Some(right_expression) = graph.expression(right_id) else {
            return false;
        };
        active_left[index] = true;
        stack.push((left_id, right_id, true));
        let mut child_pairs = Vec::new();
        if !context.compare_expression_kinds(
            &left_expression.kind,
            &right_expression.kind,
            &mut child_pairs,
        ) {
            return false;
        }
        push_compare_pairs(child_pairs.as_slice(), &mut stack);
    }
    true
}

/// Compares two unresolved expressions using surface syntax rules.
pub fn expressions_equal_syntax(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    case_sensitive: bool,
) -> bool {
    expressions_equal(
        graph,
        left,
        right,
        ExpressionComparePolicy::UnresolvedSyntax { case_sensitive },
    )
}

/// Compares two resolved or bound expressions using bound structural identity.
pub fn expressions_equal_bound(graph: &PlanGraph, left: ExpressionId, right: ExpressionId) -> bool {
    expressions_equal(graph, left, right, ExpressionComparePolicy::BoundStructure)
}

/// Compares two bound expressions by structure and logical function key, ignoring per-site
/// leased primitive identifiers.
pub fn expressions_equal_bound_display_key(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
) -> bool {
    expressions_equal(graph, left, right, ExpressionComparePolicy::BoundDisplayKey)
}

#[derive(Clone, Copy)]
struct ExpressionCompareContext<'a> {
    policy: ExpressionComparePolicy,
    // Keep `graph` last because Aeneas emits relative `graph.*` type paths in Lean 4
    // `structure` declarations, where an earlier field named `graph` shadows the
    // `sail_plan_core.graph` namespace for subsequent fields.
    graph: &'a PlanGraph,
}

impl<'a> ExpressionCompareContext<'a> {
    fn compare_expression_kinds(
        self,
        left: &ExpressionKind,
        right: &ExpressionKind,
        stack: &mut Vec<(ExpressionId, ExpressionId)>,
    ) -> bool {
        match left {
            ExpressionKind::Literal(left_literal) => {
                self.compare_literal_right(*left_literal, right)
            }
            ExpressionKind::Column(left_column) => self.compare_column_right(left_column, right),
            ExpressionKind::OuterReference { attribute } => {
                matches!(
                    right,
                    ExpressionKind::OuterReference {
                        attribute: right_attribute
                    } if *attribute == *right_attribute
                )
            }
            ExpressionKind::Unary {
                operator,
                expression,
            } => compare_unary_right(*operator, *expression, right, stack),
            ExpressionKind::Binary {
                operator,
                left: left_child,
                right: right_child,
            } => compare_binary_right(*operator, *left_child, *right_child, right, stack),
            ExpressionKind::Cast(cast) => compare_cast_right(cast, right, stack),
            ExpressionKind::Case(case) => compare_case_right(case, right, stack),
            ExpressionKind::InList(in_list) => compare_in_list_right(in_list, right, stack),
            ExpressionKind::Like(like) => compare_like_right(like, right, stack),
            ExpressionKind::GetStructField(get) => {
                self.compare_get_struct_field_right(get, right, stack)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                compare_extract_value_right(*child, *extraction, right, stack)
            }
            ExpressionKind::FunctionCall(call) => {
                self.compare_function_call_right(call, right, stack)
            }
            ExpressionKind::Window(window) => compare_window_right(window, right, stack),
            ExpressionKind::LambdaVariable { name, id } => {
                self.compare_lambda_variable_right(name.as_slice(), *id, right)
            }
            ExpressionKind::ArgumentSlot(index) => {
                matches!(right, ExpressionKind::ArgumentSlot(other) if *index == *other)
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                matches!(right, ExpressionKind::ScalarSubquery { subquery: other } if *subquery == *other)
            }
            ExpressionKind::Exists { subquery, negated } => {
                matches!(
                    right,
                    ExpressionKind::Exists {
                        subquery: other,
                        negated: other_negated,
                    } if *subquery == *other && *negated == *other_negated
                )
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                negated,
            } => match right {
                ExpressionKind::InSubquery {
                    expression: other_expression,
                    subquery: other_subquery,
                    negated: other_negated,
                } if *subquery == *other_subquery && *negated == *other_negated => {
                    stack.push((*expression, *other_expression));
                    true
                }
                _ => false,
            },
            _ => false,
        }
    }

    fn compare_literal_right(self, left: TypedValue, right: &ExpressionKind) -> bool {
        let ExpressionKind::Literal(right) = right else {
            return false;
        };
        if left.data_type != right.data_type {
            return false;
        }
        match (left.value, right.value) {
            (None, None) => true,
            (Some(left_value), Some(right_value)) => {
                self.graph.value(left_value) == self.graph.value(right_value)
            }
            _ => false,
        }
    }

    fn compare_column_right(self, left: &ColumnReference, right: &ExpressionKind) -> bool {
        let ExpressionKind::Column(right) = right else {
            return false;
        };
        match self.policy {
            ExpressionComparePolicy::UnresolvedSyntax { case_sensitive } => {
                self.compare_column_syntax(left, right, case_sensitive)
            }
            ExpressionComparePolicy::BoundStructure | ExpressionComparePolicy::BoundDisplayKey => {
                left == right
            }
        }
    }

    fn compare_column_syntax(
        self,
        left: &ColumnReference,
        right: &ColumnReference,
        case_sensitive: bool,
    ) -> bool {
        match left {
            ColumnReference::Unresolved(left_unresolved) => match right {
                ColumnReference::Unresolved(right_unresolved) => self.compare_unresolved_columns(
                    left_unresolved,
                    right_unresolved,
                    case_sensitive,
                ),
                _ => false,
            },
            _ => left == right,
        }
    }

    fn compare_unresolved_columns(
        self,
        left: &UnresolvedColumn,
        right: &UnresolvedColumn,
        case_sensitive: bool,
    ) -> bool {
        if !self
            .graph
            .symbols()
            .matches(left.name, right.name, case_sensitive)
        {
            return false;
        }
        if !left.qualifier.is_empty()
            && !right.qualifier.is_empty()
            && !self.symbol_slices_match(
                left.qualifier.as_slice(),
                right.qualifier.as_slice(),
                case_sensitive,
            )
        {
            return false;
        }
        if left.resolved_index.is_some()
            && right.resolved_index.is_some()
            && left.resolved_index != right.resolved_index
        {
            return false;
        }
        true
    }

    fn compare_get_struct_field_right(
        self,
        left: &GetStructField,
        right: &ExpressionKind,
        stack: &mut Vec<(ExpressionId, ExpressionId)>,
    ) -> bool {
        let ExpressionKind::GetStructField(right) = right else {
            return false;
        };
        let name_matches = match self.policy {
            ExpressionComparePolicy::UnresolvedSyntax { case_sensitive } => self
                .graph
                .symbols()
                .matches(left.field_name, right.field_name, case_sensitive),
            ExpressionComparePolicy::BoundStructure | ExpressionComparePolicy::BoundDisplayKey => {
                left.field_name == right.field_name
            }
        };
        if !name_matches {
            return false;
        }
        stack.push((left.expression, right.expression));
        true
    }

    fn compare_function_call_right(
        self,
        left: &FunctionCall,
        right: &ExpressionKind,
        stack: &mut Vec<(ExpressionId, ExpressionId)>,
    ) -> bool {
        let ExpressionKind::FunctionCall(right) = right else {
            return false;
        };
        if left.is_distinct != right.is_distinct
            || left.ignore_nulls != right.ignore_nulls
            || left.arguments.len() != right.arguments.len()
            || left.order_by.len() != right.order_by.len()
        {
            return false;
        }
        if !self.compare_function_targets(left, right) {
            return false;
        }
        if !push_optional_expression_pair(left.filter, right.filter, stack) {
            return false;
        }
        if !push_sort_order_pairs(left.order_by.as_slice(), right.order_by.as_slice(), stack) {
            return false;
        }
        self.push_call_argument_pairs(left.arguments.as_slice(), right.arguments.as_slice(), stack)
    }

    fn compare_function_targets(self, left: &FunctionCall, right: &FunctionCall) -> bool {
        match (&left.function, &right.function) {
            (Deferred::Ready(left_id), Deferred::Ready(right_id)) => {
                self.function_definitions_match(*left_id, *right_id)
            }
            (Deferred::Pending(left_syntax), Deferred::Pending(right_syntax)) => {
                left_syntax.is_distinct == right_syntax.is_distinct
                    && left_syntax.ignore_nulls == right_syntax.ignore_nulls
                    && left_syntax.inline_id == right_syntax.inline_id
                    && left_syntax.inline_is_aggregate == right_syntax.inline_is_aggregate
                    && left_syntax.is_user_defined == right_syntax.is_user_defined
                    && left_syntax.is_internal == right_syntax.is_internal
                    && self.symbol_slices_match(
                        left_syntax.name.as_slice(),
                        right_syntax.name.as_slice(),
                        false,
                    )
            }
            _ => false,
        }
    }

    fn function_definitions_match(self, left_id: FunctionId, right_id: FunctionId) -> bool {
        if left_id == right_id {
            return true;
        }
        let Some(left_definition) = self.graph.resources().function(left_id) else {
            return false;
        };
        let Some(right_definition) = self.graph.resources().function(right_id) else {
            return false;
        };
        let primitive_matches = match self.policy {
            ExpressionComparePolicy::BoundDisplayKey => true,
            ExpressionComparePolicy::UnresolvedSyntax { .. }
            | ExpressionComparePolicy::BoundStructure => {
                left_definition.primitive == right_definition.primitive
            }
        };
        left_definition.key == right_definition.key
            && primitive_matches
            && left_definition.kind == right_definition.kind
            && left_definition.options == right_definition.options
    }

    fn push_call_argument_pairs(
        self,
        left_arguments: &[CallArgument],
        right_arguments: &[CallArgument],
        stack: &mut Vec<(ExpressionId, ExpressionId)>,
    ) -> bool {
        if left_arguments.len() != right_arguments.len() {
            return false;
        }
        let mut i = 0usize;
        while i < left_arguments.len() {
            if !self.optional_symbol_matches(left_arguments[i].name, right_arguments[i].name) {
                return false;
            }
            stack.push((left_arguments[i].expression, right_arguments[i].expression));
            i += 1;
        }
        true
    }

    fn optional_symbol_matches(self, left: Option<SymbolId>, right: Option<SymbolId>) -> bool {
        match (left, right) {
            (None, None) => true,
            (Some(left_symbol), Some(right_symbol)) => match self.policy {
                ExpressionComparePolicy::UnresolvedSyntax { case_sensitive } => self
                    .graph
                    .symbols()
                    .matches(left_symbol, right_symbol, case_sensitive),
                ExpressionComparePolicy::BoundStructure
                | ExpressionComparePolicy::BoundDisplayKey => left_symbol == right_symbol,
            },
            _ => false,
        }
    }

    fn compare_lambda_variable_right(
        self,
        left_name: &[SymbolId],
        left_id: Option<LambdaId>,
        right: &ExpressionKind,
    ) -> bool {
        let ExpressionKind::LambdaVariable {
            name: right_name,
            id: right_id,
        } = right
        else {
            return false;
        };
        match self.policy {
            ExpressionComparePolicy::BoundStructure | ExpressionComparePolicy::BoundDisplayKey => {
                left_id == *right_id && left_name == right_name.as_slice()
            }
            ExpressionComparePolicy::UnresolvedSyntax { case_sensitive } => {
                left_id == *right_id
                    && self.symbol_slices_match(left_name, right_name.as_slice(), case_sensitive)
            }
        }
    }

    fn symbol_slices_match(
        self,
        left: &[SymbolId],
        right: &[SymbolId],
        case_sensitive: bool,
    ) -> bool {
        if left.len() != right.len() {
            return false;
        }
        let mut i = 0usize;
        while i < left.len() {
            if !self
                .graph
                .symbols()
                .matches(left[i], right[i], case_sensitive)
            {
                return false;
            }
            i += 1;
        }
        true
    }
}

fn push_compare_pairs(
    pairs: &[(ExpressionId, ExpressionId)],
    stack: &mut Vec<(ExpressionId, ExpressionId, bool)>,
) {
    let mut i = 0usize;
    while i < pairs.len() {
        stack.push((pairs[i].0, pairs[i].1, false));
        i += 1;
    }
}

fn compare_unary_right(
    left_operator: UnaryOperator,
    left_expression: ExpressionId,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Unary {
        operator: right_operator,
        expression: right_expression,
    } = right
    else {
        return false;
    };
    if left_operator != *right_operator {
        return false;
    }
    stack.push((left_expression, *right_expression));
    true
}

fn compare_binary_right(
    left_operator: BinaryOperator,
    left_first: ExpressionId,
    left_second: ExpressionId,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Binary {
        operator: right_operator,
        left: right_first,
        right: right_second,
    } = right
    else {
        return false;
    };
    if left_operator != *right_operator {
        return false;
    }
    stack.push((left_second, *right_second));
    stack.push((left_first, *right_first));
    true
}

fn compare_cast_right(
    left: &CastExpression,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Cast(right) = right else {
        return false;
    };
    if left.target_type != right.target_type || left.is_try != right.is_try {
        return false;
    }
    stack.push((left.expression, right.expression));
    true
}

fn compare_case_right(
    left: &CaseExpression,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Case(right) = right else {
        return false;
    };
    if left.when_then.len() != right.when_then.len() {
        return false;
    }
    if !push_optional_expression_pair(left.operand, right.operand, stack) {
        return false;
    }
    if !push_optional_expression_pair(left.else_expression, right.else_expression, stack) {
        return false;
    }
    let mut i = 0usize;
    while i < left.when_then.len() {
        stack.push((left.when_then[i].0, right.when_then[i].0));
        stack.push((left.when_then[i].1, right.when_then[i].1));
        i += 1;
    }
    true
}

fn compare_in_list_right(
    left: &InListExpression,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::InList(right) = right else {
        return false;
    };
    if left.negated != right.negated || left.list.len() != right.list.len() {
        return false;
    }
    stack.push((left.expression, right.expression));
    let mut i = 0usize;
    while i < left.list.len() {
        stack.push((left.list[i], right.list[i]));
        i += 1;
    }
    true
}

fn compare_like_right(
    left: &LikeExpression,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Like(right) = right else {
        return false;
    };
    if left.negated != right.negated
        || left.case_insensitive != right.case_insensitive
        || left.escape_char != right.escape_char
        || left.is_similar_to != right.is_similar_to
    {
        return false;
    }
    stack.push((left.expression, right.expression));
    stack.push((left.pattern, right.pattern));
    true
}

fn compare_extract_value_right(
    left_child: ExpressionId,
    left_extraction: ExpressionId,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::ExtractValue {
        child: right_child,
        extraction: right_extraction,
    } = right
    else {
        return false;
    };
    stack.push((left_child, *right_child));
    stack.push((left_extraction, *right_extraction));
    true
}

fn compare_window_right(
    left: &WindowExpression,
    right: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Window(right) = right else {
        return false;
    };
    if !compare_window_spec(&left.spec, &right.spec, stack) {
        return false;
    }
    stack.push((left.function, right.function));
    true
}

fn compare_window_spec(
    left: &WindowSpec,
    right: &WindowSpec,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    match left {
        WindowSpec::Named(left_name) => {
            matches!(right, WindowSpec::Named(right_name) if *left_name == *right_name)
        }
        WindowSpec::Inline {
            cluster_by: left_cluster,
            partition_by: left_partition,
            order_by: left_order,
            frame: left_frame,
        } => {
            let WindowSpec::Inline {
                cluster_by: right_cluster,
                partition_by: right_partition,
                order_by: right_order,
                frame: right_frame,
            } = right
            else {
                return false;
            };
            if left_cluster.len() != right_cluster.len()
                || left_partition.len() != right_partition.len()
                || left_order.len() != right_order.len()
                || !compare_optional_window_frame(left_frame, right_frame)
            {
                return false;
            }
            let mut i = 0usize;
            while i < left_cluster.len() {
                stack.push((left_cluster[i], right_cluster[i]));
                i += 1;
            }
            let mut j = 0usize;
            while j < left_partition.len() {
                stack.push((left_partition[j], right_partition[j]));
                j += 1;
            }
            push_sort_order_pairs(left_order.as_slice(), right_order.as_slice(), stack)
        }
    }
}

fn compare_optional_window_frame(left: &Option<WindowFrame>, right: &Option<WindowFrame>) -> bool {
    left == right
}

fn push_optional_expression_pair(
    left: Option<ExpressionId>,
    right: Option<ExpressionId>,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left_id), Some(right_id)) => {
            stack.push((left_id, right_id));
            true
        }
        _ => false,
    }
}

fn push_sort_order_pairs(
    left: &[SortOrderExpression],
    right: &[SortOrderExpression],
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut i = 0usize;
    while i < left.len() {
        if left[i].ascending != right[i].ascending || left[i].nulls_first != right[i].nulls_first {
            return false;
        }
        stack.push((left[i].expression, right[i].expression));
        i += 1;
    }
    true
}
