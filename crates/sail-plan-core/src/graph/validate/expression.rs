// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, ColumnReference, Expression, ExpressionKind, GroupingSetExpression,
    LambdaParameter, SortOrderExpression, WildcardOptions, WindowFrame, WindowFrameBoundary,
    WindowSpec,
};
use crate::graph::id::ExpressionId;
use crate::graph::metadata::Metadata;
use crate::graph::value::TypedValue;

impl PlanGraph {
    pub(crate) fn are_all_expressions_valid(&self) -> bool {
        for (i, expression) in self.expressions.iter().enumerate() {
            if !self.are_expression_edges_valid(expression, i) {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_optional_typed_values_valid(&self, values: &[Option<TypedValue>]) -> bool {
        let mut i = 0usize;
        while i < values.len() {
            if !self.is_optional_typed_value_valid(&values[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    pub(crate) fn are_expression_edges_valid(
        &self,
        expression: &Expression,
        max_expression_rank: usize,
    ) -> bool {
        if let Deferred::Ready(field) = &expression.field
            && !self.is_valid_field(field, self.data_types.len())
        {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Literal(typed_value) => self.is_valid_typed_value(typed_value),
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    self.symbols.contains(unresolved.name)
                        && self.are_symbols_valid(unresolved.qualifier.as_slice())
                }
                ColumnReference::Resolved(_) | ColumnReference::Bound { .. } => true,
            },
            ExpressionKind::OuterReference { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::DefaultColumnValue => true,
            ExpressionKind::Unary {
                expression: child, ..
            } => (child.0 as usize) < max_expression_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expression_rank && (right.0 as usize) < max_expression_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expression.0 as usize) < max_expression_rank
                    && (cast.target_type.0 as usize) < self.data_types.len()
            }
            ExpressionKind::Case(case) => {
                let operand_valid = match case.operand {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                let else_valid = match case.else_expression {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                operand_valid
                    && else_valid
                    && self.are_case_branches_valid(case.when_then.as_slice(), max_expression_rank)
            }
            ExpressionKind::InList(in_list) => {
                (in_list.expression.0 as usize) < max_expression_rank
                    && self.are_expressions_below(in_list.list.as_slice(), max_expression_rank)
            }
            ExpressionKind::Like(like) => {
                (like.expression.0 as usize) < max_expression_rank
                    && (like.pattern.0 as usize) < max_expression_rank
            }
            ExpressionKind::GetStructField(get) => {
                (get.expression.0 as usize) < max_expression_rank
                    && self.symbols.contains(get.field_name)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                (child.0 as usize) < max_expression_rank
                    && (extraction.0 as usize) < max_expression_rank
            }
            ExpressionKind::UpdateFields(update) => {
                let value_valid = match update.value_expression {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                (update.struct_expression.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(update.field_path.as_slice())
                    && value_valid
            }
            ExpressionKind::FunctionCall(call) => {
                let function_valid = match &call.function {
                    Deferred::Ready(function_id) => self.resources.function(*function_id).is_some(),
                    Deferred::Pending(syntax) => {
                        let filter_valid = match syntax.filter {
                            Some(id) => (id.0 as usize) < max_expression_rank,
                            None => true,
                        };
                        self.are_symbols_valid(syntax.name.as_slice())
                            && self.are_symbols_valid(syntax.output_field_names.as_slice())
                            && filter_valid
                            && self.are_sort_orders_below(
                                syntax.order_by.as_slice(),
                                max_expression_rank,
                            )
                    }
                };
                let filter_valid = match call.filter {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                function_valid
                    && filter_valid
                    && self.are_sort_orders_below(call.order_by.as_slice(), max_expression_rank)
                    && self.are_call_arguments_valid(call.arguments.as_slice(), max_expression_rank)
                    && self.are_optional_typed_values_valid(call.argument_constants.as_slice())
                    && self.are_optional_metadata_valid(call.argument_metadata.as_slice())
            }
            ExpressionKind::Window(window) => {
                (window.function.0 as usize) < max_expression_rank
                    && self.is_valid_window_spec(&window.spec, max_expression_rank)
            }
            ExpressionKind::Lambda(lambda) => {
                self.are_lambda_parameters_valid(lambda.parameters.as_slice())
                    && (lambda.body.0 as usize) < max_expression_rank
            }
            ExpressionKind::LambdaVariable { name, .. } => self.are_symbols_valid(name.as_slice()),
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
                    self.are_expressions_below(items.as_slice(), max_expression_rank)
                }
                GroupingSetExpression::GroupingSets(sets) => {
                    self.are_grouping_sets_below(sets.as_slice(), max_expression_rank)
                }
            },
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. } => {
                (subquery.0 as usize) < self.relations.len()
            }
            ExpressionKind::InSubquery {
                expression: child,
                subquery,
                ..
            } => {
                (child.0 as usize) < max_expression_rank
                    && (subquery.0 as usize) < self.relations.len()
            }
            ExpressionKind::Wildcard { qualifier, options } => {
                let options_valid = match options {
                    Some(options) => {
                        self.is_valid_wildcard_options_below(options, max_expression_rank)
                    }
                    None => true,
                };
                self.are_symbols_valid(qualifier.as_slice()) && options_valid
            }
            ExpressionKind::TableArgument { relation } => {
                (relation.0 as usize) < self.relations.len()
            }
            ExpressionKind::Alias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                (alias.expression.0 as usize) < max_expression_rank
                    && self.symbols.contains(alias.name)
                    && metadata_valid
            }
            ExpressionKind::MultiAlias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                (alias.expression.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(alias.names.as_slice())
                    && metadata_valid
            }
            ExpressionKind::Between(between) => {
                (between.expression.0 as usize) < max_expression_rank
                    && (between.low.0 as usize) < max_expression_rank
                    && (between.high.0 as usize) < max_expression_rank
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                self.are_expressions_below(in_values.as_slice(), max_expression_rank)
            }
            ExpressionKind::UnresolvedRegex { pattern, .. } => self.symbols.contains(*pattern),
            ExpressionKind::Placeholder { name } => self.symbols.contains(*name),
            ExpressionKind::IdentifierClause { expression: child } => {
                (child.0 as usize) < max_expression_rank
            }
            ExpressionKind::UnresolvedTemporal { value, .. } => self.symbols.contains(*value),
            ExpressionKind::SortOrder(order) => (order.expression.0 as usize) < max_expression_rank,
        }
    }

    pub(crate) fn is_valid_window_spec(
        &self,
        spec: &WindowSpec,
        max_expression_rank: usize,
    ) -> bool {
        match spec {
            WindowSpec::Named(symbol) => self.symbols.contains(*symbol),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                self.are_expressions_below(cluster_by.as_slice(), max_expression_rank)
                    && self.are_expressions_below(partition_by.as_slice(), max_expression_rank)
                    && self.are_sort_orders_below(order_by.as_slice(), max_expression_rank)
                    && self.is_valid_optional_window_frame(frame.as_ref(), max_expression_rank)
            }
        }
    }

    pub(crate) fn are_call_arguments_valid(
        &self,
        arguments: &[CallArgument],
        max_expression_rank: usize,
    ) -> bool {
        for argument in arguments {
            let name_valid = match argument.name {
                Some(name) => self.symbols.contains(name),
                None => true,
            };
            if !name_valid || (argument.expression.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn is_optional_typed_value_valid(&self, option: &Option<TypedValue>) -> bool {
        match option {
            Some(typed_value) => self.is_valid_typed_value(typed_value),
            None => true,
        }
    }

    fn are_case_branches_valid(
        &self,
        branches: &[(ExpressionId, ExpressionId)],
        max_expression_rank: usize,
    ) -> bool {
        for &(when_expression, then_expression) in branches {
            if (when_expression.0 as usize) >= max_expression_rank
                || (then_expression.0 as usize) >= max_expression_rank
            {
                return false;
            }
        }
        true
    }

    fn are_expressions_below(
        &self,
        expressions: &[ExpressionId],
        max_expression_rank: usize,
    ) -> bool {
        for &id in expressions {
            if (id.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn are_sort_orders_below(
        &self,
        orders: &[SortOrderExpression],
        max_expression_rank: usize,
    ) -> bool {
        for order in orders {
            if (order.expression.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn is_valid_optional_window_frame(
        &self,
        frame: Option<&WindowFrame>,
        max_expression_rank: usize,
    ) -> bool {
        match frame {
            Some(frame) => {
                self.is_valid_window_boundary(frame.lower, max_expression_rank)
                    && self.is_valid_window_boundary(frame.upper, max_expression_rank)
            }
            None => true,
        }
    }

    fn is_valid_window_boundary(
        &self,
        boundary: WindowFrameBoundary,
        max_expression_rank: usize,
    ) -> bool {
        match boundary {
            WindowFrameBoundary::Preceding(id)
            | WindowFrameBoundary::Following(id)
            | WindowFrameBoundary::Value(id) => (id.0 as usize) < max_expression_rank,
            WindowFrameBoundary::UnboundedPreceding
            | WindowFrameBoundary::CurrentRow
            | WindowFrameBoundary::UnboundedFollowing => true,
        }
    }

    fn are_lambda_parameters_valid(&self, parameters: &[LambdaParameter]) -> bool {
        for parameter in parameters {
            if !self.are_symbols_valid(parameter.name.as_slice()) {
                return false;
            }
            if let Deferred::Ready(field) = &parameter.field
                && !self.is_valid_field(field, self.data_types.len())
            {
                return false;
            }
        }
        true
    }

    fn are_optional_metadata_valid(&self, items: &[Option<Metadata>]) -> bool {
        let mut i = 0usize;
        while i < items.len() {
            if let Some(metadata) = &items[i]
                && !self.is_valid_metadata(metadata)
            {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_valid_wildcard_options_below(
        &self,
        options: &WildcardOptions,
        max_expression_rank: usize,
    ) -> bool {
        let ilike_valid = match options.ilike_pattern {
            Some(pattern) => self.symbols.contains(pattern),
            None => true,
        };
        let exclude_valid = match &options.exclude_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let except_valid = match &options.except_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let replace_valid = match &options.replace_columns {
            Some(replaces) => {
                let mut ok = true;
                let mut i = 0usize;
                while ok && i < replaces.len() {
                    if !self.symbols.contains(replaces[i].column_name)
                        || (replaces[i].expression.0 as usize) >= max_expression_rank
                    {
                        ok = false;
                    }
                    i += 1;
                }
                ok
            }
            None => true,
        };
        let rename_valid = match &options.rename_columns {
            Some(renames) => self.are_symbol_pairs_valid(renames.as_slice()),
            None => true,
        };
        ilike_valid && exclude_valid && except_valid && replace_valid && rename_valid
    }

    fn are_grouping_sets_below(
        &self,
        sets: &[Vec<ExpressionId>],
        max_expression_rank: usize,
    ) -> bool {
        for set in sets {
            if !self.are_expressions_below(set.as_slice(), max_expression_rank) {
                return false;
            }
        }
        true
    }
}
