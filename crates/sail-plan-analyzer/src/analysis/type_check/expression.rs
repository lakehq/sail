// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, BinaryOperatorKind, CallArgument, CaseExpression, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, FunctionCall, FunctionId, FunctionSyntax, GetStructField,
    GroupingSetExpression, InListExpression, IntervalUnit, LambdaExpression, LambdaParameter,
    LikeExpression, Metadata, Origin, PlanGraph, RelationId, RelationSchema, SymbolId, SymbolTable,
    TimeUnit, TimestampZone, TypedValue, UnaryOperator, UpdateFields, Value, WindowExpression,
    WindowFrameBoundary, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::helpers::{
    remap_mapped_exprs, remap_mapped_opt_expr, remap_mapped_sort_orders, remap_mapped_window_frame,
};
use crate::analysis::type_check::coercion::{
    data_type_contains_map, expression_data_type, extract_timestamp_parts,
    field_or_type_contains_variant, find_binary_comparison_type, find_common_type,
    find_comparison_type, is_date_data_type, is_force_nullable_cast, is_infallible_widening_cast,
    is_integer_type, is_non_ansi_non_null_cast, is_numeric_data_type, is_temporal_or_interval,
    is_utf8_data_type, symbol_equals_bytes, wrap_cast,
};
use crate::analysis::type_check::lambda::find_known_lambda_parameter;
use crate::analysis::type_check::{
    TypeCheckRelationRewriter, clone_expression_field, find_known_attribute,
    remap_typecheck_subquery, require_expression_properties, strip_column_metadata,
};

struct BinaryOperands {
    left: ExpressionId,
    right: ExpressionId,
    left_type_id: DataTypeId,
    right_type_id: DataTypeId,
    left_nullable: bool,
    right_nullable: bool,
}

impl TypeCheckRelationRewriter {
    pub(crate) fn type_check_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
    ) -> PlanResult<ExpressionId> {
        let discarded_hof_return_ok = collect_discarded_null_map_filter_cond_exprs(graph, root);
        let mut rewriter = TypeCheckExpressionRewriter {
            input_schema,
            types: self,
            discarded_hof_return_ok,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }

    fn type_check_unary_operand(
        &self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        child_field: &Field,
        child_data_type: &DataType,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, DataTypeId, bool, Metadata)> {
        match operator {
            UnaryOperator::Not => {
                let child = self.coerce_to_boolean(graph, child, child_data_type, origin)?;
                Ok((
                    child,
                    self.boolean_type,
                    child_field.nullable,
                    Metadata::empty(),
                ))
            }
            UnaryOperator::IsNull
            | UnaryOperator::IsNotNull
            | UnaryOperator::IsUnknown
            | UnaryOperator::IsNotUnknown => {
                Ok((child, self.boolean_type, false, Metadata::empty()))
            }
            UnaryOperator::IsTrue
            | UnaryOperator::IsNotTrue
            | UnaryOperator::IsFalse
            | UnaryOperator::IsNotFalse => {
                let child = self.coerce_to_boolean(graph, child, child_data_type, origin)?;
                Ok((child, self.boolean_type, false, Metadata::empty()))
            }
            UnaryOperator::Negate => {
                let metadata = strip_column_metadata(graph, &child_field.metadata);
                Ok((child, child_field.data_type, child_field.nullable, metadata))
            }
            UnaryOperator::BitwiseNot => Ok((
                child,
                child_field.data_type,
                child_field.nullable,
                Metadata::empty(),
            )),
        }
    }

    fn type_check_unary(
        &self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, child, origin)?;
        if graph.expression_field(child).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Unary {
                    operator,
                    expression: child,
                },
                origin,
            ));
        }
        let (child_field, _) = graph.require_expression_field_and_properties(child, origin)?;
        let child_field = child_field.clone();
        let Some(child_data_type) = graph.data_type(child_field.data_type).cloned() else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let (child, result_type, result_nullable, result_metadata) = self
            .type_check_unary_operand(
                graph,
                operator,
                child,
                &child_field,
                &child_data_type,
                origin,
            )?;
        let child_properties = require_expression_properties(graph, child, origin)?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Unary {
                operator,
                expression: child,
            },
            field: Deferred::Ready(
                Field::new(self.default_name, result_type, result_nullable)
                    .with_metadata(result_metadata),
            ),
            properties: Deferred::Ready(child_properties),
            origin,
        })
    }

    fn type_check_binary_operands(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        operands: &BinaryOperands,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let either_nullable = operands.left_nullable || operands.right_nullable;
        match operator.kind() {
            BinaryOperatorKind::Logical => self.type_check_binary_logical(graph, operands, origin),
            BinaryOperatorKind::Comparison => self.type_check_binary_comparison(
                graph,
                operator,
                operands,
                either_nullable,
                origin,
            ),
            BinaryOperatorKind::NullSafeComparison => {
                self.type_check_binary_comparison(graph, operator, operands, false, origin)
            }
            BinaryOperatorKind::Arithmetic => {
                self.type_check_binary_arithmetic(graph, operator, operands, origin)
            }
            BinaryOperatorKind::Bitwise => self.type_check_binary_bitwise(graph, operands, origin),
            BinaryOperatorKind::StringConcat => {
                let left = wrap_cast(
                    graph,
                    operands.left,
                    self.utf8_type,
                    self.default_name,
                    origin,
                )?;
                let right = wrap_cast(
                    graph,
                    operands.right,
                    self.utf8_type,
                    self.default_name,
                    origin,
                )?;
                Ok((left, right, self.utf8_type, either_nullable, false))
            }
            BinaryOperatorKind::Regex => {
                let left = wrap_cast(
                    graph,
                    operands.left,
                    self.utf8_type,
                    self.default_name,
                    origin,
                )?;
                let right = wrap_cast(
                    graph,
                    operands.right,
                    self.utf8_type,
                    self.default_name,
                    origin,
                )?;
                Ok((left, right, self.boolean_type, either_nullable, false))
            }
        }
    }

    fn combine_binary_properties(
        graph: &PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        left_properties: ExpressionProperties,
        right_properties: ExpressionProperties,
        extra_fallible: bool,
    ) -> ExpressionProperties {
        let short_circuit = match operator {
            BinaryOperator::And => matches!(literal_bool_state(graph, left), Some(Some(false))),
            BinaryOperator::Or => matches!(literal_bool_state(graph, left), Some(Some(true))),
            _ => false,
        };
        let mut properties = if short_circuit {
            left_properties
        } else {
            left_properties.combine(right_properties)
        };
        properties.fallible = properties.fallible || extra_fallible;
        properties
    }

    fn type_check_binary(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left = require_mapped_expression(mapped, left, origin)?;
        let right = require_mapped_expression(mapped, right, origin)?;
        let missing_field =
            graph.expression_field(left).is_none() || graph.expression_field(right).is_none();
        if missing_field {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator,
                    left,
                    right,
                },
                origin,
            ));
        }
        let (left_field, _) = graph.require_expression_field_and_properties(left, origin)?;
        let left_type_id = left_field.data_type;
        let left_nullable = left_field.nullable;
        let (right_field, _) = graph.require_expression_field_and_properties(right, origin)?;
        let right_type_id = right_field.data_type;
        let right_nullable = right_field.nullable;
        let operands = BinaryOperands {
            left,
            right,
            left_type_id,
            right_type_id,
            left_nullable,
            right_nullable,
        };
        let (left, right, result_type, result_nullable, extra_fallible) =
            self.type_check_binary_operands(graph, operator, &operands, origin)?;
        let left_properties = require_expression_properties(graph, left, origin)?;
        let right_properties = require_expression_properties(graph, right, origin)?;
        let properties = Self::combine_binary_properties(
            graph,
            operator,
            left,
            left_properties,
            right_properties,
            extra_fallible,
        );
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            field: Deferred::Ready(Field::new(self.default_name, result_type, result_nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_binary_logical(
        &self,
        graph: &mut PlanGraph,
        operands: &BinaryOperands,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let left_data_type = expression_data_type(graph, operands.left)?;
        let right_data_type = expression_data_type(graph, operands.right)?;
        let left = self.coerce_to_boolean(graph, operands.left, &left_data_type, origin)?;
        let right = self.coerce_to_boolean(graph, operands.right, &right_data_type, origin)?;
        Ok((
            left,
            right,
            self.boolean_type,
            operands.left_nullable || operands.right_nullable,
            false,
        ))
    }

    fn type_check_binary_comparison(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        operands: &BinaryOperands,
        result_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let is_equality_op = matches!(
            operator,
            BinaryOperator::Equal
                | BinaryOperator::NotEqual
                | BinaryOperator::IsDistinctFrom
                | BinaryOperator::IsNotDistinctFrom
        );
        let has_struct = data_type_has_struct(graph, operands.left_type_id)
            || data_type_has_struct(graph, operands.right_type_id);
        let reject_map = (has_struct || !is_equality_op)
            && (data_type_contains_map(graph, operands.left_type_id)
                || data_type_contains_map(graph, operands.right_type_id));
        if reject_map
            || expr_field_has_variant(graph, operands.left)
            || expr_field_has_variant(graph, operands.right)
        {
            return Err(PlanError::TypeMismatch { origin });
        }
        let Some(common) = find_binary_comparison_type(
            graph,
            operator,
            operands.left_type_id,
            operands.right_type_id,
        )?
        else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, operands.left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, operands.right, common, self.default_name, origin)?;
        let left_nullable = expression_nullable_or(graph, left, result_nullable);
        let right_nullable = expression_nullable_or(graph, right, result_nullable);
        let final_nullable = if matches!(
            operator,
            BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom
        ) {
            false
        } else {
            result_nullable || left_nullable || right_nullable
        };
        Ok((left, right, self.boolean_type, final_nullable, false))
    }

    #[expect(clippy::too_many_arguments)]
    fn type_check_timestamp_subtract(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        l_unit: TimeUnit,
        l_zone: TimestampZone,
        r_unit: TimeUnit,
        r_zone: TimestampZone,
        left_nullable: bool,
        right_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let duration_type = graph.add_data_type(DataType::Duration {
            unit: TimeUnit::Microsecond,
        })?;
        let is_mixed_ntz_ltz = (l_zone == TimestampZone::None) != (r_zone == TimestampZone::None);
        let (left, right) = if is_mixed_ntz_ltz {
            let ntz_us = graph.add_data_type(DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                zone: TimestampZone::None,
            })?;
            (
                wrap_cast(graph, left, ntz_us, self.default_name, origin)?,
                wrap_cast(graph, right, ntz_us, self.default_name, origin)?,
            )
        } else if l_unit != TimeUnit::Microsecond || r_unit != TimeUnit::Microsecond {
            let target_ts = graph.add_data_type(DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                zone: l_zone,
            })?;
            (
                wrap_cast(graph, left, target_ts, self.default_name, origin)?,
                wrap_cast(graph, right, target_ts, self.default_name, origin)?,
            )
        } else {
            (left, right)
        };
        Ok((
            left,
            right,
            duration_type,
            left_nullable || right_nullable,
            false,
        ))
    }

    fn resolve_arithmetic_result_type(
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        common: DataTypeId,
    ) -> PlanResult<DataTypeId> {
        let promote_div = operator == BinaryOperator::Divide && is_integer_type(graph, common);
        if promote_div {
            graph.add_data_type(DataType::Float64)
        } else {
            Ok(common)
        }
    }

    fn cast_pair_if_needed(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        current_type: DataTypeId,
        target_type: DataTypeId,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId)> {
        if target_type == current_type {
            return Ok((left, right));
        }
        let left = wrap_cast(graph, left, target_type, self.default_name, origin)?;
        let right = wrap_cast(graph, right, target_type, self.default_name, origin)?;
        Ok((left, right))
    }

    #[expect(clippy::collapsible_if)]
    fn type_check_binary_arithmetic(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        operands: &BinaryOperands,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let left_data_type = expression_data_type(graph, operands.left)?;
        let right_data_type = expression_data_type(graph, operands.right)?;
        if operator == BinaryOperator::Subtract {
            if let Some((l_unit, l_zone)) = extract_timestamp_parts(&left_data_type) {
                if let Some((r_unit, r_zone)) = extract_timestamp_parts(&right_data_type) {
                    return self.type_check_timestamp_subtract(
                        graph,
                        operands.left,
                        operands.right,
                        l_unit,
                        l_zone,
                        r_unit,
                        r_zone,
                        operands.left_nullable,
                        operands.right_nullable,
                        origin,
                    );
                }
            }
        }
        let left_temporal = is_temporal_or_interval(&left_data_type);
        let right_temporal = is_temporal_or_interval(&right_data_type);
        let any_temporal = left_temporal || right_temporal;
        if any_temporal {
            let result_type = if left_temporal {
                operands.left_type_id
            } else {
                operands.right_type_id
            };
            let nullable = operands.left_nullable || operands.right_nullable;
            return Ok((operands.left, operands.right, result_type, nullable, false));
        }
        let Some(common) = find_common_type(graph, operands.left_type_id, operands.right_type_id)?
        else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, operands.left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, operands.right, common, self.default_name, origin)?;
        let division_or_modulo =
            matches!(operator, BinaryOperator::Divide | BinaryOperator::Modulo);
        let result_type = Self::resolve_arithmetic_result_type(graph, operator, common)?;
        let (left, right) =
            self.cast_pair_if_needed(graph, left, right, common, result_type, origin)?;
        let nullable = operands.left_nullable || operands.right_nullable || division_or_modulo;
        let fallible = division_or_modulo && graph.context().semantic.ansi_mode;
        Ok((left, right, result_type, nullable, fallible))
    }

    fn type_check_binary_bitwise(
        &self,
        graph: &mut PlanGraph,
        operands: &BinaryOperands,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let Some(common) = find_common_type(graph, operands.left_type_id, operands.right_type_id)?
        else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, operands.left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, operands.right, common, self.default_name, origin)?;
        Ok((
            left,
            right,
            common,
            operands.left_nullable || operands.right_nullable,
            false,
        ))
    }

    fn type_check_case(
        &self,
        graph: &mut PlanGraph,
        case: CaseExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let operand = remap_mapped_opt_expr(case.operand, mapped, origin)?;
        let when_then = remap_case_pairs(case.when_then.as_slice(), mapped, origin)?;
        let else_expression = remap_mapped_opt_expr(case.else_expression, mapped, origin)?;

        if !are_case_children_ready(graph, operand, when_then.as_slice(), else_expression) {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Case(CaseExpression {
                    operand,
                    when_then,
                    else_expression,
                }),
                origin,
            ));
        }

        let (mut common_then, mut nullable) = compute_case_then_common_type(
            graph,
            when_then.as_slice(),
            else_expression.is_none(),
            origin,
        )?;
        if let Some(else_expr) = else_expression {
            let (else_field, _) =
                graph.require_expression_field_and_properties(else_expr, origin)?;
            let else_data_type = else_field.data_type;
            nullable = nullable || else_field.nullable;
            common_then = match common_then {
                None => Some(else_data_type),
                Some(previous) => find_common_type(graph, previous, else_data_type)?,
            };
        }
        let Some(result_type) = common_then else {
            return Err(PlanError::TypeMismatch { origin });
        };

        let coerced_when_then =
            self.coerce_case_branches(graph, operand, when_then.as_slice(), result_type, origin)?;
        let else_expression = match else_expression {
            Some(else_expr) => Some(wrap_cast(
                graph,
                else_expr,
                result_type,
                self.default_name,
                origin,
            )?),
            None => None,
        };
        for &(_, then_expr) in &coerced_when_then {
            if let Some(f) = graph.expression_field(then_expr)
                && f.nullable
            {
                nullable = true;
            }
        }
        if let Some(el) = else_expression
            && let Some(f) = graph.expression_field(el)
            && f.nullable
        {
            nullable = true;
        }
        let properties = combine_case_properties(
            graph,
            operand,
            coerced_when_then.as_slice(),
            else_expression,
            origin,
        )?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand,
                when_then: coerced_when_then,
                else_expression,
            }),
            field: Deferred::Ready(Field::new(self.default_name, result_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn coerce_case_branches(
        &self,
        graph: &mut PlanGraph,
        operand: Option<ExpressionId>,
        when_then: &[(ExpressionId, ExpressionId)],
        result_type: DataTypeId,
        origin: Origin,
    ) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
        let mut coerced = Vec::with_capacity(when_then.len());
        for &(when_expr, then_expr) in when_then {
            let pair = self.coerce_single_case_branch(
                graph,
                operand,
                when_expr,
                then_expr,
                result_type,
                origin,
            )?;
            coerced.push(pair);
        }
        Ok(coerced)
    }

    fn coerce_single_case_branch(
        &self,
        graph: &mut PlanGraph,
        operand: Option<ExpressionId>,
        when_expr: ExpressionId,
        then_expr: ExpressionId,
        result_type: DataTypeId,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId)> {
        let when_expr = match operand {
            Some(operand_expr) => {
                let operand_data_type = graph
                    .require_expression_field_and_properties(operand_expr, origin)?
                    .0
                    .data_type;
                let when_data_type = graph
                    .require_expression_field_and_properties(when_expr, origin)?
                    .0
                    .data_type;
                match find_common_type(graph, operand_data_type, when_data_type)? {
                    Some(common) => wrap_cast(graph, when_expr, common, self.default_name, origin)?,
                    None => when_expr,
                }
            }
            None => {
                let when_data_type = expression_data_type(graph, when_expr)?;
                self.coerce_to_boolean(graph, when_expr, &when_data_type, origin)?
            }
        };
        let then_expr = wrap_cast(graph, then_expr, result_type, self.default_name, origin)?;
        Ok((when_expr, then_expr))
    }

    fn type_check_in_list(
        &self,
        graph: &mut PlanGraph,
        in_list: InListExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let expression = require_mapped_expression(mapped, in_list.expression, origin)?;
        let list = remap_mapped_exprs(in_list.list.as_slice(), mapped, origin)?;
        if graph.expression_field(expression).is_none() || !all_fields_ready(graph, list.as_slice())
        {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::InList(InListExpression {
                    expression,
                    list,
                    negated: in_list.negated,
                }),
                origin,
            ));
        }
        let (expression_field, _) =
            graph.require_expression_field_and_properties(expression, origin)?;
        let expression_data_type = expression_field.data_type;
        let expression_nullable = expression_field.nullable;
        if data_type_contains_map(graph, expression_data_type)
            || field_or_type_contains_variant(graph, expression_field)
        {
            return Err(PlanError::TypeMismatch { origin });
        }
        validate_in_list_items_no_map_or_variant(graph, list.as_slice(), origin)?;
        let (common, nullable) = compute_in_list_common_type(
            graph,
            expression_data_type,
            expression_nullable,
            list.as_slice(),
            origin,
        )?;
        let expression = wrap_cast(graph, expression, common, self.default_name, origin)?;
        let coerced_list =
            coerce_expr_list(graph, list.as_slice(), common, self.default_name, origin)?;
        let expression_properties = require_expression_properties(graph, expression, origin)?;
        let properties = combine_expr_list_properties(
            graph,
            expression_properties,
            coerced_list.as_slice(),
            origin,
        )?;
        graph.add_expression(Expression {
            kind: ExpressionKind::InList(InListExpression {
                expression,
                list: coerced_list,
                negated: in_list.negated,
            }),
            field: Deferred::Ready(Field::new(self.default_name, self.boolean_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_like(
        &self,
        graph: &mut PlanGraph,
        like: LikeExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let expression = require_mapped_expression(mapped, like.expression, origin)?;
        let pattern = require_mapped_expression(mapped, like.pattern, origin)?;
        if graph.expression_field(expression).is_none() || graph.expression_field(pattern).is_none()
        {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Like(LikeExpression {
                    expression,
                    pattern,
                    negated: like.negated,
                    escape_char: like.escape_char,
                    case_insensitive: like.case_insensitive,
                    is_similar_to: like.is_similar_to,
                }),
                origin,
            ));
        }
        let (expression_field, expression_properties) =
            graph.require_expression_field_and_properties(expression, origin)?;
        let expression_nullable = expression_field.nullable;
        let (pattern_field, pattern_properties) =
            graph.require_expression_field_and_properties(pattern, origin)?;
        let pattern_nullable = pattern_field.nullable;
        let nullable = expression_nullable || pattern_nullable;
        let combined_properties = expression_properties.combine(pattern_properties);
        graph.add_expression(Expression {
            kind: ExpressionKind::Like(LikeExpression {
                expression,
                pattern,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            }),
            field: Deferred::Ready(Field::new(self.default_name, self.boolean_type, nullable)),
            properties: Deferred::Ready(combined_properties),
            origin,
        })
    }

    fn type_check_cast(
        &self,
        graph: &mut PlanGraph,
        cast: CastExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, cast.expression, origin)?;
        let Some(child_field) = clone_expression_field(graph, child) else {
            return graph.add_expression(Expression::new(
                ExpressionKind::Cast(CastExpression {
                    expression: child,
                    target_type: cast.target_type,
                    naming: cast.naming,
                    is_try: cast.is_try,
                }),
                origin,
            ));
        };
        let child_properties = require_expression_properties(graph, child, origin)?;
        let ansi_mode = graph.context().semantic.ansi_mode;
        let infallible_widening =
            is_infallible_widening_cast(graph, child_field.data_type, cast.target_type);
        let non_null_non_ansi = !cast.is_try
            && is_non_ansi_non_null_cast(graph, child_field.data_type, cast.target_type);
        let force_nullable = is_force_nullable_cast(graph, child_field.data_type, cast.target_type);
        let nullable = if force_nullable || cast.is_try {
            true
        } else if ansi_mode || infallible_widening || non_null_non_ansi {
            child_field.nullable
        } else {
            true
        };
        let cast_fallible = !cast.is_try && ansi_mode && !infallible_widening;
        let fallible = child_properties.fallible || cast_fallible;
        let properties = ExpressionProperties {
            volatile: child_properties.volatile,
            fallible,
            constant: child_properties.constant,
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: child,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            field: Deferred::Ready(Field::new(self.default_name, cast.target_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_get_struct_field(
        &self,
        graph: &mut PlanGraph,
        get: GetStructField,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, get.expression, origin)?;
        let Some(child_field) = clone_expression_field(graph, child) else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::GetStructField(GetStructField {
                    expression: child,
                    field_index: get.field_index,
                    field_name: get.field_name,
                }),
                origin,
            ));
        };
        let properties = require_expression_properties(graph, child, origin)?;
        let member = find_struct_member(graph, child_field.data_type, get.field_index, origin)?;
        let nullable = child_field.nullable || member.nullable;
        graph.add_expression(Expression {
            kind: ExpressionKind::GetStructField(GetStructField {
                expression: child,
                field_index: get.field_index,
                field_name: get.field_name,
            }),
            field: Deferred::Ready(Field {
                name: member.name,
                data_type: member.data_type,
                nullable,
                metadata: member.metadata,
            }),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_extract_value(
        &self,
        graph: &mut PlanGraph,
        child: ExpressionId,
        extraction: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, child, origin)?;
        let extraction = require_mapped_expression(mapped, extraction, origin)?;
        let Some(child_field) = graph.expression_field(child).cloned() else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        };
        if graph.expression_field(extraction).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        }
        let Some(child_data_type) = graph.data_type(child_field.data_type).cloned() else {
            return Err(PlanError::InvalidIndex { origin });
        };
        if !self.strict && child_data_type == DataType::Null {
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        }
        let result_field = resolve_extract_value_field(
            graph,
            &child_data_type,
            child_field.nullable,
            extraction,
            self.default_name,
            origin,
        )?;
        let extraction = coerce_map_extraction_key(graph, &child_data_type, extraction, origin)?;
        let child_properties = require_expression_properties(graph, child, origin)?;
        let extraction_properties = require_expression_properties(graph, extraction, origin)?;
        graph.add_expression(Expression {
            kind: ExpressionKind::ExtractValue { child, extraction },
            field: Deferred::Ready(result_field),
            properties: Deferred::Ready(child_properties.combine(extraction_properties)),
            origin,
        })
    }

    fn type_check_update_fields(
        &self,
        graph: &mut PlanGraph,
        update: UpdateFields,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let struct_expression =
            require_mapped_expression(mapped, update.struct_expression, origin)?;
        let value_expression = remap_mapped_opt_expr(update.value_expression, mapped, origin)?;
        let Some(struct_field) = graph.expression_field(struct_expression).cloned() else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::UpdateFields(UpdateFields {
                    struct_expression,
                    field_path: update.field_path,
                    value_expression,
                }),
                origin,
            ));
        };
        if let Some(value_expr) = value_expression
            && graph.expression_field(value_expr).is_none()
        {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::UpdateFields(UpdateFields {
                    struct_expression,
                    field_path: update.field_path,
                    value_expression,
                }),
                origin,
            ));
        }
        let fields = if let Some(data_type) = graph.data_type(struct_field.data_type)
            && let Some(fields) = data_type.as_struct_fields()
        {
            fields.to_vec()
        } else if !self.strict {
            return graph.add_expression(Expression::new(
                ExpressionKind::UpdateFields(UpdateFields {
                    struct_expression,
                    field_path: update.field_path,
                    value_expression,
                }),
                origin,
            ));
        } else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let case_sensitive = graph.context().semantic.case_sensitive;
        let updated_fields = compute_updated_struct_fields(
            graph,
            fields,
            update.field_path.as_slice(),
            value_expression,
            case_sensitive,
        )?;
        let updated_data_type = graph.add_data_type(DataType::Struct {
            fields: updated_fields,
        })?;
        let mut properties = require_expression_properties(graph, struct_expression, origin)?;
        if let Some(value_expr) = value_expression {
            let value_properties = require_expression_properties(graph, value_expr, origin)?;
            properties = properties.combine(value_properties);
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::UpdateFields(UpdateFields {
                struct_expression,
                field_path: update.field_path,
                value_expression,
            }),
            field: Deferred::Ready(Field::new(
                self.default_name,
                updated_data_type,
                struct_field.nullable,
            )),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_window_expr(
        &self,
        graph: &mut PlanGraph,
        window: WindowExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let function = require_mapped_expression(mapped, window.function, origin)?;
        let spec = match window.spec {
            WindowSpec::Named(name) => WindowSpec::Named(name),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => WindowSpec::Inline {
                cluster_by: remap_mapped_exprs(cluster_by.as_slice(), mapped, origin)?,
                partition_by: remap_mapped_exprs(partition_by.as_slice(), mapped, origin)?,
                order_by: remap_mapped_sort_orders(order_by.as_slice(), mapped, origin)?,
                frame: remap_mapped_window_frame(frame, mapped, origin)?,
            },
        };
        let field = match graph.expression_field(function) {
            Some(field) => Deferred::Ready(field.clone()),
            None if !self.strict => Deferred::pending(),
            None => return Err(PlanError::InvalidStorage { origin }),
        };
        let properties = combine_window_properties(graph, function, &spec);
        graph.add_expression(Expression {
            kind: ExpressionKind::Window(WindowExpression { function, spec }),
            field,
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_grouping_set(
        &self,
        graph: &mut PlanGraph,
        grouping: GroupingSetExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let remapped = match grouping {
            GroupingSetExpression::Rollup(items) => {
                GroupingSetExpression::Rollup(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
            }
            GroupingSetExpression::Cube(items) => {
                GroupingSetExpression::Cube(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
            }
            GroupingSetExpression::GroupingSets(sets) => {
                GroupingSetExpression::GroupingSets(remap_grouping_sets(sets, mapped, origin)?)
            }
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::GroupingSet(remapped),
            field: Deferred::Ready(Field::new(self.default_name, self.int64_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    }

    fn type_check_function_call(
        &self,
        graph: &mut PlanGraph,
        call: FunctionCall,
        existing_field: Deferred<Field>,
        existing_properties: Deferred<ExpressionProperties>,
        mapped: &[Option<ExpressionId>],
        in_discarded_cond: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let filter = remap_mapped_opt_expr(call.filter, mapped, origin)?;
        let order_by = remap_mapped_sort_orders(call.order_by.as_slice(), mapped, origin)?;
        let Deferred::Ready(function_id) = call.function else {
            if self.strict {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            let remapped_fn = match call.function {
                Deferred::Pending(mut syntax) => {
                    syntax.filter = remap_mapped_opt_expr(syntax.filter, mapped, origin)?;
                    syntax.order_by =
                        remap_mapped_sort_orders(syntax.order_by.as_slice(), mapped, origin)?;
                    Deferred::Pending(syntax)
                }
                other => other,
            };
            let mut remapped_args =
                remap_call_args_preserve_names(call.arguments.as_slice(), mapped, origin)?;
            if in_discarded_cond
                && remapped_args.len() == 2
                && is_pending_map_filter_call(graph, &remapped_fn)
            {
                let pred_id = remapped_args[1].expression;
                if let Some(rewritten) = maybe_rewrite_unchecked_map_filter_predicate(
                    graph,
                    pred_id,
                    self.boolean_type,
                    self.default_name,
                    origin,
                )? {
                    remapped_args[1].expression = rewritten;
                }
            }
            return graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: remapped_fn,
                    arguments: remapped_args,
                    argument_constants: call.argument_constants,
                    argument_metadata: call.argument_metadata,
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter,
                    order_by,
                }),
                field: existing_field,
                properties: existing_properties,
                origin,
            });
        };

        // Every bound function call carries its ready `Field` and `ExpressionProperties` from the
        // unified function binder. Re-combine with mapped children so wrapped volatile/fallible
        // arguments always propagate to the enclosing call.
        if let (Deferred::Ready(field), Deferred::Ready(properties)) =
            (existing_field, existing_properties)
        {
            let Some(fn_def) = graph.resources().function(function_id) else {
                return Err(PlanError::UnresolvedFunction { origin });
            };
            let fn_options = fn_def.options;
            let prim_name = fn_def.primitive.name;
            let is_struct_fn = symbol_equals_bytes(graph, prim_name, b"spark.scalar.struct");
            let is_map_filter_fn =
                symbol_equals_bytes(graph, prim_name, b"spark.scalar.map_filter");
            let mut remapped_args =
                remap_call_args_preserve_names(call.arguments.as_slice(), mapped, origin)?;
            if is_map_filter_fn && remapped_args.len() == 2 {
                let pred_id = remapped_args[1].expression;
                if let Some(pruned_pred) = maybe_prune_null_map_filter_predicate(
                    graph,
                    pred_id,
                    self.boolean_type,
                    self.default_name,
                    origin,
                )? {
                    remapped_args[1].expression = pruned_pred;
                }
            }
            if is_struct_fn {
                populate_struct_fn_arg_names(graph, remapped_args.as_mut_slice());
            }
            let mut volatile = properties.volatile;
            if !fn_options.deterministic {
                volatile = true;
            }
            let mut fallible = properties.fallible || fn_options.fallible;
            let mut constant =
                properties.constant && fn_options.foldable && fn_options.deterministic;
            if volatile {
                constant = false;
            }
            for arg in &remapped_args {
                if let Some(arg_expr) = graph.expression(arg.expression)
                    && let Deferred::Ready(arg_props) = arg_expr.properties
                {
                    volatile = volatile || arg_props.volatile;
                    fallible = fallible || arg_props.fallible;
                    constant = constant && arg_props.constant;
                }
            }
            for ord in &order_by {
                if let Some(ord_expr) = graph.expression(ord.expression)
                    && let Deferred::Ready(ord_props) = ord_expr.properties
                {
                    volatile = volatile || ord_props.volatile;
                    fallible = fallible || ord_props.fallible;
                    constant = constant && ord_props.constant;
                }
            }
            if let Some(filter_id) = filter
                && let Some(filter_expr) = graph.expression(filter_id)
                && let Deferred::Ready(filter_props) = filter_expr.properties
            {
                volatile = volatile || filter_props.volatile;
                fallible = fallible || filter_props.fallible;
                constant = constant && filter_props.constant;
            }
            if volatile {
                constant = false;
            }
            let combined_properties = ExpressionProperties {
                volatile,
                fallible,
                constant,
            };
            return graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: Deferred::Ready(function_id),
                    arguments: remapped_args,
                    argument_constants: call.argument_constants,
                    argument_metadata: call.argument_metadata,
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter,
                    order_by,
                }),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(combined_properties),
                origin,
            });
        }

        Err(PlanError::UnresolvedFunction { origin })
    }

    fn coerce_to_boolean(
        &self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        data_type: &DataType,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if *data_type == DataType::Null {
            wrap_cast(graph, id, self.boolean_type, self.default_name, origin)
        } else if *data_type == DataType::Boolean {
            Ok(id)
        } else {
            Err(PlanError::TypeMismatch { origin })
        }
    }
}

struct TypeCheckExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    types: &'a TypeCheckRelationRewriter,
    discarded_hof_return_ok: Vec<bool>,
}

impl ExpressionRewriter for TypeCheckExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let types = self.types;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let nullable = typed_value.value.is_none();
                graph.add_expression(Expression {
                    kind: ExpressionKind::Literal(typed_value),
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        typed_value.data_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let Some(attribute) = self.input_schema.find_attribute(attribute_id) else {
                    return Err(PlanError::UnresolvedColumn { origin });
                };
                if types.defer_current_relation {
                    return graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        origin,
                    ));
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                    field: Deferred::Ready(attribute.field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::Column(_) => Err(PlanError::ConstraintViolation { origin }),
            ExpressionKind::OuterReference { attribute } => {
                let field = if let Some(known) =
                    find_known_attribute(types.known_attributes.as_slice(), attribute)
                {
                    Deferred::Ready(known)
                } else if let Deferred::Ready(field) = expression.field {
                    Deferred::Ready(field)
                } else if types.strict {
                    Deferred::Ready(Field::new(types.default_name, types.int64_type, true))
                } else {
                    Deferred::pending()
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::OuterReference { attribute },
                    field,
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::Alias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => types.type_check_unary(graph, operator, child, mapped, origin),
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => types.type_check_binary(graph, operator, left, right, mapped, origin),
            ExpressionKind::Cast(cast) => types.type_check_cast(graph, cast, mapped, origin),
            ExpressionKind::Case(case) => types.type_check_case(graph, case, mapped, origin),
            ExpressionKind::InList(in_list) => {
                types.type_check_in_list(graph, in_list, mapped, origin)
            }
            ExpressionKind::Like(like) => types.type_check_like(graph, like, mapped, origin),
            ExpressionKind::GetStructField(get) => {
                types.type_check_get_struct_field(graph, get, mapped, origin)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                types.type_check_extract_value(graph, child, extraction, mapped, origin)
            }
            ExpressionKind::UpdateFields(update) => {
                types.type_check_update_fields(graph, update, mapped, origin)
            }
            ExpressionKind::FunctionCall(call) => {
                let idx = id.0 as usize;
                let in_discarded_cond =
                    idx < self.discarded_hof_return_ok.len() && self.discarded_hof_return_ok[idx];
                types.type_check_function_call(
                    graph,
                    call,
                    expression.field,
                    expression.properties,
                    mapped,
                    in_discarded_cond,
                    origin,
                )
            }
            ExpressionKind::Window(window) => {
                types.type_check_window_expr(graph, window, mapped, origin)
            }
            ExpressionKind::Lambda(lambda) => {
                let body = require_mapped_expression(mapped, lambda.body, origin)?;
                if is_lambda_expr(graph, body) {
                    return Err(PlanError::TypeMismatch { origin });
                }
                let mut parameters = Vec::with_capacity(lambda.parameters.len());
                let mut p = 0;
                while p < lambda.parameters.len() {
                    let param = &lambda.parameters[p];
                    let field = match &param.field {
                        Deferred::Ready(field) => Deferred::Ready(field.clone()),
                        Deferred::Pending(()) => match find_known_lambda_parameter(
                            types.known_lambda_params.as_slice(),
                            param.id,
                        ) {
                            Some(field) => Deferred::Ready(field),
                            None => Deferred::pending(),
                        },
                    };
                    parameters.push(LambdaParameter {
                        name: param.name.clone(),
                        id: param.id,
                        field,
                    });
                    p += 1;
                }
                let field = match clone_expression_field(graph, body) {
                    Some(field) => Deferred::Ready(field),
                    None => Deferred::pending(),
                };
                let mut properties = combine_optional_expr_properties(
                    graph,
                    ExpressionProperties::pure_total(),
                    body,
                );
                properties.constant = false;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Lambda(LambdaExpression { parameters, body }),
                    field,
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::LambdaVariable { name, id } => {
                let field = if let Some(lambda_id) = id
                    && let Some(known) =
                        find_known_lambda_parameter(types.known_lambda_params.as_slice(), lambda_id)
                {
                    Deferred::Ready(known)
                } else {
                    expression.field
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::LambdaVariable { name, id },
                    field,
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::GroupingSet(grouping) => {
                types.type_check_grouping_set(graph, grouping, mapped, origin)
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery =
                    remap_typecheck_subquery(types.mapped_relations.as_slice(), subquery);
                graph.add_expression(Expression {
                    kind: ExpressionKind::Exists { subquery, negated },
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        types.boolean_type,
                        false,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::InSubquery {
                expression: left,
                subquery,
                negated,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let subquery =
                    remap_typecheck_subquery(types.mapped_relations.as_slice(), subquery);
                if expr_field_has_map_or_variant(graph, left)
                    || subquery_first_attr_has_map_or_variant(graph, subquery)
                {
                    return Err(PlanError::TypeMismatch { origin });
                }
                let mut properties = combine_optional_expr_properties(
                    graph,
                    ExpressionProperties::pure_total(),
                    left,
                );
                properties.constant = false;
                graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression: left,
                        subquery,
                        negated,
                    },
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        types.boolean_type,
                        true,
                    )),
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery =
                    remap_typecheck_subquery(types.mapped_relations.as_slice(), subquery);
                let first_field = extract_scalar_subquery_first_field(graph, subquery, origin)?;
                if !types.strict && is_null_data_type_id(graph, first_field.data_type) {
                    return graph.add_expression(Expression::new(
                        ExpressionKind::ScalarSubquery { subquery },
                        origin,
                    ));
                }
                let metadata = strip_column_metadata(graph, &first_field.metadata);
                let sub_field = Field {
                    name: first_field.name,
                    data_type: first_field.data_type,
                    nullable: true,
                    metadata,
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::ScalarSubquery { subquery },
                    field: Deferred::Ready(sub_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::DefaultColumnValue => {
                let null_type = graph.add_data_type(DataType::Null)?;
                graph.add_expression(Expression {
                    kind: ExpressionKind::DefaultColumnValue,
                    field: Deferred::Ready(Field::new(types.default_name, null_type, true)),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Wildcard { qualifier, options } => graph.add_expression(Expression {
                kind: ExpressionKind::Wildcard { qualifier, options },
                field: Deferred::Ready(Field::new(types.default_name, types.int64_type, false)),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            }),
            ExpressionKind::TableArgument { relation } => graph.add_expression(Expression {
                kind: ExpressionKind::TableArgument { relation },
                field: Deferred::Ready(Field::new(types.default_name, types.int64_type, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            }),
            _ => Err(PlanError::ConstraintViolation { origin }),
        }
    }
}

fn compute_case_then_common_type(
    graph: &mut PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    initial_nullable: bool,
    origin: Origin,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let mut common = None;
    let mut nullable = initial_nullable;
    for &(_, then_expr) in when_then {
        let (next_common, next_nullable) =
            step_common_expr_type(graph, common, nullable, then_expr, origin)?;
        common = next_common;
        nullable = next_nullable;
    }
    Ok((common, nullable))
}

fn step_common_expr_type(
    graph: &mut PlanGraph,
    common: Option<DataTypeId>,
    nullable: bool,
    expression: ExpressionId,
    origin: Origin,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let (field, _) = graph.require_expression_field_and_properties(expression, origin)?;
    let data_type = field.data_type;
    let next_nullable = nullable || field.nullable;
    let next_common = match common {
        None => Some(data_type),
        Some(previous) => find_common_type(graph, previous, data_type)?,
    };
    Ok((next_common, next_nullable))
}

fn is_lambda_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    matches!(expr.kind, ExpressionKind::Lambda(_))
}

fn expr_field_has_variant(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = clone_expression_field(graph, id) else {
        return false;
    };
    field_or_type_contains_variant(graph, &field)
}

fn data_type_has_struct(graph: &PlanGraph, root: DataTypeId) -> bool {
    let mut cur = root;
    let mut steps = 0usize;
    let max_steps = graph.data_types().len().saturating_add(16);
    while steps < max_steps {
        steps += 1;
        let Some(dt) = graph.data_type(cur) else {
            return false;
        };
        match dt {
            DataType::Struct { .. } => return true,
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => {
                cur = item.data_type;
            }
            _ => return false,
        }
    }
    false
}

fn expr_field_has_map_or_variant(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = clone_expression_field(graph, id) else {
        return false;
    };
    data_type_contains_map(graph, field.data_type) || field_or_type_contains_variant(graph, &field)
}

fn subquery_first_attr_has_map_or_variant(graph: &PlanGraph, subquery: RelationId) -> bool {
    let Some(schema) = graph.relation_schema(subquery) else {
        return false;
    };
    if schema.attributes.is_empty() {
        return false;
    }
    let field = &schema.attributes[0].field;
    data_type_contains_map(graph, field.data_type) || field_or_type_contains_variant(graph, field)
}

fn is_null_data_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let Some(dt) = graph.data_type(dt_id) else {
        return false;
    };
    matches!(dt, DataType::Null)
}

fn extract_scalar_subquery_first_field(
    graph: &PlanGraph,
    subquery: RelationId,
    origin: Origin,
) -> PlanResult<Field> {
    let Some(schema) = graph.relation_schema(subquery) else {
        return Err(PlanError::InvalidStorage { origin });
    };
    if schema.attributes.is_empty() {
        return Err(PlanError::InvalidProjection { origin });
    }
    Ok(schema.attributes[0].field.clone())
}

fn expression_nullable_or(graph: &PlanGraph, id: ExpressionId, default: bool) -> bool {
    let Some(f) = graph.expression_field(id) else {
        return default;
    };
    f.nullable
}

fn validate_in_list_items_no_map_or_variant(
    graph: &PlanGraph,
    list: &[ExpressionId],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < list.len() {
        let (item_field, _) = graph.require_expression_field_and_properties(list[i], origin)?;
        if data_type_contains_map(graph, item_field.data_type)
            || field_or_type_contains_variant(graph, item_field)
        {
            return Err(PlanError::TypeMismatch { origin });
        }
        i += 1;
    }
    Ok(())
}

fn collect_in_list_types_and_nullability(
    graph: &PlanGraph,
    initial_dt: DataTypeId,
    mut nullable: bool,
    list: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(Vec<DataTypeId>, bool)> {
    let mut all_dts = Vec::with_capacity(list.len() + 1);
    all_dts.push(initial_dt);
    let mut i = 0usize;
    while i < list.len() {
        let (f, _) = graph.require_expression_field_and_properties(list[i], origin)?;
        nullable = nullable || f.nullable;
        all_dts.push(f.data_type);
        i += 1;
    }
    Ok((all_dts, nullable))
}

fn fold_in_list_common_type(
    graph: &mut PlanGraph,
    mut common: DataTypeId,
    mut nullable: bool,
    list: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    let mut i = 0usize;
    while i < list.len() {
        let (next_common, next_null) =
            step_in_list_common_type(graph, common, nullable, list[i], origin)?;
        common = next_common;
        nullable = next_null;
        i += 1;
    }
    Ok((common, nullable))
}

fn compute_in_list_common_type(
    graph: &mut PlanGraph,
    common: DataTypeId,
    nullable: bool,
    list: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    let ansi_mode = graph.context().semantic.ansi_mode;
    let (all_dts, nullable) =
        collect_in_list_types_and_nullability(graph, common, nullable, list, origin)?;
    if let Some(special) =
        find_in_list_timestamp_string_common_type(graph, all_dts.as_slice(), ansi_mode)?
    {
        return Ok((special, nullable));
    }
    fold_in_list_common_type(graph, common, nullable, list, origin)
}

fn find_in_list_timestamp_string_common_type(
    graph: &mut PlanGraph,
    type_ids: &[DataTypeId],
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    let mut has_timestamp = false;
    let mut has_timestamp_ltz = false;
    let mut has_string = false;
    let mut all_non_ansi_promotable = true;
    let mut all_ansi_temporal_or_str = true;
    let mut i = 0usize;
    while i < type_ids.len() {
        let Some(dt) = graph.data_type(type_ids[i]) else {
            return Ok(None);
        };
        if matches!(dt, DataType::Null) {
            i += 1;
            continue;
        }
        if is_utf8_data_type(dt) {
            has_string = true;
        } else if let Some((_, zone)) = extract_timestamp_parts(dt) {
            has_timestamp = true;
            if zone != TimestampZone::None {
                has_timestamp_ltz = true;
            }
        } else if is_date_data_type(dt) {
            // Promotable in both modes.
        } else if is_numeric_data_type(dt)
            || matches!(
                dt,
                DataType::Duration { .. }
                    | DataType::Time32 { .. }
                    | DataType::Time64 { .. }
                    | DataType::Interval {
                        unit: IntervalUnit::YearMonth
                    }
            )
        {
            all_ansi_temporal_or_str = false;
        } else {
            all_non_ansi_promotable = false;
            all_ansi_temporal_or_str = false;
        }
        i += 1;
    }
    if !has_timestamp || !has_string {
        return Ok(None);
    }
    if !ansi_mode {
        if all_non_ansi_promotable {
            let utf8 = graph.add_data_type(DataType::Utf8)?;
            return Ok(Some(utf8));
        }
        return Ok(None);
    }
    if all_ansi_temporal_or_str {
        let zone = if has_timestamp_ltz {
            TimestampZone::Local
        } else {
            TimestampZone::None
        };
        let ts = graph.add_data_type(DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone,
        })?;
        return Ok(Some(ts));
    }
    Ok(None)
}

fn is_pending_map_filter_call(
    graph: &PlanGraph,
    function: &Deferred<FunctionId, FunctionSyntax>,
) -> bool {
    let Deferred::Pending(syntax) = function else {
        return false;
    };
    let Some(&last_sym) = syntax.name.last() else {
        return false;
    };
    match graph.symbols().get(last_sym) {
        Some(name) => name.eq_ignore_ascii_case("map_filter"),
        None => false,
    }
}

fn is_any_map_filter_call(graph: &PlanGraph, call: &FunctionCall) -> bool {
    match &call.function {
        Deferred::Pending(syntax) => {
            if syntax.name.is_empty() {
                return false;
            }
            let last_sym = syntax.name[syntax.name.len() - 1];
            match graph.symbols().get(last_sym) {
                Some(name) => name.eq_ignore_ascii_case("map_filter"),
                None => false,
            }
        }
        Deferred::Ready(fn_id) => {
            let Some(def) = graph.resources().function(*fn_id) else {
                return false;
            };
            symbol_equals_bytes(graph, def.primitive.name, b"spark.scalar.map_filter")
        }
    }
}

fn is_untyped_null_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::Literal(tv) => tv.value.is_none(),
            _ => false,
        },
        None => false,
    }
}

fn unwrap_lambda_body_or_self(graph: &PlanGraph, expr_id: ExpressionId) -> ExpressionId {
    let Some(expr) = graph.expression(expr_id) else {
        return expr_id;
    };
    match &expr.kind {
        ExpressionKind::Lambda(lam) => lam.body,
        _ => expr_id,
    }
}

fn push_call_args_or_lambda_bodies(
    graph: &PlanGraph,
    call: &FunctionCall,
    stack: &mut Vec<ExpressionId>,
) {
    let mut i = 0usize;
    while i < call.arguments.len() {
        let arg_id = call.arguments[i].expression;
        stack.push(unwrap_lambda_body_or_self(graph, arg_id));
        i += 1;
    }
}

fn expr_contains_cast_or_bare_lambda(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(32);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return true;
        }
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Cast(_) | ExpressionKind::Lambda(_) => return true,
            ExpressionKind::FunctionCall(call) => {
                push_call_args_or_lambda_bodies(graph, call, &mut stack);
            }
            _ => expr.push_children(&mut stack),
        }
    }
    false
}

#[expect(clippy::collapsible_if)]
fn case_all_when_then_null(graph: &PlanGraph, case: &CaseExpression) -> bool {
    if case.when_then.is_empty() {
        return false;
    }
    let mut k = 0usize;
    while k < case.when_then.len() {
        if !is_untyped_null_literal(graph, case.when_then[k].1) {
            return false;
        }
        k += 1;
    }
    if let Some(e_id) = case.else_expression {
        if !is_untyped_null_literal(graph, e_id) {
            return false;
        }
    }
    true
}

fn is_struct_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(f) = graph.expression_field(expr_id) else {
        return false;
    };
    let Some(dt) = graph.data_type(f.data_type) else {
        return false;
    };
    matches!(dt, DataType::Struct { .. })
}

#[expect(clippy::question_mark)]
fn literal_utf8_symbol(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let Some(ext_expr) = graph.expression(expr_id) else {
        return None;
    };
    let ExpressionKind::Literal(tv) = &ext_expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let Some(val) = graph.value(val_id) else {
        return None;
    };
    match val {
        Value::Utf8(sym) => Some(*sym),
        _ => None,
    }
}

#[expect(clippy::question_mark)]
fn infer_struct_fn_arg_name(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let Some(arg_expr) = graph.expression(expr_id) else {
        return None;
    };
    match &arg_expr.kind {
        ExpressionKind::GetStructField(get) => Some(get.field_name),
        ExpressionKind::ExtractValue { child, extraction } => {
            if is_struct_expr(graph, *child) {
                literal_utf8_symbol(graph, *extraction)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn populate_struct_fn_arg_names(graph: &PlanGraph, remapped_args: &mut [CallArgument]) {
    let mut a_i = 0usize;
    while a_i < remapped_args.len() {
        if remapped_args[a_i].name.is_none() {
            remapped_args[a_i].name =
                infer_struct_fn_arg_name(graph, remapped_args[a_i].expression);
        }
        a_i += 1;
    }
}

fn push_case_when_exprs(
    when_then: &[(ExpressionId, ExpressionId)],
    cond_roots: &mut Vec<ExpressionId>,
) {
    let mut w = 0usize;
    while w < when_then.len() {
        cond_roots.push(when_then[w].0);
        w += 1;
    }
}

fn maybe_collect_discarded_map_filter_conds(
    graph: &PlanGraph,
    expr: &Expression,
    cond_roots: &mut Vec<ExpressionId>,
) {
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return;
    };
    if call.arguments.len() != 2 || !is_any_map_filter_call(graph, call) {
        return;
    }
    let body_id = unwrap_lambda_body_or_self(graph, call.arguments[1].expression);
    let Some(be) = graph.expression(body_id) else {
        return;
    };
    let ExpressionKind::Case(case) = &be.kind else {
        return;
    };
    if case.operand.is_some() || !case_all_when_then_null(graph, case) {
        return;
    }
    push_case_when_exprs(case.when_then.as_slice(), cond_roots);
}

fn scan_discarded_map_filter_cond_roots(
    graph: &PlanGraph,
    root: ExpressionId,
) -> Vec<ExpressionId> {
    let mut scan_stack = vec![root];
    let mut cond_roots = Vec::new();
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(32);
    while let Some(id) = scan_stack.pop() {
        steps += 1;
        if steps > limit {
            return cond_roots;
        }
        if let Some(expr) = graph.expression(id) {
            maybe_collect_discarded_map_filter_conds(graph, expr, &mut cond_roots);
            expr.push_children(&mut scan_stack);
        }
    }
    cond_roots
}

fn mark_reachable_expr_ids(graph: &PlanGraph, mut mark_stack: Vec<ExpressionId>) -> Vec<bool> {
    let mut marked = vec![false; graph.expressions().len()];
    while let Some(id) = mark_stack.pop() {
        let idx = id.0 as usize;
        if idx < marked.len() && !marked[idx] {
            marked[idx] = true;
            if let Some(expr) = graph.expression(id) {
                expr.push_children(&mut mark_stack);
            }
        }
    }
    marked
}

fn collect_discarded_null_map_filter_cond_exprs(
    graph: &PlanGraph,
    root: ExpressionId,
) -> Vec<bool> {
    let cond_roots = scan_discarded_map_filter_cond_roots(graph, root);
    if cond_roots.is_empty() {
        return Vec::new();
    }
    mark_reachable_expr_ids(graph, cond_roots)
}

fn maybe_rewrite_unchecked_map_filter_predicate(
    graph: &mut PlanGraph,
    pred_id: ExpressionId,
    boolean_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(pred_expr) = graph.expression(pred_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Lambda(lam) = pred_expr.kind else {
        return Ok(None);
    };
    let Some(body_field) = graph.expression_field(lam.body).cloned() else {
        return Ok(None);
    };
    let Some(body_dt) = graph.data_type(body_field.data_type).cloned() else {
        return Ok(None);
    };
    if matches!(body_dt, DataType::Boolean | DataType::Null) {
        return Ok(None);
    }
    if expr_contains_cast_or_bare_lambda(graph, lam.body) {
        return Ok(None);
    }
    let null_bool = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: None,
        }),
        field: Deferred::Ready(Field::new(default_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let new_lambda = graph.add_expression(Expression {
        kind: ExpressionKind::Lambda(LambdaExpression {
            parameters: lam.parameters,
            body: null_bool,
        }),
        field: Deferred::Ready(Field::new(default_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: false,
            fallible: false,
            constant: false,
        }),
        origin: pred_expr.origin,
    })?;
    Ok(Some(new_lambda))
}

fn maybe_prune_null_map_filter_predicate(
    graph: &mut PlanGraph,
    pred_id: ExpressionId,
    boolean_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(pred_expr) = graph.expression(pred_id).cloned() else {
        return Ok(None);
    };
    let (params_opt, body_id) = match pred_expr.kind {
        ExpressionKind::Lambda(lam) => (Some(lam.parameters), lam.body),
        _ => (None, pred_id),
    };
    let Some(body_field) = graph.expression_field(body_id).cloned() else {
        return Ok(None);
    };
    let Some(body_dt) = graph.data_type(body_field.data_type).cloned() else {
        return Ok(None);
    };
    if body_dt != DataType::Null {
        return Ok(None);
    }
    if expr_contains_cast_or_bare_lambda(graph, body_id) {
        return Ok(None);
    }
    let null_bool = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: None,
        }),
        field: Deferred::Ready(Field::new(default_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    match params_opt {
        Some(parameters) => {
            let new_lambda = graph.add_expression(Expression {
                kind: ExpressionKind::Lambda(LambdaExpression {
                    parameters,
                    body: null_bool,
                }),
                field: Deferred::Ready(Field::new(default_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties {
                    volatile: false,
                    fallible: false,
                    constant: false,
                }),
                origin: pred_expr.origin,
            })?;
            Ok(Some(new_lambda))
        }
        None => Ok(Some(null_bool)),
    }
}

fn step_in_list_common_type(
    graph: &mut PlanGraph,
    common: DataTypeId,
    nullable: bool,
    item: ExpressionId,
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    let (field, _) = graph.require_expression_field_and_properties(item, origin)?;
    let data_type = field.data_type;
    let next_nullable = nullable || field.nullable;
    let Some(next_common) = find_comparison_type(graph, common, data_type)? else {
        return Err(PlanError::TypeMismatch { origin });
    };
    Ok((next_common, next_nullable))
}

fn remap_case_pairs(
    pairs: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(pairs.len());
    for &(when_expr, then_expr) in pairs {
        out.push((
            require_mapped_expression(mapped, when_expr, origin)?,
            require_mapped_expression(mapped, then_expr, origin)?,
        ));
    }
    Ok(out)
}

fn are_case_children_ready(
    graph: &PlanGraph,
    operand: Option<ExpressionId>,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
) -> bool {
    if let Some(operand_expr) = operand
        && graph.expression_field(operand_expr).is_none()
    {
        return false;
    }
    if let Some(else_expr) = else_expression
        && graph.expression_field(else_expr).is_none()
    {
        return false;
    }
    for &(when_expr, then_expr) in when_then {
        if graph.expression_field(when_expr).is_none()
            || graph.expression_field(then_expr).is_none()
        {
            return false;
        }
    }
    true
}

fn all_fields_ready(graph: &PlanGraph, expressions: &[ExpressionId]) -> bool {
    for &id in expressions {
        if graph.expression_field(id).is_none() {
            return false;
        }
    }
    true
}

fn remap_call_args_preserve_names(
    args: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        out.push(CallArgument {
            name: arg.name,
            expression: require_mapped_expression(mapped, arg.expression, origin)?,
        });
    }
    Ok(out)
}

fn read_ready_expression_meta(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(DataTypeId, SymbolId, bool, ExpressionProperties)> {
    let expression = graph.expression(id)?;
    let Deferred::Ready(field) = &expression.field else {
        return None;
    };
    let Deferred::Ready(properties) = &expression.properties else {
        return None;
    };
    Some((field.data_type, field.name, field.nullable, *properties))
}

fn coerce_map_extraction_key(
    graph: &mut PlanGraph,
    child_data_type: &DataType,
    extraction: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let key_type = match child_data_type {
        DataType::Map { key, .. } => key.data_type,
        _ => return Ok(extraction),
    };
    let Some((extraction_data_type, extraction_name, extraction_nullable, extraction_properties)) =
        read_ready_expression_meta(graph, extraction)
    else {
        return Ok(extraction);
    };
    if extraction_data_type == key_type {
        return Ok(extraction);
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    let is_try = !ansi_mode;
    let fallible = extraction_properties.fallible || ansi_mode;
    let properties = ExpressionProperties {
        volatile: extraction_properties.volatile,
        fallible,
        constant: extraction_properties.constant,
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: extraction,
            target_type: key_type,
            naming: CastNaming::Cast,
            is_try,
        }),
        field: Deferred::Ready(Field::new(
            extraction_name,
            key_type,
            extraction_nullable || is_try,
        )),
        properties: Deferred::Ready(properties),
        origin,
    })
}

enum FieldLookupResult {
    NotFound,
    Ambiguous,
    Found(Field),
}

enum ListStructFieldResult {
    NotStructField,
    MissingField,
    AmbiguousField,
    Found(Field),
}

fn try_resolve_list_struct_field(
    graph: &mut PlanGraph,
    item: &Field,
    extraction: ExpressionId,
) -> PlanResult<ListStructFieldResult> {
    let Some(symbol) = extract_utf8_literal_symbol(graph, extraction) else {
        return Ok(ListStructFieldResult::NotStructField);
    };
    let Some(DataType::Struct { fields }) = graph.data_type(item.data_type) else {
        return Ok(ListStructFieldResult::NotStructField);
    };
    let case_sensitive = graph.context().semantic.case_sensitive;
    let member = match find_unique_field_by_symbol(
        graph.symbols(),
        fields.as_slice(),
        symbol,
        case_sensitive,
    ) {
        FieldLookupResult::Found(member) => member,
        FieldLookupResult::NotFound => return Ok(ListStructFieldResult::MissingField),
        FieldLookupResult::Ambiguous => return Ok(ListStructFieldResult::AmbiguousField),
    };
    let item_symbol = graph.intern_symbol("item")?;
    Ok(ListStructFieldResult::Found(Field::new(
        item_symbol,
        member.data_type,
        item.nullable || member.nullable,
    )))
}

fn resolve_extract_value_field(
    graph: &mut PlanGraph,
    child_data_type: &DataType,
    child_nullable: bool,
    extraction: ExpressionId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Field> {
    match child_data_type {
        DataType::List { item } => match try_resolve_list_struct_field(graph, item, extraction)? {
            ListStructFieldResult::Found(element_field) => {
                let data_type = graph.add_data_type(DataType::List {
                    item: element_field,
                })?;
                Ok(Field::new(default_name, data_type, child_nullable))
            }
            ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
            ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
            ListStructFieldResult::NotStructField => Ok(Field {
                name: default_name,
                data_type: item.data_type,
                nullable: true,
                metadata: item.metadata.clone(),
            }),
        },
        DataType::LargeList { item } => {
            match try_resolve_list_struct_field(graph, item, extraction)? {
                ListStructFieldResult::Found(element_field) => {
                    let data_type = graph.add_data_type(DataType::LargeList {
                        item: element_field,
                    })?;
                    Ok(Field::new(default_name, data_type, child_nullable))
                }
                ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
                ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
                ListStructFieldResult::NotStructField => Ok(Field {
                    name: default_name,
                    data_type: item.data_type,
                    nullable: true,
                    metadata: item.metadata.clone(),
                }),
            }
        }
        DataType::FixedSizeList { item, length } => {
            match try_resolve_list_struct_field(graph, item, extraction)? {
                ListStructFieldResult::Found(element_field) => {
                    let data_type = graph.add_data_type(DataType::FixedSizeList {
                        item: element_field,
                        length: *length,
                    })?;
                    Ok(Field::new(default_name, data_type, child_nullable))
                }
                ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
                ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
                ListStructFieldResult::NotStructField => Ok(Field {
                    name: default_name,
                    data_type: item.data_type,
                    nullable: true,
                    metadata: item.metadata.clone(),
                }),
            }
        }
        DataType::Map { value, .. } => Ok(Field {
            name: default_name,
            data_type: value.data_type,
            nullable: true,
            metadata: value.metadata.clone(),
        }),
        DataType::Struct { fields } => {
            let case_sensitive = graph.context().semantic.case_sensitive;
            let member = match find_struct_member_by_extraction(
                graph,
                fields.as_slice(),
                extraction,
                case_sensitive,
            ) {
                FieldLookupResult::Found(member) => member,
                FieldLookupResult::NotFound => return Err(PlanError::UnresolvedColumn { origin }),
                FieldLookupResult::Ambiguous => return Err(PlanError::AmbiguousColumn { origin }),
            };
            let nullable = child_nullable || member.nullable;
            Ok(Field {
                name: member.name,
                data_type: member.data_type,
                nullable,
                metadata: member.metadata,
            })
        }
        _ => Err(PlanError::TypeMismatch { origin }),
    }
}

fn find_struct_member_by_extraction(
    graph: &PlanGraph,
    fields: &[Field],
    extraction: ExpressionId,
    case_sensitive: bool,
) -> FieldLookupResult {
    let Some(symbol) = extract_utf8_literal_symbol(graph, extraction) else {
        return FieldLookupResult::NotFound;
    };
    find_unique_field_by_symbol(graph.symbols(), fields, symbol, case_sensitive)
}

fn extract_utf8_literal_symbol(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    let value = graph.value(value_id)?;
    match value {
        Value::Utf8(symbol) => Some(*symbol),
        _ => None,
    }
}

fn find_unique_field_by_symbol(
    symbols: &SymbolTable,
    fields: &[Field],
    target: SymbolId,
    case_sensitive: bool,
) -> FieldLookupResult {
    let mut matched = None;
    let mut count = 0usize;
    for field in fields {
        if symbols.matches(field.name, target, case_sensitive) {
            count += 1;
            if count == 1 {
                matched = Some(field.clone());
            }
        }
    }
    if count > 1 {
        FieldLookupResult::Ambiguous
    } else if let Some(field) = matched {
        FieldLookupResult::Found(field)
    } else {
        FieldLookupResult::NotFound
    }
}

fn find_struct_member(
    graph: &PlanGraph,
    struct_type: DataTypeId,
    field_index: u32,
    origin: Origin,
) -> PlanResult<Field> {
    let Some(DataType::Struct { fields }) = graph.data_type(struct_type) else {
        return Err(PlanError::TypeMismatch { origin });
    };
    let idx = field_index as usize;
    if idx >= fields.len() {
        return Err(PlanError::InvalidIndex { origin });
    }
    Ok(fields[idx].clone())
}

fn find_first_matching_field_index(
    graph: &PlanGraph,
    fields: &[Field],
    target: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < fields.len() {
        if graph
            .symbols()
            .matches(fields[i].name, target, case_sensitive)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn extract_struct_child_fields(graph: &PlanGraph, dt_id: DataTypeId) -> PlanResult<Vec<Field>> {
    let Some(dt) = graph.data_type(dt_id) else {
        return Err(PlanError::TypeMismatch {
            origin: Origin::none(),
        });
    };
    match dt.as_struct_fields() {
        Some(cf) => Ok(cf.to_vec()),
        None => Err(PlanError::TypeMismatch {
            origin: Origin::none(),
        }),
    }
}

fn unwind_updated_struct_frames(
    graph: &mut PlanGraph,
    mut frames: Vec<(Vec<Field>, usize)>,
    mut cur_fields: Vec<Field>,
) -> PlanResult<Vec<Field>> {
    while let Some((mut parent_fields, idx)) = frames.pop() {
        let updated_dt = graph.add_data_type(DataType::Struct { fields: cur_fields })?;
        parent_fields[idx].data_type = updated_dt;
        cur_fields = parent_fields;
    }
    Ok(cur_fields)
}

#[expect(clippy::type_complexity)]
fn descend_struct_update_path(
    graph: &PlanGraph,
    mut cur_fields: Vec<Field>,
    field_path: &[SymbolId],
    case_sensitive: bool,
) -> PlanResult<(Vec<(Vec<Field>, usize)>, Vec<Field>, bool)> {
    let mut frames: Vec<(Vec<Field>, usize)> = Vec::new();
    let mut depth = 0usize;
    let last_depth = field_path.len() - 1;
    while depth < last_depth {
        let head = field_path[depth];
        let Some(matched_idx) =
            find_first_matching_field_index(graph, cur_fields.as_slice(), head, case_sensitive)
        else {
            return Ok((frames, cur_fields, false));
        };
        let child_fields = extract_struct_child_fields(graph, cur_fields[matched_idx].data_type)?;
        frames.push((cur_fields, matched_idx));
        cur_fields = child_fields;
        depth += 1;
    }
    Ok((frames, cur_fields, true))
}

fn compute_updated_struct_fields(
    graph: &mut PlanGraph,
    fields: Vec<Field>,
    field_path: &[SymbolId],
    value_expression: Option<ExpressionId>,
    case_sensitive: bool,
) -> PlanResult<Vec<Field>> {
    if field_path.is_empty() {
        return Ok(fields);
    }
    let (frames, cur_fields, reached_leaf) =
        descend_struct_update_path(graph, fields, field_path, case_sensitive)?;
    if !reached_leaf {
        return unwind_updated_struct_frames(graph, frames, cur_fields);
    }
    let target_name = field_path[field_path.len() - 1];
    let leaf_updated = match value_expression {
        Some(value_id) => {
            let value_field =
                graph
                    .expression_field(value_id)
                    .cloned()
                    .ok_or(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    })?;
            let updated_field = Field {
                name: target_name,
                data_type: value_field.data_type,
                nullable: value_field.nullable,
                metadata: value_field.metadata,
            };
            replace_or_append_struct_field(
                graph,
                cur_fields,
                updated_field,
                target_name,
                case_sensitive,
            )
        }
        None => drop_struct_field(graph, cur_fields, target_name, case_sensitive),
    };
    unwind_updated_struct_frames(graph, frames, leaf_updated)
}

fn replace_or_append_struct_field(
    graph: &PlanGraph,
    fields: Vec<Field>,
    updated_field: Field,
    target_name: SymbolId,
    case_sensitive: bool,
) -> Vec<Field> {
    let symbols = graph.symbols();
    let mut out = Vec::with_capacity(fields.len() + 1);
    let mut replaced = false;
    for field in fields {
        if !replaced && symbols.matches(field.name, target_name, case_sensitive) {
            out.push(updated_field.clone());
            replaced = true;
        } else {
            out.push(field);
        }
    }
    if !replaced {
        out.push(updated_field);
    }
    out
}

fn drop_struct_field(
    graph: &PlanGraph,
    fields: Vec<Field>,
    target_name: SymbolId,
    case_sensitive: bool,
) -> Vec<Field> {
    let symbols = graph.symbols();
    let mut kept = Vec::with_capacity(fields.len());
    for field in fields {
        if !symbols.matches(field.name, target_name, case_sensitive) {
            kept.push(field);
        }
    }
    kept
}

fn literal_bool_state(graph: &PlanGraph, id: ExpressionId) -> Option<Option<bool>> {
    let expression = graph.expression(id)?;
    let typed_value = expression.kind.as_literal()?;
    let Some(value_id) = typed_value.value else {
        return Some(None);
    };
    if let Some(Value::Boolean(boolean_value)) = graph.value(value_id) {
        Some(Some(*boolean_value))
    } else {
        None
    }
}

fn remap_grouping_sets(
    sets: Vec<Vec<ExpressionId>>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    let mut i = 0usize;
    while i < sets.len() {
        out.push(remap_mapped_exprs(sets[i].as_slice(), mapped, origin)?);
        i += 1;
    }
    Ok(out)
}

fn combine_when_then_properties(
    graph: &PlanGraph,
    mut properties: ExpressionProperties,
    when_then: &[(ExpressionId, ExpressionId)],
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut i = 0usize;
    while i < when_then.len() {
        let (when_expr, then_expr) = when_then[i];
        let when_properties = require_expression_properties(graph, when_expr, origin)?;
        properties = properties.combine(when_properties);
        let then_properties = require_expression_properties(graph, then_expr, origin)?;
        properties = properties.combine(then_properties);
        i += 1;
    }
    Ok(properties)
}

fn combine_operand_case_properties(
    graph: &PlanGraph,
    operand: ExpressionId,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut properties = ExpressionProperties::constant_total();
    let operand_properties = require_expression_properties(graph, operand, origin)?;
    properties = properties.combine(operand_properties);
    properties = combine_when_then_properties(graph, properties, when_then, origin)?;
    if let Some(else_expr) = else_expression {
        let else_properties = require_expression_properties(graph, else_expr, origin)?;
        properties = properties.combine(else_properties);
    }
    Ok(properties)
}

fn combine_searched_case_properties(
    graph: &PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut properties = ExpressionProperties::constant_total();
    let mut always_matched = false;
    let mut i = 0usize;
    while i < when_then.len() && !always_matched {
        let (when_expr, then_expr) = when_then[i];
        let when_properties = require_expression_properties(graph, when_expr, origin)?;
        properties = properties.combine(when_properties);
        match literal_bool_state(graph, when_expr) {
            Some(Some(true)) => {
                let then_properties = require_expression_properties(graph, then_expr, origin)?;
                properties = properties.combine(then_properties);
                always_matched = true;
            }
            Some(Some(false)) | Some(None) => {}
            None => {
                let then_properties = require_expression_properties(graph, then_expr, origin)?;
                properties = properties.combine(then_properties);
            }
        }
        i += 1;
    }
    if !always_matched && let Some(else_expr) = else_expression {
        let else_properties = require_expression_properties(graph, else_expr, origin)?;
        properties = properties.combine(else_properties);
    }
    Ok(properties)
}

fn combine_case_properties(
    graph: &PlanGraph,
    operand: Option<ExpressionId>,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    match operand {
        Some(operand_expr) => {
            combine_operand_case_properties(graph, operand_expr, when_then, else_expression, origin)
        }
        None => combine_searched_case_properties(graph, when_then, else_expression, origin),
    }
}

fn combine_expr_list_properties(
    graph: &PlanGraph,
    initial: ExpressionProperties,
    expressions: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut properties = initial;
    let mut i = 0usize;
    while i < expressions.len() {
        let item_properties = require_expression_properties(graph, expressions[i], origin)?;
        properties = properties.combine(item_properties);
        i += 1;
    }
    Ok(properties)
}

fn combine_optional_expr_properties(
    graph: &PlanGraph,
    properties: ExpressionProperties,
    id: ExpressionId,
) -> ExpressionProperties {
    if let Some(expression) = graph.expression(id)
        && let Deferred::Ready(expression_properties) = expression.properties
    {
        properties.combine(expression_properties)
    } else {
        properties
    }
}

fn combine_window_boundary_properties(
    graph: &PlanGraph,
    properties: ExpressionProperties,
    boundary: WindowFrameBoundary,
) -> ExpressionProperties {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => combine_optional_expr_properties(graph, properties, id),
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => properties,
    }
}

fn combine_window_properties(
    graph: &PlanGraph,
    function: ExpressionId,
    spec: &WindowSpec,
) -> ExpressionProperties {
    let mut properties =
        combine_optional_expr_properties(graph, ExpressionProperties::pure_total(), function);
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        let mut i = 0usize;
        while i < cluster_by.len() {
            properties = combine_optional_expr_properties(graph, properties, cluster_by[i]);
            i += 1;
        }
        let mut p = 0usize;
        while p < partition_by.len() {
            properties = combine_optional_expr_properties(graph, properties, partition_by[p]);
            p += 1;
        }
        let mut o = 0usize;
        while o < order_by.len() {
            properties =
                combine_optional_expr_properties(graph, properties, order_by[o].expression);
            o += 1;
        }
        if let Some(frame) = frame {
            properties = combine_window_boundary_properties(graph, properties, frame.lower);
            properties = combine_window_boundary_properties(graph, properties, frame.upper);
        }
    }
    properties.constant = false;
    properties
}

fn coerce_expr_list(
    graph: &mut PlanGraph,
    expressions: &[ExpressionId],
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(expressions.len());
    for &id in expressions {
        out.push(wrap_cast(graph, id, target_type, default_name, origin)?);
    }
    Ok(out)
}
