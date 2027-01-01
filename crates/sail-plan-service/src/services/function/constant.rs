// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_expr::ColumnarValue;
use sail_plan_backend::kernel::{build_physical_cast, build_physical_expression};
use sail_plan_backend::registry::{BoundFunctionLookup, FunctionKernels, parse_leased_function_id};
use sail_plan_core::graph::{
    BinaryOperator, CastExpression, CastNaming, Deferred, ExpressionFragment, ExpressionId,
    ExpressionKind, PlanGraph, TypedValue, Value,
};

use crate::error::PlanServiceError;

/// Outcome of evaluating a constant expression at planning time, keeping non-foldable
/// expressions distinct from genuine semantic/evaluation errors.
pub(crate) enum ConstantEvalOutcome {
    Value(ScalarValue),
    NotFoldable,
    Error(PlanServiceError),
}

pub(crate) struct ConstantCastOptions<'a> {
    pub target_field: &'a Field,
    pub is_try: bool,
    pub ansi_mode: bool,
    pub session_timezone: &'a str,
}

pub(crate) fn expression_is_foldable_constant(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        if let Some(chosen) = statically_chosen_branch(graph, id) {
            if let Some(branch) = chosen {
                stack.push(branch);
            }
            continue;
        }
        if matches!(expr.properties, Deferred::Ready(props) if props.volatile) {
            return false;
        }
        match &expr.kind {
            ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::Lambda(_)
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::Wildcard { .. }
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_) => return false,
            ExpressionKind::Case(case) if case.operand.is_none() => {
                let mut always_matched = false;
                for &(when_id, then_id) in &case.when_then {
                    stack.push(when_id);
                    match literal_bool_state(graph, when_id) {
                        Some(Some(true)) => {
                            stack.push(then_id);
                            always_matched = true;
                            break;
                        }
                        Some(Some(false)) | Some(None) => {}
                        None => stack.push(then_id),
                    }
                }
                if !always_matched && let Some(else_id) = case.else_expression {
                    stack.push(else_id);
                }
            }
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left,
                right,
            } => {
                stack.push(*left);
                if !matches!(literal_bool_state(graph, *left), Some(Some(false))) {
                    stack.push(*right);
                }
            }
            ExpressionKind::Binary {
                operator: BinaryOperator::Or,
                left,
                right,
            } => {
                stack.push(*left);
                if !matches!(literal_bool_state(graph, *left), Some(Some(true))) {
                    stack.push(*right);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                let Deferred::Ready(function_id) = call.function else {
                    return false;
                };
                if !matches!(expr.properties, Deferred::Ready(props) if props.constant && !props.volatile)
                {
                    return false;
                }
                let Some(definition) = graph.resources().function(function_id) else {
                    return false;
                };
                if !definition.options.foldable || !definition.options.deterministic {
                    return false;
                }
                let Some(primitive_name) = graph.symbols().get(definition.primitive.name) else {
                    return false;
                };
                if parse_leased_function_id(primitive_name).is_some() {
                    return false;
                }
                expr.push_children(&mut stack);
            }
            _ => expr.push_children(&mut stack),
        }
    }
    true
}

pub(crate) fn evaluate_constant_expression(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    evaluate_constant_expression_inner(graph, expr_id, None, kernels, bound_functions)
}

/// Evaluates `expr_id` only after verifying constant-folding eligibility, optionally applying a
/// physical cast to `cast_options.target_field` strictly after eligibility succeeds.
pub(crate) fn evaluate_constant_expression_with_cast(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    cast_options: ConstantCastOptions<'_>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    evaluate_constant_expression_inner(graph, expr_id, Some(cast_options), kernels, bound_functions)
}

pub(in crate::services::function) fn evaluate_constant_fragment_outcome(
    fragment: &ExpressionFragment,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    if fragment.roots.len() != 1
        || fragment.input_schema.is_some()
        || !fragment.parameters.is_empty()
    {
        return ConstantEvalOutcome::NotFoldable;
    }
    let eval_graph = match fragment.to_eval_graph() {
        Ok(g) => g,
        Err(_) => return ConstantEvalOutcome::NotFoldable,
    };
    let root = fragment.roots[0];
    evaluate_constant_expression(&eval_graph, root, kernels, bound_functions)
}

fn evaluate_constant_expression_inner(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    cast_options: Option<ConstantCastOptions<'_>>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    if !expression_is_foldable_constant(graph, expr_id) {
        return ConstantEvalOutcome::NotFoldable;
    }
    // Resolve statically short-circuited lazy expressions (including nested ones) before building
    // physical expressions so dead branches are never built or evaluated.
    let mut simplified_graph = graph.clone();
    let simplified_root = simplify_dead_constant_branches(&mut simplified_graph, expr_id);
    let empty_schema = Arc::new(Schema::empty());
    let mut phys = match build_physical_expression(
        &simplified_graph,
        simplified_root,
        &empty_schema,
        kernels,
        bound_functions,
    ) {
        Ok(p) => p,
        Err(e) => return ConstantEvalOutcome::Error(PlanServiceError::Backend(e)),
    };
    if let Some(opts) = cast_options {
        phys = match build_physical_cast(
            phys,
            opts.target_field,
            opts.is_try,
            opts.ansi_mode,
            opts.session_timezone,
            empty_schema.as_ref(),
        ) {
            Ok(p) => p,
            Err(e) => return ConstantEvalOutcome::Error(PlanServiceError::Backend(e)),
        };
    }
    let batch = match RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(1)),
    ) {
        Ok(b) => b,
        Err(e) => {
            return ConstantEvalOutcome::Error(PlanServiceError::DataFusion(
                DataFusionError::ArrowError(Box::new(e), None),
            ));
        }
    };
    match phys.evaluate(&batch) {
        Ok(ColumnarValue::Scalar(s)) => ConstantEvalOutcome::Value(s),
        Ok(ColumnarValue::Array(arr)) if !arr.is_empty() => {
            match ScalarValue::try_from_array(&arr, 0) {
                Ok(s) => ConstantEvalOutcome::Value(s),
                Err(e) => ConstantEvalOutcome::Error(PlanServiceError::DataFusion(e)),
            }
        }
        Ok(_) => ConstantEvalOutcome::NotFoldable,
        Err(e) => ConstantEvalOutcome::Error(PlanServiceError::DataFusion(e)),
    }
}

fn simplify_dead_constant_branches(graph: &mut PlanGraph, root: ExpressionId) -> ExpressionId {
    if let Some(chosen) = statically_chosen_branch(graph, root) {
        let root_field = graph
            .expression(root)
            .and_then(|e| e.field.as_ready().cloned());
        return match chosen {
            Some(branch) => {
                let simplified = simplify_dead_constant_branches(graph, branch);
                let branch_ty = graph
                    .expression(simplified)
                    .and_then(|e| e.field.as_ready().map(|f| f.data_type));
                if let (Some(rf), Some(bt)) = (root_field, branch_ty)
                    && rf.data_type != bt
                    && let Some(node) = graph.expression_mut(root)
                {
                    node.kind = ExpressionKind::Cast(CastExpression {
                        expression: simplified,
                        target_type: rf.data_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    });
                    return root;
                }
                simplified
            }
            None => {
                if let Some(field) = root_field {
                    let data_type = field.data_type;
                    if let Some(node) = graph.expression_mut(root) {
                        node.kind = ExpressionKind::Literal(TypedValue {
                            data_type,
                            value: None,
                        });
                    }
                }
                root
            }
        };
    }
    // For searched `CASE` where an earlier `WHEN` is non-literal, strip statically false/null
    // arms and truncate after the first statically true arm so dead branches are never built or
    // evaluated (matching `expression_is_foldable_constant`).
    if let Some(ExpressionKind::Case(case)) = graph.expression(root).map(|e| &e.kind)
        && case.operand.is_none()
    {
        let when_then = case.when_then.clone();
        let else_expression = case.else_expression;
        let mut live_arms = Vec::with_capacity(when_then.len());
        let mut always_matched = false;
        let mut pruned = false;
        for &(when_id, then_id) in &when_then {
            match literal_bool_state(graph, when_id) {
                Some(Some(false)) | Some(None) => {
                    pruned = true;
                }
                Some(Some(true)) => {
                    live_arms.push((when_id, then_id));
                    always_matched = true;
                    if live_arms.len() < when_then.len() || else_expression.is_some() {
                        pruned = true;
                    }
                    break;
                }
                None => {
                    live_arms.push((when_id, then_id));
                }
            }
        }
        if pruned {
            let else_expression = if always_matched {
                None
            } else {
                else_expression
            };
            if live_arms.is_empty() {
                let root_field = graph
                    .expression(root)
                    .and_then(|e| e.field.as_ready().cloned());
                return match else_expression {
                    Some(else_id) => {
                        let simplified = simplify_dead_constant_branches(graph, else_id);
                        let branch_ty = graph
                            .expression(simplified)
                            .and_then(|e| e.field.as_ready().map(|f| f.data_type));
                        if let (Some(rf), Some(bt)) = (root_field, branch_ty)
                            && rf.data_type != bt
                            && let Some(node) = graph.expression_mut(root)
                        {
                            node.kind = ExpressionKind::Cast(CastExpression {
                                expression: simplified,
                                target_type: rf.data_type,
                                naming: CastNaming::Cast,
                                is_try: false,
                            });
                            return root;
                        }
                        simplified
                    }
                    None => {
                        if let Some(field) = root_field {
                            let data_type = field.data_type;
                            if let Some(node) = graph.expression_mut(root) {
                                node.kind = ExpressionKind::Literal(TypedValue {
                                    data_type,
                                    value: None,
                                });
                            }
                        }
                        root
                    }
                };
            }
            if let Some(node) = graph.expression_mut(root)
                && let ExpressionKind::Case(ref mut c) = node.kind
            {
                c.when_then = live_arms;
                c.else_expression = else_expression;
            }
        }
    }
    let children: Vec<ExpressionId> = graph
        .expression(root)
        .map(|expr| {
            let mut out = Vec::new();
            expr.push_children(&mut out);
            out
        })
        .unwrap_or_default();
    let mut remapped = Vec::with_capacity(children.len());
    let mut changed = false;
    for child in children {
        let next = simplify_dead_constant_branches(graph, child);
        if next != child {
            changed = true;
        }
        remapped.push((child, next));
    }
    if changed && let Some(node) = graph.expression_mut(root) {
        node.remap_children_from_pairs(&remapped);
    }
    root
}

fn statically_chosen_branch(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Option<ExpressionId>> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Case(case) if case.operand.is_none() => {
            for &(when_id, then_id) in &case.when_then {
                match literal_bool_state(graph, when_id) {
                    Some(Some(true)) => return Some(Some(then_id)),
                    Some(Some(false)) | Some(None) => {}
                    None => return None,
                }
            }
            Some(case.else_expression)
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right: _,
        } if matches!(literal_bool_state(graph, *left), Some(Some(false))) => Some(Some(*left)),
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right: _,
        } if matches!(literal_bool_state(graph, *left), Some(Some(true))) => Some(Some(*left)),
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(function_id) = call.function else {
                return None;
            };
            let definition = graph.resources().function(function_id)?;
            let primitive_name = graph.symbols().get(definition.primitive.name)?;
            match primitive_name {
                "spark.scalar.if" | "spark.scalar.iff" if call.arguments.len() == 3 => {
                    match literal_bool_state(graph, call.arguments[0].expression) {
                        Some(Some(true)) => Some(Some(call.arguments[1].expression)),
                        Some(Some(false)) | Some(None) => Some(Some(call.arguments[2].expression)),
                        None => None,
                    }
                }
                "spark.scalar.coalesce" | "spark.scalar.ifnull" | "spark.scalar.nvl" => {
                    for arg in &call.arguments {
                        let arg_expr = graph.expression(arg.expression)?;
                        let tv = arg_expr.kind.as_literal()?;
                        if tv.value.is_some() {
                            return Some(Some(arg.expression));
                        }
                    }
                    None
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn literal_bool_state(graph: &PlanGraph, id: ExpressionId) -> Option<Option<bool>> {
    let expr = graph.expression(id)?;
    let tv = expr.kind.as_literal()?;
    match tv.value {
        None => Some(None),
        Some(value_id) => match graph.value(value_id) {
            Some(Value::Boolean(b)) => Some(Some(*b)),
            _ => None,
        },
    }
}
