// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_expr::expressions::{CaseExpr, Column, IsNotNullExpr, LambdaVariable};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::Volatility;
use sail_common_datafusion::input_file::is_input_file_metadata_function;
use sail_function::scalar::array::shuffle::Shuffle;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::math::utils::partition_random::{
    PartitionSeed, is_row_argument, seed_argument_position,
};
use sail_function::scalar::misc::uuid::Uuid;
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_python_udf::udf::pyspark_udf::PySparkUDF;

use crate::error::PlanBackendResult;
use crate::kernel::sort::pin_input_sort;

type StagedPlanExprs = (Arc<dyn ExecutionPlan>, Vec<Arc<dyn PhysicalExpr>>);

/// Returns whether `expr` is a single reproducible seeded random function call.
pub(crate) fn is_reproducible_seeded_random_call(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> bool {
    let Some(call) = expr.downcast_ref::<ScalarFunctionExpr>() else {
        return false;
    };
    let Some(seed_index) = seed_argument_position(call.fun(), call.args().len()) else {
        return false;
    };
    let null_uses_entropy = call.fun().inner().is::<Uuid>() || call.fun().inner().is::<Shuffle>();
    let non_row_args_ok = call.args().iter().enumerate().all(|(i, arg)| {
        is_row_argument(call.fun(), i)
            || (collect_columns(arg).is_empty() && !contains_volatile_or_lambda(arg))
    });
    if !non_row_args_ok {
        return false;
    }
    if null_uses_entropy && call.args()[seed_index].nullable(schema).unwrap_or(true) {
        return false;
    }
    true
}

fn contains_volatile_or_lambda(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if node.downcast_ref::<LambdaVariable>().is_some() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(call) = node.downcast_ref::<ScalarFunctionExpr>()
            && call.fun().signature().volatility == Volatility::Volatile
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Returns whether `expr` contains any reproducible seeded random call.
pub(crate) fn contains_seeded_random_call(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if is_reproducible_seeded_random_call(node, schema) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Returns whether the whole expression can be evaluated inside `SeededRandomExec`
/// (preserving short-circuit/null-intolerant lazy evaluation of calls).
fn can_evaluate_whole_expr_in_seeded_random(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut ok = true;
    let _ = expr.apply(|node| {
        if node.downcast_ref::<HigherOrderFunctionExpr>().is_some()
            || node.downcast_ref::<LambdaVariable>().is_some()
        {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(call) = node.downcast_ref::<ScalarFunctionExpr>()
            && (is_input_file_metadata_function(call.fun())
                || call.fun().inner().is::<PySparkUDF>())
        {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

/// Stages expressions containing seeded random calls into a `SeededRandomExec` below the
/// current operator (`Expression` scope for `Project` and `Filter`).
pub(crate) fn stage_seeded_random_expressions(
    input: Arc<dyn ExecutionPlan>,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
) -> PlanBackendResult<StagedPlanExprs> {
    let input_schema = input.schema();
    if !exprs
        .iter()
        .any(|e| contains_seeded_random_call(e, input_schema.as_ref()))
    {
        return Ok((input, exprs));
    }

    let orig_len = input_schema.fields().len();
    let mut columns: Vec<SeededRandomExprColumn> = Vec::new();
    let mut extra_fields: Vec<Arc<Field>> = Vec::new();
    let mut rewritten = Vec::with_capacity(exprs.len());

    for expr in exprs {
        if !contains_seeded_random_call(&expr, input_schema.as_ref()) {
            rewritten.push(expr);
            continue;
        }
        if can_evaluate_whole_expr_in_seeded_random(&expr) {
            let expr = rewrite_coalesce_to_case(expr, input_schema.as_ref())?;
            let col_idx = orig_len + columns.len();
            let col_name = format!("__sail_seeded_rand_{col_idx}");
            let field = expr.return_field(input_schema.as_ref())?;
            extra_fields.push(Arc::new(field.as_ref().clone().with_name(col_name.clone())));
            columns.push(SeededRandomExprColumn {
                name: col_name.clone(),
                expr,
                seed: PartitionSeed::Offset,
            });
            rewritten.push(Arc::new(Column::new(&col_name, col_idx)));
        } else {
            let replaced = extract_seeded_random_calls_from_expr(
                expr,
                input_schema.as_ref(),
                orig_len,
                &mut columns,
                &mut extra_fields,
            )?;
            rewritten.push(replaced);
        }
    }

    if columns.is_empty() {
        return Ok((input, rewritten));
    }
    let shift = columns.len();
    let rewritten = rewritten
        .into_iter()
        .map(|e| shift_lambda_variables(e, shift))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let pinned = pin_input_sort(input)?;
    let mut all_fields: Vec<Arc<Field>> = input_schema.fields().iter().cloned().collect();
    all_fields.extend(extra_fields);
    let out_schema = Arc::new(Schema::new_with_metadata(
        all_fields,
        input_schema.metadata().clone(),
    ));
    let exec = Arc::new(SeededRandomExec::try_new(pinned, columns, out_schema)?);
    Ok((exec, rewritten))
}

/// Stages each outermost seeded random call inside `exprs` into a `SeededRandomExec` below the
/// current operator (`Call` scope for `Sort`, `Aggregate`, `Repartition`, `Window`, `Generate`).
pub(crate) fn stage_seeded_random_calls(
    input: Arc<dyn ExecutionPlan>,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
) -> PlanBackendResult<StagedPlanExprs> {
    let input_schema = input.schema();
    if !exprs
        .iter()
        .any(|e| contains_seeded_random_call(e, input_schema.as_ref()))
    {
        return Ok((input, exprs));
    }

    let orig_len = input_schema.fields().len();
    let mut columns: Vec<SeededRandomExprColumn> = Vec::new();
    let mut extra_fields: Vec<Arc<Field>> = Vec::new();
    let mut rewritten = Vec::with_capacity(exprs.len());

    for expr in exprs {
        let replaced = extract_seeded_random_calls_from_expr(
            expr,
            input_schema.as_ref(),
            orig_len,
            &mut columns,
            &mut extra_fields,
        )?;
        rewritten.push(replaced);
    }

    if columns.is_empty() {
        return Ok((input, rewritten));
    }
    let shift = columns.len();
    let rewritten = rewritten
        .into_iter()
        .map(|e| shift_lambda_variables(e, shift))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let pinned = pin_input_sort(input)?;
    let mut all_fields: Vec<Arc<Field>> = input_schema.fields().iter().cloned().collect();
    all_fields.extend(extra_fields);
    let out_schema = Arc::new(Schema::new_with_metadata(
        all_fields,
        input_schema.metadata().clone(),
    ));
    let exec = Arc::new(SeededRandomExec::try_new(pinned, columns, out_schema)?);
    Ok((exec, rewritten))
}

fn shift_lambda_variables(
    expr: Arc<dyn PhysicalExpr>,
    offset: usize,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    if offset == 0 {
        return Ok(expr);
    }
    let transformed = expr.transform_up(|node| {
        if let Some(variable) = node.downcast_ref::<LambdaVariable>() {
            Ok(Transformed::yes(Arc::new(LambdaVariable::new(
                variable.index() + offset,
                Arc::clone(variable.field()),
            )) as Arc<dyn PhysicalExpr>))
        } else {
            Ok(Transformed::no(node))
        }
    })?;
    Ok(transformed.data)
}

/// Rewrites `coalesce(a0, a1, ..., an)` containing seeded random calls into a lazy `CaseExpr`
/// when earlier arguments are non-volatile so `SeededRandomExec` advances generators only for rows
/// that actually evaluate them.
fn rewrite_coalesce_to_case(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        let Some(call) = node.downcast_ref::<ScalarFunctionExpr>() else {
            return Ok(Transformed::no(node));
        };
        if !call.fun().inner().is::<CoalesceFunc>() || call.args().len() < 2 {
            return Ok(Transformed::no(node));
        }
        let args = call.args();
        let has_seeded = args.iter().any(|a| contains_seeded_random_call(a, schema));
        if !has_seeded {
            return Ok(Transformed::no(node));
        }
        let prefix_safe = args[..args.len() - 1]
            .iter()
            .all(|a| !contains_volatile_or_lambda(a) && !contains_seeded_random_call(a, schema));
        if !prefix_safe {
            return Ok(Transformed::no(node));
        }
        let when_then: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = args[..args.len() - 1]
            .iter()
            .map(|a| {
                let cond: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::clone(a)));
                (cond, Arc::clone(a))
            })
            .collect();
        let else_expression = Some(Arc::clone(&args[args.len() - 1]));
        let case_expr = CaseExpr::try_new(None, when_then, else_expression)?;
        Ok(Transformed::yes(
            Arc::new(case_expr) as Arc<dyn PhysicalExpr>
        ))
    })?;
    Ok(transformed.data)
}

fn extract_seeded_random_calls_from_expr(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    orig_len: usize,
    columns: &mut Vec<SeededRandomExprColumn>,
    extra_fields: &mut Vec<Arc<Field>>,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_down(|node| {
        if node.downcast_ref::<HigherOrderFunctionExpr>().is_some() {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        if is_reproducible_seeded_random_call(&node, schema)
            && can_evaluate_whole_expr_in_seeded_random(&node)
        {
            let col_idx = orig_len + columns.len();
            let col_name = format!("__sail_seeded_rand_{col_idx}");
            let field = node.return_field(schema)?;
            extra_fields.push(Arc::new(field.as_ref().clone().with_name(col_name.clone())));
            columns.push(SeededRandomExprColumn {
                name: col_name.clone(),
                expr: node,
                seed: PartitionSeed::Offset,
            });
            return Ok(Transformed::new(
                Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>,
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}
