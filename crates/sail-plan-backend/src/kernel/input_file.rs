// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_expr::expressions::{Column, LambdaVariable};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::tree_node::{Transformed, TreeNode};
use sail_common_datafusion::input_file::{
    expression_references_input_file_metadata, is_input_file_metadata_function,
};

use crate::error::PlanBackendResult;

type StagedInputFileExprs = (Arc<dyn ExecutionPlan>, Vec<Arc<dyn PhysicalExpr>>);

/// Stages `input_file_name()`, `input_file_block_start()`, and `input_file_block_length()`
/// calls into a `ProjectionExec` directly below non-projection operators (`Aggregate`, `Window`,
/// `Sort`, `Filter`, `Generate`, `Repartition`) so `sail-physical-optimizer` rules
/// (`PushDownInputFileMetadata` and `RewriteInputFileMetadataFallback`) can push them to the
/// file scan or rewrite them to Spark defaults.
pub(crate) fn stage_input_file_metadata(
    input: Arc<dyn ExecutionPlan>,
    mut exprs: Vec<Arc<dyn PhysicalExpr>>,
) -> PlanBackendResult<StagedInputFileExprs> {
    if !exprs.iter().any(expression_references_input_file_metadata) {
        return Ok((input, exprs));
    }

    let input_schema = input.schema();
    let base_len = input_schema.fields().len();
    let mut staged: Vec<(String, Arc<dyn PhysicalExpr>)> = Vec::new();

    for expr in &mut exprs {
        if !expression_references_input_file_metadata(expr) {
            continue;
        }
        let transformed = Arc::clone(expr).transform_up(|node| {
            if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
                && is_input_file_metadata_function(sf.fun())
                && sf.args().is_empty()
            {
                let func_name = sf.fun().name();
                let col_idx = if let Some(existing_pos) = staged.iter().position(|(_, e)| {
                    e.downcast_ref::<ScalarFunctionExpr>()
                        .is_some_and(|prev| prev.fun().name() == func_name)
                }) {
                    base_len + existing_pos
                } else {
                    let pos = base_len + staged.len();
                    let alias = format!("__sail_input_file_meta_{}", staged.len());
                    staged.push((alias, node));
                    pos
                };
                let col_name = staged[col_idx - base_len].0.clone();
                return Ok(Transformed::yes(
                    Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                ));
            }
            Ok(Transformed::no(node))
        })?;
        *expr = transformed.data;
    }

    if staged.is_empty() {
        return Ok((input, exprs));
    }

    let added = staged.len();
    if added > 0 {
        for expr in &mut exprs {
            *expr = shift_lambda_variables(Arc::clone(expr), added)?;
        }
    }

    let mut proj_exprs = Vec::with_capacity(base_len + added);
    for (i, field) in input_schema.fields().iter().enumerate() {
        let name = field.name().clone();
        proj_exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, i)), name));
    }
    for (alias, meta_expr) in staged {
        proj_exprs.push(ProjectionExpr::new(meta_expr, alias));
    }
    let proj = ProjectionExec::try_new(proj_exprs, input)?;
    Ok((Arc::new(proj), exprs))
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
