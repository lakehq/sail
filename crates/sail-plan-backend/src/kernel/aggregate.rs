// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::{Column, Literal};
use sail_plan_core::graph::{Aggregate, Deferred, ExpressionKind, GroupingSetExpr, PlanGraph};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{AggregateFunctionKernelContext, FunctionKernels};

enum AggOutputSlot {
    Aggregate {
        agg_col_idx: usize,
        post_expr: Option<Arc<dyn PhysicalExpr>>,
    },
    Constant(Arc<dyn PhysicalExpr>),
}

/// Builds an `AggregateExec` (with optional post-projection for naming/post-expr/grouping visibility).
pub fn build_aggregate_execution_plan(
    graph: &PlanGraph,
    agg: &Aggregate,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let (group_expr, groups) = build_group_by(
        graph,
        &agg.grouping,
        expected_schema,
        agg.with_grouping_expressions,
        &input_schema,
        kernels,
    )?;
    let num_groups = group_expr.len();
    let has_grouping_sets = groups.len() > 1;
    let group_by = PhysicalGroupBy::new(group_expr, Vec::new(), groups, has_grouping_sets);

    let mut aggr_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut filter_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut output_slots = Vec::with_capacity(agg.aggregates.len());

    let session_timezone = graph.context().semantic.session_timezone.clone();

    for (idx, &expr_id) in agg.aggregates.iter().enumerate() {
        let expr_node = graph.expression(expr_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid aggregate expression id {}", expr_id.0))
        })?;
        let ExpressionKind::FunctionCall(call) = &expr_node.kind else {
            return Err(PlanBackendError::Admission(format!(
                "expected aggregate function call at index {idx}"
            )));
        };
        let Deferred::Ready(function_id) = call.function else {
            return Err(PlanBackendError::Admission(
                "unresolved aggregate function".to_string(),
            ));
        };
        let definition = graph.resources().function(function_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
        })?;
        let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
        let Deferred::Ready(return_field) = &expr_node.field else {
            return Err(PlanBackendError::Admission(
                "missing ready field on aggregate expression".to_string(),
            ));
        };
        let out_slot = (if agg.with_grouping_expressions {
            num_groups
        } else {
            0
        }) + idx;
        let agg_internal_name = expected_schema
            .fields()
            .get(out_slot)
            .map(|f| f.name().clone())
            .unwrap_or_else(|| format!("__agg_{idx}"));
        let return_field = Arc::new(
            field_to_arrow(graph.symbols(), graph.data_types(), return_field)?
                .with_name(agg_internal_name),
        );
        let argument_expressions = call
            .arguments
            .iter()
            .map(|a| build_physical_expression(graph, a.expression, &input_schema, kernels))
            .collect::<PlanBackendResult<Vec<_>>>()?;
        let mut argument_fields = Vec::with_capacity(call.arguments.len());
        let mut argument_constants = Vec::with_capacity(call.arguments.len());
        let mut argument_names = Vec::with_capacity(call.arguments.len());
        for a in &call.arguments {
            let arg_node = graph.expression(a.expression).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid arg expr {}", a.expression.0))
            })?;
            let Deferred::Ready(f) = &arg_node.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on aggregate argument".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), f)?;
            argument_names.push(arrow_field.name().clone());
            argument_fields.push(Arc::new(arrow_field));
            let constant = match &arg_node.kind {
                ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                _ => None,
            };
            argument_constants.push(constant);
        }
        let filter = call
            .filter
            .map(|f| build_physical_expression(graph, f, &input_schema, kernels))
            .transpose()?;
        let order_by = build_physical_sort_exprs(graph, &call.order_by, &input_schema, kernels)?;
        let ctx = AggregateFunctionKernelContext {
            input_schema: Arc::clone(&input_schema),
            argument_expressions,
            argument_fields,
            argument_constants,
            argument_names,
            return_field,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            filter,
            order_by,
            ansi_mode: graph.context().semantic.ansi_mode,
            session_timezone: session_timezone.clone(),
        };
        let kernel = kernels.build_aggregate_kernel(
            &primitive_name,
            definition.primitive.version,
            definition,
            &ctx,
        )?;
        match kernel.aggregate {
            Some(aggregate) => {
                let agg_col_idx = num_groups + aggr_exprs.len();
                aggr_exprs.push(aggregate);
                filter_exprs.push(kernel.filter);
                output_slots.push(AggOutputSlot::Aggregate {
                    agg_col_idx,
                    post_expr: kernel.post_expr,
                });
            }
            None => {
                output_slots.push(AggOutputSlot::Constant(
                    kernel
                        .post_expr
                        .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Null))),
                ));
            }
        }
    }

    // Ensure global aggregates with only constant-folded outputs still emit one row.
    if aggr_exprs.is_empty() && num_groups == 0 {
        let dummy = AggregateExprBuilder::new(
            datafusion::functions_aggregate::count::count_udaf(),
            vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
        )
        .schema(Arc::clone(&input_schema))
        .alias("__dummy_count")
        .build()?;
        aggr_exprs.push(Arc::new(dummy));
        filter_exprs.push(None);
    }

    let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        group_by,
        aggr_exprs,
        filter_exprs,
        input,
        input_schema,
    )?);

    // Project to exact expected schema (handling `!with_grouping_expressions`, naming, and post-expr).
    let agg_schema = agg_exec.schema();
    let mut proj_exprs = Vec::with_capacity(expected_schema.fields().len());
    let mut out_i = 0usize;
    if agg.with_grouping_expressions {
        for g in 0..num_groups {
            let expected_field = expected_schema.field(out_i);
            let src_field = agg_schema.field(g);
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), g));
            proj_exprs.push(ProjectionExpr::new(col, expected_field.name().clone()));
            out_i += 1;
        }
    }
    for slot in output_slots {
        let expected_field = expected_schema.field(out_i);
        let phys = match slot {
            AggOutputSlot::Aggregate {
                agg_col_idx,
                post_expr,
            } => {
                let src_field = agg_schema.field(agg_col_idx);
                let col: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(src_field.name(), agg_col_idx));
                match post_expr {
                    Some(post) => substitute_slot_column(post, &col)?,
                    None => col,
                }
            }
            AggOutputSlot::Constant(expr) => expr,
        };
        proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
        out_i += 1;
    }
    let proj = ProjectionExec::try_new_with_schema_metadata(proj_exprs, agg_exec, expected_schema)?;
    Ok(Arc::new(proj))
}

fn substitute_slot_column(
    expr: Arc<dyn PhysicalExpr>,
    replacement: &Arc<dyn PhysicalExpr>,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if let Some(col) = node.downcast_ref::<Column>()
            && col.index() == 0
            && col.name() == "__agg_result"
        {
            return Ok(Transformed::yes(Arc::clone(replacement)));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}

type GroupBySpecs = (Vec<(Arc<dyn PhysicalExpr>, String)>, Vec<Vec<bool>>);

fn build_group_by(
    graph: &PlanGraph,
    grouping: &[sail_plan_core::graph::ExpressionId],
    expected_schema: &arrow_schema::Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<GroupBySpecs> {
    let mut group_exprs = Vec::new();
    let mut grouping_sets_masks: Option<Vec<Vec<bool>>> = None;

    for (i, &expr_id) in grouping.iter().enumerate() {
        let expr_node = graph.expression(expr_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid grouping expr {}", expr_id.0))
        })?;
        match &expr_node.kind {
            ExpressionKind::GroupingSet(gs) => {
                let (exprs, masks) = expand_grouping_set(
                    graph,
                    gs,
                    expected_schema,
                    with_grouping_expressions,
                    input_schema,
                    kernels,
                )?;
                group_exprs = exprs;
                grouping_sets_masks = Some(masks);
            }
            _ => {
                let phys = build_physical_expression(graph, expr_id, input_schema, kernels)?;
                let name = if with_grouping_expressions {
                    expected_schema
                        .fields()
                        .get(i)
                        .map(|f| f.name().clone())
                        .unwrap_or_else(|| format!("__group_{i}"))
                } else {
                    format!("__group_{i}")
                };
                group_exprs.push((phys, name));
            }
        }
    }

    let groups = grouping_sets_masks.unwrap_or_else(|| vec![vec![false; group_exprs.len()]]);
    Ok((group_exprs, groups))
}

fn expand_grouping_set(
    graph: &PlanGraph,
    gs: &GroupingSetExpr,
    expected_schema: &arrow_schema::Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<GroupBySpecs> {
    match gs {
        GroupingSetExpr::Rollup(items) => {
            let exprs = build_named_group_list(
                graph,
                items,
                expected_schema,
                with_grouping_expressions,
                input_schema,
                kernels,
            )?;
            let n = exprs.len();
            let mut masks = Vec::with_capacity(n + 1);
            for k in (0..=n).rev() {
                let mut mask = vec![true; n];
                for m in mask.iter_mut().take(k) {
                    *m = false;
                }
                masks.push(mask);
            }
            Ok((exprs, masks))
        }
        GroupingSetExpr::Cube(items) => {
            let exprs = build_named_group_list(
                graph,
                items,
                expected_schema,
                with_grouping_expressions,
                input_schema,
                kernels,
            )?;
            let n = exprs.len();
            let total = 1usize << n;
            let mut masks = Vec::with_capacity(total);
            for bits in 0..total {
                let mut mask = Vec::with_capacity(n);
                for bit in 0..n {
                    mask.push(((bits >> bit) & 1) == 1);
                }
                masks.push(mask);
            }
            Ok((exprs, masks))
        }
        GroupingSetExpr::GroupingSets(sets) => {
            let mut unique_ids = Vec::new();
            for set in sets {
                for &id in set {
                    if !unique_ids.contains(&id) {
                        unique_ids.push(id);
                    }
                }
            }
            let exprs = build_named_group_list(
                graph,
                &unique_ids,
                expected_schema,
                with_grouping_expressions,
                input_schema,
                kernels,
            )?;
            let mut masks = Vec::with_capacity(sets.len());
            for set in sets {
                let mut mask = vec![true; unique_ids.len()];
                for &id in set {
                    if let Some(pos) = unique_ids.iter().position(|&x| x == id) {
                        mask[pos] = false;
                    }
                }
                masks.push(mask);
            }
            Ok((exprs, masks))
        }
    }
}

fn build_named_group_list(
    graph: &PlanGraph,
    ids: &[sail_plan_core::graph::ExpressionId],
    expected_schema: &arrow_schema::Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Vec<(Arc<dyn PhysicalExpr>, String)>> {
    ids.iter()
        .enumerate()
        .map(|(i, &id)| {
            let phys = build_physical_expression(graph, id, input_schema, kernels)?;
            let name = if with_grouping_expressions {
                expected_schema
                    .fields()
                    .get(i)
                    .map(|f| f.name().clone())
                    .unwrap_or_else(|| format!("__group_{i}"))
            } else {
                format!("__group_{i}")
            };
            Ok((phys, name))
        })
        .collect()
}
