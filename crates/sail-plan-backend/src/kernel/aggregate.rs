// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ListArray, new_empty_array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::ScalarValue;
use datafusion_expr::ScalarUDF;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_plan_core::graph::{Aggregate, Deferred, ExpressionKind, GroupingSetExpr, PlanGraph};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{AggregateFunctionKernelContext, FunctionKernels};

/// Builds an `AggregateExec` (with optional post-projection for naming/coalesce/grouping visibility).
pub fn build_aggregate_execution_plan(
    graph: &PlanGraph,
    agg: &Aggregate,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let (group_expr, groups) = build_group_by(graph, &agg.grouping, &input_schema, kernels)?;
    let num_groups = group_expr.len();
    let has_grouping_sets = groups.len() > 1;
    let group_by = PhysicalGroupBy::new(group_expr, Vec::new(), groups, has_grouping_sets);

    let mut aggr_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut filter_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut coalesce_empty_lists = Vec::with_capacity(agg.aggregates.len());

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
        let return_field = Arc::new(field_to_arrow(
            graph.symbols(),
            graph.data_types(),
            return_field,
        )?);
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
        aggr_exprs.push(kernel.aggregate);
        filter_exprs.push(kernel.filter);
        coalesce_empty_lists.push(kernel.coalesce_empty_list);
    }

    let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        group_by,
        aggr_exprs,
        filter_exprs,
        input,
        input_schema,
    )?);

    // Project to exact expected schema (handling `!with_grouping_expressions`, naming, and empty list coalescing).
    let agg_schema = agg_exec.schema();
    let agg_offset = if agg.with_grouping_expressions {
        0
    } else {
        num_groups
    };
    let mut proj_exprs = Vec::with_capacity(expected_schema.fields().len());
    for (out_i, expected_field) in expected_schema.fields().iter().enumerate() {
        let src_idx = agg_offset + out_i;
        let src_field = agg_schema.field(src_idx);
        let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), src_idx));
        let phys = if src_idx >= num_groups {
            let agg_idx = src_idx - num_groups;
            if let Some(Some(elem_field)) = coalesce_empty_lists.get(agg_idx) {
                let item_field = Arc::new(arrow_schema::Field::new(
                    arrow_schema::Field::LIST_FIELD_DEFAULT_NAME,
                    elem_field.data_type().clone(),
                    true,
                ));
                let empty_list = ScalarValue::List(Arc::new(ListArray::try_new(
                    item_field,
                    OffsetBuffer::from_lengths([0]),
                    new_empty_array(elem_field.data_type()),
                    None,
                )?));
                let udf = Arc::new(ScalarUDF::from(CoalesceFunc::new()));
                Arc::new(ScalarFunctionExpr::new(
                    "coalesce",
                    udf,
                    vec![col, Arc::new(Literal::new(empty_list))],
                    Arc::clone(expected_field),
                    Arc::new(datafusion::config::ConfigOptions::default()),
                ))
            } else {
                col
            }
        } else {
            col
        };
        proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
    }
    let proj = ProjectionExec::try_new_with_schema_metadata(proj_exprs, agg_exec, expected_schema)?;
    Ok(Arc::new(proj))
}

type GroupBySpecs = (Vec<(Arc<dyn PhysicalExpr>, String)>, Vec<Vec<bool>>);

fn build_group_by(
    graph: &PlanGraph,
    grouping: &[sail_plan_core::graph::ExpressionId],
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
                let (exprs, masks) = expand_grouping_set(graph, gs, input_schema, kernels)?;
                group_exprs = exprs;
                grouping_sets_masks = Some(masks);
            }
            _ => {
                let phys = build_physical_expression(graph, expr_id, input_schema, kernels)?;
                let name = expr_node
                    .field
                    .as_ready()
                    .and_then(|f| graph.symbols().get(f.name))
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("group_{i}"));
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
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<GroupBySpecs> {
    match gs {
        GroupingSetExpr::Rollup(items) => {
            let exprs = build_named_group_list(graph, items, input_schema, kernels)?;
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
            let exprs = build_named_group_list(graph, items, input_schema, kernels)?;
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
            let exprs = build_named_group_list(graph, &unique_ids, input_schema, kernels)?;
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
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Vec<(Arc<dyn PhysicalExpr>, String)>> {
    ids.iter()
        .enumerate()
        .map(|(i, &id)| {
            let phys = build_physical_expression(graph, id, input_schema, kernels)?;
            let name = graph
                .expression(id)
                .and_then(|e| e.field.as_ready())
                .and_then(|f| graph.symbols().get(f.name))
                .map(str::to_owned)
                .unwrap_or_else(|| format!("group_{i}"));
            Ok((phys, name))
        })
        .collect()
}
