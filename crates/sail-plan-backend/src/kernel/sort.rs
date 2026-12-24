// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use sail_physical_plan::tail::TailExec;
use sail_plan_core::graph::{Limit, PlanGraph, Sort, SortOrderExpr, Tail};

use crate::error::PlanBackendResult;
use crate::kernel::expression::build_physical_expression;
use crate::registry::FunctionKernels;

pub fn build_physical_sort_exprs(
    graph: &PlanGraph,
    orders: &[SortOrderExpr],
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Vec<PhysicalSortExpr>> {
    orders
        .iter()
        .map(|order| {
            let expr = build_physical_expression(graph, order.expression, input_schema, kernels)?;
            Ok(PhysicalSortExpr {
                expr,
                options: SortOptions {
                    descending: !order.ascending,
                    nulls_first: order.nulls_first,
                },
            })
        })
        .collect()
}

/// Builds a `SortExec` (global or partition-local).
pub fn build_sort_execution_plan(
    graph: &PlanGraph,
    sort: &Sort,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let exprs = build_physical_sort_exprs(graph, &sort.order, &input_schema, kernels)?;
    let Some(lex) = LexOrdering::new(exprs) else {
        return Ok(input);
    };
    let input = if sort.is_global {
        Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
    } else {
        input
    };
    let exec = SortExec::new(lex, input)
        .with_preserve_partitioning(!sort.is_global)
        .with_fetch(sort.fetch.map(|n| n as usize));
    Ok(Arc::new(exec))
}

/// Builds a `GlobalLimitExec`.
pub fn build_limit_execution_plan(
    limit: &Limit,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let skip = limit.resolved_skip.unwrap_or(0) as usize;
    let fetch = limit.resolved_fetch.map(|n| n as usize);
    let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(input));
    Ok(Arc::new(GlobalLimitExec::new(coalesced, skip, fetch)))
}

/// Builds a `TailExec`.
pub fn build_tail_execution_plan(
    tail: &Tail,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let fetch = tail.resolved_limit.unwrap_or(0) as usize;
    let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(input));
    Ok(Arc::new(TailExec::new(coalesced, fetch)))
}
