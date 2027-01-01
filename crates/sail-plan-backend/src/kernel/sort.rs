// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::arrow::compute::SortOptions;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use sail_physical_plan::tail::TailExec;
use sail_plan_core::graph::{Limit, PlanGraph, Sort, SortOrderExpression, Tail};

use crate::error::PlanBackendResult;
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::random::stage_seeded_random_calls;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `SortExec` (global or partition-local).
pub fn build_sort_execution_plan(
    graph: &PlanGraph,
    sort: &Sort,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let orig_len = input_schema.fields().len();
    let exprs =
        build_physical_sort_exprs(graph, &sort.order, &input_schema, kernels, bound_functions)?;
    if exprs.is_empty() {
        return Ok(input);
    }
    let raw_exprs: Vec<_> = exprs.iter().map(|e| Arc::clone(&e.expr)).collect();
    let options: Vec<_> = exprs.iter().map(|e| e.options).collect();
    let (input, rewritten) = extract_async_exprs(input, raw_exprs)?;
    let (input, rewritten) = stage_input_file_metadata(input, rewritten)?;
    let (input, rewritten) = stage_seeded_random_calls(input, rewritten)?;
    let needs_trim = input.schema().fields().len() > orig_len;
    let sort_exprs: Vec<PhysicalSortExpr> = rewritten
        .into_iter()
        .zip(options)
        .map(|(expr, options)| PhysicalSortExpr { expr, options })
        .collect();
    let Some(lex) = LexOrdering::new(sort_exprs) else {
        return Ok(input);
    };
    let satisfied = input
        .equivalence_properties()
        .ordering_satisfy(lex.clone())?;
    let mut exec: Arc<dyn ExecutionPlan> = if satisfied {
        if sort.is_global && input.output_partitioning().partition_count() > 1 {
            Arc::new(
                datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec::new(
                    lex, input,
                )
                .with_fetch(sort.fetch.map(|n| n as usize)),
            )
        } else if let Some(fetch) = sort.fetch {
            if input.output_partitioning().partition_count() > 1 {
                Arc::new(LocalLimitExec::new(input, fetch as usize))
            } else {
                Arc::new(GlobalLimitExec::new(input, 0, Some(fetch as usize)))
            }
        } else {
            input
        }
    } else {
        let input = if sort.is_global && input.output_partitioning().partition_count() > 1 {
            Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
        } else {
            input
        };
        Arc::new(
            SortExec::new(lex, input)
                .with_preserve_partitioning(!sort.is_global)
                .with_fetch(sort.fetch.map(|n| n as usize)),
        )
    };
    if needs_trim {
        let proj_exprs: Vec<_> = (0..orig_len)
            .map(|i| {
                let name = input_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        exec = Arc::new(ProjectionExec::try_new(proj_exprs, exec)?);
    }
    Ok(exec)
}

/// Pushes a `fetch` bound down through transparent projections into a `FilterExec` so the filter
/// stops pulling batches once enough rows satisfy the predicate.
fn push_fetch_into_filter(
    plan: Arc<dyn ExecutionPlan>,
    fetch: usize,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::projection::ProjectionExec;

    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let next_fetch = match filter.fetch() {
            Some(existing) => existing.min(fetch),
            None => fetch,
        };
        if let Some(updated) = filter.with_fetch(Some(next_fetch)) {
            return Ok(updated);
        }
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
        let updated_child = push_fetch_into_filter(Arc::clone(proj.input()), fetch)?;
        if !Arc::ptr_eq(&updated_child, proj.input()) {
            return Ok(datafusion::physical_plan::replace_children_if_necessary(
                plan,
                vec![updated_child],
            )?);
        }
    }
    Ok(plan)
}

/// Builds a `GlobalLimitExec`.
pub fn build_limit_execution_plan(
    limit: &Limit,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let skip = limit.resolved_skip.unwrap_or(0) as usize;
    let fetch = limit.resolved_fetch.map(|n| n as usize);
    let input = if let Some(f) = fetch {
        let total = skip.saturating_add(f);
        push_fetch_into_filter(input, total)?
    } else {
        input
    };
    let coalesced: Arc<dyn ExecutionPlan> = if input.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(input))
    } else {
        input
    };
    Ok(Arc::new(GlobalLimitExec::new(coalesced, skip, fetch)))
}

/// Builds a `TailExec`.
pub fn build_tail_execution_plan(
    tail: &Tail,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let fetch = tail.resolved_limit.unwrap_or(0) as usize;
    if fetch == 0 {
        return Ok(Arc::new(EmptyExec::new(input.schema())));
    }
    let input: Arc<dyn ExecutionPlan> = if input.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(input))
    } else {
        input
    };
    Ok(Arc::new(TailExec::new(input, fetch)))
}

pub fn build_physical_sort_exprs(
    graph: &PlanGraph,
    orders: &[SortOrderExpression],
    input_schema: &Arc<Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Vec<PhysicalSortExpr>> {
    orders
        .iter()
        .map(|order| {
            let expr = build_physical_expression(
                graph,
                order.expression,
                input_schema,
                kernels,
                bound_functions,
            )?;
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
