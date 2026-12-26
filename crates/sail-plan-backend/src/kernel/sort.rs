// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::physical_expr::OrderingRequirements;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion_expr::JoinType;
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::seeded_random::SeededRandomExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_physical_plan::tail::TailExec;
use sail_plan_core::graph::{Limit, PlanGraph, Sort, SortOrderExpr, Tail};

use crate::error::PlanBackendResult;
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_calls;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

pub fn build_physical_sort_exprs(
    graph: &PlanGraph,
    orders: &[SortOrderExpr],
    input_schema: &Arc<arrow_schema::Schema>,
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
    let input = if sort.is_global {
        Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
    } else {
        input
    };
    let mut exec: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(lex, input)
            .with_preserve_partitioning(!sort.is_global)
            .with_fetch(sort.fetch.map(|n| n as usize)),
    );
    if needs_trim {
        let proj_exprs: Vec<_> = (0..orig_len)
            .map(|i| {
                let name = input_schema.field(i).name().clone();
                datafusion::physical_plan::projection::ProjectionExpr::new(
                    Arc::new(datafusion_physical_expr::expressions::Column::new(&name, i)),
                    name,
                )
            })
            .collect();
        exec = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(proj_exprs, exec)?,
        );
    }
    Ok(exec)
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

/// Builds a `TailExec`, pinning any underlying `SortExec` with `OutputRequirementExec` so
/// physical sort elimination does not drop an order-defining sort whose keys were projected away.
pub fn build_tail_execution_plan(
    tail: &Tail,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let fetch = tail.resolved_limit.unwrap_or(0) as usize;
    if fetch == 0 {
        return Ok(Arc::new(EmptyExec::new(input.schema())));
    }
    let pinned = pin_input_sort(input)?;
    Ok(Arc::new(TailExec::new(pinned, fetch)))
}

pub(crate) fn pin_input_sort(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let requirements = OrderingRequirements::from(sort.expr().clone());
        let distribution = sort
            .input_distribution_requirements()
            .into_per_child()
            .swap_remove(0);
        let fetch = sort.fetch();
        return Ok(Arc::new(OutputRequirementExec::new(
            plan,
            Some(requirements),
            distribution,
            fetch,
        )));
    }
    if plan.is::<OutputRequirementExec>() {
        return Ok(plan);
    }
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>()
        && matches!(hj.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
    {
        let children = plan.children();
        if children.len() == 2 {
            let new_left = pin_input_sort(Arc::clone(children[0]))?;
            let right = Arc::clone(children[1]);
            return Ok(plan.replace_children(
                vec![new_left, right],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
    }
    if let Some(nlj) = plan.downcast_ref::<NestedLoopJoinExec>()
        && matches!(nlj.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
    {
        let children = plan.children();
        if children.len() == 2 {
            let new_left = pin_input_sort(Arc::clone(children[0]))?;
            let right = Arc::clone(children[1]);
            return Ok(plan.replace_children(
                vec![new_left, right],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
    }
    let passes_order = plan.is::<ProjectionExec>()
        || plan.is::<FilterExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan.is::<MonotonicIdExec>()
        || plan.is::<SparkPartitionIdExec>()
        || plan.is::<SeededRandomExec>();
    if !passes_order {
        return Ok(plan);
    }
    let children = plan.children();
    if children.len() != 1 {
        return Ok(plan);
    }
    let orig_child = Arc::clone(children[0]);
    let new_child = pin_input_sort(orig_child)?;
    Ok(plan.replace_children(
        vec![new_child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?)
}
