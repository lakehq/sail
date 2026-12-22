// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::relation::Filter;

use crate::error::PlanBackendResult;
use crate::kernel::expression::build_physical_expression;
use crate::registry::FunctionKernels;

/// Builds a `FilterExec` from a bound `Filter` relation.
pub fn build_filter_execution_plan(
    graph: &PlanGraph,
    filter: &Filter,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let predicate = build_physical_expression(graph, filter.predicate, &input_schema, kernels)?;
    Ok(Arc::new(FilterExec::try_new(predicate, input)?))
}
