// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use sail_plan_core::graph::{Filter, PlanGraph};

use crate::error::PlanBackendResult;
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_expressions;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `FilterExec` from a bound `Filter` relation.
pub fn build_filter_execution_plan(
    graph: &PlanGraph,
    filter: &Filter,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let orig_len = input_schema.fields().len();
    let predicate = build_physical_expression(
        graph,
        filter.predicate,
        &input_schema,
        kernels,
        bound_functions,
    )?;
    let (input, rewritten) = extract_async_exprs(input, vec![predicate])?;
    let (input, rewritten) = stage_input_file_metadata(input, rewritten)?;
    let (input, mut rewritten) = stage_seeded_random_expressions(input, rewritten)?;
    let predicate = rewritten.remove(0);
    let filter_exec = FilterExec::try_new(predicate, input)?;
    if filter_exec.schema().fields().len() > orig_len {
        let proj_exprs: Vec<_> = (0..orig_len)
            .map(|i| {
                let name = input_schema.field(i).name().clone();
                datafusion::physical_plan::projection::ProjectionExpr::new(
                    Arc::new(datafusion_physical_expr::expressions::Column::new(&name, i)),
                    name,
                )
            })
            .collect();
        return Ok(Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                proj_exprs,
                Arc::new(filter_exec),
            )?,
        ));
    }
    Ok(Arc::new(filter_exec))
}
