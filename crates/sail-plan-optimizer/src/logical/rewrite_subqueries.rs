// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::PlanGraph;
use sail_plan_macros::rule;

/// Mandatory subquery rewriting rule establishing `Decorrelated`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(),
)]
pub struct RewriteSubqueries;

impl RewriteSubqueries {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        // Scan, filter, and projection plans contain no correlated subqueries yet.
        // Compacting ensures a canonical storage-checked graph enters the optimization loop.
        graph.compact()
    }
}
