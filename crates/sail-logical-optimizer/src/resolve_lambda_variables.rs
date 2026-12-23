// SPDX-License-Identifier: Apache-2.0

use datafusion::optimizer::{AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::LogicalPlan;
use datafusion_expr::utils::merge_schema;

/// Resolves lambda variable fields in all expressions of the plan.
///
/// This differs from [`LogicalPlan::resolve_lambda_variables`] for table scans. A scan has
/// no inputs, so the filters pushed into it are resolved against the source schema.
fn resolve_lambda_variables(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    plan.transform_with_subqueries(|plan| {
        let schema = match &plan {
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            _ => merge_schema(&plan.inputs()),
        };
        plan.map_expressions(|expr| expr.resolve_lambda_variables(&schema))
    })
}

#[derive(Debug, Default)]
pub struct ResolveLambdaVariables;

impl AnalyzerRule for ResolveLambdaVariables {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(resolve_lambda_variables(plan)?.data)
    }

    fn name(&self) -> &str {
        "resolve_lambda_variables"
    }
}

/// Re-resolves lambda variable fields after the other optimizer rules have run.
///
/// Rules such as constant folding can change the type or nullability of a
/// higher-order function's value arguments (e.g. an array literal whose element
/// field becomes non-nullable once folded into a literal), leaving the lambda
/// variable fields resolved during logical planning stale. The physical planner
/// compares those fields against the planning schema with strict equality, so
/// they are refreshed here.
impl OptimizerRule for ResolveLambdaVariables {
    fn name(&self) -> &str {
        "resolve_lambda_variables"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        resolve_lambda_variables(plan)
    }
}
