// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, Filter, LogicalPlan, LogicalPlanBuilder, Projection};
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_function::scalar::conversion::spark_cast::SparkCast;

use crate::scalar_subquery_domain::correlated_equality_key;
use crate::scalar_subquery_keys::reserve_key_names;

/// Computes the [`SparkCast`] keys of correlated `LATERAL` aggregates as columns.
///
/// `NormalizePredicateSubqueryKeys` and `NormalizeScalarSubqueryKeys` handle the other subqueries.
#[derive(Debug)]
pub struct ProjectSparkCastKeys;

impl OptimizerRule for ProjectSparkCastKeys {
    fn name(&self) -> &str {
        "project_spark_cast_keys"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut reserved = BTreeSet::new();
        plan.apply(|node| {
            reserve_key_names(&mut reserved, node.schema());
            Ok(TreeNodeRecursion::Continue)
        })?;
        project_cast_keys(plan, config, &reserved)
    }
}

/// Computes the [`SparkCast`] keys that were not lifted to the aggregate above their filter.
///
/// Decorrelation pulls an equality above an aggregate only for a column or a plain cast of one.
/// Prefer lifting: a key computed here can fail for rows that a join above the filter removes.
/// `reserved` has the names in the plan that a generated key name could collide with.
pub(crate) fn project_cast_keys(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    reserved: &BTreeSet<String>,
) -> Result<Transformed<LogicalPlan>> {
    let mut keys = BTreeSet::new();
    plan.transform_down(|plan| match plan {
        LogicalPlan::Aggregate(ref aggregate) if !aggregate.aggr_expr.is_empty() => {
            plan.map_children(|input| project_below(input, config, reserved, &mut keys))
        }
        plan => Ok(Transformed::no(plan)),
    })
}

/// Computes the keys at the filters and carries them up to the aggregate.
///
/// Decorrelation adds a missing key to a projection, but DataFusion 56 does not update the schema
/// of a join above it. Fixed for DataFusion 57 in <https://github.com/apache/datafusion/pull/27783>.
/// TODO: Leave the keys to decorrelation after the upgrade.
fn project_below(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    reserved: &BTreeSet<String>,
    keys: &mut BTreeSet<String>,
) -> Result<Transformed<LogicalPlan>> {
    let mut plan = plan.map_children(|input| project_below(input, config, reserved, keys))?;
    if plan.transformed {
        plan = plan.map_data(|plan| match plan {
            LogicalPlan::Projection(mut projection) => {
                let columns = projection.input.schema().columns().into_iter();
                projection.expr.extend(
                    columns
                        .filter(|column| keys.contains(&column.name))
                        .map(Expr::Column),
                );
                Projection::try_new(projection.expr, projection.input).map(LogicalPlan::Projection)
            }
            plan => plan.recompute_schema(),
        })?;
    }
    plan.transform_data(|plan| match plan {
        LogicalPlan::Filter(filter) if filter.predicate.contains_outer() => {
            project_keys(filter, config, reserved, keys)
        }
        plan => Ok(Transformed::no(plan)),
    })
}

fn project_keys(
    filter: Filter,
    config: &dyn OptimizerConfig,
    reserved: &BTreeSet<String>,
    keys: &mut BTreeSet<String>,
) -> Result<Transformed<LogicalPlan>> {
    let (correlated, uncorrelated): (Vec<_>, Vec<_>) =
        split_conjunction_owned(filter.predicate.clone())
            .into_iter()
            .partition(Expr::contains_outer);
    let mut casts = vec![];
    let correlated = correlated
        .into_iter()
        .map(|predicate| {
            if correlated_equality_key(&predicate, true).is_none() {
                return Ok(predicate);
            }
            let predicate = predicate.map_children(|side| {
                if !is_spark_cast(&side) || side.contains_outer() {
                    return Ok(Transformed::no(side));
                }
                let name = loop {
                    let name = config
                        .alias_generator()
                        .next(OPTIMIZER_CORRELATION_KEY_PREFIX);
                    if !reserved.contains(&name) {
                        break name;
                    }
                };
                keys.insert(name.clone());
                casts.push(side.alias(&name));
                Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                    name,
                ))))
            })?;
            Ok(predicate.data)
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(correlated) = conjunction(correlated).filter(|_| !casts.is_empty()) else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    let columns = filter.input.schema().columns();
    let columns = columns.into_iter().map(Expr::Column);
    let mut input = LogicalPlanBuilder::from(Arc::unwrap_or_clone(filter.input));
    // An ANSI cast must not fail for the rows that the other predicates remove.
    if let Some(uncorrelated) = conjunction(uncorrelated) {
        input = input.filter(uncorrelated)?;
    }
    input
        .project(columns.chain(casts))?
        .filter(correlated)?
        .build()
        .map(Transformed::yes)
}

fn is_spark_cast(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(function) if function.func.inner().is::<SparkCast>())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion::optimizer::OptimizerContext;
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{ScalarUDF, col, lit, out_ref_col};

    use super::*;

    #[test]
    fn key_name_skips_names_in_the_subquery() -> Result<()> {
        let filter = |name: &str| {
            let schema = Schema::new(vec![
                Field::new("b", DataType::Int64, true),
                Field::new(name, DataType::Int64, true),
            ]);
            let key = ScalarUDF::from(SparkCast::new(DataType::Int32, false));
            table_scan(Some("i"), &schema, None)?.filter(
                key.call(vec![col("i.b")])
                    .eq(out_ref_col(DataType::Int32, "o.k")),
            )
        };
        let used = "__sail_correlation_key_1";
        let in_input = filter(used)?;
        let in_projection_above = filter("v")?.project(vec![lit(5).alias(used)])?;
        for input in [in_input, in_projection_above] {
            let plan = input
                .aggregate(Vec::<Expr>::new(), vec![count(lit(1))])?
                .build()?;
            let result = ProjectSparkCastKeys.rewrite(plan, &OptimizerContext::new())?;
            let columns = result.data.inputs()[0].schema().columns();
            assert!(columns.contains(&Column::from_name("__sail_correlation_key_2")));
        }
        Ok(())
    }
}
