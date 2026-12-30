// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result};
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, Filter, LogicalPlan, LogicalPlanBuilder};
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_function::scalar::conversion::spark_cast::SparkCast;

use crate::scalar_subquery_domain::correlated_equality_key;

/// Computes the [`SparkCast`] keys of correlated equalities as columns below their filters.
///
/// Decorrelation pulls an equality above an aggregate only for a column or a plain cast of one.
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
        plan.transform_down_with_subqueries(|plan| match plan {
            LogicalPlan::Filter(filter) if filter.predicate.contains_outer() => {
                project_keys(filter, config)
            }
            plan => Ok(Transformed::no(plan)),
        })
    }
}

fn project_keys(filter: Filter, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
    let (correlated, uncorrelated): (Vec<_>, Vec<_>) =
        split_conjunction_owned(filter.predicate.clone())
            .into_iter()
            .partition(Expr::contains_outer);
    let mut keys = vec![];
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
                    if !filter
                        .input
                        .schema()
                        .fields()
                        .iter()
                        .any(|field| field.name() == &name)
                    {
                        break name;
                    }
                };
                keys.push(side.alias(&name));
                Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                    name,
                ))))
            })?;
            Ok(predicate.data)
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(correlated) = conjunction(correlated).filter(|_| !keys.is_empty()) else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    let columns = filter.input.schema().columns();
    let columns = columns.into_iter().map(Expr::Column).collect::<Vec<_>>();
    let mut input = LogicalPlanBuilder::from(Arc::unwrap_or_clone(filter.input));
    // An ANSI cast must not fail for the rows that the other predicates remove.
    if let Some(uncorrelated) = conjunction(uncorrelated) {
        input = input.filter(uncorrelated)?;
    }
    input
        .project(columns.iter().cloned().chain(keys))?
        .filter(correlated)?
        .project(columns)?
        .build()
        .map(Transformed::yes)
}

fn is_spark_cast(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(function) if function.func.inner().is::<SparkCast>())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{ScalarUDF, col, out_ref_col};

    use super::*;

    #[test]
    fn key_name_skips_input_columns() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("b", DataType::Int64, true),
            Field::new("__sail_correlation_key_1", DataType::Int64, true),
        ]);
        let key = ScalarUDF::from(SparkCast::new(DataType::Int32, false)).call(vec![col("i.b")]);
        let plan = table_scan(Some("i"), &schema, None)?
            .filter(key.eq(out_ref_col(DataType::Int32, "o.k")))?
            .build()?;
        let result = ProjectSparkCastKeys.rewrite(plan.clone(), &OptimizerContext::new())?;
        assert!(result.transformed);
        assert_eq!(result.data.schema(), plan.schema());
        Ok(())
    }
}
