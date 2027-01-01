// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::ScalarUDF;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use sail_function::scalar::mixed_numeric::MixedNumeric;

/// Specializes mixed Float32 + integer/Float64 arithmetic widened to Float64 into fused
/// `mixed_numeric_*` scalar UDF calls without materializing intermediate Float64 casts.
pub(crate) fn specialize_mixed_numeric(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let config = Arc::new(config.clone());
    plan.transform_up(|plan| rewrite_plan(plan, &config))
        .map(|result| result.data)
}

fn same_plan_properties(left: &PlanProperties, right: &PlanProperties) -> bool {
    let same_partitioning = match (&left.partitioning, &right.partitioning) {
        (
            datafusion::physical_plan::Partitioning::UnknownPartitioning(a),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(b),
        ) => a == b,
        (a, b) => a == b,
    };
    same_partitioning
        && left.eq_properties.schema() == right.eq_properties.schema()
        && left
            .eq_properties
            .eq_group()
            .iter()
            .eq(right.eq_properties.eq_group().iter())
        && left.eq_properties.oeq_class() == right.eq_properties.oeq_class()
        && left.eq_properties.constraints() == right.eq_properties.constraints()
        && left.output_ordering() == right.output_ordering()
        && left.emission_type == right.emission_type
        && left.boundedness == right.boundedness
        && left.evaluation_type == right.evaluation_type
        && left.scheduling_type == right.scheduling_type
}

fn rewrite_plan(
    plan: Arc<dyn ExecutionPlan>,
    config: &Arc<ConfigOptions>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let result: Arc<dyn ExecutionPlan> = if let Some(projection) =
        plan.downcast_ref::<ProjectionExec>()
    {
        let schema = projection.input().schema();
        let mut changed = false;
        let expressions = projection
            .expr()
            .iter()
            .map(|value| {
                let result = rewrite_expr(Arc::clone(&value.expr), &schema, config)?;
                changed |= result.transformed;
                Ok(ProjectionExpr::new(result.data, value.alias.clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        Arc::new(ProjectionExec::try_new_with_schema_metadata(
            expressions,
            Arc::clone(projection.input()),
            &projection.schema(),
        )?)
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let result = rewrite_expr(
            Arc::clone(filter.predicate()),
            &filter.input().schema(),
            config,
        )?;
        if !result.transformed {
            return Ok(Transformed::no(plan));
        }
        Arc::new(
            FilterExecBuilder::from(filter)
                .with_predicate(result.data)
                .build()?,
        )
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        if !matches!(
            aggregate.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        ) {
            return Ok(Transformed::no(plan));
        }
        let schema = aggregate.input().schema();
        let mut changed = false;
        let expressions = aggregate
            .aggr_expr()
            .iter()
            .map(|value| {
                if value.is_reversed() {
                    return Ok(Arc::clone(value));
                }
                let mut changed_argument = false;
                let arguments = value
                    .expressions()
                    .into_iter()
                    .map(|argument| {
                        let result = rewrite_expr(Arc::clone(&argument), &schema, config)?;
                        if result.data.return_field(&schema)? != argument.return_field(&schema)? {
                            return Ok(argument);
                        }
                        changed_argument |= result.transformed;
                        Ok(result.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if !changed_argument {
                    return Ok(Arc::clone(value));
                }
                let ordering = value
                    .order_bys()
                    .iter()
                    .map(|sort| Arc::clone(&sort.expr))
                    .collect();
                let Some(result) = value.with_new_expressions(arguments, ordering) else {
                    return Ok(Arc::clone(value));
                };
                changed = true;
                Ok(Arc::new(result))
            })
            .collect::<Result<Vec<_>>>()?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        Arc::new(aggregate.with_new_aggr_exprs(expressions))
    } else {
        return Ok(Transformed::no(plan));
    };
    if result.schema() != plan.schema()
        || !same_plan_properties(plan.properties(), result.properties())
    {
        return Ok(Transformed::no(plan));
    }
    Ok(Transformed::yes(result))
}

fn rewrite_expr(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    config: &Arc<ConfigOptions>,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    expr.transform_up(|expr| {
        let Some(binary) = expr.downcast_ref::<BinaryExpr>() else {
            return Ok(Transformed::no(expr));
        };
        let Some(function) = MixedNumeric::new(*binary.op()) else {
            return Ok(Transformed::no(expr));
        };
        if expr.data_type(schema)? != DataType::Float64 {
            return Ok(Transformed::no(expr));
        }
        let Some((left, left_float)) = input(binary.left(), schema)? else {
            return Ok(Transformed::no(expr));
        };
        let Some((right, right_float)) = input(binary.right(), schema)? else {
            return Ok(Transformed::no(expr));
        };
        if left_float == right_float {
            return Ok(Transformed::no(expr));
        }
        let field = expr.return_field(schema)?;
        if !field.metadata().is_empty() {
            return Ok(Transformed::no(expr));
        }
        let function = Arc::new(ScalarUDF::from(function));
        let result: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            function.name(),
            Arc::clone(&function),
            vec![left, right],
            field,
            Arc::clone(config),
        ));
        Ok(Transformed::yes(result))
    })
}

fn input(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Result<Option<(Arc<dyn PhysicalExpr>, bool)>> {
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        if cast.cast_type() != &DataType::Float64
            || cast.cast_options().format_options
                != datafusion::common::format::DEFAULT_FORMAT_OPTIONS
        {
            return Ok(None);
        }
        return Ok(match cast.expr().data_type(schema)? {
            DataType::Float32 => Some((Arc::clone(cast.expr()), true)),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => Some((Arc::clone(cast.expr()), false)),
            _ => None,
        });
    }
    if let Some(cast) = expr.downcast_ref::<datafusion::physical_expr::expressions::TryCastExpr>() {
        if cast.cast_type() != &DataType::Float64 {
            return Ok(None);
        }
        return Ok(match cast.expr().data_type(schema)? {
            DataType::Float32 => Some((Arc::clone(cast.expr()), true)),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => Some((Arc::clone(cast.expr()), false)),
            _ => None,
        });
    }
    if let Some(literal) = expr.downcast_ref::<Literal>()
        && matches!(literal.value(), datafusion::common::ScalarValue::Float64(value)
            if value.is_none_or(f64::is_finite))
    {
        return Ok(Some((Arc::clone(expr), false)));
    }
    Ok(None)
}
