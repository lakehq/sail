// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::config::ConfigOptions;
use datafusion::functions_nested::repeat::array_repeat_udf;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::unnest::{ListUnnest, UnnestExec};
use datafusion_common::{ScalarValue, UnnestOptions};
use datafusion_expr::{Operator, ScalarUDF};
use sail_function::scalar::math::rand_poisson::RandPoisson;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::math::utils::partition_random::PartitionSeed;
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_plan_core::graph::{PlanGraph, Sample, SeededRandom};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::random::rewrite_coalesce_to_case;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `Sample` physical plan using Spark rounding tolerance (`1e-6`), returning `EmptyExec`
/// for zero-fraction samples, pass-through for full-range without-replacement samples, and
/// `SeededRandomExec`-backed Bernoulli or Poisson sampling otherwise.
pub(crate) fn build_sample_execution_plan(
    sample: &Sample,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    const SAMPLE_ROUNDING_EPSILON: f64 = 1e-6;

    let lower = f64::from_bits(sample.lower_bound_bits);
    let upper = f64::from_bits(sample.upper_bound_bits);
    let fraction = upper - lower;
    let orig_schema = input.schema();
    let orig_len = orig_schema.fields().len();
    let seed = sample.seed.unwrap_or(0);

    if sample.with_replacement {
        if fraction < -SAMPLE_ROUNDING_EPSILON {
            return Err(PlanBackendError::Admission(format!(
                "Sampling fraction ({fraction}) must be nonnegative with replacement"
            )));
        }
        if fraction <= 0.0 {
            return Ok(Arc::new(FilterExec::try_new(
                Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                input,
            )?));
        }
        let pinned = input;
        let poisson_udf = Arc::new(ScalarUDF::from(RandPoisson::new()));
        let rand_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "random_poisson",
            poisson_udf,
            vec![
                Arc::new(Literal::new(ScalarValue::Float64(Some(fraction.max(0.0))))),
                Arc::new(Literal::new(ScalarValue::Int64(Some(seed)))),
            ],
            Arc::new(Field::new("random_poisson", DataType::Int64, false)),
            Arc::new(ConfigOptions::default()),
        ));
        let rand_col_name = format!("__sail_sample_count_{orig_len}");
        let mut sr_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        sr_fields.push(Arc::new(Field::new(
            rand_col_name.clone(),
            DataType::Int64,
            false,
        )));
        let sr_schema = Arc::new(Schema::new_with_metadata(
            sr_fields,
            orig_schema.metadata().clone(),
        ));
        let sr_exec: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
            pinned,
            vec![SeededRandomExprColumn {
                name: rand_col_name.clone(),
                expr: rand_expr,
                seed: PartitionSeed::JavaRandom,
            }],
            sr_schema,
        )?);
        let repeat_udf = array_repeat_udf();
        let arr_col_name = format!("__sail_sample_rep_{}", orig_len + 1);
        let repeat_item_field = Arc::new(Field::new("item", DataType::Int64, true));
        let repeat_ret_field = Arc::new(Field::new(
            arr_col_name.clone(),
            DataType::List(Arc::clone(&repeat_item_field)),
            true,
        ));
        let repeat_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "array_repeat",
            repeat_udf,
            vec![
                Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                Arc::new(Column::new(&rand_col_name, orig_len)),
            ],
            Arc::clone(&repeat_ret_field),
            Arc::new(ConfigOptions::default()),
        ));
        let mut proj_exprs: Vec<ProjectionExpr> = (0..orig_len)
            .map(|i| {
                let name = orig_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        proj_exprs.push(ProjectionExpr::new(repeat_expr, arr_col_name.clone()));
        let with_arr: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(proj_exprs, sr_exec)?);
        let mut unnest_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        unnest_fields.push(Arc::new(Field::new(arr_col_name, DataType::Int64, true)));
        let unnest_schema = Arc::new(Schema::new_with_metadata(
            unnest_fields,
            orig_schema.metadata().clone(),
        ));
        let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
            with_arr,
            vec![ListUnnest {
                index_in_input_schema: orig_len,
                depth: 1,
            }],
            vec![],
            unnest_schema,
            UnnestOptions::default().with_preserve_nulls(false),
        )?);
        let final_exprs: Vec<ProjectionExpr> = (0..orig_len)
            .map(|i| {
                let name = orig_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        return Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            final_exprs,
            unnest,
            orig_schema.as_ref(),
        )?));
    }

    if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
        return Err(PlanBackendError::Admission(format!(
            "Sampling fraction ({fraction}) must be on interval [0, 1] without replacement"
        )));
    }
    if lower > upper + SAMPLE_ROUNDING_EPSILON
        || lower < -SAMPLE_ROUNDING_EPSILON
        || upper > 1.0 + SAMPLE_ROUNDING_EPSILON
    {
        return Err(PlanBackendError::Admission(format!(
            "Invalid sample bounds [{lower}, {upper}]"
        )));
    }
    let clamped_lower = lower.clamp(0.0, 1.0);
    let clamped_upper = upper.clamp(0.0, 1.0);
    if clamped_upper <= clamped_lower {
        return Ok(Arc::new(EmptyExec::new(orig_schema)));
    }
    if clamped_lower <= 0.0 && clamped_upper >= 1.0 {
        return Ok(input);
    }

    let pinned = input;
    let rand_udf = Arc::new(ScalarUDF::from(Random::new()));
    let rand_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "rand",
        rand_udf,
        vec![Arc::new(Literal::new(ScalarValue::Int64(Some(seed))))],
        Arc::new(Field::new("rand", DataType::Float64, false)),
        Arc::new(ConfigOptions::default()),
    ));
    let rand_col_name = format!("__sail_sample_rand_{orig_len}");
    let mut sr_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
    sr_fields.push(Arc::new(Field::new(
        rand_col_name.clone(),
        DataType::Float64,
        false,
    )));
    let sr_schema = Arc::new(Schema::new_with_metadata(
        sr_fields,
        orig_schema.metadata().clone(),
    ));
    let sr_exec: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
        pinned,
        vec![SeededRandomExprColumn {
            name: rand_col_name.clone(),
            expr: rand_expr,
            seed: PartitionSeed::Offset,
        }],
        sr_schema,
    )?);
    let rand_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&rand_col_name, orig_len));
    let predicate: Arc<dyn PhysicalExpr> = if clamped_lower <= 0.0 {
        Arc::new(BinaryExpr::new(
            rand_col,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_upper)))),
        ))
    } else {
        let ge: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&rand_col),
            Operator::GtEq,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_lower)))),
        ));
        let lt: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            rand_col,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_upper)))),
        ));
        Arc::new(BinaryExpr::new(ge, Operator::And, lt))
    };
    let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, sr_exec)?);
    let final_exprs: Vec<ProjectionExpr> = (0..orig_len)
        .map(|i| {
            let name = orig_schema.field(i).name().clone();
            ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
        })
        .collect();
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        final_exprs,
        filtered,
        orig_schema.as_ref(),
    )?))
}

/// Builds a `SeededRandomExec`.
pub(crate) fn build_seeded_random_execution_plan(
    graph: &PlanGraph,
    node: &SeededRandom,
    expected_schema: Arc<Schema>,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let base_len = input_schema.fields().len();
    let mut columns = Vec::with_capacity(node.columns.len());
    for (i, col) in node.columns.iter().enumerate() {
        let col_name = expected_schema
            .fields()
            .get(base_len + i)
            .map(|f| f.name().clone())
            .unwrap_or(require_symbol(graph.symbols(), col.name)?);
        let raw_expr = build_physical_expression(
            graph,
            col.expression,
            &input_schema,
            kernels,
            bound_functions,
        )?;
        let expr = rewrite_coalesce_to_case(raw_expr, input_schema.as_ref())?;
        columns.push(SeededRandomExprColumn {
            name: col_name,
            expr,
            seed: PartitionSeed::Offset,
        });
    }
    Ok(Arc::new(SeededRandomExec::try_new(
        input,
        columns,
        expected_schema,
    )?))
}
