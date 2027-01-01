// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::plan_err;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_physical_expr::async_scalar_function::AsyncFuncExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_scalar_iter_udf::PySparkScalarPandasIterUDF;
use sail_python_udf::udf::pyspark_udf::{PySparkUDF, PySparkUdfKind};

use crate::error::PlanBackendResult;

pub(crate) type ExtractedAsyncExprs = (Arc<dyn ExecutionPlan>, Vec<Arc<dyn PhysicalExpr>>);

/// Extracts scalar iterator Python UDFs (`MapPartitionsExec`) and async scalar UDF calls
/// (`AsyncFuncExec`) into stages below the current operator, rewriting references in `exprs`
/// to the appended columns.
pub(crate) fn extract_async_exprs(
    mut input: Arc<dyn ExecutionPlan>,
    mut exprs: Vec<Arc<dyn PhysicalExpr>>,
) -> PlanBackendResult<ExtractedAsyncExprs> {
    // 1. Extract ScalarPandasIter UDFs into MapPartitionsExec(PySparkScalarPandasIterUDF).
    if exprs.iter().any(contains_scalar_pandas_iter_udf) {
        for round in 0..8 {
            let mut extracted = false;
            for expr in &mut exprs {
                let mut pending: Option<PendingScalarIterUdf> = None;
                let current_schema = input.schema();
                let base_len = current_schema.fields().len();
                let transformed = Arc::clone(expr).transform_up(|node| {
                    if pending.is_none()
                        && let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
                        && let Some(py) = sf.fun().inner().downcast_ref::<PySparkUDF>()
                        && py.kind() == PySparkUdfKind::ScalarPandasIter
                        && !sf.args().iter().any(contains_scalar_pandas_iter_udf)
                    {
                        let col_idx = base_len;
                        let col_name = format!("__sail_iter_{round}_{col_idx}");
                        pending = Some(PendingScalarIterUdf {
                            udf_name: sf.fun().name().to_string(),
                            payload: py.payload().to_vec(),
                            output_type: py.output_type().clone(),
                            udf_cfg: Arc::clone(py.config()),
                            args: sf.args().to_vec(),
                            col_name: col_name.clone(),
                        });
                        return Ok(Transformed::yes(
                            Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                        ));
                    }
                    Ok(Transformed::no(node))
                })?;
                if let Some(PendingScalarIterUdf {
                    udf_name,
                    payload,
                    output_type,
                    udf_cfg,
                    args,
                    col_name,
                }) = pending
                {
                    *expr = transformed.data;
                    let mut proj_exprs: Vec<ProjectionExpr> = current_schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            ProjectionExpr::new(
                                Arc::new(Column::new(f.name(), i)),
                                f.name().clone(),
                            )
                        })
                        .collect();
                    for (arg_i, arg_expr) in args.into_iter().enumerate() {
                        proj_exprs.push(ProjectionExpr::new(
                            arg_expr,
                            format!("__sail_iter_arg_{round}_{arg_i}"),
                        ));
                    }
                    let projected: Arc<dyn ExecutionPlan> =
                        Arc::new(ProjectionExec::try_new(proj_exprs, Arc::clone(&input))?);
                    let mut out_fields: Vec<Arc<Field>> =
                        current_schema.fields().iter().cloned().collect();
                    out_fields.push(Arc::new(Field::new(col_name, output_type, true)));
                    let out_schema = Arc::new(Schema::new_with_metadata(
                        out_fields,
                        current_schema.metadata().clone(),
                    ));
                    let stream_udf = PySparkScalarPandasIterUDF::try_new(
                        udf_name,
                        payload,
                        Arc::clone(&out_schema),
                        udf_cfg,
                    )?;
                    input = Arc::new(MapPartitionsExec::new(
                        projected,
                        Arc::new(stream_udf),
                        out_schema,
                    ));
                    extracted = true;
                }
            }
            if !extracted {
                break;
            }
        }
    }

    if !exprs.iter().any(contains_async_udf) {
        return Ok((input, exprs));
    }
    for expr in &exprs {
        expr.apply(|node| {
            if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
                && sf.fun().as_async().is_some()
                && sf.args().iter().any(contains_async_udf)
            {
                return plan_err!(
                    "Async calls cannot be nested inside another async call; materialize the inner result in a table before evaluating the outer call"
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    for round in 0..8 {
        let current_schema = input.schema();
        let base_len = current_schema.fields().len();
        let mut async_exprs: Vec<Arc<AsyncFuncExpr>> = Vec::new();
        for expr in &mut exprs {
            let transformed = Arc::clone(expr).transform_up(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
                    && sf.fun().as_async().is_some()
                    && !sf.args().iter().any(contains_async_udf)
                {
                    let col_idx = base_len + async_exprs.len();
                    let col_name = format!("__sail_async_{round}_{}", async_exprs.len());
                    let async_expr =
                        AsyncFuncExpr::try_new(col_name.clone(), node, current_schema.as_ref())?;
                    async_exprs.push(Arc::new(async_expr));
                    return Ok(Transformed::yes(
                        Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                    ));
                }
                Ok(Transformed::no(node))
            })?;
            *expr = transformed.data;
        }
        if async_exprs.is_empty() {
            break;
        }
        input = Arc::new(AsyncFuncExec::try_new(async_exprs, input)?);
    }
    Ok((input, exprs))
}

pub(crate) fn contains_async_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
            && sf.fun().as_async().is_some()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

pub(crate) fn contains_scalar_pandas_iter_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if is_scalar_pandas_iter_udf(node) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

struct PendingScalarIterUdf {
    udf_name: String,
    payload: Vec<u8>,
    output_type: DataType,
    udf_cfg: Arc<PySparkUdfConfig>,
    args: Vec<Arc<dyn PhysicalExpr>>,
    col_name: String,
}

fn is_scalar_pandas_iter_udf(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if let Some(sf) = expr.downcast_ref::<ScalarFunctionExpr>()
        && let Some(py) = sf.fun().inner().downcast_ref::<PySparkUDF>()
    {
        return py.kind() == PySparkUdfKind::ScalarPandasIter;
    }
    false
}
