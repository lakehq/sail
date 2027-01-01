// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};

use arrow_schema::{Field, FieldRef, Schema};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion_common::ScalarValue;
use datafusion_expr::ColumnarValue;
use sail_plan_backend::registry::FunctionStability;

use crate::kernel::scalar::BoundExprValue;
use crate::kernel::{BoundExpr, KernelEnv, SemanticCoercionRecorder};

pub(super) fn build_synthetic_arg_exprs(
    fields: &[FieldRef],
    constants: &[Option<ScalarValue>],
    aliases: &[Option<String>],
    lambdas: &[Option<Vec<String>>],
    session_timezone: &Arc<str>,
    operation_timestamp_microseconds: i64,
    coercion_recorder: Option<Arc<Mutex<SemanticCoercionRecorder>>>,
) -> Vec<BoundExpr> {
    let schema_fields: Vec<FieldRef> = fields
        .iter()
        .enumerate()
        .map(|(i, f)| Arc::new(f.as_ref().clone().with_name(format!("__arg_{i}"))))
        .collect();
    let schema = Arc::new(Schema::new(schema_fields));
    let env = match coercion_recorder {
        Some(rec) => KernelEnv::for_binding(
            schema,
            Arc::clone(session_timezone),
            operation_timestamp_microseconds,
            rec,
        ),
        None => KernelEnv::new(
            schema,
            Arc::clone(session_timezone),
            operation_timestamp_microseconds,
        ),
    };
    fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let constant = constants.get(i).cloned().flatten();
            let alias = aliases.get(i).cloned().flatten();
            let lambda_parameters = lambdas.get(i).cloned().flatten();
            let phys: Arc<dyn PhysicalExpr> = if let Some(sv) = &constant {
                Arc::new(Literal::new(sv.clone()))
            } else {
                Arc::new(Column::new(&format!("__arg_{i}"), i))
            };
            BoundExpr::from_input_arg(
                i,
                phys,
                Arc::clone(field),
                constant,
                alias,
                lambda_parameters,
                env.clone(),
            )
        })
        .collect()
}

pub(super) fn try_materialize_query_stable_literal(
    canonical: &str,
    stability: FunctionStability,
    val: &BoundExprValue,
    expected_field: &Field,
    arg_fields: &[FieldRef],
    arg_constants: &[Option<ScalarValue>],
) -> Option<ScalarValue> {
    let is_operation_stable = stability == FunctionStability::QueryStable
        || (canonical == "unix_timestamp" && arg_fields.is_empty());
    if !is_operation_stable || !arg_constants.iter().all(Option::is_some) {
        return None;
    }
    if let Some(sv) = &val.constant
        && sv.data_type() == *expected_field.data_type()
    {
        return Some(sv.clone());
    }
    evaluate_constant_physical_expr(&val.expression, expected_field)
}

fn evaluate_constant_physical_expr(
    expr: &Arc<dyn PhysicalExpr>,
    expected_field: &Field,
) -> Option<ScalarValue> {
    let empty_schema = Arc::new(Schema::empty());
    let batch = RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .ok()?;
    let scalar = match expr.evaluate(&batch).ok()? {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0).ok()?
        }
        _ => return None,
    };
    if scalar.data_type() == *expected_field.data_type() {
        Some(scalar)
    } else {
        None
    }
}
