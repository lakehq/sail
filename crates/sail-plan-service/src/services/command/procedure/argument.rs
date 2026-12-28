// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion_common::ScalarValue;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedure, LakeProcedureDataType, LakeProcedureValue,
};
use sail_plan_backend::arrow::field_to_arrow;
use sail_plan_core::graph::{Deferred, ExpressionId, PlanGraph};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::analyze_row_level_expr_fragment;

#[derive(Clone)]
pub(super) enum BoundProcedureArg {
    LiteralString(String),
    Expr(ExpressionId),
}

pub(super) fn expr_arrow_data_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> PlanServiceResult<DataType> {
    let expr = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing procedure argument {}", expr_id.0))
    })?;
    let Deferred::Ready(field) = &expr.field else {
        return Err(PlanServiceError::InvalidInput(
            "unresolved procedure argument type".to_string(),
        ));
    };
    let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), field)?;
    Ok(arrow_field.data_type().clone())
}

pub(super) fn evaluate_literal_string_argument(
    text: String,
    data_type: LakeProcedureDataType,
) -> PlanServiceResult<LakeProcedureValue> {
    match data_type {
        LakeProcedureDataType::Utf8
        | LakeProcedureDataType::SqlPredicate
        | LakeProcedureDataType::RelationName => Ok(LakeProcedureValue::Utf8(text)),
        other => Err(PlanServiceError::InvalidInput(format!(
            "cannot pass table target string for procedure argument type {other:?}"
        ))),
    }
}

fn procedure_target_arrow_type(data_type: LakeProcedureDataType, timezone: &str) -> DataType {
    match data_type {
        LakeProcedureDataType::Boolean => DataType::Boolean,
        LakeProcedureDataType::Int32 => DataType::Int32,
        LakeProcedureDataType::Int64 => DataType::Int64,
        LakeProcedureDataType::Utf8
        | LakeProcedureDataType::SqlPredicate
        | LakeProcedureDataType::RelationName => DataType::Utf8,
        LakeProcedureDataType::TimestampMicros => {
            let tz_label = sail_common_datafusion::utils::datetime::arrow_timezone_label(timezone);
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(tz_label.as_ref())))
        }
        LakeProcedureDataType::StringArray => {
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
        }
        LakeProcedureDataType::Int64Array => {
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        }
        LakeProcedureDataType::StringMap => DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                false,
            )),
            false,
        ),
    }
}

pub(super) fn evaluate_procedure_argument(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    source: &DataType,
    data_type: LakeProcedureDataType,
) -> PlanServiceResult<LakeProcedureValue> {
    if matches!(
        data_type,
        LakeProcedureDataType::Boolean
            | LakeProcedureDataType::Utf8
            | LakeProcedureDataType::SqlPredicate
            | LakeProcedureDataType::RelationName
    ) {
        if data_type == LakeProcedureDataType::Boolean {
            if source.is_numeric() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure argument cannot be implicitly cast from {source} to Boolean"
                )));
            }
        } else if source.is_nested() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure argument cannot be implicitly cast from {source} to String"
            )));
        }
    }
    if matches!(
        data_type,
        LakeProcedureDataType::Int64Array | LakeProcedureDataType::StringArray
    ) {
        match source {
            DataType::Null => {}
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => {
                if data_type == LakeProcedureDataType::StringArray && field.data_type().is_nested()
                {
                    return Err(PlanServiceError::InvalidInput(
                        "Procedure string array argument cannot contain nested elements"
                            .to_string(),
                    ));
                }
            }
            _ => {
                return Err(PlanServiceError::InvalidInput(
                    "Procedure array argument must be an array".to_string(),
                ));
            }
        }
    }

    let target_type = procedure_target_arrow_type(data_type, &op.config.session_timezone);
    let target_field = Field::new("arg", target_type, true);
    let value = match crate::services::function::evaluate_constant_expression_with_cast(
        graph,
        expr_id,
        crate::services::function::ConstantCastOptions {
            target_field: &target_field,
            is_try: false,
            ansi_mode: op.config.ansi_mode,
            session_timezone: &op.config.session_timezone,
        },
        op.kernels.as_ref(),
        &op.registry,
    ) {
        crate::services::function::ConstantEvalOutcome::Value(s) => s,
        crate::services::function::ConstantEvalOutcome::NotFoldable => {
            return Err(PlanServiceError::InvalidInput(
                "Procedure arguments must be foldable constants".to_string(),
            ));
        }
        crate::services::function::ConstantEvalOutcome::Error(error) => {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure arguments must be foldable constants: {error}"
            )));
        }
    };
    scalar_to_procedure_value(value)
}

pub(super) async fn parse_and_resolve_procedure_predicate(
    op: &mut PlanningOperation,
    sql: &str,
    schema: &Arc<Schema>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let mut child_catalog = op.catalog_state.clone();
    let fragment = op.require_sql_frontend()?.translate_sql_expr(
        sql,
        op.plan_context(),
        &mut child_catalog,
    )?;
    let (df_expr, is_volatile) =
        analyze_row_level_expr_fragment(op, &fragment, Some(child_catalog), schema, None, None)
            .await?;
    if is_volatile || df_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Procedure predicates must be deterministic".to_string(),
        ));
    }
    Ok(df_expr)
}

pub(super) fn bind_procedure_arguments<T>(
    procedure: &LakeProcedure,
    positional: Vec<T>,
    named: Vec<(String, T)>,
) -> PlanServiceResult<Vec<Option<T>>> {
    if positional.len() > procedure.parameters.len() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Too many arguments for procedure '{}': expected at most {}, got {}",
            procedure.name,
            procedure.parameters.len(),
            positional.len()
        )));
    }
    let mut values: Vec<Option<T>> = (0..procedure.parameters.len()).map(|_| None).collect();
    for (index, value) in positional.into_iter().enumerate() {
        values[index] = Some(value);
    }
    for (name, value) in named {
        let index = procedure
            .parameters
            .iter()
            .position(|parameter| parameter.name.eq_ignore_ascii_case(&name))
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "Unknown argument '{name}' for procedure '{}'",
                    procedure.name
                ))
            })?;
        if values[index].is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Duplicate argument '{}' for procedure '{}'",
                procedure.parameters[index].name, procedure.name
            )));
        }
        values[index] = Some(value);
    }

    procedure
        .parameters
        .iter()
        .zip(values)
        .map(|(parameter, value)| match value {
            Some(value) => Ok(Some(value)),
            None if parameter.required => Err(PlanServiceError::InvalidInput(format!(
                "Missing required argument '{}' for procedure '{}'",
                parameter.name, procedure.name
            ))),
            None => Ok(None),
        })
        .collect()
}

fn scalar_to_procedure_value(value: ScalarValue) -> PlanServiceResult<LakeProcedureValue> {
    if value.is_null() {
        return Ok(LakeProcedureValue::Null);
    }
    match value {
        value @ ScalarValue::Map(_) => scalar_to_string_map(&value),
        ScalarValue::List(array) => {
            if array.len() != 1 {
                return Err(PlanServiceError::InvalidInput(
                    "Procedure array argument must be scalar".to_string(),
                ));
            }
            let values = array.value(0);
            if let Some(strings) = values.as_any().downcast_ref::<StringArray>() {
                return Ok(LakeProcedureValue::StringArray(
                    strings
                        .iter()
                        .map(|value| value.map(str::to_owned))
                        .collect(),
                ));
            }
            let values = values
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(
                        "Unsupported procedure array element type".to_string(),
                    )
                })?;
            Ok(LakeProcedureValue::Int64Array(values.iter().collect()))
        }
        ScalarValue::Boolean(Some(value)) => Ok(LakeProcedureValue::Boolean(value)),
        ScalarValue::Int32(Some(value)) => Ok(LakeProcedureValue::Int32(value)),
        ScalarValue::Int64(Some(value)) => Ok(LakeProcedureValue::Int64(value)),
        ScalarValue::Utf8(Some(value)) => Ok(LakeProcedureValue::Utf8(value)),
        ScalarValue::TimestampMicrosecond(Some(value), _) => {
            Ok(LakeProcedureValue::TimestampMicros(value))
        }
        value => Err(PlanServiceError::InvalidInput(format!(
            "Unsupported procedure argument value after cast: {value:?}"
        ))),
    }
}

fn scalar_to_string_map(value: &ScalarValue) -> PlanServiceResult<LakeProcedureValue> {
    let ScalarValue::Map(array) = value else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot cast procedure argument {value:?} to map<string,string>"
        )));
    };
    let mut rows = array.iter();
    let row = rows.next().ok_or_else(|| {
        PlanServiceError::InvalidInput(
            "Procedure map argument must contain exactly one scalar value".to_string(),
        )
    })?;
    if rows.next().is_some() {
        return Err(PlanServiceError::InvalidInput(
            "Procedure map argument must contain exactly one scalar value".to_string(),
        ));
    }
    let Some(entries) = row else {
        return Ok(LakeProcedureValue::Null);
    };
    let [keys, values] = entries.columns() else {
        return Err(PlanServiceError::InvalidInput(
            "Procedure map argument must contain key and value columns".to_string(),
        ));
    };
    let keys = keys.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
        PlanServiceError::InvalidInput("Procedure map keys must be strings".to_string())
    })?;
    let values = values
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput("Procedure map values must be strings".to_string())
        })?;
    let mut result = BTreeMap::new();
    for index in 0..keys.len() {
        if keys.is_null(index) || values.is_null(index) {
            return Err(PlanServiceError::InvalidInput(
                "Procedure map keys and values must not be null".to_string(),
            ));
        }
        let key = keys.value(index).to_string();
        if result
            .insert(key.clone(), values.value(index).to_string())
            .is_some()
        {
            return Err(PlanServiceError::InvalidInput(format!(
                "Procedure map argument contains duplicate key '{key}'"
            )));
        }
    }
    Ok(LakeProcedureValue::StringMap(result))
}
