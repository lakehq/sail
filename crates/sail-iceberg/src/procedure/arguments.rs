// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use datafusion::common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

pub(super) fn optional_bool(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<bool>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Boolean(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a boolean: {value:?}"),
    }
}

pub(super) fn optional_i32(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i32>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Int32(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an int32: {value:?}"),
    }
}

pub(super) fn required_i64(invocation: &LakeProcedureInvocation, name: &str) -> Result<i64> {
    optional_i64(invocation, name)?.ok_or_else(|| {
        DataFusionError::Plan(format!("Missing required procedure argument '{name}'"))
    })
}

pub(super) fn optional_i64(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i64>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Int64(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an int64: {value:?}"),
    }
}

pub(super) fn required_timestamp_micros(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<i64> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::TimestampMicros(value)) => Ok(*value),
        value => plan_err!("Procedure argument '{name}' is not a timestamp: {value:?}"),
    }
}

pub(super) fn required_string(invocation: &LakeProcedureInvocation, name: &str) -> Result<String> {
    optional_string(invocation, name)?.ok_or_else(|| {
        DataFusionError::Plan(format!("Missing required procedure argument '{name}'"))
    })
}

pub(super) fn optional_string(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<String>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Utf8(value)) => Ok(Some(value.clone())),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a string: {value:?}"),
    }
}

pub(super) fn optional_string_map(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<BTreeMap<String, String>>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::StringMap(value)) => Ok(Some(value.clone())),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a string map: {value:?}"),
    }
}

pub(super) fn optional_string_array(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<Vec<String>>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::StringArray(values)) => {
            let mut result = Vec::with_capacity(values.len());
            for value in values {
                let Some(value) = value else {
                    return plan_err!("Procedure argument '{name}' must not contain null elements");
                };
                result.push(value.clone());
            }
            Ok(Some(result))
        }
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a string array: {value:?}"),
    }
}

pub(super) fn table_name(name: &str) -> Result<Vec<String>> {
    sail_sql_analyzer::parser::parse_object_name(name)
        .and_then(sail_sql_analyzer::expression::from_ast_object_name)
        .map(Into::into)
        .map_err(|error| DataFusionError::Plan(error.to_string()))
}
