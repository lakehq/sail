// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Builder, PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Field, FieldRef, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::date_trunc::unpack_if_encoded;
use crate::scalar::datetime::utils::common::{invalid_time_unit_err, to_time64_array};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, scalar_string_value,
};

/// Returns the divisor in nanoseconds for a `time_diff` unit string, or `None` if unsupported.
#[inline]
fn unit_divisor_nanos(unit: &str) -> Option<i64> {
    if unit.eq_ignore_ascii_case("MICROSECOND") {
        Some(1_000)
    } else if unit.eq_ignore_ascii_case("MILLISECOND") {
        Some(1_000_000)
    } else if unit.eq_ignore_ascii_case("SECOND") {
        Some(1_000_000_000)
    } else if unit.eq_ignore_ascii_case("MINUTE") {
        Some(60_000_000_000)
    } else if unit.eq_ignore_ascii_case("HOUR") {
        Some(3_600_000_000_000)
    } else {
        None
    }
}

enum TimeNanosView<'a> {
    Sec(&'a PrimitiveArray<Time32SecondType>),
    Milli(&'a PrimitiveArray<Time32MillisecondType>),
    Micro(&'a PrimitiveArray<Time64MicrosecondType>),
    Nano(&'a PrimitiveArray<Time64NanosecondType>),
}

impl<'a> TimeNanosView<'a> {
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        match arr.data_type() {
            DataType::Time32(TimeUnit::Second) => arr
                .as_primitive_opt::<Time32SecondType>()
                .map(Self::Sec)
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)")),
            DataType::Time32(TimeUnit::Millisecond) => arr
                .as_primitive_opt::<Time32MillisecondType>()
                .map(Self::Milli)
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)")),
            DataType::Time64(TimeUnit::Microsecond) => arr
                .as_primitive_opt::<Time64MicrosecondType>()
                .map(Self::Micro)
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)")),
            DataType::Time64(TimeUnit::Nanosecond) => arr
                .as_primitive_opt::<Time64NanosecondType>()
                .map(Self::Nano)
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)")),
            other => exec_err!("time_diff: expected TIME input, got {other}"),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Sec(a) => a.len(),
            Self::Milli(a) => a.len(),
            Self::Micro(a) => a.len(),
            Self::Nano(a) => a.len(),
        }
    }

    #[inline]
    fn nanos_at(&self, idx: usize) -> Option<i64> {
        match self {
            Self::Sec(a) => (!a.is_null(idx)).then(|| i64::from(a.value(idx)) * 1_000_000_000),
            Self::Milli(a) => (!a.is_null(idx)).then(|| i64::from(a.value(idx)) * 1_000_000),
            Self::Micro(a) => (!a.is_null(idx)).then(|| a.value(idx) * 1_000),
            Self::Nano(a) => (!a.is_null(idx)).then(|| a.value(idx)),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeDiff {
    signature: Signature,
}

impl Default for TimeDiff {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeDiff {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TimeDiff {
    fn name(&self) -> &str {
        "spark_time_diff"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark `TimeDiff` lowers via `StaticInvoke(..., returnNullable = true)`.
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;

        let [unit_arg, start_arg, end_arg] = args.as_slice() else {
            return exec_err!(
                "Spark `time_diff` function requires 3 arguments, got {}",
                args.len()
            );
        };

        let all_scalar = matches!(
            (unit_arg, start_arg, end_arg),
            (
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_)
            )
        );
        if is_empty_or_any_all_null(number_rows, &[unit_arg, start_arg, end_arg]) {
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&DataType::Int64)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(
                    &DataType::Int64,
                    number_rows,
                )))
            };
        }

        let start_is_scalar = matches!(start_arg, ColumnarValue::Scalar(_));
        let end_is_scalar = matches!(end_arg, ColumnarValue::Scalar(_));
        let start_rows = if start_is_scalar { 1 } else { number_rows };
        let end_rows = if end_is_scalar { 1 } else { number_rows };
        let start_arr: ArrayRef =
            if start_arg.data_type() == DataType::Time64(TimeUnit::Microsecond) {
                Arc::new(to_time64_array(
                    start_arg,
                    "start",
                    "time_diff",
                    start_rows,
                )?)
            } else {
                unpack_if_encoded(&start_arg.to_array(start_rows)?)?
            };
        let end_arr: ArrayRef = if end_arg.data_type() == DataType::Time64(TimeUnit::Microsecond) {
            Arc::new(to_time64_array(end_arg, "end", "time_diff", end_rows)?)
        } else {
            unpack_if_encoded(&end_arg.to_array(end_rows)?)?
        };
        let starts = TimeNanosView::try_new(&start_arr)?;
        let ends = TimeNanosView::try_new(&end_arr)?;
        let rows = if all_scalar { 1 } else { number_rows };

        if let ColumnarValue::Scalar(unit_sv) = unit_arg {
            let Some(unit_str) = scalar_string_value(unit_sv)? else {
                return if all_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(&DataType::Int64, rows)))
                };
            };
            let Some(divisor) = unit_divisor_nanos(unit_str) else {
                return invalid_time_unit_err("time_diff", unit_str);
            };
            let mut b = Int64Builder::with_capacity(rows);
            for i in 0..rows {
                let s_idx = if starts.len() == 1 { 0 } else { i };
                let e_idx = if ends.len() == 1 { 0 } else { i };
                match (starts.nanos_at(s_idx), ends.nanos_at(e_idx)) {
                    (Some(s), Some(e)) => b.append_value((e - s) / divisor),
                    _ => b.append_null(),
                }
            }
            let built: ArrayRef = Arc::new(b.finish());
            return if all_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    built.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(built))
            };
        }

        let unit_acc = StringColumnAccessor::try_from_columnar(unit_arg, rows)?;
        let mut unit_cache = StringMetadataCache::for_column(&unit_acc);
        let mut b = Int64Builder::with_capacity(rows);
        for i in 0..rows {
            let s_idx = if starts.len() == 1 { 0 } else { i };
            let e_idx = if ends.len() == 1 { 0 } else { i };
            let (Some(s), Some(e)) = (starts.nanos_at(s_idx), ends.nanos_at(e_idx)) else {
                b.append_null();
                continue;
            };
            let Some(&divisor) = unit_cache.get_or_try_parse(&unit_acc, i, |raw| {
                unit_divisor_nanos(raw).ok_or_else(|| {
                    match invalid_time_unit_err::<()>("time_diff", raw) {
                        Err(err) => err,
                        Ok(()) => exec_datafusion_err!("invalid unit in time_diff: {raw}"),
                    }
                })
            })?
            else {
                b.append_null();
                continue;
            };
            b.append_value((e - s) / divisor);
        }
        Ok(ColumnarValue::Array(Arc::new(b.finish())))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [unit_dt, start_dt, end_dt] = arg_types else {
            return plan_err!(
                "Spark `time_diff` function requires 3 arguments, got {}",
                arg_types.len()
            );
        };
        let unit_coerced = match unwrap_dictionary_and_ree(unit_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => unit_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_diff` requires STRING type for parameter 1, got {unit_dt}"
                );
            }
        };
        let coerce_time = |dt: &DataType, pos: usize| -> Result<DataType> {
            match unwrap_dictionary_and_ree(dt) {
                DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
                | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => Ok(dt.clone()),
                DataType::Null | DataType::Timestamp(_, _) => {
                    Ok(DataType::Time64(TimeUnit::Microsecond))
                }
                t if t.is_string() => Ok(DataType::Time64(TimeUnit::Microsecond)),
                _ => plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `time_diff` requires TIME type for parameter {pos}, got {dt}"
                ),
            }
        };
        Ok(vec![
            unit_coerced,
            coerce_time(start_dt, 2)?,
            coerce_time(end_dt, 3)?,
        ])
    }
}
