// SPDX-License-Identifier: Apache-2.0

use std::fmt::Display;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array, Int64Builder, new_null_array};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_SECOND, MILLIS_PER_DAY, ticks_per_second};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, scalar_str_ref, short_circuit_empty_or_null, strip_dict_and_ree,
    unpack_array_if_encoded, with_timestamp_array,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

const DEFAULT_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnixTimestamp {
    signature: Signature,
    session_timezone: Arc<str>,
    parsed_timezone: Option<SparkTimeZone>,
    ansi_mode: bool,
    force_nullable: bool,
}

impl UnixTimestamp {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool) -> Self {
        Self::from_parts(session_timezone, ansi_mode, false)
    }

    pub fn from_parts(session_timezone: Arc<str>, ansi_mode: bool, force_nullable: bool) -> Self {
        let parsed_timezone = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            session_timezone,
            parsed_timezone,
            ansi_mode,
            force_nullable,
        }
    }

    pub fn with_force_nullable(mut self, force_nullable: bool) -> Self {
        self.force_nullable = force_nullable;
        self
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn force_nullable(&self) -> bool {
        self.force_nullable
    }

    fn resolve_spark_tz(&self) -> Result<SparkTimeZone> {
        match self.parsed_timezone {
            Some(tz) => Ok(tz),
            None => SparkTimeZone::parse(&self.session_timezone)
                .map_err(|e| exec_datafusion_err!("{e}")),
        }
    }
}

#[inline]
fn date32_to_epoch_secs(days: i32, spark_tz: &SparkTimeZone) -> Result<i64> {
    spark_tz
        .days_to_utc_ticks(days, TimeUnit::Second)
        .ok_or_else(|| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Date32 {days} overflows unix_timestamp seconds"
            )
        })
}

impl ScalarUDFImpl for UnixTimestamp {
    fn name(&self) -> &str {
        "spark_unix_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(arg_types.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let first_coerced = match unwrap_dictionary_and_ree(first) {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Null => strip_dict_and_ree(first),
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, TIMESTAMP or NULL",
                    other,
                ));
            }
        };

        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    coerced.push(strip_dict_and_ree(format));
                }
                DataType::Null => coerced.push(DataType::Utf8),
                other => {
                    return Err(unsupported_data_type_exec_err(self.name(), "STRING", other));
                }
            }
        }
        Ok(coerced)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = self.force_nullable
            || !self.ansi_mode
            || args
                .arg_fields
                .iter()
                .any(|field| field.is_nullable() || unpacked_values_nullable(field.data_type()));
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, nullable)))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if args.len() == 2 {
            let (arg1, fmt) = args.two()?;
            let arg1_dt = info.get_data_type(&arg1)?;
            if matches!(
                unwrap_dictionary_and_ree(&arg1_dt),
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            ) {
                let fmt_nullable = info.nullable(&fmt)?;
                let pruned = UnixTimestamp::from_parts(
                    Arc::clone(&self.session_timezone),
                    self.ansi_mode,
                    self.force_nullable || !self.ansi_mode || fmt_nullable,
                );
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(pruned).call(vec![arg1]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg1, fmt]));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        let first_leaf = unwrap_dictionary_and_ree(&first.data_type()).clone();

        // Typed `DATE` and `TIMESTAMP*` ignore any second `format` argument.
        match &first_leaf {
            DataType::Date32 | DataType::Date64 => {
                return self.invoke_with_date(first, &first_leaf, number_rows);
            }
            DataType::Timestamp(_, _) => {
                return invoke_with_timestamp(first, number_rows);
            }
            DataType::Null => {
                return Ok(
                    short_circuit_empty_or_null(&args, number_rows, &DataType::Int64)?
                        .unwrap_or_else(|| ColumnarValue::Scalar(ScalarValue::Int64(None))),
                );
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
            other => {
                return exec_err!("spark_unix_timestamp function unsupported data type: {other}");
            }
        }

        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Int64)? {
            return Ok(short);
        }

        let safe = !self.ansi_mode;
        let spark_tz = self.resolve_spark_tz()?;

        match args.as_slice() {
            [val_arg] => {
                let format = DateTimeFormat::for_parsing_cached(DEFAULT_PATTERN)?;
                self.eval_with_compiled_format(val_arg, format.as_ref(), &spark_tz, safe)
            }
            [val_arg, ColumnarValue::Scalar(fmt_sv)] => {
                let Some(pattern) = scalar_str_ref(fmt_sv)? else {
                    return Ok(if matches!(val_arg, ColumnarValue::Scalar(_)) {
                        ColumnarValue::Scalar(ScalarValue::Int64(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&DataType::Int64, number_rows))
                    });
                };
                let format = DateTimeFormat::for_parsing_cached(pattern)?;
                self.eval_with_compiled_format(val_arg, format.as_ref(), &spark_tz, safe)
            }
            [val_arg, ColumnarValue::Array(fmt_arr)] => {
                let val_acc = StringArgAccessor::try_from_columnar(val_arg, fmt_arr.len())?;
                let fmt_acc = StringArgAccessor::try_from_array(fmt_arr)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_unix_timestamp value and format arrays must have the same length"
                    );
                }
                let mut fmt_memo = StrMemo::<Arc<DateTimeFormat>>::new();
                let mut b = Int64Builder::with_capacity(val_acc.len());
                for i in 0..val_acc.len() {
                    match (val_acc.value_at(i), fmt_acc.value_at(i)) {
                        (Some(v), Some(pat)) => {
                            let format = fmt_memo
                                .get_or_try_insert(pat, DateTimeFormat::for_parsing_cached)?;
                            b.append_option(self.formatted_string_to_seconds(
                                v,
                                format.as_ref(),
                                &spark_tz,
                                safe,
                            )?);
                        }
                        _ => b.append_null(),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(b.finish())))
            }
            other => Err(invalid_arg_count_exec_err(self.name(), (1, 2), other.len())),
        }
    }
}

fn invoke_with_timestamp(first: &ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
    let is_scalar = matches!(first, ColumnarValue::Scalar(_));
    let rows = if is_scalar { 1 } else { number_rows };
    let arr = unpack_array_if_encoded(&first.to_array(rows)?)?;
    let out_arr: ArrayRef = with_timestamp_array!(&arr, |T, typed| {
        let divisor = ticks_per_second(<T as arrow::datatypes::ArrowTimestampType>::UNIT);
        // Spark `unix_timestamp` truncates toward zero (`micros / 1_000_000`).
        let out: Int64Array = typed.unary(|v| v / divisor);
        Ok(Arc::new(out) as ArrayRef)
    })?;
    if is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            out_arr.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(out_arr))
    }
}

impl UnixTimestamp {
    fn eval_with_compiled_format(
        &self,
        val_arg: &ColumnarValue,
        format: &DateTimeFormat,
        spark_tz: &SparkTimeZone,
        safe: bool,
    ) -> Result<ColumnarValue> {
        match val_arg {
            ColumnarValue::Scalar(sv) => {
                let Some(s) = scalar_str_ref(sv)? else {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)));
                };
                let secs = self.formatted_string_to_seconds(s, format, spark_tz, safe)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(secs)))
            }
            ColumnarValue::Array(arr) => {
                let acc = StringArgAccessor::try_from_array(arr)?;
                let mut b = Int64Builder::with_capacity(acc.len());
                for i in 0..acc.len() {
                    match acc.value_at(i) {
                        None => b.append_null(),
                        Some(s) => b.append_option(
                            self.formatted_string_to_seconds(s, format, spark_tz, safe)?,
                        ),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(b.finish())))
            }
        }
    }

    fn invoke_with_date(
        &self,
        first: &ColumnarValue,
        leaf_dt: &DataType,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let spark_tz = self.resolve_spark_tz()?;
        let is_scalar = matches!(first, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let arr = unpack_array_if_encoded(&first.to_array(rows)?)?;
        let out: ArrayRef = match leaf_dt {
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let res: Int64Array = a.try_unary(|d| date32_to_epoch_secs(d, &spark_tz))?;
                Arc::new(res)
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let res: Int64Array = a.try_unary(|ms| {
                    let days = i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).map_err(|_| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Date64 value {ms} out of Date32 range"
                        )
                    })?;
                    date32_to_epoch_secs(days, &spark_tz)
                })?;
                Arc::new(res)
            }
            other => return exec_err!("expected Date32 or Date64, got {other}"),
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }

    fn formatted_string_to_seconds(
        &self,
        value: &str,
        format: &DateTimeFormat,
        session_tz: &SparkTimeZone,
        safe: bool,
    ) -> Result<Option<i64>> {
        let Some(parsed) = timestamp_parse_result(format.parse_wide(value), safe)? else {
            return Ok(None);
        };
        let Some(utc_micros) = timestamp_parse_result(parsed.to_utc_micros(session_tz), safe)?
        else {
            return Ok(None);
        };
        // Spark `unix_timestamp` truncates toward zero (`micros / 1_000_000`).
        Ok(Some(utc_micros / MICROS_PER_SECOND))
    }
}

fn timestamp_parse_result<T, E>(result: std::result::Result<T, E>, safe: bool) -> Result<Option<T>>
where
    E: Display,
{
    match result {
        Ok(value) => Ok(Some(value)),
        Err(_) if safe => Ok(None),
        Err(error) => Err(timestamp_parse_error(error)),
    }
}

fn timestamp_parse_error(error: impl Display) -> DataFusionError {
    exec_datafusion_err!("Error parsing timestamp: [CANNOT_PARSE_TIMESTAMP] {error}")
}
