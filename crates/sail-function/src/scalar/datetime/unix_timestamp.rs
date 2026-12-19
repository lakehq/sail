// SPDX-License-Identifier: Apache-2.0

use std::fmt::Display;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Int64Builder, PrimitiveArray, new_empty_array,
    new_null_array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, scalar_string_value,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

const DEFAULT_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnixTimestamp {
    signature: Signature,
    session_timezone: Arc<str>,
    ansi_mode: bool,
    force_nullable: bool,
}

impl UnixTimestamp {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool) -> Self {
        Self::from_parts(session_timezone, ansi_mode, false)
    }

    pub fn from_parts(session_timezone: Arc<str>, ansi_mode: bool, force_nullable: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            session_timezone,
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
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

fn date32_to_epoch_secs(days: i32, spark_tz: &SparkTimeZone) -> i64 {
    if let Some(utc_us) = spark_tz.days_to_utc_micros(days) {
        utc_us / 1_000_000
    } else if let Some(utc_s) = spark_tz.days_to_utc_ticks(days, TimeUnit::Second) {
        utc_s
    } else {
        i64::from(days) * 86_400
    }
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
        match unwrap_dictionary_and_ree(first) {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Null => {}
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, TIMESTAMP or NULL",
                    other,
                ));
            }
        }

        let mut coerced = arg_types.to_vec();
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
                DataType::Null => {
                    if let Some(slot) = coerced.get_mut(1) {
                        *slot = DataType::Utf8;
                    }
                }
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
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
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

        // Typed `DATE` and `TIMESTAMP*` ignore any second `format` argument (D1 defense-in-depth).
        match &first_leaf {
            DataType::Date32 | DataType::Date64 => {
                return self.invoke_with_date(first, &first_leaf, number_rows);
            }
            DataType::Timestamp(unit, _) => {
                return invoke_with_timestamp(first, *unit, number_rows);
            }
            DataType::Null => {
                return if matches!(first, ColumnarValue::Scalar(_)) {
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
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
            other => {
                return exec_err!("spark_unix_timestamp function unsupported data type: {other}");
            }
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if is_empty_or_any_all_null(number_rows, &args) {
            return if all_scalars {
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

        let safe = !self.ansi_mode;
        let spark_tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;

        match args.as_slice() {
            [val_arg] => {
                let format = DateTimeFormat::for_parsing(DEFAULT_PATTERN)?;
                self.eval_with_compiled_format(val_arg, &format, &spark_tz, safe)
            }
            [val_arg, ColumnarValue::Scalar(fmt_sv)] => {
                let Some(pattern) = scalar_string_value(fmt_sv)? else {
                    return if matches!(val_arg, ColumnarValue::Scalar(_)) {
                        Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)))
                    } else {
                        Ok(ColumnarValue::Array(new_null_array(
                            &DataType::Int64,
                            number_rows,
                        )))
                    };
                };
                let format = DateTimeFormat::for_parsing(pattern)?;
                self.eval_with_compiled_format(val_arg, &format, &spark_tz, safe)
            }
            [val_arg, ColumnarValue::Array(fmt_arr)] => {
                let val_arr = val_arg.to_array(fmt_arr.len())?;
                if val_arr.len() != fmt_arr.len() {
                    return exec_err!(
                        "spark_unix_timestamp value and format arrays must have the same length"
                    );
                }
                let val_acc = StringColumnAccessor::try_new(val_arr.as_ref())?;
                let fmt_acc = StringColumnAccessor::try_new(fmt_arr.as_ref())?;
                let mut cache = StringMetadataCache::<DateTimeFormat>::for_column(&fmt_acc);
                let mut b = Int64Builder::with_capacity(val_acc.len());
                for i in 0..val_acc.len() {
                    match val_acc.value_at(i) {
                        Some(v) if !fmt_acc.is_null_at(i) => {
                            let format = cache.get_or_try_insert(
                                &fmt_acc,
                                i,
                                DateTimeFormat::for_parsing,
                            )?;
                            b.append_option(
                                self.formatted_string_to_seconds(v, format, &spark_tz, safe)?,
                            );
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

fn invoke_with_timestamp(
    first: &ColumnarValue,
    unit: TimeUnit,
    number_rows: usize,
) -> Result<ColumnarValue> {
    let is_scalar = matches!(first, ColumnarValue::Scalar(_));
    let rows = if is_scalar { 1 } else { number_rows };
    let arr = unpack_if_encoded(&first.to_array(rows)?)?;
    let divisor: i64 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    fn trunc_div<T: ArrowPrimitiveType<Native = i64>>(
        arr: &ArrayRef,
        divisor: i64,
    ) -> Result<ArrayRef> {
        let a: &PrimitiveArray<T> = arr
            .as_primitive_opt()
            .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
        let mut b = Int64Builder::with_capacity(a.len());
        for i in 0..a.len() {
            if a.is_null(i) {
                b.append_null();
            } else {
                // Spark `unix_timestamp` truncates toward zero (`micros / 1_000_000`).
                b.append_value(a.value(i) / divisor);
            }
        }
        Ok(Arc::new(b.finish()))
    }
    let out_arr = match unit {
        TimeUnit::Second => trunc_div::<TimestampSecondType>(&arr, divisor)?,
        TimeUnit::Millisecond => trunc_div::<TimestampMillisecondType>(&arr, divisor)?,
        TimeUnit::Microsecond => trunc_div::<TimestampMicrosecondType>(&arr, divisor)?,
        TimeUnit::Nanosecond => trunc_div::<TimestampNanosecondType>(&arr, divisor)?,
    };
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
                let Some(s) = scalar_string_value(sv)? else {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Int64(None)));
                };
                let secs = self.formatted_string_to_seconds(s, format, spark_tz, safe)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(secs)))
            }
            ColumnarValue::Array(arr) => {
                let acc = StringColumnAccessor::try_new(arr.as_ref())?;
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
        let spark_tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let is_scalar = matches!(first, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let arr = unpack_if_encoded(&first.to_array(rows)?)?;
        let mut b = Int64Builder::with_capacity(arr.len());
        match leaf_dt {
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(date32_to_epoch_secs(a.value(i), &spark_tz));
                    }
                }
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        let days_i64 = a.value(i).div_euclid(86_400_000);
                        let days = i32::try_from(days_i64).map_err(|_| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date64 value {} out of Date32 range",
                                a.value(i)
                            )
                        })?;
                        b.append_value(date32_to_epoch_secs(days, &spark_tz));
                    }
                }
            }
            other => return exec_err!("expected Date32 or Date64, got {other}"),
        }
        let out: ArrayRef = Arc::new(b.finish());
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
        let Some(parsed) = timestamp_parse_result(format.parse_datetime_value(value), safe)? else {
            return Ok(None);
        };
        let naive_micros = parsed.datetime.and_utc().timestamp_micros();
        let utc_micros = if let Some(offset) = parsed.offset {
            let offset_micros = i64::from(offset.local_minus_utc()) * 1_000_000;
            let Some(u) = naive_micros.checked_sub(offset_micros) else {
                return timestamp_parse_result(Err::<i64, _>("timestamp offset overflow"), safe);
            };
            u
        } else {
            let eff_tz = if let Some(ref tz_name) = parsed.timezone {
                let Some(tz) = timestamp_parse_result(SparkTimeZone::parse(tz_name), safe)? else {
                    return Ok(None);
                };
                tz
            } else {
                *session_tz
            };
            let Some(u) = eff_tz.local_to_utc_micros(naive_micros) else {
                return timestamp_parse_result(Err::<i64, _>("timestamp out of range"), safe);
            };
            u
        };
        // Spark `unix_timestamp` truncates toward zero (`micros / 1_000_000`).
        Ok(Some(utc_micros / 1_000_000))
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
