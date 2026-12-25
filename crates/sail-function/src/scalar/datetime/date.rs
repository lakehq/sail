// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, Date32Array, new_empty_array, new_null_array};
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::parse::parse_date_string;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::scalar::conversion::spark_cast::temporal::{
    cast_date64_array_to_date32, cast_timestamp_array_to_date32_with_tz,
};
use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, StringArgAccessor, is_empty_or_any_all_null, resolve_pinned_tz,
    unpack_columnar_to_array, wrap_columnar_output,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::string::utils::memo::StrMemo;

/// Spark 2-argument formatted date parser (`to_date(str, fmt)` / `try_to_date(str, fmt)`).
/// All 1-argument `to_date(expr)` / `CAST(expr AS DATE)` operations route through `SparkCast`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Date {
    signature: Signature,
    is_try: bool,
    timezone: Option<PinnedTimeZone>,
    ansi_mode: bool,
}

impl Date {
    pub fn from_parts(is_try: bool, timezone: Option<Arc<str>>, ansi_mode: bool) -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            is_try,
            timezone: PinnedTimeZone::from_opt(timezone),
            ansi_mode,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_ref().map(PinnedTimeZone::as_str)
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    /// Parses an unformatted ISO date string to Arrow `Date32` epoch days (used by partition value parsing).
    pub fn string_to_date32(value: &str, safe: bool) -> Result<Option<i32>> {
        if let Some(days) = parse_date_string(value) {
            return Ok(Some(days));
        }
        if safe {
            return Ok(None);
        }
        let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
        exec_err!(
            "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
        )
    }

    fn formatted_string_to_date32(
        value: &str,
        format: &DateTimeFormat,
        session_tz: &SparkTimeZone,
        safe: bool,
    ) -> Result<Option<i32>> {
        let res = format.parse_wide(value).and_then(|parsed| {
            if parsed.offset_secs.is_some() || parsed.timezone.is_some() {
                let utc_s = parsed.to_utc_ticks(TimeUnit::Second, session_tz)?;
                session_tz
                    .utc_ticks_to_days(utc_s, TimeUnit::Second)
                    .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))
            } else {
                parsed.to_date32()
            }
        });
        match res {
            Ok(v) => Ok(Some(v)),
            Err(_) if safe => Ok(None),
            Err(e) => exec_err!("[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: {e}"),
        }
    }

    fn eval_typed_2arg(
        &self,
        arg: &ColumnarValue,
        spark_tz: &SparkTimeZone,
        rows: usize,
        all_scalar: bool,
    ) -> Result<ColumnarValue> {
        let arr = unpack_columnar_to_array(arg, rows)?;
        let out = match arr.data_type() {
            DataType::Date32 => arr,
            DataType::Date64 => cast_date64_array_to_date32(&arr, self.is_try)?,
            DataType::Timestamp(_, _) => {
                cast_timestamp_array_to_date32_with_tz(&arr, *spark_tz, self.is_try)?
            }
            other => {
                return exec_err!(
                    "`spark_date` expects STRING, DATE, or TIMESTAMP input, got {other}"
                );
            }
        };
        wrap_columnar_output(out, all_scalar)
    }
}

impl ScalarUDFImpl for Date {
    fn name(&self) -> &str {
        "spark_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = self.null_on_error()
            || args.arg_fields.iter().any(|f| {
                f.is_nullable()
                    || unwrap_dictionary_and_ree(f.data_type()).is_null()
                    || unpacked_values_nullable(f.data_type())
            });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn is_strict(&self) -> bool {
        // Typed DATE/TIMESTAMP inputs ignore a NULL format argument, returning non-null.
        false
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg, fmt_col] = args.args.as_slice() else {
            return exec_err!(
                "`spark_date` formatted parser expects 2 arguments, got {}",
                args.args.len()
            );
        };
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }
        let all_scalar = matches!(
            (arg, fmt_col),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let rows = if all_scalar { 1 } else { args.number_rows };
        let arg_dt = arg.data_type();
        let arg_leaf = unwrap_dictionary_and_ree(&arg_dt);
        if matches!(arg_leaf, DataType::Null) {
            return Ok(if all_scalar {
                ColumnarValue::Scalar(ScalarValue::Date32(None))
            } else {
                ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
            });
        }
        if matches!(
            arg_leaf,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        ) {
            if is_empty_or_any_all_null(rows, &[arg]) {
                return Ok(if all_scalar {
                    ColumnarValue::Scalar(ScalarValue::Date32(None))
                } else {
                    ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
                });
            }
            let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?;
            return self.eval_typed_2arg(arg, &spark_tz, rows, all_scalar);
        }
        if is_empty_or_any_all_null(rows, &[arg, fmt_col]) {
            return Ok(if all_scalar {
                ColumnarValue::Scalar(ScalarValue::Date32(None))
            } else {
                ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
            });
        }

        let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?;
        let fmt_acc = StringArgAccessor::try_from_columnar(fmt_col, rows)?;

        let val_acc = StringArgAccessor::try_from_columnar(arg, rows)?;
        if val_acc.len() != fmt_acc.len() {
            return exec_err!("spark_date value and format arrays must have the same length");
        }
        let safe = self.null_on_error();

        let out: Date32Array = if let Some(scalar_pat) = fmt_acc.as_scalar_str() {
            let Some(pat) = scalar_pat else {
                return wrap_columnar_output(
                    new_null_array(&DataType::Date32, val_acc.len()),
                    all_scalar,
                );
            };
            let compiled = DateTimeFormat::for_parsing_cached(pat)?;
            (0..val_acc.len())
                .map(|i| match val_acc.value_at(i) {
                    None => Ok(None),
                    Some(s) => {
                        Self::formatted_string_to_date32(s, compiled.as_ref(), &spark_tz, safe)
                    }
                })
                .collect::<Result<_>>()?
        } else {
            let mut fmt_memo = StrMemo::<Arc<DateTimeFormat>>::new();
            (0..val_acc.len())
                .map(|i| {
                    let (Some(s), Some(pat)) = (val_acc.value_at(i), fmt_acc.value_at(i)) else {
                        return Ok(None);
                    };
                    let fmt =
                        fmt_memo.get_or_try_insert_ref(pat, DateTimeFormat::for_parsing_cached)?;
                    Self::formatted_string_to_date32(s, fmt.as_ref(), &spark_tz, safe)
                })
                .collect::<Result<_>>()?
        };
        wrap_columnar_output(Arc::new(out), all_scalar)
    }
}
