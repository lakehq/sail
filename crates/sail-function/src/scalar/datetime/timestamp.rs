// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, ticks_per_day, unit_rank, unit_scale_factor,
};
use sail_common::datetime::parse::{
    TimestampParseOptions, evaluate_special_timestamp, parse_iso_timestamp_ticks,
    parse_special_datetime, parse_timestamp_string,
};
use sail_common::datetime::system_now_utc_micros;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::{
    effective_query_start_utc_micros, session_spark_time_zone,
};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::convert_tz::{bijective_monotone_local_ticks, is_offset_stable_36h};
use crate::scalar::datetime::make_date::finish_columnar;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, is_empty_or_any_all_null, make_timestamp_scalar, scalar_str_ref,
    strip_dict_and_ree, unpack_array_if_encoded, with_timestamp_array, with_timestamp_unit,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

mod numeric;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum NumericTimestampMode {
    #[default]
    Ansi,
    Legacy,
    TryCast,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum TimestampParser {
    Ltz { default_timezone: String },
    Ntz,
}

fn cast_invalid_timestamp_err(
    value: &str,
    is_ltz: bool,
    structured_mode: bool,
) -> datafusion_common::DataFusionError {
    let target = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    if structured_mode {
        return exec_datafusion_err!(
            "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed as {target}"
        );
    }
    let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
    exec_datafusion_err!(
        "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"{target}\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
    )
}

#[derive(Clone, Copy)]
struct UnformattedParseOpts {
    is_ltz: bool,
    current_date_days: Option<i32>,
    now_utc_micros: i64,
    allow_special: bool,
    structured_mode: bool,
}

pub(crate) fn parse_unformatted_string_to_unit(
    value: &str,
    is_ltz: bool,
    session_tz: &SparkTimeZone,
    target_unit: TimeUnit,
    current_date_days: Option<i32>,
    now_utc_micros: i64,
    allow_special: bool,
) -> Result<i64> {
    parse_unformatted_with_mode(
        value,
        session_tz,
        target_unit,
        UnformattedParseOpts {
            is_ltz,
            current_date_days,
            now_utc_micros,
            allow_special,
            structured_mode: false,
        },
    )
}

fn parse_unformatted_with_mode(
    value: &str,
    session_tz: &SparkTimeZone,
    target_unit: TimeUnit,
    opts: UnformattedParseOpts,
) -> Result<i64> {
    let UnformattedParseOpts {
        is_ltz,
        current_date_days,
        now_utc_micros,
        allow_special,
        structured_mode,
    } = opts;
    if allow_special && !structured_mode && parse_special_datetime(value).is_some() {
        return evaluate_special_timestamp(value, session_tz, now_utc_micros, is_ltz, target_unit)
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting '{value}' to {target_unit:?}"
                )
            });
    }
    let quick = parse_timestamp_string(value);
    if let Some(ref p) = quick {
        if p.just_time && !is_ltz {
            return Err(cast_invalid_timestamp_err(value, false, structured_mode));
        }
        if !is_ltz && structured_mode && p.timezone.is_some() {
            return exec_err!(
                "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: Cannot parse TIMESTAMP_NTZ with explicit timezone or offset"
            );
        }
    }
    let parse_opts = TimestampParseOptions {
        allow_tz_for_ntz: !structured_mode,
        just_time_date_days: if quick.is_some_and(|p| p.timezone.is_some()) {
            None
        } else {
            current_date_days
        },
        now_utc_micros: Some(now_utc_micros),
    };
    parse_iso_timestamp_ticks(value, target_unit, is_ltz, session_tz, parse_opts)
        .map_err(|_| cast_invalid_timestamp_err(value, is_ltz, structured_mode))
}

impl TimestampParser {
    pub fn has_explicit_timezone(value: &str) -> bool {
        parse_timestamp_string(value).is_some_and(|parsed| parsed.timezone.is_some())
    }

    pub fn string_to_microseconds(&self, value: &str, safe: bool) -> Result<Option<i64>> {
        match self.parse_unformatted(value) {
            Ok(v) => Ok(Some(v)),
            Err(_) if safe => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn parse_unformatted(&self, value: &str) -> Result<i64> {
        let (is_ltz, tz) = match self {
            Self::Ltz { default_timezone } => (
                true,
                SparkTimeZone::parse(default_timezone).map_err(|e| exec_datafusion_err!("{e}"))?,
            ),
            Self::Ntz => (false, SparkTimeZone::FixedOffset(0)),
        };
        parse_unformatted_string_to_unit(
            value,
            is_ltz,
            &tz,
            TimeUnit::Microsecond,
            None,
            system_now_utc_micros(),
            true,
        )
    }
}

fn is_numeric_or_decimal(dt: &DataType) -> bool {
    dt.is_numeric()
        || matches!(
            dt,
            DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
}

fn rescale_ticks<In, Out>(
    arr: &PrimitiveArray<In>,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<Out>>
where
    In: ArrowPrimitiveType<Native = i64>,
    Out: ArrowPrimitiveType<Native = i64>,
{
    if from_unit == to_unit {
        return Ok(PrimitiveArray::<Out>::new(
            arr.values().clone(),
            arr.nulls().cloned(),
        ));
    }
    let factor = unit_scale_factor(from_unit, to_unit);
    if unit_rank(from_unit) > unit_rank(to_unit) {
        return Ok(arr.unary(|v| v.div_euclid(factor)));
    }
    if null_on_overflow {
        Ok(arr.unary_opt(|v| v.checked_mul(factor)))
    } else {
        arr.try_unary(|v| {
            v.checked_mul(factor).ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting {from_unit:?} to {to_unit:?}"
                )
            })
        })
    }
}

fn shift_timestamp_array<T: ArrowTimestampType>(
    arr: &PrimitiveArray<T>,
    from_is_ltz: bool,
    to_is_ltz: bool,
    spark_tz: &SparkTimeZone,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<T>> {
    match (from_is_ltz, to_is_ltz) {
        (true, true) | (false, false) => Ok(arr.clone()),
        (true, false) => spark_tz
            .utc_to_local_ticks_array::<T>(arr, null_on_overflow)
            .map_err(|e| exec_datafusion_err!("{e}")),
        (false, true) => spark_tz
            .local_to_utc_ticks_array::<T>(arr, null_on_overflow)
            .map_err(|e| exec_datafusion_err!("{e}")),
    }
}

fn finish_option_ticks(values: Vec<Option<i64>>, unit: TimeUnit, is_ltz: bool) -> ArrayRef {
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    with_timestamp_unit!(unit, |T| {
        Arc::new(PrimitiveArray::<T>::from_iter(values).with_timezone_opt(tz)) as ArrayRef
    })
}

/// Spark-compatible `to_timestamp*` / `try_to_timestamp` and `CAST` / `TRY_CAST` to
/// `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ` across all 4 Arrow `TimeUnit`s.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Timestamp {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    is_ltz: bool,
    target_unit: TimeUnit,
    ansi_mode: bool,
    is_try: bool,
    current_date_days: Option<i32>,
    force_nullable: bool,
    numeric_mode: NumericTimestampMode,
    null_on_overflow: bool,
    structured_mode: bool,
    signature: Signature,
}

impl Timestamp {
    pub fn try_new(timezone: Option<Arc<str>>, ansi_mode: bool, is_try: bool) -> Result<Self> {
        let parsed_timezone = timezone
            .as_deref()
            .map(|tz| SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")))
            .transpose()?;
        let is_ltz = timezone.is_some();
        let numeric_mode = if ansi_mode && !is_try {
            NumericTimestampMode::Ansi
        } else {
            NumericTimestampMode::Legacy
        };
        Ok(Self {
            timezone,
            parsed_timezone,
            is_ltz,
            target_unit: TimeUnit::Microsecond,
            ansi_mode,
            is_try,
            current_date_days: None,
            force_nullable: false,
            numeric_mode,
            null_on_overflow: false,
            structured_mode: false,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    pub fn with_is_ltz(mut self, is_ltz: bool) -> Self {
        self.is_ltz = is_ltz;
        self
    }
    pub fn with_target_unit(mut self, target_unit: TimeUnit) -> Self {
        self.target_unit = target_unit;
        self
    }
    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
        self
    }
    pub fn with_force_nullable(mut self, force_nullable: bool) -> Self {
        self.force_nullable = force_nullable;
        self
    }
    pub fn with_numeric_mode(mut self, numeric_mode: NumericTimestampMode) -> Self {
        self.numeric_mode = numeric_mode;
        self
    }
    pub fn with_null_on_overflow(mut self, null_on_overflow: bool) -> Self {
        self.null_on_overflow = null_on_overflow;
        self
    }
    pub fn with_structured_mode(mut self, structured_mode: bool) -> Self {
        self.structured_mode = structured_mode;
        self
    }
    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }
    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }
    pub fn target_unit(&self) -> TimeUnit {
        self.target_unit
    }
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
    pub fn is_try(&self) -> bool {
        self.is_try
    }
    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }
    pub fn force_nullable(&self) -> bool {
        self.force_nullable
    }
    pub fn numeric_mode(&self) -> NumericTimestampMode {
        self.numeric_mode
    }
    pub fn null_on_overflow(&self) -> bool {
        self.null_on_overflow
    }
    pub fn structured_mode(&self) -> bool {
        self.structured_mode
    }

    fn timestamp_type(&self) -> DataType {
        DataType::Timestamp(self.target_unit, self.is_ltz.then(|| Arc::from("UTC")))
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        if let Some(tz) = self.parsed_timezone {
            return Ok(tz);
        }
        match self.timezone.as_deref() {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn clone_updated(&self, current_date_days: Option<i32>, force_nullable: bool) -> Self {
        Self {
            timezone: self.timezone.clone(),
            parsed_timezone: self.parsed_timezone,
            is_ltz: self.is_ltz,
            target_unit: self.target_unit,
            ansi_mode: self.ansi_mode,
            is_try: self.is_try,
            current_date_days,
            force_nullable,
            numeric_mode: self.numeric_mode,
            null_on_overflow: self.null_on_overflow,
            structured_mode: self.structured_mode,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn typed_1arg_nullable(&self, arg1_dt: &DataType, arg1_null: bool, force: bool) -> bool {
        match arg1_dt {
            DataType::Date32 | DataType::Date64 => {
                !self.is_ltz || arg1_null || self.null_on_overflow || force
            }
            DataType::Timestamp(from_unit, from_tz) => {
                if from_tz.is_some() == self.is_ltz
                    && unit_rank(*from_unit) >= unit_rank(self.target_unit)
                {
                    arg1_null || force
                } else {
                    arg1_null || self.null_on_overflow || force
                }
            }
            dt if is_numeric_or_decimal(dt) && self.is_ltz => {
                let numeric_null = if self.numeric_mode == NumericTimestampMode::TryCast {
                    !matches!(dt, DataType::Int64)
                } else {
                    matches!(
                        dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
                };
                arg1_null || numeric_null || force
            }
            _ => true,
        }
    }

    fn convert_date_to_timestamp(
        &self,
        arg: &ColumnarValue,
        is_date64: bool,
        spark_tz: &SparkTimeZone,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let array =
            unpack_array_if_encoded(&arg.to_array(if is_scalar { 1 } else { number_rows })?)?;
        let tpd = i128::from(ticks_per_day(self.target_unit));
        let days_to_ticks = |days: i32| -> Option<i64> {
            if self.is_ltz {
                spark_tz.days_to_utc_ticks(days, self.target_unit)
            } else {
                i64::try_from(i128::from(days) * tpd).ok()
            }
        };
        let out_tz: Option<Arc<str>> = self.is_ltz.then(|| Arc::from("UTC"));
        let out_arr: ArrayRef = with_timestamp_unit!(self.target_unit, |OutTy| {
            let built: PrimitiveArray<OutTy> = if is_date64 {
                let a = array
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64 array"))?;
                let f = |ms: i64| {
                    i32::try_from(ms.div_euclid(MILLIS_PER_DAY))
                        .ok()
                        .and_then(days_to_ticks)
                };
                if self.null_on_overflow {
                    a.unary_opt(f)
                } else {
                    a.try_unary(|ms| {
                        f(ms).ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date64 {ms} overflows TIMESTAMP"
                            )
                        })
                    })?
                }
            } else {
                let a = array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
                if self.null_on_overflow {
                    a.unary_opt(days_to_ticks)
                } else {
                    a.try_unary(|d| {
                        days_to_ticks(d).ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] DATE(days={d}) overflows TIMESTAMP"
                            )
                        })
                    })?
                }
            };
            Arc::new(built.with_timezone_opt(out_tz)) as ArrayRef
        });
        finish_columnar(out_arr, is_scalar)
    }

    fn convert_timestamp_to_timestamp(
        &self,
        arg: &ColumnarValue,
        from_is_ltz: bool,
        spark_tz: &SparkTimeZone,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let array =
            unpack_array_if_encoded(&arg.to_array(if is_scalar { 1 } else { number_rows })?)?;
        let out_tz: Option<Arc<str>> = self.is_ltz.then(|| Arc::from("UTC"));
        let out_arr: ArrayRef = with_timestamp_array!(&array, |InTy, a| {
            let src_unit = InTy::UNIT;
            with_timestamp_unit!(self.target_unit, |OutTy| {
                // Downscale before shifting when narrowing precision so integer-second timezone
                // shifts cannot spuriously overflow fine-grained `Nanosecond` ticks.
                let shifted_out: PrimitiveArray<OutTy> =
                    if unit_rank(src_unit) > unit_rank(self.target_unit) {
                        let down: PrimitiveArray<OutTy> =
                            rescale_ticks(a, src_unit, self.target_unit, self.null_on_overflow)?;
                        shift_timestamp_array(
                            &down,
                            from_is_ltz,
                            self.is_ltz,
                            spark_tz,
                            self.null_on_overflow,
                        )?
                    } else {
                        let shifted = shift_timestamp_array(
                            a,
                            from_is_ltz,
                            self.is_ltz,
                            spark_tz,
                            self.null_on_overflow,
                        )?;
                        rescale_ticks(&shifted, src_unit, self.target_unit, self.null_on_overflow)?
                    };
                Ok(Arc::new(shifted_out.with_timezone_opt(out_tz)) as ArrayRef)
            })
        })?;
        finish_columnar(out_arr, is_scalar)
    }
}

impl ScalarUDFImpl for Timestamp {
    fn name(&self) -> &str {
        match (self.is_ltz, self.is_try) {
            (true, false) => "to_timestamp",
            (false, false) => "to_timestamp_ntz",
            (_, true) => "try_to_timestamp",
        }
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
        let field_null = |f: &Field| {
            f.is_nullable() || unpacked_values_nullable(f.data_type()) || f.data_type().is_null()
        };
        let nullable = match args.arg_fields {
            [arg1] => self.typed_1arg_nullable(
                unwrap_dictionary_and_ree(arg1.data_type()),
                field_null(arg1),
                self.force_nullable,
            ),
            [arg1, fmt] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let (a_null, f_null) = (field_null(arg1), field_null(fmt));
                if matches!(
                    dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                ) {
                    self.typed_1arg_nullable(
                        dt,
                        a_null,
                        self.force_nullable || self.is_try || !self.ansi_mode || f_null,
                    )
                } else {
                    self.is_try || !self.ansi_mode || a_null || f_null || self.force_nullable
                }
            }
            _ => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.timestamp_type(),
            nullable,
        )))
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
            dt if is_numeric_or_decimal(dt) && arg_types.len() == 1 && self.is_ltz => {
                strip_dict_and_ree(first)
            }
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Null => strip_dict_and_ree(first),
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, TIMESTAMP, or NULL",
                    other,
                ));
            }
        };
        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                dt if dt.is_string() => coerced.push(strip_dict_and_ree(format)),
                DataType::Null => coerced.push(DataType::Utf8),
                other => return Err(unsupported_data_type_exec_err(self.name(), "STRING", other)),
            }
        }
        Ok(coerced)
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        if let [arg] = args
            && let Ok(Some(s)) = scalar_str_ref(arg)
            && ((!self.structured_mode && parse_special_datetime(s).is_some())
                || parse_timestamp_string(s).is_some_and(|p| p.just_time))
        {
            return false;
        }
        true
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let spark_tz = self.resolve_spark_tz(info.config_options())?;
        let now_us = info
            .query_execution_start_time()
            .map(|dt| dt.timestamp_micros())
            .unwrap_or_else(|| effective_query_start_utc_micros(info.config_options(), None));

        if args.len() == 1 {
            let arg = args.one()?;
            if !self.structured_mode
                && let Expr::Literal(ref sv, _) = arg
                && let Ok(Some(s)) = scalar_str_ref(sv)
                && let Some(ticks) =
                    evaluate_special_timestamp(s, &spark_tz, now_us, self.is_ltz, self.target_unit)
            {
                return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                    make_timestamp_scalar(
                        ticks,
                        self.target_unit,
                        self.is_ltz.then(|| Arc::from("UTC")),
                    ),
                    None,
                )));
            }
            if self.is_ltz
                && self.current_date_days.is_none()
                && unwrap_dictionary_and_ree(&info.get_data_type(&arg)?).is_string()
                && let Some(days) = spark_tz.current_date_days(now_us)
            {
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(self.clone_updated(Some(days), self.force_nullable))
                        .call(vec![arg]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg]));
        }

        if args.len() == 2 {
            let (arg1, fmt) = args.two()?;
            if matches!(
                unwrap_dictionary_and_ree(&info.get_data_type(&arg1)?),
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            ) {
                let pruned = self.clone_updated(
                    self.current_date_days,
                    self.force_nullable || self.is_try || !self.ansi_mode || info.nullable(&fmt)?,
                );
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(pruned).call(vec![arg1]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg1, fmt]));
        }

        Ok(ExprSimplifyResult::Original(args))
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        if self.is_try || self.null_on_overflow {
            return Ok(PreimageResult::None);
        }
        let ([arg], Expr::Literal(lit_val, _)) = (args, lit_expr) else {
            return Ok(PreimageResult::None);
        };
        let u_const = match (lit_val, self.target_unit) {
            (ScalarValue::TimestampSecond(Some(v), tz), TimeUnit::Second)
            | (ScalarValue::TimestampMillisecond(Some(v), tz), TimeUnit::Millisecond)
            | (ScalarValue::TimestampMicrosecond(Some(v), tz), TimeUnit::Microsecond)
            | (ScalarValue::TimestampNanosecond(Some(v), tz), TimeUnit::Nanosecond)
                if tz.is_some() == self.is_ltz =>
            {
                *v
            }
            _ => return Ok(PreimageResult::None),
        };

        match info.get_data_type(arg)? {
            DataType::Date32 if self.target_unit != TimeUnit::Nanosecond => {
                let (lo, hi) = if self.is_ltz {
                    let Ok(tz) = self.resolve_spark_tz(info.config_options()) else {
                        return Ok(PreimageResult::None);
                    };
                    let Some(d) = tz.utc_ticks_to_days(u_const, self.target_unit) else {
                        return Ok(PreimageResult::None);
                    };
                    let (Some(d_prev), Some(d_next)) = (d.checked_sub(1), d.checked_add(1)) else {
                        return Ok(PreimageResult::None);
                    };
                    let (Some(s_prev), Some(s_d), Some(s_next)) = (
                        tz.days_to_utc_ticks(d_prev, self.target_unit),
                        tz.days_to_utc_ticks(d, self.target_unit),
                        tz.days_to_utc_ticks(d_next, self.target_unit),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    if !(s_prev < s_d && s_d <= u_const && u_const < s_next)
                        || !is_offset_stable_36h(&tz, s_d, self.target_unit)
                        || !is_offset_stable_36h(&tz, s_next, self.target_unit)
                    {
                        return Ok(PreimageResult::None);
                    }
                    (if u_const == s_d { d } else { d_next }, d_next)
                } else {
                    let tpd = ticks_per_day(self.target_unit);
                    let Ok(d) = i32::try_from(u_const.div_euclid(tpd)) else {
                        return Ok(PreimageResult::None);
                    };
                    let Some(d_next) = d.checked_add(1) else {
                        return Ok(PreimageResult::None);
                    };
                    (
                        if u_const.rem_euclid(tpd) == 0 {
                            d
                        } else {
                            d_next
                        },
                        d_next,
                    )
                };
                Ok(PreimageResult::Range {
                    expr: arg.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(lo)),
                        ScalarValue::Date32(Some(hi)),
                    )?),
                })
            }
            DataType::Timestamp(from_unit, from_tz)
                if unit_rank(from_unit) >= unit_rank(self.target_unit) =>
            {
                let unshifted = if from_tz.is_some() == self.is_ltz {
                    u_const
                } else {
                    let Ok(tz) = self.resolve_spark_tz(info.config_options()) else {
                        return Ok(PreimageResult::None);
                    };
                    if self.is_ltz {
                        let Some(w) =
                            bijective_monotone_local_ticks(&tz, u_const, self.target_unit)
                        else {
                            return Ok(PreimageResult::None);
                        };
                        w
                    } else {
                        let Some(u) = tz.local_to_utc_ticks(u_const, self.target_unit) else {
                            return Ok(PreimageResult::None);
                        };
                        if tz.utc_to_local_ticks(u, self.target_unit) != Some(u_const)
                            || !is_offset_stable_36h(&tz, u, self.target_unit)
                        {
                            return Ok(PreimageResult::None);
                        }
                        u
                    }
                };
                let (lo, hi) = if from_unit == self.target_unit {
                    let Some(hi) = unshifted.checked_add(1) else {
                        return Ok(PreimageResult::None);
                    };
                    (unshifted, hi)
                } else {
                    let factor = unit_scale_factor(from_unit, self.target_unit);
                    let Some(lo) = unshifted.checked_mul(factor) else {
                        return Ok(PreimageResult::None);
                    };
                    let Some(hi) = lo.checked_add(factor) else {
                        return Ok(PreimageResult::None);
                    };
                    (lo, hi)
                };
                Ok(PreimageResult::Range {
                    expr: arg.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lo, from_unit, from_tz.clone()),
                        make_timestamp_scalar(hi, from_unit, from_tz),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        if !matches!(args.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        let out_dt = self.timestamp_type();
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let first_dt = first.data_type();
        let spark_tz = self.resolve_spark_tz(&config_options)?;

        match unwrap_dictionary_and_ree(&first_dt) {
            DataType::Date32 => {
                return self.convert_date_to_timestamp(first, false, &spark_tz, number_rows);
            }
            DataType::Date64 => {
                return self.convert_date_to_timestamp(first, true, &spark_tz, number_rows);
            }
            DataType::Timestamp(_, from_tz) => {
                return self.convert_timestamp_to_timestamp(
                    first,
                    from_tz.is_some(),
                    &spark_tz,
                    number_rows,
                );
            }
            dt if is_numeric_or_decimal(dt) && args.len() == 1 && self.is_ltz => {
                let is_scalar = matches!(first, ColumnarValue::Scalar(_));
                let arr = first.to_array(if is_scalar { 1 } else { number_rows })?;
                let res = numeric::timestamp_from_seconds(
                    &arr,
                    self.target_unit,
                    self.is_ltz,
                    self.numeric_mode,
                )?;
                return finish_columnar(res, is_scalar);
            }
            _ => {}
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        if is_empty_or_any_all_null(rows, &args) {
            return Ok(if all_scalars {
                ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
            } else {
                ColumnarValue::Array(new_null_array(&out_dt, rows))
            });
        }

        let safe = self.is_try || !self.ansi_mode;
        let now_us = effective_query_start_utc_micros(&config_options, None);
        let values: Vec<Option<i64>> = match args.as_slice() {
            [arg] => {
                let val_acc = StringArgAccessor::try_from_columnar(arg, rows)?;
                let parse_opts = UnformattedParseOpts {
                    is_ltz: self.is_ltz,
                    current_date_days: self.current_date_days,
                    now_utc_micros: now_us,
                    allow_special: all_scalars && !self.structured_mode,
                    structured_mode: self.structured_mode,
                };
                (0..val_acc.len())
                    .map(|i| match val_acc.value_at(i) {
                        None => Ok(None),
                        Some(s) => match parse_unformatted_with_mode(
                            s,
                            &spark_tz,
                            self.target_unit,
                            parse_opts,
                        ) {
                            Ok(v) => Ok(Some(v)),
                            Err(_) if safe => Ok(None),
                            Err(e) => Err(e),
                        },
                    })
                    .collect::<Result<_>>()?
            }
            [arg, fmt] => {
                let val_acc = StringArgAccessor::try_from_columnar(arg, rows)?;
                let fmt_acc = StringArgAccessor::try_from_columnar(fmt, rows)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_timestamp value and format arrays must have the same length"
                    );
                }
                let mut fmt_memo = StrMemo::<Arc<DateTimeFormat>>::new();
                (0..val_acc.len())
                    .map(|i| {
                        let (Some(s), Some(pat)) = (val_acc.value_at(i), fmt_acc.value_at(i))
                        else {
                            return Ok(None);
                        };
                        let compiled =
                            fmt_memo.get_or_try_insert(pat, DateTimeFormat::for_parsing_cached)?;
                        let res = compiled.parse_wide(s).and_then(|parsed| {
                            if self.is_ltz {
                                parsed.to_utc_ticks(self.target_unit, &spark_tz)
                            } else {
                                parsed.to_ntz_ticks(self.target_unit, !self.structured_mode)
                            }
                        });
                        match res {
                            Ok(v) => Ok(Some(v)),
                            Err(_) if safe => Ok(None),
                            Err(e) => exec_err!(
                                "[CANNOT_PARSE_TIMESTAMP] Text '{s}' could not be parsed: {e}"
                            ),
                        }
                    })
                    .collect::<Result<_>>()?
            }
            other => return Err(invalid_arg_count_exec_err(self.name(), (1, 2), other.len())),
        };
        finish_columnar(
            finish_option_ticks(values, self.target_unit, self.is_ltz),
            all_scalars,
        )
    }
}
