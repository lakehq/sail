// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, Date32Array, PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    ArrowPrimitiveType, ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef,
    TimeUnit,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, ticks_per_day};
use sail_common::datetime::parse::{
    evaluate_special_date, parse_date_string, parse_special_datetime,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::{
    SparkSessionTimeZone, effective_query_start_utc_micros,
};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::convert_tz::date_utc_bounds_ticks;
use crate::scalar::datetime::make_date::finish_columnar;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, is_empty_or_any_all_null, make_timestamp_scalar, scalar_str_ref,
    unpack_array_if_encoded, with_timestamp_array,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Date {
    signature: Signature,
    is_try: bool,
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    ansi_mode: bool,
    force_nullable: bool,
    null_on_overflow: bool,
    structured_mode: bool,
}

impl Date {
    pub fn new(is_try: bool) -> Self {
        Self::from_parts(is_try, None, !is_try, false, is_try)
    }

    pub fn with_timezone(is_try: bool, timezone: Option<Arc<str>>) -> Self {
        Self::from_parts(is_try, timezone, !is_try, false, is_try)
    }

    pub fn from_parts(
        is_try: bool,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        force_nullable: bool,
        null_on_overflow: bool,
    ) -> Self {
        let parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            is_try,
            timezone,
            parsed_timezone,
            ansi_mode,
            force_nullable,
            null_on_overflow,
            structured_mode: false,
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }
    pub fn with_force_nullable(mut self, force_nullable: bool) -> Self {
        self.force_nullable = force_nullable;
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
    pub fn is_try(&self) -> bool {
        self.is_try
    }
    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
    pub fn force_nullable(&self) -> bool {
        self.force_nullable
    }
    pub fn null_on_overflow(&self) -> bool {
        self.null_on_overflow
    }
    pub fn structured_mode(&self) -> bool {
        self.structured_mode
    }
    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        if let Some(tz) = self.parsed_timezone {
            return Ok(tz);
        }
        if let Some(tz_str) = self.timezone() {
            SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))
        } else {
            Ok(SparkSessionTimeZone::resolve(config)?.1)
        }
    }

    pub fn string_to_date32(value: &str, is_try: bool) -> Result<Option<i32>> {
        Self::string_to_date32_with_mode(value, is_try, false)
    }

    fn string_to_date32_with_mode(
        value: &str,
        is_try: bool,
        structured_mode: bool,
    ) -> Result<Option<i32>> {
        if let Some(days) = parse_date_string(value) {
            return Ok(Some(days));
        }
        if is_try {
            return Ok(None);
        }
        if structured_mode {
            return exec_err!(
                "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed as DATE"
            );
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
        structured_mode: bool,
    ) -> Result<Option<i32>> {
        let res = format.parse_wide(value).and_then(|parsed| {
            if !structured_mode && (parsed.offset_secs.is_some() || parsed.timezone.is_some()) {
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

    fn convert_typed_1arg(
        &self,
        arg: &ColumnarValue,
        leaf_type: &DataType,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<Option<ColumnarValue>> {
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let out_arr: ArrayRef = match leaf_type {
            DataType::Date32 => unpack_array_if_encoded(&arg.to_array(rows)?)?,
            DataType::Date64 => {
                let arr = unpack_array_if_encoded(&arg.to_array(rows)?)?;
                let prim = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
                Arc::new(map_to_date32(prim, self.null_on_overflow, |ms| {
                    i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).ok()
                })?)
            }
            DataType::Timestamp(_, Some(_)) => {
                let tz = self.resolve_spark_tz(config)?;
                let arr = unpack_array_if_encoded(&arg.to_array(rows)?)?;
                let span = Cell::new(None::<UtcSpan>);
                Arc::new(with_timestamp_array!(&arr, |T, prim| {
                    map_to_date32(prim, self.null_on_overflow, |ticks| {
                        let mut s = span.get();
                        let d = tz.utc_ticks_to_days_with_span(ticks, T::UNIT, &mut s);
                        span.set(s);
                        d
                    })
                })?)
            }
            DataType::Timestamp(_, None) => {
                let arr = unpack_array_if_encoded(&arg.to_array(rows)?)?;
                Arc::new(with_timestamp_array!(&arr, |T, prim| {
                    let tpd = ticks_per_day(T::UNIT);
                    map_to_date32(prim, self.null_on_overflow, |ticks| {
                        i32::try_from(ticks.div_euclid(tpd)).ok()
                    })
                })?)
            }
            _ => return Ok(None),
        };
        Ok(Some(finish_columnar(out_arr, is_scalar)?))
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
        let field_nullable = |f: &Field| {
            f.is_nullable() || unpacked_values_nullable(f.data_type()) || f.data_type().is_null()
        };
        let typed_nullable = |dt: &DataType, arg_null: bool, force: bool| match dt {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, Some(_)) => {
                arg_null || self.null_on_overflow || force
            }
            _ => true,
        };
        let nullable = match args.arg_fields {
            [arg1] => typed_nullable(
                unwrap_dictionary_and_ree(arg1.data_type()),
                field_nullable(arg1),
                self.force_nullable,
            ),
            [arg1, fmt] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let (a_null, f_null) = (field_nullable(arg1), field_nullable(fmt));
                if matches!(
                    dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                ) {
                    typed_nullable(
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
            DataType::Date32,
            nullable,
        )))
    }

    fn should_evaluate_const(&self, args: &[&ScalarValue]) -> bool {
        !(!self.structured_mode
            && matches!(args, [arg] if scalar_str_ref(arg).ok().flatten().and_then(parse_special_datetime).is_some()))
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
                && let Some(days) = evaluate_special_date(s, &spark_tz, now_us)
            {
                return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                    ScalarValue::Date32(Some(days)),
                    None,
                )));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg]));
        }

        if args.len() == 2 {
            let (arg1, format) = args.two()?;
            if matches!(
                unwrap_dictionary_and_ree(&info.get_data_type(&arg1)?),
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            ) {
                let pruned = Self::from_parts(
                    self.is_try,
                    self.timezone.clone(),
                    self.ansi_mode,
                    self.force_nullable
                        || self.is_try
                        || !self.ansi_mode
                        || info.nullable(&format)?,
                    self.null_on_overflow,
                )
                .with_structured_mode(self.structured_mode);
                return Ok(ExprSimplifyResult::Simplified(
                    ScalarUDF::from(pruned).call(vec![arg1]),
                ));
            }
            return Ok(ExprSimplifyResult::Original(vec![arg1, format]));
        }

        Ok(ExprSimplifyResult::Original(args))
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [arg] = args else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(ScalarValue::Date32(Some(target_days)), _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        match arg.get_type(info.schema())? {
            DataType::Timestamp(unit, tz_opt) => {
                if self.null_on_overflow && matches!(unit, TimeUnit::Second | TimeUnit::Millisecond)
                {
                    return Ok(PreimageResult::None);
                }
                let (lo, hi, label) = if tz_opt.is_some() {
                    let Ok(tz) = self.resolve_spark_tz(info.config_options()) else {
                        return Ok(PreimageResult::None);
                    };
                    let Some((lo, hi)) = date_utc_bounds_ticks(&tz, *target_days, unit) else {
                        return Ok(PreimageResult::None);
                    };
                    (lo, hi, Some(Arc::from("UTC")))
                } else {
                    let Some(next_days) = target_days.checked_add(1) else {
                        return Ok(PreimageResult::None);
                    };
                    let tpd = i128::from(ticks_per_day(unit));
                    let (Ok(lo), Ok(hi)) = (
                        i64::try_from(i128::from(*target_days) * tpd),
                        i64::try_from(i128::from(next_days) * tpd),
                    ) else {
                        return Ok(PreimageResult::None);
                    };
                    (lo, hi, None)
                };
                Ok(PreimageResult::Range {
                    expr: arg.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lo, unit, label.clone()),
                        make_timestamp_scalar(hi, unit, label),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if let [input] = inputs
            && !self.null_on_overflow
        {
            let dt = input.range.data_type();
            let is_monotone = match unwrap_dictionary_and_ree(&dt) {
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => true,
                DataType::Timestamp(_, Some(_)) => self
                    .parsed_timezone
                    .is_some_and(|tz| tz.fixed_offset_secs().is_some()),
                _ => false,
            };
            if is_monotone {
                return Ok(input.sort_properties);
            }
        }
        Ok(SortProperties::Unordered)
    }

    fn evaluate_bounds(&self, _input: &[&Interval]) -> Result<Interval> {
        Interval::make_unbounded(&DataType::Date32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        let (arg, format) = match args.len() {
            1 => (args.one()?, None),
            2 => {
                let (a, f) = args.two()?;
                (a, Some(f))
            }
            _ => return exec_err!("spark_date requires 1 or 2 arguments"),
        };
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }

        let arg_dt = arg.data_type();
        if let Some(converted) = self.convert_typed_1arg(
            &arg,
            unwrap_dictionary_and_ree(&arg_dt),
            &config_options,
            number_rows,
        )? {
            return Ok(converted);
        }

        let safe = self.null_on_error();
        let all_scalar = matches!(&arg, ColumnarValue::Scalar(_))
            && format
                .as_ref()
                .is_none_or(|f| matches!(f, ColumnarValue::Scalar(_)));
        let rows = if all_scalar { 1 } else { number_rows };

        let out: Date32Array = match format {
            None => {
                if is_empty_or_any_all_null(rows, &[&arg]) {
                    return Ok(if all_scalar {
                        ColumnarValue::Scalar(ScalarValue::Date32(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
                    });
                }
                let val_acc = StringArgAccessor::try_from_columnar(&arg, rows)?;
                let mut special_ctx: Option<(SparkTimeZone, i64)> = None;
                (0..val_acc.len())
                    .map(|i| {
                        let Some(s) = val_acc.value_at(i) else {
                            return Ok(None);
                        };
                        if !self.structured_mode
                            && all_scalar
                            && parse_special_datetime(s).is_some()
                        {
                            let (tz, now_us) = match special_ctx {
                                Some(ctx) => ctx,
                                None => {
                                    let ctx = (
                                        self.resolve_spark_tz(&config_options)?,
                                        effective_query_start_utc_micros(&config_options, None),
                                    );
                                    special_ctx = Some(ctx);
                                    ctx
                                }
                            };
                            if let Some(d) = evaluate_special_date(s, &tz, now_us) {
                                return Ok(Some(d));
                            }
                        }
                        Self::string_to_date32_with_mode(s, safe, self.structured_mode)
                    })
                    .collect::<Result<_>>()?
            }
            Some(fmt_col) => {
                if is_empty_or_any_all_null(rows, &[&arg, &fmt_col]) {
                    return Ok(if all_scalar {
                        ColumnarValue::Scalar(ScalarValue::Date32(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
                    });
                }
                let val_acc = StringArgAccessor::try_from_columnar(&arg, rows)?;
                let fmt_acc = StringArgAccessor::try_from_columnar(&fmt_col, rows)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_date value and format arrays must have the same length"
                    );
                }
                let spark_tz = self.resolve_spark_tz(&config_options)?;
                let mut fmt_memo = StrMemo::<Arc<DateTimeFormat>>::new();
                (0..val_acc.len())
                    .map(|i| {
                        let (Some(s), Some(pat)) = (val_acc.value_at(i), fmt_acc.value_at(i))
                        else {
                            return Ok(None);
                        };
                        let fmt =
                            fmt_memo.get_or_try_insert(pat, DateTimeFormat::for_parsing_cached)?;
                        Self::formatted_string_to_date32(
                            s,
                            fmt.as_ref(),
                            &spark_tz,
                            safe,
                            self.structured_mode,
                        )
                    })
                    .collect::<Result<_>>()?
            }
        };
        finish_columnar(Arc::new(out), all_scalar)
    }
}

fn map_to_date32<T: ArrowPrimitiveType<Native = i64>>(
    prim: &PrimitiveArray<T>,
    null_on_overflow: bool,
    to_days: impl Fn(i64) -> Option<i32>,
) -> Result<Date32Array> {
    if null_on_overflow {
        Ok(prim.unary_opt::<_, Date32Type>(to_days))
    } else {
        prim.try_unary::<_, Date32Type, _>(|v| {
            to_days(v).ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))
        })
    }
}
