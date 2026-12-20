// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, NullBufferBuilder, new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_DAY, SECONDS_PER_DAY,
};
use sail_common::datetime::parse::parse_date_string;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::convert_tz::{
    date_utc_bounds_ticks, make_timestamp_scalar, unpack_if_encoded,
};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, evaluate_special_date, is_empty_or_any_all_null,
    parse_special_datetime_kind, scalar_string_value,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Date {
    signature: Signature,
    is_try: bool,
    timezone: Option<Arc<str>>,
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
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            is_try,
            timezone,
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

    fn resolve_spark_tz(
        &self,
        config: &datafusion_common::config::ConfigOptions,
    ) -> Result<SparkTimeZone> {
        if let Some(tz_str) = self.timezone() {
            SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))
        } else {
            let (_, tz, _) = SparkSessionTimeZone::resolve(config)?;
            Ok(tz)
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
            return Err(exec_datafusion_err!(
                "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed as DATE"
            ));
        }
        let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
        Err(exec_datafusion_err!(
            "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
        ))
    }

    fn formatted_string_to_date32(
        value: &str,
        format: &DateTimeFormat,
        safe: bool,
    ) -> Result<Option<i32>> {
        match format
            .parse_wide(value)
            .and_then(|parsed| parsed.to_date32())
        {
            Ok(v) => Ok(Some(v)),
            Err(_) if safe => Ok(None),
            Err(e) => Err(exec_datafusion_err!(
                "[CANNOT_PARSE_TIMESTAMP] Text '{value}' could not be parsed: {e}"
            )),
        }
    }

    fn fixed_offset_date(
        &self,
        timestamp: ColumnarValue,
        unit: TimeUnit,
        offset_seconds: i32,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let tz = SparkTimeZone::FixedOffset(offset_seconds);
        self.convert_ltz_timestamp(&timestamp, unit, &tz, number_rows)
    }

    fn convert_ltz_timestamp(
        &self,
        timestamp: &ColumnarValue,
        unit: TimeUnit,
        tz: &SparkTimeZone,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(timestamp, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_if_encoded(&timestamp.to_array(rows)?)?;
        let out: Date32Array = match unit {
            TimeUnit::Second => {
                ltz_array_to_date32::<TimestampSecondType>(&array, tz, self.null_on_overflow)?
            }
            TimeUnit::Millisecond => {
                ltz_array_to_date32::<TimestampMillisecondType>(&array, tz, self.null_on_overflow)?
            }
            TimeUnit::Microsecond => {
                ltz_array_to_date32::<TimestampMicrosecondType>(&array, tz, self.null_on_overflow)?
            }
            TimeUnit::Nanosecond => {
                ltz_array_to_date32::<TimestampNanosecondType>(&array, tz, self.null_on_overflow)?
            }
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }

    fn convert_ntz_timestamp(
        &self,
        timestamp: &ColumnarValue,
        unit: TimeUnit,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let is_scalar = matches!(timestamp, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_if_encoded(&timestamp.to_array(rows)?)?;
        let out: Date32Array = match unit {
            TimeUnit::Second => ntz_array_to_date32::<TimestampSecondType>(
                &array,
                SECONDS_PER_DAY,
                self.null_on_overflow,
            )?,
            TimeUnit::Millisecond => ntz_array_to_date32::<TimestampMillisecondType>(
                &array,
                MILLIS_PER_DAY,
                self.null_on_overflow,
            )?,
            TimeUnit::Microsecond => ntz_array_to_date32::<TimestampMicrosecondType>(
                &array,
                MICROS_PER_DAY,
                self.null_on_overflow,
            )?,
            TimeUnit::Nanosecond => ntz_array_to_date32::<TimestampNanosecondType>(
                &array,
                NANOS_PER_DAY,
                self.null_on_overflow,
            )?,
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }

    fn convert_typed_1arg(
        &self,
        arg: &ColumnarValue,
        leaf_type: &DataType,
        config: &datafusion_common::config::ConfigOptions,
        number_rows: usize,
    ) -> Result<Option<ColumnarValue>> {
        match leaf_type {
            DataType::Date32 => {
                let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
                let rows = if is_scalar { 1 } else { number_rows };
                let arr = unpack_if_encoded(&arg.to_array(rows)?)?;
                if is_scalar {
                    Ok(Some(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        arr.as_ref(),
                        0,
                    )?)))
                } else {
                    Ok(Some(ColumnarValue::Array(arr)))
                }
            }
            DataType::Date64 => {
                let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
                let rows = if is_scalar { 1 } else { number_rows };
                let arr = unpack_if_encoded(&arg.to_array(rows)?)?;
                let prim = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64Array"))?;
                let mut values = Vec::with_capacity(prim.len());
                let mut nulls = NullBufferBuilder::new(prim.len());
                for (i, &ms) in prim.values().iter().enumerate() {
                    if prim.is_null(i) {
                        values.push(0);
                        nulls.append_null();
                    } else if let Ok(d) = i32::try_from(ms.div_euclid(MILLIS_PER_DAY)) {
                        values.push(d);
                        nulls.append_non_null();
                    } else if self.null_on_overflow {
                        values.push(0);
                        nulls.append_null();
                    } else {
                        return exec_err!("[DATETIME_OVERFLOW] Date64 value {ms} overflows Date32");
                    }
                }
                let out = Date32Array::new(ScalarBuffer::from(values), nulls.finish());
                if is_scalar {
                    Ok(Some(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &out, 0,
                    )?)))
                } else {
                    Ok(Some(ColumnarValue::Array(Arc::new(out))))
                }
            }
            DataType::Timestamp(unit, Some(_)) => {
                let tz = self.resolve_spark_tz(config)?;
                Ok(Some(self.convert_ltz_timestamp(
                    arg,
                    *unit,
                    &tz,
                    number_rows,
                )?))
            }
            DataType::Timestamp(unit, None) => {
                Ok(Some(self.convert_ntz_timestamp(arg, *unit, number_rows)?))
            }
            _ => Ok(None),
        }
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
        let typed_nullable = |arg1_dt: &DataType, arg1_nullable: bool, force_nullable: bool| {
            match arg1_dt {
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, Some(_)) => {
                    arg1_nullable || self.null_on_overflow || force_nullable
                }
                // `Cast.forceNullable(TimestampNTZType, DateType) == true` & `String -> Date` == true.
                _ => true,
            }
        };
        let nullable = match args.arg_fields {
            [arg1] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let arg1_nullable = arg1.is_nullable()
                    || unpacked_values_nullable(arg1.data_type())
                    || dt.is_null();
                typed_nullable(dt, arg1_nullable, self.force_nullable)
            }
            [timestamp, offset]
                if !self.is_try
                    && !self.null_on_overflow
                    && matches!(
                        unwrap_dictionary_and_ree(timestamp.data_type()),
                        DataType::Timestamp(_, Some(_))
                    )
                    && offset.data_type() == &DataType::Int32 =>
            {
                timestamp.is_nullable()
                    || unpacked_values_nullable(timestamp.data_type())
                    || offset.is_nullable()
                    || self.force_nullable
            }
            [arg1, fmt] => {
                let dt = unwrap_dictionary_and_ree(arg1.data_type());
                let fmt_dt = unwrap_dictionary_and_ree(fmt.data_type());
                let arg1_nullable = arg1.is_nullable()
                    || unpacked_values_nullable(arg1.data_type())
                    || dt.is_null();
                let fmt_nullable = fmt.is_nullable()
                    || unpacked_values_nullable(fmt.data_type())
                    || fmt_dt.is_null();
                if matches!(
                    dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                ) {
                    typed_nullable(
                        dt,
                        arg1_nullable,
                        self.force_nullable || self.is_try || !self.ansi_mode || fmt_nullable,
                    )
                } else {
                    self.is_try
                        || !self.ansi_mode
                        || arg1_nullable
                        || fmt_nullable
                        || self.force_nullable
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
        if !self.structured_mode
            && let [arg] = args
            && let Ok(Some(s)) = scalar_string_value(arg)
            && parse_special_datetime_kind(s).is_some()
        {
            return false;
        }
        true
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let spark_tz = self.resolve_spark_tz(info.config_options())?;
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();

        if args.len() == 1 {
            let arg = args.one()?;
            if !self.structured_mode
                && let Expr::Literal(ref sv, _) = arg
                && let Ok(Some(s)) = scalar_string_value(sv)
                && let Some(days) = evaluate_special_date(s, &spark_tz, now_utc_micros)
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
            let arg1_dt = info.get_data_type(&arg1)?;
            let format_dt = info.get_data_type(&format)?;
            if format_dt != DataType::Int32
                && matches!(
                    unwrap_dictionary_and_ree(&arg1_dt),
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                )
            {
                let force_nullable = self.force_nullable
                    || self.is_try
                    || !self.ansi_mode
                    || info.nullable(&format)?;
                let pruned = self.clone_with_force_nullable(force_nullable);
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
        let arg_dt = arg.get_type(info.schema())?;
        match arg_dt {
            DataType::Timestamp(unit, Some(_)) => {
                // Guard #3: `null_on_overflow` on `Timestamp(Second | Millisecond)` can map
                // extreme non-null `i64` ticks to `NULL`.
                if self.null_on_overflow && matches!(unit, TimeUnit::Second | TimeUnit::Millisecond)
                {
                    return Ok(PreimageResult::None);
                }
                let Ok(tz) = self.resolve_spark_tz(info.config_options()) else {
                    return Ok(PreimageResult::None);
                };
                let Some((lower, upper)) = date_utc_bounds_ticks(&tz, *target_days, unit) else {
                    return Ok(PreimageResult::None);
                };
                let tz_label = Some(Arc::from("UTC"));
                Ok(PreimageResult::Range {
                    expr: arg.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lower, unit, tz_label.clone()),
                        make_timestamp_scalar(upper, unit, tz_label),
                    )?),
                })
            }
            DataType::Timestamp(unit, None) => {
                if self.null_on_overflow && matches!(unit, TimeUnit::Second | TimeUnit::Millisecond)
                {
                    return Ok(PreimageResult::None);
                }
                let Some(next_days) = target_days.checked_add(1) else {
                    return Ok(PreimageResult::None);
                };
                let tpd = match unit {
                    TimeUnit::Second => i128::from(SECONDS_PER_DAY),
                    TimeUnit::Millisecond => i128::from(MILLIS_PER_DAY),
                    TimeUnit::Microsecond => i128::from(MICROS_PER_DAY),
                    TimeUnit::Nanosecond => i128::from(NANOS_PER_DAY),
                };
                let (Ok(lower), Ok(upper)) = (
                    i64::try_from(i128::from(*target_days) * tpd),
                    i64::try_from(i128::from(next_days) * tpd),
                ) else {
                    return Ok(PreimageResult::None);
                };
                Ok(PreimageResult::Range {
                    expr: arg.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lower, unit, None),
                        make_timestamp_scalar(upper, unit, None),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        if let [input] = inputs
            && let Some(tz_str) = self.timezone()
            && let Ok(tz) = SparkTimeZone::parse(tz_str)
            && tz.is_fixed_offset()
            && !self.null_on_overflow
        {
            return Ok(input.sort_properties);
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
                let (arg, format) = args.two()?;
                (arg, Some(format))
            }
            _ => return exec_err!("spark_date requires 1 or 2 arguments"),
        };

        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)));
        }

        let arg_dt = arg.data_type();
        let leaf_dt = unwrap_dictionary_and_ree(&arg_dt);
        if let DataType::Timestamp(unit, Some(_)) = leaf_dt
            && let Some(ColumnarValue::Scalar(ScalarValue::Int32(Some(offset)))) = &format
        {
            return self.fixed_offset_date(arg, *unit, *offset, number_rows);
        }

        // Defense-in-depth for typed inputs (1-arg or unpruned 2-arg).
        if let Some(converted) =
            self.convert_typed_1arg(&arg, leaf_dt, &config_options, number_rows)?
        {
            return Ok(converted);
        }

        let safe = self.null_on_error();
        let all_scalar = match &format {
            Some(fmt) => matches!(
                (&arg, fmt),
                (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
            ),
            None => matches!(&arg, ColumnarValue::Scalar(_)),
        };
        let rows = if all_scalar { 1 } else { number_rows };

        match format {
            None => {
                if is_empty_or_any_all_null(rows, &[&arg]) {
                    return if all_scalar {
                        Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
                    } else {
                        Ok(ColumnarValue::Array(new_null_array(
                            &DataType::Date32,
                            rows,
                        )))
                    };
                }
                let val_acc = StringColumnAccessor::try_from_columnar(&arg, rows)?;
                let row_count = val_acc.len();
                let mut special_ctx: Option<(SparkTimeZone, i64)> = None;
                let mut values = Vec::with_capacity(row_count);
                let mut nulls = NullBufferBuilder::new(row_count);
                for i in 0..row_count {
                    let Some(s) = val_acc.value_at(i) else {
                        values.push(0);
                        nulls.append_null();
                        continue;
                    };
                    if !self.structured_mode
                        && all_scalar
                        && parse_special_datetime_kind(s).is_some()
                    {
                        let (tz, now_us) = match &special_ctx {
                            Some(ctx) => ctx,
                            None => {
                                special_ctx = Some((
                                    self.resolve_spark_tz(&config_options)?,
                                    system_now_utc_micros(),
                                ));
                                special_ctx.as_ref().ok_or_else(|| {
                                    exec_datafusion_err!("failed to cache special date context")
                                })?
                            }
                        };
                        if let Some(d) = evaluate_special_date(s, tz, *now_us) {
                            values.push(d);
                            nulls.append_non_null();
                            continue;
                        }
                    }
                    match Self::string_to_date32_with_mode(s, safe, self.structured_mode)? {
                        Some(d) => {
                            values.push(d);
                            nulls.append_non_null();
                        }
                        None => {
                            values.push(0);
                            nulls.append_null();
                        }
                    }
                }
                let out = Date32Array::new(ScalarBuffer::from(values), nulls.finish());
                if all_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(out)))
                }
            }
            Some(fmt_col) => {
                // Lazy D2: never compile format when data or format has zero non-null pairs.
                if is_empty_or_any_all_null(rows, &[&arg, &fmt_col]) {
                    return if all_scalar {
                        Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
                    } else {
                        Ok(ColumnarValue::Array(new_null_array(
                            &DataType::Date32,
                            rows,
                        )))
                    };
                }
                let val_acc = StringColumnAccessor::try_from_columnar(&arg, rows)?;
                let fmt_acc = StringColumnAccessor::try_from_columnar(&fmt_col, rows)?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_date value and format arrays must have the same length"
                    );
                }
                let row_count = val_acc.len();
                let mut fmt_cache = StringMetadataCache::<DateTimeFormat>::new(&fmt_acc);
                let mut values = Vec::with_capacity(row_count);
                let mut nulls = NullBufferBuilder::new(row_count);
                for i in 0..row_count {
                    let Some(s) = val_acc.value_at(i) else {
                        values.push(0);
                        nulls.append_null();
                        continue;
                    };
                    if fmt_acc.value_at(i).is_none() {
                        values.push(0);
                        nulls.append_null();
                        continue;
                    }
                    let Some(compiled_fmt) =
                        fmt_cache.get_or_try_parse(&fmt_acc, i, DateTimeFormat::for_parsing)?
                    else {
                        values.push(0);
                        nulls.append_null();
                        continue;
                    };
                    match Self::formatted_string_to_date32(s, compiled_fmt, safe)? {
                        Some(d) => {
                            values.push(d);
                            nulls.append_non_null();
                        }
                        None => {
                            values.push(0);
                            nulls.append_null();
                        }
                    }
                }
                let out = Date32Array::new(ScalarBuffer::from(values), nulls.finish());
                if all_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
                } else {
                    Ok(ColumnarValue::Array(Arc::new(out)))
                }
            }
        }
    }
}

impl Date {
    fn clone_with_force_nullable(&self, force_nullable: bool) -> Self {
        Self::from_parts(
            self.is_try,
            self.timezone.clone(),
            self.ansi_mode,
            force_nullable,
            self.null_on_overflow,
        )
        .with_structured_mode(self.structured_mode)
    }
}

fn ltz_array_to_date32<T: ArrowTimestampType>(
    array: &ArrayRef,
    tz: &SparkTimeZone,
    null_on_overflow: bool,
) -> Result<Date32Array> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!("expected timestamp array, got {}", array.data_type())
    })?;
    let mut values = Vec::with_capacity(prim.len());
    let mut nulls = NullBufferBuilder::new(prim.len());
    let mut cached_span: Option<UtcSpan> = None;
    for (i, &ticks) in prim.values().iter().enumerate() {
        if prim.is_null(i) {
            values.push(0);
            nulls.append_null();
        } else if let Some(days) = tz.utc_ticks_to_days_with_span(ticks, T::UNIT, &mut cached_span)
        {
            values.push(days);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!("[DATETIME_OVERFLOW] date out of range");
        }
    }
    Ok(Date32Array::new(ScalarBuffer::from(values), nulls.finish()))
}

fn ntz_array_to_date32<T: ArrowTimestampType>(
    array: &ArrayRef,
    ticks_per_day: i64,
    null_on_overflow: bool,
) -> Result<Date32Array> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!("expected timestamp array, got {}", array.data_type())
    })?;
    let mut values = Vec::with_capacity(prim.len());
    let mut nulls = NullBufferBuilder::new(prim.len());
    for (i, &ticks) in prim.values().iter().enumerate() {
        if prim.is_null(i) {
            values.push(0);
            nulls.append_null();
        } else if let Ok(days) = i32::try_from(ticks.div_euclid(ticks_per_day)) {
            values.push(days);
            nulls.append_non_null();
        } else if null_on_overflow {
            values.push(0);
            nulls.append_null();
        } else {
            return exec_err!("[DATETIME_OVERFLOW] date out of range");
        }
    }
    Ok(Date32Array::new(ScalarBuffer::from(values), nulls.finish()))
}

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}
