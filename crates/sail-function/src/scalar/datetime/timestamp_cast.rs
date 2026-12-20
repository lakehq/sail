// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, BooleanArray, BooleanBuilder, Date64Builder,
    FixedSizeListArray, GenericListArray, GenericListViewArray, MapArray, OffsetSizeTrait,
    PrimitiveArray, PrimitiveBuilder, StructArray, TimestampMicrosecondBuilder,
    TimestampMillisecondBuilder, TimestampNanosecondBuilder, TimestampSecondBuilder, UnionArray,
    make_array, new_empty_array, new_null_array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Date32Type, Field, FieldRef, IntervalUnit, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UnionMode,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, cast,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common_datafusion::array::placeholder::placeholder_array;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::{session_spark_time_zone, session_time_zone};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::conversion::to_string::format_array_to_string_type;
use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::interval::{CalendarInterval, DayTimeInterval, YearMonthInterval};
use crate::scalar::datetime::time::{Time, time_precision_for_data_type};
use crate::scalar::datetime::timestamp::{NumericTimestampMode, Timestamp};
use crate::scalar::datetime::timestamp_numeric::{TimeToNumeric, TimestampToNumeric};
use crate::scalar::datetime::utils::exec::local_date_for_utc_micros;

fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn unit_scale_factor(from: TimeUnit, to: TimeUnit) -> i64 {
    match unit_rank(from).abs_diff(unit_rank(to)) {
        0 => 1,
        1 => 1_000,
        2 => 1_000_000,
        _ => 1_000_000_000,
    }
}

pub fn time_unit_to_proto_tag(unit: TimeUnit) -> u32 {
    match unit {
        TimeUnit::Microsecond => 0,
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

pub fn time_unit_from_proto_tag(tag: u32) -> Result<TimeUnit> {
    match tag {
        0 => Ok(TimeUnit::Microsecond),
        1 => Ok(TimeUnit::Second),
        2 => Ok(TimeUnit::Millisecond),
        3 => Ok(TimeUnit::Nanosecond),
        other => exec_err!("unknown timestamp target_unit proto tag: {other}"),
    }
}

/// Spark's cast of `TIMESTAMP_NTZ` to `TIMESTAMP_LTZ`, interpreting wall-clock ticks in
/// `timezone` and resolving DST gaps and overlaps to canonical `Some("UTC")` across all 4 `TimeUnit`s.
pub fn cast_timestamp_ntz_to_ltz(expression: Expr, timezone: &Arc<str>, is_try: bool) -> Expr {
    ScalarUDF::from(ConvertTz::cast_ntz_to_ltz(Arc::clone(timezone), is_try)).call(vec![expression])
}

/// Spark's cast of `TIMESTAMP_LTZ` to `TIMESTAMP_NTZ`, extracting wall-clock ticks in
/// `timezone` across all 4 `TimeUnit`s.
pub fn cast_timestamp_ltz_to_ntz(expression: Expr, timezone: &str, is_try: bool) -> Expr {
    ScalarUDF::from(ConvertTz::cast_ltz_to_ntz(Arc::from(timezone), is_try)).call(vec![expression])
}

/// Spark's cast of `TIMESTAMP_LTZ(from_unit)` to `TIMESTAMP_NTZ` `target_type`, localizing to
/// wall-clock time in `timezone` and using Euclidean `div_euclid` when downscaling units.
pub fn session_wall_clock(
    expr: Expr,
    from_unit: TimeUnit,
    target_type: &DataType,
    timezone: &str,
) -> Expr {
    let wall = cast_timestamp_ltz_to_ntz(expr, timezone, false);
    match target_type {
        DataType::Timestamp(to_unit, None) if *to_unit == from_unit => wall,
        DataType::Timestamp(to_unit, None) if unit_rank(from_unit) > unit_rank(*to_unit) => {
            ScalarUDF::from(TimestampUnitDownscale::new(*to_unit, false)).call(vec![wall])
        }
        _ => cast(wall, target_type.clone()),
    }
}

/// Euclidean (`div_euclid` / `Math.floorDiv`) downscaling across `Timestamp` `TimeUnit`s
/// (`Nanosecond -> Microsecond | Millisecond | Second`, `Microsecond -> Millisecond | Second`,
/// `Millisecond -> Second`), replacing Arrow's `cast` which truncates toward zero on pre-1970 values.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampUnitDownscale {
    target_unit: TimeUnit,
    is_ltz: bool,
    signature: Signature,
}

impl TimestampUnitDownscale {
    pub fn new(target_unit: TimeUnit, is_ltz: bool) -> Self {
        Self {
            target_unit,
            is_ltz,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn target_unit(&self) -> TimeUnit {
        self.target_unit
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    fn output_data_type(&self) -> DataType {
        DataType::Timestamp(self.target_unit, self.is_ltz.then(|| Arc::from("UTC")))
    }
}

fn downscale_typed_array<In, Out>(
    arr: &PrimitiveArray<In>,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
) -> Result<PrimitiveArray<Out>>
where
    In: ArrowPrimitiveType<Native = i64>,
    Out: ArrowPrimitiveType<Native = i64>,
{
    let mut builder = PrimitiveBuilder::<Out>::with_capacity(arr.len());
    let factor = unit_scale_factor(from_unit, to_unit);
    if unit_rank(from_unit) >= unit_rank(to_unit) {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(arr.value(i).div_euclid(factor));
            }
        }
    } else {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                let scaled = arr.value(i).checked_mul(factor).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Timestamp overflow scaling {from_unit:?} to {to_unit:?}"
                    )
                })?;
                builder.append_value(scaled);
            }
        }
    }
    Ok(builder.finish())
}

fn downscale_timestamp_array(
    array: &ArrayRef,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    is_ltz: bool,
) -> Result<ArrayRef> {
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    let reinterpreted: PrimitiveArray<TimestampMicrosecondType> = match from_unit {
        TimeUnit::Second => {
            let a = array
                .as_primitive_opt::<TimestampSecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Second) array"))?;
            let (_, v, n) = a.clone().into_parts();
            PrimitiveArray::new(v, n)
        }
        TimeUnit::Millisecond => {
            let a = array
                .as_primitive_opt::<TimestampMillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Millisecond) array"))?;
            let (_, v, n) = a.clone().into_parts();
            PrimitiveArray::new(v, n)
        }
        TimeUnit::Microsecond => {
            let a = array
                .as_primitive_opt::<TimestampMicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Microsecond) array"))?;
            let (_, v, n) = a.clone().into_parts();
            PrimitiveArray::new(v, n)
        }
        TimeUnit::Nanosecond => {
            let a = array
                .as_primitive_opt::<TimestampNanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Nanosecond) array"))?;
            let (_, v, n) = a.clone().into_parts();
            PrimitiveArray::new(v, n)
        }
    };
    let scaled: PrimitiveArray<TimestampMicrosecondType> =
        downscale_typed_array(&reinterpreted, from_unit, to_unit)?;
    let (_, values, nulls) = scaled.into_parts();
    Ok(match to_unit {
        TimeUnit::Second => Arc::new(
            PrimitiveArray::<TimestampSecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Millisecond => Arc::new(
            PrimitiveArray::<TimestampMillisecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Microsecond => Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Nanosecond => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
    })
}

impl ScalarUDFImpl for TimestampUnitDownscale {
    fn name(&self) -> &str {
        "spark_timestamp_unit_downscale"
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
        let [arg] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let nullable = arg.is_nullable() || unpacked_values_nullable(arg.data_type());
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_data_type(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { args.number_rows };
        let leaf_dt = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        let arr = arg.to_array(rows)?;
        let unpacked = if &leaf_dt != arr.data_type() {
            arrow::compute::cast(arr.as_ref(), &leaf_dt)?
        } else {
            arr
        };
        let out_arr = match &leaf_dt {
            DataType::Timestamp(from_unit, _) => {
                downscale_timestamp_array(&unpacked, *from_unit, self.target_unit, self.is_ltz)?
            }
            DataType::Null => new_null_array(&self.output_data_type(), unpacked.len()),
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "TIMESTAMP",
                    other,
                ));
            }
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

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        Ok(input
            .first()
            .map(|p| p.sort_properties)
            .unwrap_or(SortProperties::Unordered))
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(lit_val, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        if lit_val.is_null() {
            return Ok(PreimageResult::None);
        }
        let target_ticks = match lit_val {
            ScalarValue::TimestampSecond(Some(v), _)
            | ScalarValue::TimestampMillisecond(Some(v), _)
            | ScalarValue::TimestampMicrosecond(Some(v), _)
            | ScalarValue::TimestampNanosecond(Some(v), _) => *v,
            _ => return Ok(PreimageResult::None),
        };
        let input_dt = info.get_data_type(value_expr)?;
        let DataType::Timestamp(from_unit, from_tz) = &input_dt else {
            return Ok(PreimageResult::None);
        };
        let from_unit = *from_unit;
        if unit_rank(from_unit) < unit_rank(self.target_unit) {
            return Ok(PreimageResult::None);
        }
        let factor = unit_scale_factor(from_unit, self.target_unit);
        let Some(lo) = target_ticks.checked_mul(factor) else {
            return Ok(PreimageResult::None);
        };
        let Some(hi) = lo.checked_add(factor) else {
            return Ok(PreimageResult::None);
        };
        let make_scalar = |v: i64| match from_unit {
            TimeUnit::Second => ScalarValue::TimestampSecond(Some(v), from_tz.clone()),
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(v), from_tz.clone()),
            TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(v), from_tz.clone()),
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(v), from_tz.clone()),
        };
        Ok(PreimageResult::Range {
            expr: value_expr.clone(),
            interval: Box::new(Interval::try_new(make_scalar(lo), make_scalar(hi))?),
        })
    }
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

/// Recursive 1-argument temporal/string cast across all 10 Arrow container types
/// (`Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView`, `Map`,
/// `Dictionary`, `RunEndEncoded`, `Union`) with parent-visibility null masking so hidden
/// child slots under `NULL` parent containers never trigger parse or overflow errors.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ContainerTemporalCast {
    target: FieldRef,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    is_try: bool,
    null_on_overflow: bool,
    current_date_days: Option<i32>,
    signature: Signature,
}

impl ContainerTemporalCast {
    pub fn new(
        target: FieldRef,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
        null_on_overflow: bool,
    ) -> Self {
        Self {
            target,
            timezone,
            ansi_mode,
            is_try,
            null_on_overflow,
            current_date_days: None,
            signature: Signature::any(1, Volatility::Stable),
        }
    }

    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
        self
    }

    pub fn target(&self) -> &FieldRef {
        &self.target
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

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn null_on_overflow(&self) -> bool {
        self.null_on_overflow
    }

    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn resolve_timezone_arc(&self, config: &ConfigOptions) -> Arc<str> {
        self.timezone
            .clone()
            .or_else(|| session_time_zone(config).map(Arc::from))
            .unwrap_or_else(|| Arc::from("UTC"))
    }
}

impl ScalarUDFImpl for ContainerTemporalCast {
    fn name(&self) -> &str {
        "spark_container_temporal_cast"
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
        let [source] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let nullable = source.is_nullable()
            || unpacked_values_nullable(source.data_type())
            || self.target.is_nullable();
        Ok(Arc::new(
            self.target
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_nullable(nullable),
        ))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.current_date_days.is_none() {
            let [arg] = args.as_slice() else {
                return Ok(ExprSimplifyResult::Original(args));
            };
            let spark_tz = self.resolve_spark_tz(info.config_options())?;
            let now_utc_micros = info
                .query_execution_start_time()
                .unwrap_or_else(chrono::Utc::now)
                .timestamp_micros();
            let days = local_date_for_utc_micros(now_utc_micros, &spark_tz);
            let seeded = ContainerTemporalCast::new(
                Arc::clone(&self.target),
                self.timezone.clone(),
                self.ansi_mode,
                self.is_try,
                self.null_on_overflow,
            )
            .with_current_date_days(Some(days));
            return Ok(ExprSimplifyResult::Simplified(
                ScalarUDF::from(seeded).call(vec![arg.clone()]),
            ));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let source_field = args
            .arg_fields
            .first()
            .cloned()
            .unwrap_or_else(|| Arc::new(Field::new("arg", source.data_type(), true)));
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { args.number_rows };
        let array = source.to_array(rows)?;
        if array.is_empty() {
            let empty = new_empty_array(self.target.data_type());
            return if is_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    empty.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(empty))
            };
        }
        let ctx = ContainerCastContext {
            timezone_arc: self.resolve_timezone_arc(&args.config_options),
            spark_tz: self.resolve_spark_tz(&args.config_options)?,
            ansi_mode: self.ansi_mode,
            is_try: self.is_try,
            null_on_overflow: self.null_on_overflow,
            current_date_days: self.current_date_days,
            config_options: Arc::clone(&args.config_options),
        };
        let visible = vec![true; array.len()];
        let output =
            convert_container_or_leaf(&array, &source_field, &self.target, &visible, &ctx)?;
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

struct ContainerCastContext {
    timezone_arc: Arc<str>,
    spark_tz: SparkTimeZone,
    ansi_mode: bool,
    is_try: bool,
    null_on_overflow: bool,
    current_date_days: Option<i32>,
    config_options: Arc<ConfigOptions>,
}

impl ContainerCastContext {
    fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

fn is_container_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Dictionary(_, _)
            | DataType::RunEndEncoded(_, _)
            | DataType::Union(_, _)
    )
}

fn ensure_non_nullable_target_respected(
    converted: &ArrayRef,
    output_field: &Field,
    visible: &[bool],
) -> Result<ArrayRef> {
    if output_field.is_nullable() || converted.null_count() == 0 {
        return Ok(Arc::clone(converted));
    }
    let logical_nulls = converted.logical_nulls();
    for (i, &is_vis) in visible.iter().enumerate() {
        if is_vis && logical_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            return exec_err!(
                "Cannot cast null value into non-nullable target field '{}' ({})",
                output_field.name(),
                output_field.data_type()
            );
        }
    }
    let hidden = BooleanArray::from(visible.iter().map(|v| !*v).collect::<Vec<_>>());
    let fill = placeholder_array(output_field.data_type(), converted.len())?;
    Ok(arrow::compute::kernels::zip::zip(
        &hidden,
        &fill.as_ref(),
        &converted.as_ref(),
    )?)
}

fn visible_ranges_from_offsets<O: OffsetSizeTrait>(
    parent_visible: &[bool],
    parent_array: &dyn Array,
    offsets: &OffsetBuffer<O>,
    child_len: usize,
) -> Vec<bool> {
    let mut child_vis = vec![false; child_len];
    for (i, &vis) in parent_visible.iter().enumerate() {
        if vis && parent_array.is_valid(i) {
            let start = offsets.get(i).copied().map(|o| o.as_usize()).unwrap_or(0);
            let end = offsets
                .get(i + 1)
                .copied()
                .map(|o| o.as_usize())
                .unwrap_or(start);
            if let Some(slice) = child_vis.get_mut(start..end) {
                slice.fill(true);
            }
        }
    }
    child_vis
}

fn convert_list_like_to_list<O: OffsetSizeTrait>(
    source_values: &ArrayRef,
    source_item_field: &FieldRef,
    target_item_field: &FieldRef,
    offsets: OffsetBuffer<O>,
    nulls: Option<NullBuffer>,
    child_vis: &[bool],
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let converted_values = convert_container_or_leaf(
        source_values,
        source_item_field,
        target_item_field,
        child_vis,
        ctx,
    )?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_item_field),
        offsets,
        converted_values,
        nulls,
    )?))
}

fn convert_container_or_leaf(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    visible: &[bool],
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let src_dt = array.data_type();
    let tgt_dt = target_field.data_type();

    if src_dt == tgt_dt && source_field.metadata() == target_field.metadata() {
        return ensure_non_nullable_target_respected(array, target_field, visible);
    }

    if src_dt == &DataType::Null {
        let nulls = new_null_array(tgt_dt, array.len());
        return ensure_non_nullable_target_respected(&nulls, target_field, visible);
    }

    // Unpack outer source `Dictionary` / `RunEndEncoded` when target is not identically encoded,
    // or before converting values and re-encoding to target `Dictionary` / `RunEndEncoded`.
    if let DataType::RunEndEncoded(_, inner_val_field) = src_dt {
        let unpacked = arrow::compute::cast(array.as_ref(), inner_val_field.data_type())?;
        if let DataType::RunEndEncoded(tgt_re_field, tgt_val_field) = tgt_dt {
            let converted =
                convert_container_or_leaf(&unpacked, inner_val_field, tgt_val_field, visible, ctx)?;
            let reencoded = arrow::compute::cast(
                converted.as_ref(),
                &DataType::RunEndEncoded(Arc::clone(tgt_re_field), Arc::clone(tgt_val_field)),
            )?;
            return ensure_non_nullable_target_respected(&reencoded, target_field, visible);
        }
        return convert_container_or_leaf(&unpacked, inner_val_field, target_field, visible, ctx);
    }

    if let DataType::Dictionary(_, inner_val_dt) = src_dt {
        let unpacked = arrow::compute::cast(array.as_ref(), inner_val_dt.as_ref())?;
        let unpacked_src_field = source_field
            .clone()
            .with_data_type(inner_val_dt.as_ref().clone());
        if let DataType::Dictionary(tgt_key_dt, tgt_val_dt) = tgt_dt {
            let inner_tgt_field = target_field
                .clone()
                .with_data_type(tgt_val_dt.as_ref().clone());
            let converted = convert_container_or_leaf(
                &unpacked,
                &unpacked_src_field,
                &inner_tgt_field,
                visible,
                ctx,
            )?;
            let reencoded = arrow::compute::cast(
                converted.as_ref(),
                &DataType::Dictionary(tgt_key_dt.clone(), tgt_val_dt.clone()),
            )?;
            return ensure_non_nullable_target_respected(&reencoded, target_field, visible);
        }
        return convert_container_or_leaf(
            &unpacked,
            &unpacked_src_field,
            target_field,
            visible,
            ctx,
        );
    }

    if let DataType::Dictionary(tgt_key_dt, tgt_val_dt) = tgt_dt {
        let inner_tgt_field = target_field
            .clone()
            .with_data_type(tgt_val_dt.as_ref().clone());
        let converted =
            convert_container_or_leaf(array, source_field, &inner_tgt_field, visible, ctx)?;
        let reencoded = arrow::compute::cast(
            converted.as_ref(),
            &DataType::Dictionary(tgt_key_dt.clone(), tgt_val_dt.clone()),
        )?;
        return ensure_non_nullable_target_respected(&reencoded, target_field, visible);
    }

    if let DataType::RunEndEncoded(tgt_re_field, tgt_val_field) = tgt_dt {
        let converted =
            convert_container_or_leaf(array, source_field, tgt_val_field, visible, ctx)?;
        let reencoded = arrow::compute::cast(
            converted.as_ref(),
            &DataType::RunEndEncoded(Arc::clone(tgt_re_field), Arc::clone(tgt_val_field)),
        )?;
        return ensure_non_nullable_target_respected(&reencoded, target_field, visible);
    }

    if !is_container_type(src_dt) && !is_container_type(tgt_dt) {
        let converted =
            convert_leaf_with_visibility(array, source_field, target_field, visible, ctx)?;
        return ensure_non_nullable_target_respected(&converted, target_field, visible);
    }

    let out: ArrayRef = match (src_dt, tgt_dt) {
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields)) => {
            if src_fields.len() != tgt_fields.len() {
                return exec_err!(
                    "Cannot cast Struct with {} fields to Struct with {} fields",
                    src_fields.len(),
                    tgt_fields.len()
                );
            }
            let struct_arr = array
                .as_struct_opt()
                .ok_or_else(|| exec_datafusion_err!("expected StructArray"))?;
            let child_vis: Vec<bool> = visible
                .iter()
                .enumerate()
                .map(|(i, &v)| v && struct_arr.is_valid(i))
                .collect();
            let mut cols = Vec::with_capacity(tgt_fields.len());
            for ((src_f, tgt_f), col) in src_fields
                .iter()
                .zip(tgt_fields.iter())
                .zip(struct_arr.columns().iter())
            {
                cols.push(convert_container_or_leaf(
                    col, src_f, tgt_f, &child_vis, ctx,
                )?);
            }
            Arc::new(StructArray::try_new(
                tgt_fields.clone(),
                cols,
                struct_arr.nulls().cloned(),
            )?)
        }
        (
            DataType::List(src_item)
            | DataType::LargeList(src_item)
            | DataType::FixedSizeList(src_item, _)
            | DataType::ListView(src_item)
            | DataType::LargeListView(src_item),
            DataType::List(tgt_item)
            | DataType::LargeList(tgt_item)
            | DataType::FixedSizeList(tgt_item, _)
            | DataType::ListView(tgt_item)
            | DataType::LargeListView(tgt_item),
        ) => convert_list_family(array, src_dt, src_item, tgt_dt, tgt_item, visible, ctx)?,
        (DataType::Map(src_entries, _), DataType::Map(tgt_entries, tgt_sorted)) => {
            let map_arr = array
                .as_map_opt()
                .ok_or_else(|| exec_datafusion_err!("expected MapArray"))?;
            let entries_struct = map_arr.entries();
            let child_vis = visible_ranges_from_offsets(
                visible,
                map_arr,
                map_arr.offsets(),
                entries_struct.len(),
            );
            let entries_ref: ArrayRef = Arc::new(entries_struct.clone());
            let converted_entries =
                convert_container_or_leaf(&entries_ref, src_entries, tgt_entries, &child_vis, ctx)?;
            let converted_struct = converted_entries
                .as_struct_opt()
                .ok_or_else(|| exec_datafusion_err!("expected converted Map entries StructArray"))?
                .clone();
            Arc::new(MapArray::try_new(
                Arc::clone(tgt_entries),
                map_arr.offsets().clone(),
                converted_struct,
                map_arr.nulls().cloned(),
                *tgt_sorted,
            )?)
        }
        (DataType::Union(src_fields, src_mode), DataType::Union(tgt_fields, tgt_mode))
            if src_mode == tgt_mode && src_fields.len() == tgt_fields.len() =>
        {
            let union_arr = array
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| exec_datafusion_err!("expected UnionArray"))?;
            let type_ids = union_arr.type_ids();
            let mut new_children = Vec::with_capacity(tgt_fields.len());
            for ((src_tid, src_f), (tgt_tid, tgt_f)) in src_fields.iter().zip(tgt_fields.iter()) {
                if src_tid != tgt_tid {
                    return exec_err!("Union type_id mismatch: {src_tid} vs {tgt_tid}");
                }
                let child = union_arr.child(src_tid);
                let mut child_vis = vec![false; child.len()];
                match src_mode {
                    UnionMode::Sparse => {
                        for (i, &vis) in visible.iter().enumerate() {
                            if vis
                                && type_ids.get(i) == Some(&src_tid)
                                && let Some(slot) = child_vis.get_mut(i)
                            {
                                *slot = true;
                            }
                        }
                    }
                    UnionMode::Dense => {
                        for (i, &vis) in visible.iter().enumerate() {
                            if vis && type_ids.get(i) == Some(&src_tid) {
                                let off = union_arr.value_offset(i);
                                if let Some(slot) = child_vis.get_mut(off) {
                                    *slot = true;
                                }
                            }
                        }
                    }
                }
                new_children.push(convert_container_or_leaf(
                    child, src_f, tgt_f, &child_vis, ctx,
                )?);
            }
            Arc::new(UnionArray::try_new(
                tgt_fields.clone(),
                type_ids.clone(),
                union_arr.offsets().cloned(),
                new_children,
            )?)
        }
        // Container -> String (`CAST(Struct/Array/Map AS STRING)` inside a parent container).
        (_, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            convert_leaf_with_visibility(array, source_field, target_field, visible, ctx)?
        }
        _ => {
            let data = array.to_data();
            cast_with_options(
                &make_array(data),
                tgt_dt,
                &CastOptions {
                    safe: ctx.null_on_error(),
                    ..Default::default()
                },
            )?
        }
    };

    ensure_non_nullable_target_respected(&out, target_field, visible)
}

fn convert_list_family(
    array: &ArrayRef,
    src_dt: &DataType,
    src_item: &FieldRef,
    tgt_dt: &DataType,
    tgt_item: &FieldRef,
    visible: &[bool],
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    // Step 1: Convert the child element values array once with `child_vis` parent-null masking
    // into `tgt_item`, preserving the source's outer list representation.
    let same_shell: ArrayRef = match src_dt {
        DataType::List(_) => {
            let list_arr = array
                .as_list_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("expected ListArray"))?;
            let child_vis = visible_ranges_from_offsets(
                visible,
                list_arr,
                list_arr.offsets(),
                list_arr.values().len(),
            );
            convert_list_like_to_list::<i32>(
                list_arr.values(),
                src_item,
                tgt_item,
                list_arr.offsets().clone(),
                list_arr.nulls().cloned(),
                &child_vis,
                ctx,
            )?
        }
        DataType::LargeList(_) => {
            let list_arr = array
                .as_list_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeListArray"))?;
            let child_vis = visible_ranges_from_offsets(
                visible,
                list_arr,
                list_arr.offsets(),
                list_arr.values().len(),
            );
            convert_list_like_to_list::<i64>(
                list_arr.values(),
                src_item,
                tgt_item,
                list_arr.offsets().clone(),
                list_arr.nulls().cloned(),
                &child_vis,
                ctx,
            )?
        }
        DataType::FixedSizeList(_, src_sz) => {
            let fsl = array
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
            let size = usize::try_from(*src_sz)
                .map_err(|_| exec_datafusion_err!("negative FixedSizeList length: {src_sz}"))?;
            let mut child_vis = vec![false; fsl.values().len()];
            for (i, &vis) in visible.iter().enumerate() {
                if vis && fsl.is_valid(i) {
                    let start = i.saturating_mul(size);
                    let end = start.saturating_add(size);
                    if let Some(slice) = child_vis.get_mut(start..end) {
                        slice.fill(true);
                    }
                }
            }
            let converted_vals =
                convert_container_or_leaf(fsl.values(), src_item, tgt_item, &child_vis, ctx)?;
            Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tgt_item),
                *src_sz,
                converted_vals,
                fsl.nulls().cloned(),
                fsl.len(),
            )?)
        }
        DataType::ListView(_) => {
            let lv = array
                .as_list_view_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("expected ListViewArray"))?;
            convert_list_view::<i32>(lv, src_item, tgt_item, visible, ctx)?
        }
        DataType::LargeListView(_) => {
            let lv = array
                .as_list_view_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("expected LargeListViewArray"))?;
            convert_list_view::<i64>(lv, src_item, tgt_item, visible, ctx)?
        }
        _ => return internal_err!("expected list-family source type, got {src_dt}"),
    };

    // Step 2: Convert only the outer list container shell when `same_shell` differs from `tgt_dt`;
    // child values already have type `tgt_item` so Arrow never casts temporal leaf values.
    if same_shell.data_type() == tgt_dt {
        return Ok(same_shell);
    }

    let cast_opts = CastOptions {
        safe: ctx.null_on_error(),
        ..Default::default()
    };

    let same_shell =
        if matches!(tgt_dt, DataType::FixedSizeList(_, _)) && !visible.iter().all(|v| *v) {
            let hidden = BooleanArray::from(visible.iter().map(|v| !*v).collect::<Vec<_>>());
            arrow::compute::nullif(same_shell.as_ref(), &hidden)?
        } else {
            same_shell
        };

    if let DataType::FixedSizeList(_, tgt_sz) = tgt_dt
        && !tgt_item.is_nullable()
        && !matches!(src_dt, DataType::FixedSizeList(_, _))
    {
        let nullable_item = Arc::new(tgt_item.as_ref().clone().with_nullable(true));
        let nullable_tgt_dt = DataType::FixedSizeList(nullable_item, *tgt_sz);
        let casted = cast_with_options(same_shell.as_ref(), &nullable_tgt_dt, &cast_opts)?;
        let fsl = casted
            .as_fixed_size_list_opt()
            .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
        let size = usize::try_from(*tgt_sz)
            .map_err(|_| exec_datafusion_err!("negative FixedSizeList length: {tgt_sz}"))?;
        let mut fsl_child_vis = vec![false; fsl.values().len()];
        for (i, &vis) in visible.iter().enumerate() {
            if vis && fsl.is_valid(i) {
                let start = i.saturating_mul(size);
                let end = start.saturating_add(size);
                if let Some(slice) = fsl_child_vis.get_mut(start..end) {
                    slice.fill(true);
                }
            }
        }
        let clean_vals =
            ensure_non_nullable_target_respected(fsl.values(), tgt_item, &fsl_child_vis)?;
        return Ok(Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(tgt_item),
            *tgt_sz,
            clean_vals,
            fsl.nulls().cloned(),
            fsl.len(),
        )?));
    }

    Ok(cast_with_options(same_shell.as_ref(), tgt_dt, &cast_opts)?)
}

fn convert_list_view<O: OffsetSizeTrait>(
    lv: &GenericListViewArray<O>,
    src_item: &FieldRef,
    tgt_item: &FieldRef,
    visible: &[bool],
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let mut child_vis = vec![false; lv.values().len()];
    let offsets = lv.value_offsets();
    let sizes = lv.value_sizes();
    for (i, &vis) in visible.iter().enumerate() {
        if vis && lv.is_valid(i) {
            let off = offsets.get(i).copied().map(|o| o.as_usize()).unwrap_or(0);
            let sz = sizes.get(i).copied().map(|s| s.as_usize()).unwrap_or(0);
            let end = off.saturating_add(sz);
            if let Some(slice) = child_vis.get_mut(off..end) {
                slice.fill(true);
            }
        }
    }
    let converted_vals =
        convert_container_or_leaf(lv.values(), src_item, tgt_item, &child_vis, ctx)?;
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(tgt_item),
        lv.offsets().clone(),
        lv.sizes().clone(),
        converted_vals,
        lv.nulls().cloned(),
    )?))
}

fn convert_leaf_with_visibility(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    visible: &[bool],
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    if visible.iter().all(|v| *v) {
        return convert_leaf(array, source_field, target_field, ctx);
    }
    let hidden = BooleanArray::from(visible.iter().map(|v| !*v).collect::<Vec<_>>());
    let masked = arrow::compute::nullif(array.as_ref(), &hidden)?;
    convert_leaf(&masked, source_field, target_field, ctx)
}

fn invoke_single_arg_udf(
    udf: ScalarUDF,
    array: &ArrayRef,
    source_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ArrayRef> {
    let arg_field = Arc::new(source_field.clone());
    let ret_field = udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: std::slice::from_ref(&arg_field),
        scalar_arguments: &[None],
    })?;
    let cv = udf.invoke_with_args(ScalarFunctionArgs {
        args: vec![ColumnarValue::Array(Arc::clone(array))],
        arg_fields: vec![arg_field],
        number_rows: array.len(),
        return_field: ret_field,
        config_options: Arc::clone(config_options),
    })?;
    cv.to_array(array.len())
}

fn convert_time_leaf_to_timestamp(
    array: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let len = array.len();
    let days = ctx
        .current_date_days
        .unwrap_or_else(|| local_date_for_utc_micros(system_now_utc_micros(), &ctx.spark_tz));
    let mut nanos_of_day = Vec::with_capacity(len);
    match array.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            let a = array
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
            for i in 0..len {
                nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000_000_000));
            }
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let a = array
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
            for i in 0..len {
                nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000_000));
            }
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let a = array
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
            for i in 0..len {
                nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000));
            }
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let a = array
                .as_primitive_opt::<Time64NanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
            for i in 0..len {
                nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i))));
            }
        }
        other => return exec_err!("expected TIME array, got {other}"),
    }

    let mut ticks_out = Vec::with_capacity(len);
    for ns_opt in nanos_of_day {
        let Some(ns) = ns_opt else {
            ticks_out.push(None);
            continue;
        };
        let local_micros_i128 = i128::from(days) * 86_400_000_000 + ns.div_euclid(1_000);
        let sub_nanos = ns.rem_euclid(1_000);
        let tick_opt: Option<i64> = if is_ltz {
            i64::try_from(local_micros_i128)
                .ok()
                .and_then(|lm| ctx.spark_tz.local_to_utc_micros(lm))
                .and_then(|utc_us| match target_unit {
                    TimeUnit::Second => Some(utc_us.div_euclid(1_000_000)),
                    TimeUnit::Millisecond => Some(utc_us.div_euclid(1_000)),
                    TimeUnit::Microsecond => Some(utc_us),
                    TimeUnit::Nanosecond => utc_us
                        .checked_mul(1_000)
                        .and_then(|v| v.checked_add(sub_nanos as i64)),
                })
        } else {
            match target_unit {
                TimeUnit::Second => i64::try_from(local_micros_i128.div_euclid(1_000_000)).ok(),
                TimeUnit::Millisecond => i64::try_from(local_micros_i128.div_euclid(1_000)).ok(),
                TimeUnit::Microsecond => i64::try_from(local_micros_i128).ok(),
                TimeUnit::Nanosecond => i64::try_from(local_micros_i128 * 1_000 + sub_nanos).ok(),
            }
        };
        match tick_opt {
            Some(v) => ticks_out.push(Some(v)),
            None if ctx.null_on_overflow => ticks_out.push(None),
            None => {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Overflow converting TIME to TIMESTAMP({target_unit:?})"
                );
            }
        }
    }

    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    Ok(match target_unit {
        TimeUnit::Second => {
            let mut b = TimestampSecondBuilder::with_capacity(len);
            for v in ticks_out {
                b.append_option(v);
            }
            Arc::new(b.finish().with_timezone_opt(tz))
        }
        TimeUnit::Millisecond => {
            let mut b = TimestampMillisecondBuilder::with_capacity(len);
            for v in ticks_out {
                b.append_option(v);
            }
            Arc::new(b.finish().with_timezone_opt(tz))
        }
        TimeUnit::Microsecond => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(len);
            for v in ticks_out {
                b.append_option(v);
            }
            Arc::new(b.finish().with_timezone_opt(tz))
        }
        TimeUnit::Nanosecond => {
            let mut b = TimestampNanosecondBuilder::with_capacity(len);
            for v in ticks_out {
                b.append_option(v);
            }
            Arc::new(b.finish().with_timezone_opt(tz))
        }
    })
}

fn convert_boolean_leaf_to_timestamp_ltz(
    array: &ArrayRef,
    target_unit: TimeUnit,
) -> Result<ArrayRef> {
    let b_arr = array
        .as_boolean_opt()
        .ok_or_else(|| exec_datafusion_err!("expected BooleanArray"))?;
    // Spark 4.3 `Cast.scala:885-886, 1992-1993`: `if (b) 1L else 0L` microseconds UTC.
    let true_tick: i64 = match target_unit {
        TimeUnit::Second | TimeUnit::Millisecond => 0,
        TimeUnit::Microsecond => 1,
        TimeUnit::Nanosecond => 1_000,
    };
    let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
    let len = b_arr.len();
    Ok(match target_unit {
        TimeUnit::Second => {
            let mut b = TimestampSecondBuilder::with_capacity(len);
            for i in 0..len {
                if b_arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(if b_arr.value(i) { true_tick } else { 0 });
                }
            }
            Arc::new(b.finish().with_timezone_opt(utc))
        }
        TimeUnit::Millisecond => {
            let mut b = TimestampMillisecondBuilder::with_capacity(len);
            for i in 0..len {
                if b_arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(if b_arr.value(i) { true_tick } else { 0 });
                }
            }
            Arc::new(b.finish().with_timezone_opt(utc))
        }
        TimeUnit::Microsecond => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(len);
            for i in 0..len {
                if b_arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(if b_arr.value(i) { true_tick } else { 0 });
                }
            }
            Arc::new(b.finish().with_timezone_opt(utc))
        }
        TimeUnit::Nanosecond => {
            let mut b = TimestampNanosecondBuilder::with_capacity(len);
            for i in 0..len {
                if b_arr.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(if b_arr.value(i) { true_tick } else { 0 });
                }
            }
            Arc::new(b.finish().with_timezone_opt(utc))
        }
    })
}

fn convert_timestamp_ltz_leaf_to_boolean(array: &ArrayRef, unit: TimeUnit) -> Result<ArrayRef> {
    macro_rules! ts_to_bool {
        ($ty:ty) => {{
            let a = array
                .as_primitive_opt::<$ty>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = BooleanBuilder::with_capacity(a.len());
            for i in 0..a.len() {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i) != 0);
                }
            }
            Ok(Arc::new(b.finish()) as ArrayRef)
        }};
    }
    match unit {
        TimeUnit::Second => ts_to_bool!(TimestampSecondType),
        TimeUnit::Millisecond => ts_to_bool!(TimestampMillisecondType),
        TimeUnit::Microsecond => ts_to_bool!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => ts_to_bool!(TimestampNanosecondType),
    }
}

fn is_decimal_data_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
    )
}

fn target_field_interval_qualifier(field: &Field) -> Result<Option<SparkIntervalMetadata>> {
    field
        .metadata()
        .get(SAIL_SPARK_INTERVAL_METADATA_KEY)
        .map(|s| SparkIntervalMetadata::from_json(s))
        .transpose()
        .map_err(|e| exec_datafusion_err!("{e}"))
}

fn convert_leaf(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let src_dt = array.data_type();
    let tgt_dt = target_field.data_type();
    if src_dt == tgt_dt {
        return Ok(Arc::clone(array));
    }
    if src_dt == &DataType::Null || array.null_count() == array.len() {
        return Ok(new_null_array(tgt_dt, array.len()));
    }

    match tgt_dt {
        DataType::Date32 => {
            if matches!(
                src_dt,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::UInt8
                    | DataType::UInt16
            ) {
                return Ok(cast_with_options(
                    array.as_ref(),
                    &DataType::Date32,
                    &CastOptions {
                        safe: ctx.null_on_error(),
                        ..Default::default()
                    },
                )?);
            }
            let udf = ScalarUDF::from(Date::from_parts(
                ctx.is_try,
                Some(Arc::clone(&ctx.timezone_arc)),
                ctx.ansi_mode,
                false,
                ctx.null_on_overflow,
            ));
            let (in_arr, in_field) = match src_dt {
                DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View => (Arc::clone(array), source_field.clone()),
                DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_) => {
                    let bin = if matches!(src_dt, DataType::FixedSizeBinary(_)) {
                        arrow::compute::cast(array.as_ref(), &DataType::Binary)?
                    } else {
                        Arc::clone(array)
                    };
                    let utf8 = cast_with_options(
                        bin.as_ref(),
                        &DataType::Utf8,
                        &CastOptions {
                            safe: ctx.null_on_error(),
                            ..Default::default()
                        },
                    )?;
                    (utf8, Field::new(source_field.name(), DataType::Utf8, true))
                }
                _ => {
                    return exec_err!(
                        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
                    );
                }
            };
            invoke_single_arg_udf(udf, &in_arr, &in_field, &ctx.config_options)
        }
        DataType::Date64 => {
            let d32_field = Field::new(target_field.name(), DataType::Date32, true);
            let d32_arr = convert_leaf(array, source_field, &d32_field, ctx)?;
            let d32 = d32_arr
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
            let mut b = Date64Builder::with_capacity(d32.len());
            for i in 0..d32.len() {
                if d32.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(i64::from(d32.value(i)) * 86_400_000);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(target_unit, target_tz) => {
            let is_ltz = target_tz.is_some();
            if matches!(src_dt, DataType::Boolean) {
                if !is_ltz || (ctx.ansi_mode && !ctx.is_try) {
                    return exec_err!(
                        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
                    );
                }
                return convert_boolean_leaf_to_timestamp_ltz(array, *target_unit);
            }
            if matches!(src_dt, DataType::Time32(_) | DataType::Time64(_)) {
                return convert_time_leaf_to_timestamp(array, *target_unit, is_ltz, ctx);
            }
            let numeric_mode = if ctx.is_try {
                NumericTimestampMode::TryCast
            } else if ctx.ansi_mode {
                NumericTimestampMode::Ansi
            } else {
                NumericTimestampMode::Legacy
            };
            let is_num = src_dt.is_numeric() || is_decimal_data_type(src_dt);
            let (in_arr, in_field) = if matches!(
                src_dt,
                DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            ) || (is_num && is_ltz)
            {
                (Arc::clone(array), source_field.clone())
            } else if matches!(
                src_dt,
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            ) {
                let bin = if matches!(src_dt, DataType::FixedSizeBinary(_)) {
                    arrow::compute::cast(array.as_ref(), &DataType::Binary)?
                } else {
                    Arc::clone(array)
                };
                let utf8 = cast_with_options(
                    bin.as_ref(),
                    &DataType::Utf8,
                    &CastOptions {
                        safe: ctx.null_on_error(),
                        ..Default::default()
                    },
                )?;
                (utf8, Field::new(source_field.name(), DataType::Utf8, true))
            } else {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
                );
            };
            let ts_udf = ScalarUDF::from(
                Timestamp::try_new(
                    Some(Arc::clone(&ctx.timezone_arc)),
                    ctx.ansi_mode,
                    ctx.is_try,
                )?
                .with_is_ltz(is_ltz)
                .with_target_unit(*target_unit)
                .with_current_date_days(ctx.current_date_days)
                .with_numeric_mode(numeric_mode)
                .with_null_on_overflow(ctx.null_on_overflow),
            );
            invoke_single_arg_udf(ts_udf, &in_arr, &in_field, &ctx.config_options)
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            if !matches!(
                src_dt,
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(_, _)
            ) {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
                );
            }
            let precision = time_precision_for_data_type(tgt_dt).unwrap_or(6);
            let time_udf = ScalarUDF::from(Time::new_cast(
                ctx.ansi_mode,
                Some(Arc::clone(&ctx.timezone_arc)),
                precision,
                ctx.is_try,
            ));
            invoke_single_arg_udf(time_udf, array, source_field, &ctx.config_options)
        }
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_string() => {
            let qualifier = target_field_interval_qualifier(target_field)?;
            let udf = ScalarUDF::from(YearMonthInterval::new(qualifier, ctx.is_try));
            invoke_single_arg_udf(udf, array, source_field, &ctx.config_options)
        }
        DataType::Duration(TimeUnit::Microsecond) if src_dt.is_string() => {
            let qualifier = target_field_interval_qualifier(target_field)?;
            let udf = ScalarUDF::from(DayTimeInterval::new(qualifier, ctx.is_try));
            invoke_single_arg_udf(udf, array, source_field, &ctx.config_options)
        }
        DataType::Interval(IntervalUnit::MonthDayNano) if src_dt.is_string() => {
            let qualifier = target_field_interval_qualifier(target_field)?;
            let udf = ScalarUDF::from(CalendarInterval::new(
                qualifier,
                ctx.is_try || !ctx.ansi_mode,
            ));
            invoke_single_arg_udf(udf, array, source_field, &ctx.config_options)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => match src_dt {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                Ok(arrow::compute::cast(array.as_ref(), tgt_dt)?)
            }
            DataType::FixedSizeBinary(_) => {
                let bin = arrow::compute::cast(array.as_ref(), &DataType::Binary)?;
                Ok(cast_with_options(
                    bin.as_ref(),
                    tgt_dt,
                    &CastOptions {
                        safe: ctx.null_on_error(),
                        ..Default::default()
                    },
                )?)
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                Ok(cast_with_options(
                    array.as_ref(),
                    tgt_dt,
                    &CastOptions {
                        safe: ctx.null_on_error(),
                        ..Default::default()
                    },
                )?)
            }
            _ => format_array_to_string_type(
                array,
                source_field,
                tgt_dt,
                Some(ctx.timezone_arc.as_ref()),
            ),
        },
        DataType::Boolean => match src_dt {
            DataType::Timestamp(unit, Some(_)) if !ctx.ansi_mode || ctx.is_try => {
                convert_timestamp_ltz_leaf_to_boolean(array, *unit)
            }
            DataType::Date32 | DataType::Date64 if !ctx.ansi_mode || ctx.is_try => {
                // Spark 4.3 `Cast.scala:855-857`: "Hive would return null when cast from date to boolean".
                Ok(new_null_array(&DataType::Boolean, array.len()))
            }
            DataType::Timestamp(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_) => exec_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
            ),
            _ => Ok(cast_with_options(
                array.as_ref(),
                tgt_dt,
                &CastOptions {
                    safe: ctx.null_on_error(),
                    ..Default::default()
                },
            )?),
        },
        _ if tgt_dt.is_numeric() || is_decimal_data_type(tgt_dt) => match src_dt {
            DataType::Timestamp(_, Some(_)) => {
                let udf = ScalarUDF::from(TimestampToNumeric::new(
                    tgt_dt.clone(),
                    ctx.ansi_mode,
                    ctx.is_try,
                ));
                invoke_single_arg_udf(udf, array, source_field, &ctx.config_options)
            }
            DataType::Timestamp(_, None) => exec_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
            ),
            DataType::Time32(_) | DataType::Time64(_)
                if tgt_dt.is_integer() || is_decimal_data_type(tgt_dt) =>
            {
                let udf = ScalarUDF::from(TimeToNumeric::new(
                    tgt_dt.clone(),
                    ctx.ansi_mode,
                    ctx.is_try,
                ));
                invoke_single_arg_udf(udf, array, source_field, &ctx.config_options)
            }
            DataType::Time32(_) | DataType::Time64(_) => exec_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src_dt} to {tgt_dt}"
            ),
            _ => Ok(cast_with_options(
                array.as_ref(),
                tgt_dt,
                &CastOptions {
                    safe: ctx.null_on_error(),
                    ..Default::default()
                },
            )?),
        },
        _ => Ok(cast_with_options(
            array.as_ref(),
            tgt_dt,
            &CastOptions {
                safe: ctx.null_on_error(),
                ..Default::default()
            },
        )?),
    }
}
