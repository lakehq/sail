// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, FixedSizeListArray, IntervalYearMonthArray,
    PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, Fields, Float64Type, Int32Type, Int64Type,
    IntervalUnit, TimeUnit, UnionFields,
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
use parquet_variant_compute::{GetOptions, variant_get};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_SECOND, ticks_per_second, unit_rank,
    unit_scale_factor,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{
    DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
    YearMonthIntervalField,
};
use sail_common_datafusion::array::placeholder::placeholder_array;
use sail_common_datafusion::array::transform::{
    MapArrayOptions, cast_with_options_euclid, map_arrow_array_with_nulls, relabel_array,
};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::field_spark_interval_metadata_raw;
use sail_common_datafusion::session::time_zone::{
    effective_query_start_utc_micros, session_time_zone,
};
use sail_common_datafusion::uuid::{UuidCast, is_uuid_field};
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::conversion::to_string::format_array_to_string_type;
use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, YearMonthInterval, YearMonthIntervalMonths,
};
use crate::scalar::datetime::time::{Time, time_precision_for_data_type};
use crate::scalar::datetime::timestamp::{NumericTimestampMode, Timestamp};
use crate::scalar::datetime::timestamp_numeric::{TimeToNumeric, TimestampToNumeric};
use crate::scalar::datetime::utils::common::{
    finish_timestamp_array, make_timestamp_scalar, resolve_optional_spark_tz,
    unpack_array_if_encoded, with_time_array, with_timestamp_array, with_timestamp_unit,
    wrap_columnar_output,
};
use crate::scalar::variant::cast_to_variant::CastToVariant;
use crate::scalar::variant::variant_get::VariantGet;

const SOURCE_INTERVAL_META_KEY: &str = "sail:__source_interval_metadata";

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

pub fn cast_timestamp_ntz_to_ltz(expression: Expr, timezone: &Arc<str>, is_try: bool) -> Expr {
    ScalarUDF::from(ConvertTz::cast_ntz_to_ltz(Arc::clone(timezone), is_try)).call(vec![expression])
}

pub fn cast_timestamp_ltz_to_ntz(expression: Expr, timezone: &str, is_try: bool) -> Expr {
    ScalarUDF::from(ConvertTz::cast_ltz_to_ntz(Arc::from(timezone), is_try)).call(vec![expression])
}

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

/// Shared Spark-compatible `TIME -> TIMESTAMP_LTZ / TIMESTAMP_NTZ` cast helper honoring `is_try`.
pub(crate) fn cast_time_array_to_timestamp(
    array: &ArrayRef,
    target_unit: TimeUnit,
    is_ltz: bool,
    tz: SparkTimeZone,
    days: i32,
    is_try: bool,
) -> Result<ArrayRef> {
    let day_micros = i128::from(days) * i128::from(MICROS_PER_DAY);
    let out_tz = is_ltz.then(|| Arc::from("UTC"));
    with_time_array!(array, |_T, arr, unit| {
        let scale_to_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
        let convert = |raw: i128| -> Option<i64> {
            let ns = raw.checked_mul(scale_to_ns)?;
            let local_us = day_micros + ns.div_euclid(1_000);
            let sub_ns = ns.rem_euclid(1_000);
            let base_us = if is_ltz {
                i128::from(tz.local_to_utc_micros_i128(local_us)?)
            } else {
                local_us
            };
            let ticks = match target_unit {
                TimeUnit::Second => base_us.div_euclid(1_000_000),
                TimeUnit::Millisecond => base_us.div_euclid(1_000),
                TimeUnit::Microsecond => base_us,
                TimeUnit::Nanosecond => base_us.checked_mul(1_000)?.checked_add(sub_ns)?,
            };
            i64::try_from(ticks).ok()
        };
        with_timestamp_unit!(target_unit, |Out| {
            let out = if is_try {
                arr.unary_opt::<_, Out>(|raw| convert(i128::from(raw)))
            } else {
                arr.try_unary::<_, Out, _>(|raw| {
                    convert(i128::from(raw)).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Overflow converting TIME to TIMESTAMP({target_unit:?})"
                        )
                    })
                })?
            };
            Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
        })
    })
}

/// Euclidean (`div_euclid`) downscaling across `Timestamp` `TimeUnit`s backed by
/// `sail_common_datafusion::array::transform::cast_with_options_euclid`.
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
        let unpacked = unpack_array_if_encoded(&arg.to_array(if is_scalar {
            1
        } else {
            args.number_rows
        })?)?;
        let out_dt = self.output_data_type();
        let out_arr = match unpacked.data_type() {
            DataType::Timestamp(_, _) => cast_with_options_euclid(
                &unpacked,
                &out_dt,
                &CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )?,
            DataType::Null => new_null_array(&out_dt, unpacked.len()),
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "TIMESTAMP",
                    other,
                ));
            }
        };
        wrap_columnar_output(out_arr, is_scalar)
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
        let ([value_expr], Expr::Literal(lit_val, _)) = (args, lit_expr) else {
            return Ok(PreimageResult::None);
        };
        let target_ticks = match lit_val {
            ScalarValue::TimestampSecond(Some(v), _)
            | ScalarValue::TimestampMillisecond(Some(v), _)
            | ScalarValue::TimestampMicrosecond(Some(v), _)
            | ScalarValue::TimestampNanosecond(Some(v), _) => *v,
            _ => return Ok(PreimageResult::None),
        };
        let DataType::Timestamp(from_unit, from_tz) = info.get_data_type(value_expr)? else {
            return Ok(PreimageResult::None);
        };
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
        Ok(PreimageResult::Range {
            expr: value_expr.clone(),
            interval: Box::new(Interval::try_new(
                make_timestamp_scalar(lo, from_unit, from_tz.clone()),
                make_timestamp_scalar(hi, from_unit, from_tz),
            )?),
        })
    }
}

/// Recursive 1-argument Spark container & temporal cast across all 10 Arrow container/encoding
/// types, backed directly by `sail_common_datafusion::array::transform::map_arrow_array_with_nulls`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ContainerTemporalCast {
    target: FieldRef,
    timezone: Option<Arc<str>>,
    parsed_tz: Option<SparkTimeZone>,
    ansi_mode: bool,
    is_try: bool,
    current_date_days: Option<i32>,
    signature: Signature,
}

impl ContainerTemporalCast {
    pub fn new(
        target: FieldRef,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
    ) -> Self {
        let parsed_tz = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            target,
            timezone,
            parsed_tz,
            ansi_mode,
            is_try,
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
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
    pub fn is_try(&self) -> bool {
        self.is_try
    }
    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }
    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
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
        if self.current_date_days.is_none()
            && let [arg] = args.as_slice()
        {
            let spark_tz = resolve_optional_spark_tz(
                self.parsed_tz,
                self.timezone.as_deref(),
                info.config_options(),
            )?;
            let now = info
                .query_execution_start_time()
                .map(|dt| dt.timestamp_micros())
                .unwrap_or_else(|| effective_query_start_utc_micros(info.config_options(), None));
            let seeded = Self::new(
                Arc::clone(&self.target),
                self.timezone.clone(),
                self.ansi_mode,
                self.is_try,
            )
            .with_current_date_days(Some(spark_tz.current_date_days(now).unwrap_or(0)));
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
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let array = source.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let output = if array.is_empty() {
            new_empty_array(self.target.data_type())
        } else {
            let spark_tz = resolve_optional_spark_tz(
                self.parsed_tz,
                self.timezone.as_deref(),
                &args.config_options,
            )?;
            let current_date_days = self.current_date_days.unwrap_or_else(|| {
                spark_tz
                    .current_date_days(effective_query_start_utc_micros(&args.config_options, None))
                    .unwrap_or(0)
            });
            let ctx = ContainerCastContext {
                timezone_arc: self.resolve_timezone_arc(&args.config_options),
                spark_tz,
                ansi_mode: self.ansi_mode,
                is_try: self.is_try,
                current_date_days,
                config_options: Arc::clone(&args.config_options),
            };
            let map_opts = MapArrayOptions {
                cast_options: CastOptions {
                    safe: ctx.null_on_error(),
                    ..Default::default()
                },
                mask_inactive_slots: true,
                mask_same_type: false,
            };
            if let Some(source_field) = args.arg_fields.first()
                && let Some(annotated_target) =
                    attach_source_interval_metadata(source_field, &self.target)
            {
                let raw = run_container_cast(&array, &annotated_target, None, &map_opts, &ctx)?;
                relabel_array(&raw, self.target.data_type())?
            } else {
                run_container_cast(&array, &self.target, None, &map_opts, &ctx)?
            }
        };
        wrap_columnar_output(output, is_scalar)
    }
}

struct ContainerCastContext {
    timezone_arc: Arc<str>,
    spark_tz: SparkTimeZone,
    ansi_mode: bool,
    is_try: bool,
    current_date_days: i32,
    config_options: Arc<ConfigOptions>,
}

impl ContainerCastContext {
    #[inline]
    fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
    #[inline]
    fn cast_options(&self) -> CastOptions<'static> {
        CastOptions {
            safe: self.null_on_error(),
            ..Default::default()
        }
    }
    fn invoke(&self, udf: impl ScalarUDFImpl + 'static, array: &ArrayRef) -> Result<ArrayRef> {
        let udf = ScalarUDF::from(udf);
        let arg_field = Arc::new(Field::new("arg", array.data_type().clone(), true));
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[None],
        })?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(array))],
            arg_fields: vec![arg_field],
            number_rows: array.len(),
            return_field: ret_field,
            config_options: Arc::clone(&self.config_options),
        })?
        .to_array(array.len())
    }
}

#[inline]
fn cast_mismatch<T>(src: &DataType, tgt: &DataType) -> Result<T> {
    exec_err!("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {src} to {tgt}")
}

fn is_container_or_encoding(dt: &DataType) -> bool {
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

fn attach_meta_to_leaf(target: &Field, raw_meta: &str) -> Field {
    match target.data_type() {
        DataType::RunEndEncoded(re, dv) => {
            let inner = attach_meta_to_leaf(dv, raw_meta);
            target
                .clone()
                .with_data_type(DataType::RunEndEncoded(Arc::clone(re), Arc::new(inner)))
        }
        _ => {
            let mut meta = target.metadata().clone();
            meta.insert(SOURCE_INTERVAL_META_KEY.to_string(), raw_meta.to_string());
            target.clone().with_metadata(meta)
        }
    }
}

/// Propagates `SAIL_SPARK_INTERVAL_METADATA_KEY` from source `Duration` / `Interval(YearMonth)`
/// fields onto corresponding numeric target leaves using a temporary private key (stripped via
/// zero-copy `relabel_array` after casting). Returns `None` when no source qualifier applies.
fn attach_source_interval_metadata(source: &Field, target: &Field) -> Option<Field> {
    let src_leaf = unwrap_dictionary_and_ree(source.data_type());
    let tgt_leaf = unwrap_dictionary_and_ree(target.data_type());
    if matches!(
        src_leaf,
        DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth)
    ) && tgt_leaf.is_numeric()
    {
        let raw = field_spark_interval_metadata_raw(source)?;
        return Some(attach_meta_to_leaf(target, raw));
    }
    if let DataType::Dictionary(_, sv) = source.data_type() {
        let synthetic = Field::new(source.name(), sv.as_ref().clone(), source.is_nullable())
            .with_metadata(source.metadata().clone());
        return attach_source_interval_metadata(&synthetic, target);
    }
    if let DataType::RunEndEncoded(_, sv) = source.data_type() {
        return attach_source_interval_metadata(sv, target);
    }
    if let DataType::Dictionary(dk, tv) = target.data_type() {
        let inner_tgt = Field::new(target.name(), tv.as_ref().clone(), target.is_nullable())
            .with_metadata(target.metadata().clone());
        let updated = attach_source_interval_metadata(source, &inner_tgt)?;
        return Some(
            target
                .clone()
                .with_data_type(DataType::Dictionary(
                    dk.clone(),
                    Box::new(updated.data_type().clone()),
                ))
                .with_metadata(updated.metadata().clone()),
        );
    }
    if let DataType::RunEndEncoded(re, tv) = target.data_type() {
        let updated = attach_source_interval_metadata(source, tv)?;
        return Some(
            target
                .clone()
                .with_data_type(DataType::RunEndEncoded(Arc::clone(re), Arc::new(updated))),
        );
    }
    match (source.data_type(), target.data_type()) {
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            let mut changed = false;
            let fields: Vec<FieldRef> = sf
                .iter()
                .zip(tf.iter())
                .map(|(s, t)| match attach_source_interval_metadata(s, t) {
                    Some(u) => {
                        changed = true;
                        Arc::new(u)
                    }
                    None => Arc::clone(t),
                })
                .collect();
            changed.then(|| {
                target
                    .clone()
                    .with_data_type(DataType::Struct(Fields::from(fields)))
            })
        }
        (s_dt, t_dt) if list_item_field(s_dt).is_some() && list_item_field(t_dt).is_some() => {
            let (Some(sf), Some(tf)) = (list_item_field(s_dt), list_item_field(t_dt)) else {
                return None;
            };
            let updated = Arc::new(attach_source_interval_metadata(sf, tf)?);
            let new_dt = match t_dt {
                DataType::List(_) => DataType::List(updated),
                DataType::LargeList(_) => DataType::LargeList(updated),
                DataType::FixedSizeList(_, n) => DataType::FixedSizeList(updated, *n),
                DataType::ListView(_) => DataType::ListView(updated),
                DataType::LargeListView(_) => DataType::LargeListView(updated),
                _ => return None,
            };
            Some(target.clone().with_data_type(new_dt))
        }
        (DataType::Map(se, _), DataType::Map(te, sorted)) => {
            let updated = Arc::new(attach_source_interval_metadata(se, te)?);
            Some(
                target
                    .clone()
                    .with_data_type(DataType::Map(updated, *sorted)),
            )
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) if sm == tm && sf.len() == tf.len() => {
            let mut changed = false;
            let entries: Vec<(i8, FieldRef)> = sf
                .iter()
                .zip(tf.iter())
                .map(
                    |((_, s), (tid, t))| match attach_source_interval_metadata(s, t) {
                        Some(u) => {
                            changed = true;
                            (tid, Arc::new(u))
                        }
                        None => (tid, Arc::clone(t)),
                    },
                )
                .collect();
            changed.then(|| {
                target
                    .clone()
                    .with_data_type(DataType::Union(UnionFields::from_iter(entries), *tm))
            })
        }
        _ => None,
    }
}

fn list_item_field(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

fn is_cross_shell_list_cast(src_dt: &DataType, tgt_dt: &DataType) -> bool {
    list_item_field(src_dt).is_some()
        && list_item_field(tgt_dt).is_some()
        && !matches!(
            (src_dt, tgt_dt),
            (DataType::List(_), DataType::List(_))
                | (DataType::LargeList(_), DataType::LargeList(_))
                | (
                    DataType::ListView(_),
                    DataType::List(_) | DataType::ListView(_)
                )
                | (
                    DataType::LargeListView(_),
                    DataType::LargeList(_) | DataType::LargeListView(_)
                )
        )
        && !matches!(
            (src_dt, tgt_dt),
            (DataType::FixedSizeList(_, a), DataType::FixedSizeList(_, b)) if a == b
        )
}

fn mask_inactive_with_nullif(array: &ArrayRef, active: Option<&NullBuffer>) -> Result<ArrayRef> {
    let Some(mask) = active.filter(|m| m.null_count() > 0) else {
        return Ok(Arc::clone(array));
    };
    if matches!(array.data_type(), DataType::Union(_, _)) {
        return Ok(Arc::clone(array));
    }
    Ok(arrow::compute::nullif(
        array.as_ref(),
        &BooleanArray::new(!mask.inner(), None),
    )?)
}

fn ensure_non_nullable_target_respected(
    converted: &ArrayRef,
    output_field: &Field,
    active: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    if output_field.is_nullable() || converted.logical_null_count() == 0 {
        return Ok(Arc::clone(converted));
    }
    let Some(mask) = active else {
        return exec_err!(
            "Cannot cast null value into non-nullable target field '{}' ({})",
            output_field.name(),
            output_field.data_type()
        );
    };
    if let Some(nulls) = converted.logical_nulls() {
        for i in 0..converted.len() {
            if mask.is_valid(i) && nulls.is_null(i) {
                return exec_err!(
                    "Cannot cast null value into non-nullable target field '{}' ({})",
                    output_field.name(),
                    output_field.data_type()
                );
            }
        }
    }
    let hidden = BooleanArray::new(!mask.inner(), None);
    let fill = placeholder_array(output_field.data_type(), converted.len())?;
    Ok(arrow::compute::kernels::zip::zip(
        &hidden,
        &fill.as_ref(),
        &converted.as_ref(),
    )?)
}

fn run_container_cast(
    array: &ArrayRef,
    target_field: &Field,
    active: Option<&NullBuffer>,
    options: &MapArrayOptions,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    map_arrow_array_with_nulls(array, target_field, active, options, &|a, f, m| {
        match container_leaf_inner(a, f, m, options, ctx)? {
            Some(out) => Ok(Some(ensure_non_nullable_target_respected(&out, f, m)?)),
            None => Ok(None),
        }
    })
}

fn container_leaf_inner(
    array: &ArrayRef,
    target_field: &Field,
    active: Option<&NullBuffer>,
    options: &MapArrayOptions,
    ctx: &ContainerCastContext,
) -> Result<Option<ArrayRef>> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt {
        return Ok(Some(Arc::clone(array)));
    }
    if src_dt == &DataType::Null {
        return Ok(Some(new_null_array(tgt_dt, array.len())));
    }
    if let DataType::Dictionary(dk, dv) = tgt_dt
        && !matches!(src_dt, DataType::Dictionary(sk, _) if sk == dk)
    {
        let inner = target_field.clone().with_data_type(dv.as_ref().clone());
        let converted = run_container_cast(array, &inner, active, options, ctx)?;
        return Ok(Some(arrow::compute::cast(converted.as_ref(), tgt_dt)?));
    }
    if let DataType::RunEndEncoded(dre, dv) = tgt_dt
        && !matches!(src_dt, DataType::RunEndEncoded(sre, _) if sre.data_type() == dre.data_type())
    {
        let converted = run_container_cast(array, dv, active, options, ctx)?;
        return Ok(Some(arrow::compute::cast(converted.as_ref(), tgt_dt)?));
    }
    if matches!(
        src_dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return Ok(None);
    }
    if is_variant_storage_field(target_field) {
        return Ok(Some(ctx.invoke(
            CastToVariant::new(),
            &mask_inactive_with_nullif(array, active)?,
        )?));
    }
    if is_marked_variant_storage_type(src_dt) {
        return Ok(Some(convert_variant_leaf(
            &mask_inactive_with_nullif(array, active)?,
            target_field,
            ctx,
        )?));
    }
    if is_uuid_field(target_field) {
        let udf = UuidCast::new(Arc::new(target_field.clone()), ctx.null_on_error());
        return Ok(Some(
            ctx.invoke(udf, &mask_inactive_with_nullif(array, active)?)?,
        ));
    }
    if matches!(
        tgt_dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        let out = convert_to_string_leaf(&mask_inactive_with_nullif(array, active)?, tgt_dt, ctx)?;
        return Ok(Some(if matches!(src_dt, DataType::Union(_, _)) {
            mask_inactive_with_nullif(&out, active)?
        } else {
            out
        }));
    }
    if is_cross_shell_list_cast(src_dt, tgt_dt)
        && let Some(tgt_item) = list_item_field(tgt_dt)
    {
        let same_shell_dt = match src_dt {
            DataType::List(_) => DataType::List(Arc::clone(tgt_item)),
            DataType::LargeList(_) => DataType::LargeList(Arc::clone(tgt_item)),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(Arc::clone(tgt_item), *n),
            DataType::ListView(_) => DataType::ListView(Arc::clone(tgt_item)),
            DataType::LargeListView(_) => DataType::LargeListView(Arc::clone(tgt_item)),
            _ => return internal_err!("expected list-family source type, got {src_dt}"),
        };
        let same_shell = run_container_cast(
            array,
            &target_field.clone().with_data_type(same_shell_dt),
            active,
            options,
            ctx,
        )?;
        let same_shell = if matches!(tgt_dt, DataType::FixedSizeList(_, _)) {
            mask_inactive_with_nullif(&same_shell, active)?
        } else {
            same_shell
        };
        if let DataType::FixedSizeList(_, tgt_sz) = tgt_dt
            && !tgt_item.is_nullable()
            && !matches!(src_dt, DataType::FixedSizeList(_, _))
        {
            let nullable_dt = DataType::FixedSizeList(
                Arc::new(tgt_item.as_ref().clone().with_nullable(true)),
                *tgt_sz,
            );
            let casted =
                cast_with_options(same_shell.as_ref(), &nullable_dt, &options.cast_options)?;
            let fsl = casted
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
            let elem_len = usize::try_from(*tgt_sz)
                .map_err(|_| exec_datafusion_err!("negative FixedSizeList length: {tgt_sz}"))?;
            let expanded = NullBuffer::union(active, fsl.nulls()).map(|n| n.expand(elem_len));
            let clean =
                ensure_non_nullable_target_respected(fsl.values(), tgt_item, expanded.as_ref())?;
            return Ok(Some(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tgt_item),
                *tgt_sz,
                clean,
                fsl.nulls().cloned(),
                fsl.len(),
            )?)));
        }
        return Ok(Some(cast_with_options(
            same_shell.as_ref(),
            tgt_dt,
            &options.cast_options,
        )?));
    }
    if is_container_or_encoding(src_dt) || is_container_or_encoding(tgt_dt) {
        return Ok(None);
    }
    Ok(Some(convert_leaf(
        &mask_inactive_with_nullif(array, active)?,
        target_field,
        ctx,
    )?))
}

fn convert_variant_leaf(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let type_str = match target_field.data_type() {
        DataType::Boolean => Some("boolean".to_string()),
        DataType::Int8 => Some("tinyint".to_string()),
        DataType::Int16 => Some("smallint".to_string()),
        DataType::Int32 => Some("int".to_string()),
        DataType::Int64 => Some("bigint".to_string()),
        DataType::Float32 => Some("float".to_string()),
        DataType::Float64 => Some("double".to_string()),
        DataType::Decimal128(p, s) => Some(format!("decimal({p},{s})")),
        DataType::Utf8 => Some("string".to_string()),
        DataType::Binary => Some("binary".to_string()),
        DataType::Date32 => Some("date".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Some("timestamp_ltz".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Some("timestamp_ntz".to_string()),
        dt @ (DataType::Time32(_) | DataType::Time64(_)) => {
            time_precision_for_data_type(dt).map(|p| format!("time({p})"))
        }
        _ => None,
    };
    if let Some(type_str) = type_str {
        let udf = ScalarUDF::from(VariantGet::new(ctx.is_try, Arc::clone(&ctx.timezone_arc)));
        let (path_sv, type_sv) = (
            ScalarValue::Utf8(Some("$".into())),
            ScalarValue::Utf8(Some(type_str)),
        );
        let arg_fields = vec![
            Arc::new(Field::new("variant", array.data_type().clone(), true)),
            Arc::new(Field::new("path", DataType::Utf8, false)),
            Arc::new(Field::new("type", DataType::Utf8, false)),
        ];
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&path_sv), Some(&type_sv)],
        })?;
        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::clone(array)),
                    ColumnarValue::Scalar(path_sv),
                    ColumnarValue::Scalar(type_sv),
                ],
                arg_fields,
                number_rows: array.len(),
                return_field: ret_field,
                config_options: Arc::clone(&ctx.config_options),
            })?
            .to_array(array.len())?;
        return if out.data_type() != target_field.data_type()
            && matches!(
                (out.data_type(), target_field.data_type()),
                (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) if u1 == u2
            ) {
            relabel_array(&out, target_field.data_type())
        } else {
            Ok(out)
        };
    }
    let mut opts = GetOptions::new().with_as_type(Some(Arc::new(target_field.clone())));
    opts.cast_options.safe = ctx.is_try;
    Ok(variant_get(array, opts)?)
}

fn convert_to_string_leaf(
    array: &ArrayRef,
    tgt_dt: &DataType,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let opts = ctx.cast_options();
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            Ok(arrow::compute::cast(array.as_ref(), tgt_dt)?)
        }
        DataType::FixedSizeBinary(_) => {
            let bin = arrow::compute::cast(array.as_ref(), &DataType::Binary)?;
            Ok(cast_with_options(bin.as_ref(), tgt_dt, &opts)?)
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            Ok(cast_with_options(array.as_ref(), tgt_dt, &opts)?)
        }
        dt => format_array_to_string_type(
            array,
            &Field::new("arg", dt.clone(), true),
            tgt_dt,
            Some(ctx.timezone_arc.as_ref()),
        ),
    }
}

fn field_interval_qualifier(field: &Field, key: &str) -> Result<Option<SparkIntervalMetadata>> {
    field
        .metadata()
        .get(key)
        .map(|s| SparkIntervalMetadata::from_json(s))
        .transpose()
        .map_err(|e| exec_datafusion_err!("{e}"))
}

fn target_field_interval_qualifier(field: &Field) -> Result<Option<SparkIntervalMetadata>> {
    field_interval_qualifier(field, SAIL_SPARK_INTERVAL_METADATA_KEY)
}

fn source_field_interval_qualifier(field: &Field) -> Result<Option<SparkIntervalMetadata>> {
    field_interval_qualifier(field, SOURCE_INTERVAL_META_KEY)
}

fn day_time_end_field_multiplier(unit: TimeUnit, qualifier: Option<SparkIntervalMetadata>) -> i64 {
    let base = ticks_per_second(unit);
    match qualifier {
        Some(SparkIntervalMetadata::DayTime { end_field, .. }) => match end_field {
            DayTimeIntervalField::Day => base * 86_400,
            DayTimeIntervalField::Hour => base * 3_600,
            DayTimeIntervalField::Minute => base * 60,
            DayTimeIntervalField::Second => base,
        },
        _ => base,
    }
}

fn cast_leaf_with_error_class(
    array: &ArrayRef,
    tgt_dt: &DataType,
    opts: &CastOptions<'_>,
) -> Result<ArrayRef> {
    cast_with_options_euclid(array, tgt_dt, opts).map_err(|e| {
        if !opts.safe
            && array.data_type().is_string()
            && (tgt_dt.is_numeric() || matches!(tgt_dt, DataType::Boolean))
        {
            exec_datafusion_err!("[CAST_INVALID_INPUT] {e}")
        } else if !opts.safe && array.data_type().is_numeric() && tgt_dt.is_numeric() {
            exec_datafusion_err!("[CAST_OVERFLOW] {e}")
        } else {
            e
        }
    })
}

fn convert_leaf(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt {
        return Ok(Arc::clone(array));
    }
    if src_dt == &DataType::Null || array.null_count() == array.len() {
        return Ok(new_null_array(tgt_dt, array.len()));
    }
    let opts = ctx.cast_options();

    match tgt_dt {
        DataType::Date32 => match src_dt {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::UInt8
            | DataType::UInt16 => Ok(cast_with_options(array.as_ref(), &DataType::Date32, &opts)?),
            DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View => ctx.invoke(
                Date::from_parts(
                    ctx.is_try,
                    Some(Arc::clone(&ctx.timezone_arc)),
                    ctx.ansi_mode,
                    false,
                    ctx.is_try,
                ),
                array,
            ),
            _ => cast_mismatch(src_dt, tgt_dt),
        },
        DataType::Date64 => {
            let d32_arr = convert_leaf(
                array,
                &Field::new(target_field.name(), DataType::Date32, true),
                ctx,
            )?;
            let d32 = d32_arr
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
            Ok(Arc::new(
                d32.unary::<_, Date64Type>(|d| i64::from(d) * MILLIS_PER_DAY),
            ))
        }
        DataType::Timestamp(target_unit, target_tz) => {
            let is_ltz = target_tz.is_some();
            let out = if matches!(src_dt, DataType::Boolean) {
                if !is_ltz || ctx.ansi_mode || ctx.is_try {
                    return cast_mismatch(src_dt, tgt_dt);
                }
                let b = array
                    .as_boolean_opt()
                    .ok_or_else(|| exec_datafusion_err!("expected BooleanArray"))?;
                let true_tick = match target_unit {
                    TimeUnit::Second | TimeUnit::Millisecond => 0,
                    TimeUnit::Microsecond => 1,
                    TimeUnit::Nanosecond => 1_000,
                };
                let vals: ScalarBuffer<i64> = (0..b.len())
                    .map(|i| {
                        if b.is_valid(i) && b.value(i) {
                            true_tick
                        } else {
                            0
                        }
                    })
                    .collect();
                finish_timestamp_array(vals, b.nulls().cloned(), *target_unit, target_tz.clone())
            } else if matches!(src_dt, DataType::Time32(_) | DataType::Time64(_)) {
                cast_time_array_to_timestamp(
                    array,
                    *target_unit,
                    is_ltz,
                    ctx.spark_tz,
                    ctx.current_date_days,
                    ctx.is_try,
                )?
            } else {
                if !matches!(
                    src_dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                ) && !(src_dt.is_numeric() && is_ltz)
                {
                    return cast_mismatch(src_dt, tgt_dt);
                }
                let mode = if ctx.is_try {
                    NumericTimestampMode::TryCast
                } else if ctx.ansi_mode {
                    NumericTimestampMode::Ansi
                } else {
                    NumericTimestampMode::Legacy
                };
                ctx.invoke(
                    Timestamp::try_new(
                        Some(Arc::clone(&ctx.timezone_arc)),
                        ctx.ansi_mode,
                        ctx.is_try,
                    )?
                    .with_is_ltz(is_ltz)
                    .with_target_unit(*target_unit)
                    .with_current_date_days(Some(ctx.current_date_days))
                    .with_numeric_mode(mode)
                    .with_null_on_overflow(ctx.is_try),
                    array,
                )?
            };
            if out.data_type() != tgt_dt {
                relabel_array(&out, tgt_dt)
            } else {
                Ok(out)
            }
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
                return cast_mismatch(src_dt, tgt_dt);
            }
            let precision = time_precision_for_data_type(tgt_dt).unwrap_or(6);
            ctx.invoke(
                Time::new_cast(
                    ctx.ansi_mode,
                    Some(Arc::clone(&ctx.timezone_arc)),
                    precision,
                    ctx.is_try,
                ),
                array,
            )
        }
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_string() => ctx.invoke(
            YearMonthInterval::new(target_field_interval_qualifier(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_integer() => {
            let months = cast_leaf_with_error_class(array, &DataType::Int32, &opts)?;
            let p = months
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Int32Array"))?;
            let mul = if matches!(
                target_field_interval_qualifier(target_field)?,
                Some(SparkIntervalMetadata::YearMonth {
                    end_field: YearMonthIntervalField::Year,
                    ..
                })
            ) {
                12_i32
            } else {
                1_i32
            };
            let scaled: PrimitiveArray<Int32Type> = if mul == 1 {
                p.clone()
            } else if opts.safe {
                p.unary_opt::<_, Int32Type>(|v| v.checked_mul(mul))
            } else {
                p.try_unary::<_, Int32Type, _>(|v| {
                    v.checked_mul(mul).ok_or_else(|| {
                        exec_datafusion_err!(
                            "[ARITHMETIC_OVERFLOW] overflow casting numeric to year-month interval"
                        )
                    })
                })?
            };
            Ok(Arc::new(IntervalYearMonthArray::new(
                scaled.values().clone(),
                scaled.nulls().cloned(),
            )))
        }
        DataType::Duration(TimeUnit::Microsecond) if src_dt.is_string() => ctx.invoke(
            DayTimeInterval::new(target_field_interval_qualifier(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::MonthDayNano) if src_dt.is_string() => ctx.invoke(
            CalendarInterval::new(
                target_field_interval_qualifier(target_field)?,
                ctx.null_on_error(),
            ),
            array,
        ),
        DataType::Duration(unit) if src_dt.is_numeric() => {
            let mul = day_time_end_field_multiplier(
                *unit,
                target_field_interval_qualifier(target_field)?,
            );
            let scaled: ArrayRef = if src_dt.is_floating() || src_dt.is_decimal() {
                let f = cast_with_options(array.as_ref(), &DataType::Float64, &opts)?;
                let p = f
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?;
                cast_with_options(
                    &p.unary::<_, Float64Type>(|v| v * (mul as f64)),
                    &DataType::Int64,
                    &opts,
                )?
            } else {
                let i = cast_with_options(array.as_ref(), &DataType::Int64, &opts)?;
                let p = i
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                Arc::new(if opts.safe {
                    p.unary_opt::<_, Int64Type>(|v| v.checked_mul(mul))
                } else {
                    p.try_unary::<_, Int64Type, _>(|v| {
                        v.checked_mul(mul).ok_or_else(|| {
                            exec_datafusion_err!(
                                "[ARITHMETIC_OVERFLOW] overflow casting numeric to duration"
                            )
                        })
                    })?
                })
            };
            Ok(cast_with_options(scaled.as_ref(), tgt_dt, &opts)?)
        }
        DataType::Boolean => match src_dt {
            DataType::Timestamp(_, Some(_)) if !ctx.ansi_mode && !ctx.is_try => {
                with_timestamp_array!(array, |_T, prim| {
                    let out: BooleanArray = (0..prim.len())
                        .map(|i| prim.is_valid(i).then(|| prim.value(i) != 0))
                        .collect();
                    Ok(Arc::new(out) as ArrayRef)
                })
            }
            DataType::Date32 | DataType::Date64 if !ctx.ansi_mode && !ctx.is_try => {
                Ok(new_null_array(&DataType::Boolean, array.len()))
            }
            DataType::Timestamp(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_) => cast_mismatch(src_dt, tgt_dt),
            _ => cast_leaf_with_error_class(array, tgt_dt, &opts),
        },
        _ if tgt_dt.is_numeric() => match (src_dt, tgt_dt) {
            (DataType::Timestamp(_, Some(_)), _) => ctx.invoke(
                TimestampToNumeric::new(tgt_dt.clone(), ctx.ansi_mode, ctx.is_try),
                array,
            ),
            (DataType::Timestamp(_, None), _) => cast_mismatch(src_dt, tgt_dt),
            (DataType::Time32(_) | DataType::Time64(_), _)
                if tgt_dt.is_integer() || tgt_dt.is_decimal() =>
            {
                ctx.invoke(
                    TimeToNumeric::new(tgt_dt.clone(), ctx.ansi_mode, ctx.is_try),
                    array,
                )
            }
            (DataType::Time32(_) | DataType::Time64(_), _) => cast_mismatch(src_dt, tgt_dt),
            (DataType::Duration(unit), _) => {
                let div = day_time_end_field_multiplier(
                    *unit,
                    source_field_interval_qualifier(target_field)?,
                );
                let raw = cast_with_options(array.as_ref(), &DataType::Int64, &opts)?;
                let p = raw
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                let scaled: ArrayRef = if tgt_dt.is_integer() {
                    Arc::new(p.unary::<_, Int64Type>(|v| v / div))
                } else {
                    Arc::new(p.unary::<_, Float64Type>(|v| (v as f64) / (div as f64)))
                };
                cast_leaf_with_error_class(&scaled, tgt_dt, &opts)
            }
            (DataType::Interval(IntervalUnit::YearMonth), _) if tgt_dt.is_integer() => {
                let months = ctx.invoke(YearMonthIntervalMonths::new(), array)?;
                let scaled: ArrayRef = if matches!(
                    source_field_interval_qualifier(target_field)?,
                    Some(SparkIntervalMetadata::YearMonth {
                        end_field: YearMonthIntervalField::Year,
                        ..
                    })
                ) {
                    let m = months
                        .as_primitive_opt::<Int32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Int32Array"))?;
                    Arc::new(m.unary::<_, Int32Type>(|v| v / 12))
                } else {
                    months
                };
                cast_leaf_with_error_class(&scaled, tgt_dt, &opts)
            }
            (
                DataType::Float16 | DataType::Float32 | DataType::Float64,
                DataType::Decimal128(p, s),
            ) => {
                let flt = if matches!(src_dt, DataType::Float16) {
                    cast_with_options(array.as_ref(), &DataType::Float32, &opts)?
                } else {
                    Arc::clone(array)
                };
                ctx.invoke(FloatToDecimal::new(*p, *s, ctx.null_on_error()), &flt)
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Int32)
                if !ctx.ansi_mode =>
            {
                ctx.invoke(CastStringToInt32::new(), array)
            }
            _ => cast_leaf_with_error_class(array, tgt_dt, &opts),
        },
        _ => cast_with_options_euclid(array, tgt_dt, &opts),
    }
}
