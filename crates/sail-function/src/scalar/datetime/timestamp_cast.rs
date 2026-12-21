// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, BooleanArray, Decimal128Array, FixedSizeListArray,
    IntervalYearMonthArray, PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DecimalType, Field, FieldRef, Fields, Float64Type, Int32Type, Int64Type, IntervalUnit,
    Metadata, TimeUnit, i256,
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
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};
use sail_common_datafusion::array::placeholder::placeholder_array;
use sail_common_datafusion::array::transform::{
    MapArrayOptions, cast_with_options_euclid, map_arrow_array_with_fields,
    match_reordered_struct_fields, relabel_array,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;
use sail_common_datafusion::metadata::{field_spark_interval_metadata, field_time_precision};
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
use crate::scalar::datetime::lower_cast::day_time_end_field_multiplier;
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
    match target_type {
        DataType::Timestamp(to_unit, None) if *to_unit == from_unit => {
            cast_timestamp_ltz_to_ntz(expr, timezone, false)
        }
        DataType::Timestamp(to_unit, None) if unit_rank(from_unit) > unit_rank(*to_unit) => {
            // Downscale before shifting when narrowing precision so integer-second timezone shifts
            // cannot spuriously overflow fine-grained `Nanosecond` ticks.
            let downscaled =
                ScalarUDF::from(TimestampUnitDownscale::new(*to_unit, true)).call(vec![expr]);
            cast_timestamp_ltz_to_ntz(downscaled, timezone, false)
        }
        _ => cast(
            cast_timestamp_ltz_to_ntz(expr, timezone, false),
            target_type.clone(),
        ),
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
/// types, backed directly by
/// `sail_common_datafusion::array::transform::map_arrow_array_with_fields`.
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
        let src_is_container = source.data_type().is_nested()
            && !matches!(source.data_type(), DataType::RunEndEncoded(_, _))
            && !is_variant_storage_field(source)
            && !is_marked_variant_storage_type(source.data_type());
        let tgt_is_container = self.target.data_type().is_nested()
            && !matches!(self.target.data_type(), DataType::RunEndEncoded(_, _))
            && !is_variant_storage_field(self.target.as_ref())
            && !is_marked_variant_storage_type(self.target.data_type());
        let cross_to_fixed_size_list = matches!(
            self.target.data_type(),
            DataType::FixedSizeList(_, tgt_n)
                if !matches!(source.data_type(), DataType::FixedSizeList(_, src_n) if src_n == tgt_n)
        );
        let nullable = if !self.is_try
            && src_is_container
            && tgt_is_container
            && !(cross_to_fixed_size_list && !self.ansi_mode)
        {
            source.is_nullable()
        } else {
            source.is_nullable()
                || unpacked_values_nullable(source.data_type())
                || self.target.is_nullable()
        };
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
                match_struct_fields_by_name: true,
            };
            let fallback_source_field;
            let source_field: &Field = match args.arg_fields.first() {
                Some(f) if f.data_type() == array.data_type() => f.as_ref(),
                Some(f) => {
                    fallback_source_field = reconcile_source_field(f.as_ref(), array.data_type());
                    &fallback_source_field
                }
                None => {
                    fallback_source_field = Field::new("arg", array.data_type().clone(), true);
                    &fallback_source_field
                }
            };
            run_container_cast(&array, source_field, &self.target, None, &map_opts, &ctx)?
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

fn unwrap_schema_encoding<'a>(field: &'a Field, runtime_dt: &DataType) -> (&'a DataType, Metadata) {
    let mut meta = field.metadata().clone();
    let mut schema_dt = field.data_type();
    loop {
        match schema_dt {
            DataType::RunEndEncoded(_, inner)
                if !matches!(runtime_dt, DataType::RunEndEncoded(_, _)) =>
            {
                for (k, v) in inner.metadata() {
                    if !meta.contains_key(k) {
                        meta.insert(k.clone(), v.clone());
                    }
                }
                schema_dt = inner.data_type();
            }
            DataType::Dictionary(_, inner) if !matches!(runtime_dt, DataType::Dictionary(_, _)) => {
                schema_dt = inner.as_ref();
            }
            _ => break,
        }
    }
    (schema_dt, meta)
}

fn reconcile_child_field(schema_field: &Field, runtime_field: &Field) -> FieldRef {
    let runtime_dt = runtime_field.data_type();
    let (schema_dt, mut meta) = unwrap_schema_encoding(schema_field, runtime_dt);
    for (k, v) in runtime_field.metadata() {
        if !meta.contains_key(k) {
            meta.insert(k.clone(), v.clone());
        }
    }
    let dt = reconcile_source_data_type(schema_dt, runtime_dt);
    Arc::new(runtime_field.clone().with_data_type(dt).with_metadata(meta))
}

fn reconcile_struct_fields(
    schema_fields: &Fields,
    runtime_fields: &Fields,
    match_by_name: bool,
) -> Fields {
    let reorder = match_by_name
        .then(|| match_reordered_struct_fields(schema_fields, runtime_fields))
        .flatten();
    runtime_fields
        .iter()
        .enumerate()
        .map(|(rf_i, r)| {
            let sf_i = reorder
                .as_ref()
                .and_then(|map| map.get(rf_i).copied())
                .unwrap_or(rf_i);
            match schema_fields.get(sf_i) {
                Some(s) => reconcile_child_field(s, r),
                None => Arc::clone(r),
            }
        })
        .collect()
}

fn reconcile_source_data_type(schema_dt: &DataType, runtime_dt: &DataType) -> DataType {
    if schema_dt == runtime_dt {
        return schema_dt.clone();
    }
    if let (Some(s), Some(r)) = (list_item_field(schema_dt), list_item_field(runtime_dt)) {
        let item = reconcile_child_field(s, r);
        return match runtime_dt {
            DataType::List(_) => DataType::List(item),
            DataType::LargeList(_) => DataType::LargeList(item),
            DataType::ListView(_) => DataType::ListView(item),
            DataType::LargeListView(_) => DataType::LargeListView(item),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(item, *n),
            _ => runtime_dt.clone(),
        };
    }
    match (schema_dt, runtime_dt) {
        (DataType::Struct(sf), DataType::Struct(rf)) if sf.len() == rf.len() => {
            DataType::Struct(reconcile_struct_fields(sf, rf, true))
        }
        (DataType::Map(s, _), DataType::Map(r, sorted)) => {
            // Map entries are always positional (key at 0, value at 1), never matched by name.
            let entries = match (s.data_type(), r.data_type()) {
                (DataType::Struct(sf), DataType::Struct(rf)) if sf.len() == rf.len() => {
                    let mut meta = s.metadata().clone();
                    for (k, v) in r.metadata() {
                        if !meta.contains_key(k) {
                            meta.insert(k.clone(), v.clone());
                        }
                    }
                    Arc::new(
                        r.as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(reconcile_struct_fields(
                                sf, rf, false,
                            )))
                            .with_metadata(meta),
                    )
                }
                _ => reconcile_child_field(s, r),
            };
            DataType::Map(entries, *sorted)
        }
        (DataType::Union(sf, _), DataType::Union(rf, mode)) => {
            let fields = rf
                .iter()
                .map(|(id, r)| {
                    let reconciled = sf
                        .iter()
                        .find(|(sid, _)| *sid == id)
                        .map(|(_, s)| reconcile_child_field(s, r))
                        .unwrap_or_else(|| Arc::clone(r));
                    (id, reconciled)
                })
                .collect();
            DataType::Union(fields, *mode)
        }
        (DataType::Dictionary(_, sv), DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(sv, rv)))
        }
        (DataType::RunEndEncoded(_, sv), DataType::RunEndEncoded(rre, rv)) => {
            DataType::RunEndEncoded(Arc::clone(rre), reconcile_child_field(sv, rv))
        }
        (DataType::Dictionary(_, sv), r) => reconcile_source_data_type(sv, r),
        (s, DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(s, rv)))
        }
        (DataType::RunEndEncoded(_, sv), r) => reconcile_source_data_type(sv.data_type(), r),
        (s, DataType::RunEndEncoded(rre, rv)) => DataType::RunEndEncoded(
            Arc::clone(rre),
            Arc::new(
                rv.as_ref()
                    .clone()
                    .with_data_type(reconcile_source_data_type(s, rv.data_type())),
            ),
        ),
        _ => runtime_dt.clone(),
    }
}

fn reconcile_source_field(field: &Field, array_type: &DataType) -> Field {
    let (schema_dt, meta) = unwrap_schema_encoding(field, array_type);
    let dt = reconcile_source_data_type(schema_dt, array_type);
    field.clone().with_data_type(dt).with_metadata(meta)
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
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    options: &MapArrayOptions,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    map_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        active,
        options,
        &|a, sf, tf, m| match container_leaf_inner(a, sf, tf, m, options, ctx)? {
            Some(out) => Ok(Some(ensure_non_nullable_target_respected(&out, tf, m)?)),
            None => Ok(None),
        },
    )
}

fn needs_time_precision_truncation(source_field: &Field, target_field: &Field) -> bool {
    matches!(
        (
            field_time_precision(source_field),
            field_time_precision(target_field)
        ),
        (Some(sp), Some(tp)) if sp > tp
    )
}

fn container_leaf_inner(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    options: &MapArrayOptions,
    ctx: &ContainerCastContext,
) -> Result<Option<ArrayRef>> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt && !needs_time_precision_truncation(source_field, target_field) {
        return Ok(Some(Arc::clone(array)));
    }
    if src_dt == &DataType::Null {
        return Ok(Some(new_null_array(tgt_dt, array.len())));
    }
    if let DataType::Dictionary(dk, dv) = tgt_dt
        && !matches!(src_dt, DataType::Dictionary(sk, _) if sk == dk)
    {
        let inner = target_field.clone().with_data_type(dv.as_ref().clone());
        let converted = run_container_cast(array, source_field, &inner, active, options, ctx)?;
        return Ok(Some(arrow::compute::cast(converted.as_ref(), tgt_dt)?));
    }
    if let DataType::RunEndEncoded(dre, dv) = tgt_dt
        && !matches!(src_dt, DataType::RunEndEncoded(sre, _) if sre.data_type() == dre.data_type())
    {
        let inner = if target_field.metadata().is_empty() {
            dv.as_ref().clone()
        } else {
            let mut meta = dv.metadata().clone();
            meta.extend(
                target_field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone())),
            );
            dv.as_ref().clone().with_metadata(meta)
        };
        let converted = run_container_cast(array, source_field, &inner, active, options, ctx)?;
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
        let out = convert_to_string_leaf(
            &mask_inactive_with_nullif(array, active)?,
            source_field,
            tgt_dt,
            ctx,
        )?;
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
            source_field,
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
        source_field,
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
    source_field: &Field,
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
        _ => format_array_to_string_type(
            array,
            source_field,
            tgt_dt,
            Some(ctx.timezone_arc.as_ref()),
        ),
    }
}

fn round_half_up_to_i64(q: i256, r: i256, den: i256) -> Option<i64> {
    let rounded = match r.cmp(&i256::ZERO) {
        std::cmp::Ordering::Greater => {
            if r >= den.sub_checked(r).ok()? {
                q.add_checked(i256::ONE).ok()?
            } else {
                q
            }
        }
        std::cmp::Ordering::Less => {
            let abs_r = i256::ZERO.sub_checked(r).ok()?;
            if abs_r >= den.sub_checked(abs_r).ok()? {
                q.sub_checked(i256::ONE).ok()?
            } else {
                q
            }
        }
        std::cmp::Ordering::Equal => q,
    };
    rounded.to_i128().and_then(|v| i64::try_from(v).ok())
}

/// Exact `Decimal -> Duration` scaling matching Spark `IntervalUtils.decimalToDayTimeInterval`
/// (`(raw * 10^(-scale)) * mul` rounded `HALF_UP` to `i64` ticks) without `Float64` precision loss.
fn decimal_to_duration_ticks(raw: i256, scale: i8, mul: i64) -> Option<i64> {
    if mul <= 0 {
        return None;
    }
    if raw == i256::ZERO {
        return Some(0);
    }
    let mut mul_rem = i128::from(mul);
    let mut mul_pow10: i32 = 0;
    while mul_rem % 10 == 0 {
        mul_rem /= 10;
        mul_pow10 += 1;
    }
    let net_exp = mul_pow10 - i32::from(scale);
    let mul_w = i256::from_i128(mul_rem);
    let ten = i256::from_i128(10);
    if net_exp >= 0 {
        let pow10 = ten.pow_checked(net_exp as u32).ok()?;
        let scaled = raw.mul_checked(mul_w).ok()?.mul_checked(pow10).ok()?;
        return scaled.to_i128().and_then(|v| i64::try_from(v).ok());
    }
    let div_exp = net_exp.unsigned_abs();
    if div_exp <= 76
        && let Ok(prod) = raw.mul_checked(mul_w)
        && let Ok(den) = ten.pow_checked(div_exp)
    {
        let (q, r) = prod.div_rem_checked(den).ok()?;
        return round_half_up_to_i64(q, r, den);
    }
    if div_exp >= 80 {
        return Some(0);
    }
    if div_exp < 4 {
        return None;
    }
    // Split `10^div_exp = d_low * d_high` with `low_exp <= 73` and `high_exp in 4..=6`
    // so `r0 * mul_w` (`< 864 * 10^73 < i256::MAX`) cannot overflow `i256`.
    let high_exp = div_exp.saturating_sub(73).max(4);
    let low_exp = div_exp - high_exp;
    let d_low = ten.pow_checked(low_exp).ok()?;
    let d_high = ten.pow_checked(high_exp).ok()?;
    let (q0, r0) = raw.div_rem_checked(d_low).ok()?;
    let p0 = q0.mul_checked(mul_w).ok()?;
    let (q1, r1) = p0.div_rem_checked(d_high).ok()?;
    let (q_r0, _rem_r0) = r0.mul_checked(mul_w).ok()?.div_rem_checked(d_low).ok()?;
    let (q2, r2) = r1.add_checked(q_r0).ok()?.div_rem_checked(d_high).ok()?;
    let q = q1.add_checked(q2).ok()?;
    // Because `d_high` is even (`10^high_exp`) and `|rem_r0| < d_low` shares `raw`'s sign,
    // `|r2 + rem_r0 / d_low| >= d_high / 2` iff `|r2| >= d_high / 2`.
    round_half_up_to_i64(q, r2, d_high)
}

fn scale_decimal_to_i64<D: DecimalType>(
    array: &ArrayRef,
    mul: i64,
    safe: bool,
    to_i256: impl Fn(D::Native) -> i256,
) -> Result<ArrayRef> {
    let dec = array
        .as_primitive_opt::<D>()
        .ok_or_else(|| exec_datafusion_err!("expected {} array", array.data_type()))?;
    let scale = dec.scale();
    let out: PrimitiveArray<Int64Type> = if safe {
        dec.unary_opt(|raw| decimal_to_duration_ticks(to_i256(raw), scale, mul))
    } else {
        dec.try_unary(|raw| {
            decimal_to_duration_ticks(to_i256(raw), scale, mul).ok_or_else(|| {
                exec_datafusion_err!("[ARITHMETIC_OVERFLOW] overflow casting numeric to duration")
            })
        })?
    };
    Ok(Arc::new(out))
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
    source_field: &Field,
    target_field: &Field,
    ctx: &ContainerCastContext,
) -> Result<ArrayRef> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt && !needs_time_precision_truncation(source_field, target_field) {
        return Ok(Arc::clone(array));
    }
    if src_dt == &DataType::Null || array.null_count() == array.len() {
        return Ok(new_null_array(tgt_dt, array.len()));
    }
    let opts = ctx.cast_options();
    // Per Spark `IntervalUtils.scala:860-991` and `Cast.scala:1407-1419`, ANSI interval <->
    // numeric casts always throw on overflow under `CAST` even when `ansi_mode == false`, and
    // return `NULL` only under `TRY_CAST`.
    let interval_opts = CastOptions {
        safe: ctx.is_try,
        ..Default::default()
    };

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
                source_field,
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
            let precision = field_time_precision(target_field).unwrap_or(6);
            let out = ctx.invoke(
                Time::new_cast(
                    ctx.ansi_mode,
                    Some(Arc::clone(&ctx.timezone_arc)),
                    precision,
                    ctx.is_try,
                ),
                array,
            )?;
            if out.data_type() != tgt_dt {
                Ok(arrow::compute::cast(out.as_ref(), tgt_dt)?)
            } else {
                Ok(out)
            }
        }
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_string() => ctx.invoke(
            YearMonthInterval::new(field_spark_interval_metadata(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::YearMonth) if src_dt.is_integer() => {
            let months = cast_leaf_with_error_class(array, &DataType::Int32, &interval_opts)?;
            let p = months
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(|| exec_datafusion_err!("expected Int32Array"))?;
            let mul = if matches!(
                field_spark_interval_metadata(target_field)?,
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
            } else if interval_opts.safe {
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
            DayTimeInterval::new(field_spark_interval_metadata(target_field)?, ctx.is_try),
            array,
        ),
        DataType::Interval(IntervalUnit::MonthDayNano) if src_dt.is_string() => ctx.invoke(
            CalendarInterval::new(
                field_spark_interval_metadata(target_field)?,
                ctx.null_on_error(),
            ),
            array,
        ),
        DataType::Duration(_) if src_dt.is_numeric() => {
            let mul = day_time_end_field_multiplier(target_field);
            let scaled: ArrayRef = match src_dt {
                DataType::Decimal32(..) => {
                    scale_decimal_to_i64::<Decimal32Type>(array, mul, interval_opts.safe, |v| {
                        i256::from_i128(i128::from(v))
                    })?
                }
                DataType::Decimal64(..) => {
                    scale_decimal_to_i64::<Decimal64Type>(array, mul, interval_opts.safe, |v| {
                        i256::from_i128(i128::from(v))
                    })?
                }
                DataType::Decimal128(..) => scale_decimal_to_i64::<Decimal128Type>(
                    array,
                    mul,
                    interval_opts.safe,
                    i256::from_i128,
                )?,
                DataType::Decimal256(..) => scale_decimal_to_i64::<Decimal256Type>(
                    array,
                    mul,
                    interval_opts.safe,
                    std::convert::identity,
                )?,
                dt if dt.is_floating() => {
                    let f = cast_with_options(array.as_ref(), &DataType::Float64, &interval_opts)?;
                    let p = f
                        .as_primitive_opt::<Float64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?;
                    let convert = |v: f64| -> Option<i64> {
                        let s = v * (mul as f64);
                        (s.is_finite()
                            && (-9223372036854775808.0..9223372036854775808.0).contains(&s))
                        .then_some(s as i64)
                    };
                    Arc::new(if interval_opts.safe {
                        p.unary_opt::<_, Int64Type>(convert)
                    } else {
                        p.try_unary::<_, Int64Type, _>(|v| {
                            convert(v).ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[ARITHMETIC_OVERFLOW] overflow casting numeric to duration"
                                )
                            })
                        })?
                    })
                }
                _ => {
                    let i = cast_leaf_with_error_class(array, &DataType::Int64, &interval_opts)?;
                    let p = i
                        .as_primitive_opt::<Int64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                    Arc::new(if interval_opts.safe {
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
                }
            };
            Ok(cast_with_options(scaled.as_ref(), tgt_dt, &interval_opts)?)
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
                let qualifier = field_spark_interval_metadata(source_field)?;
                let div = day_time_end_field_multiplier(source_field);
                let raw = cast_with_options(array.as_ref(), &DataType::Int64, &interval_opts)?;
                let p = raw
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Int64Array"))?;
                if tgt_dt.is_integer() {
                    let scaled: ArrayRef = Arc::new(p.unary::<_, Int64Type>(|v| v / div));
                    cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
                } else if tgt_dt.is_decimal() {
                    let dec128: Decimal128Array = if matches!(
                        qualifier,
                        Some(SparkIntervalMetadata::DayTime {
                            end_field: DayTimeIntervalField::Day
                                | DayTimeIntervalField::Hour
                                | DayTimeIntervalField::Minute,
                            ..
                        })
                    ) {
                        p.unary::<_, Decimal128Type>(|v| i128::from(v / div))
                            .with_precision_and_scale(20, 0)?
                    } else {
                        let src_scale: i8 = match unit {
                            TimeUnit::Second => 0,
                            TimeUnit::Millisecond => 3,
                            TimeUnit::Microsecond => 6,
                            TimeUnit::Nanosecond => 9,
                        };
                        p.unary::<_, Decimal128Type>(i128::from)
                            .with_precision_and_scale(20, src_scale)?
                    };
                    let dec_ref: ArrayRef = Arc::new(dec128);
                    cast_leaf_with_error_class(&dec_ref, tgt_dt, &interval_opts)
                } else {
                    let scaled: ArrayRef =
                        Arc::new(p.unary::<_, Float64Type>(|v| (v as f64) / (div as f64)));
                    cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
                }
            }
            (DataType::Interval(IntervalUnit::YearMonth), _) if tgt_dt.is_integer() => {
                let months = ctx.invoke(YearMonthIntervalMonths::new(), array)?;
                let scaled: ArrayRef = if matches!(
                    field_spark_interval_metadata(source_field)?,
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
                cast_leaf_with_error_class(&scaled, tgt_dt, &interval_opts)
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
