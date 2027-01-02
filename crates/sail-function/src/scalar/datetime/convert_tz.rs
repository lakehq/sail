// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use chrono::{DateTime, LocalResult, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, PrimitiveArray, new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::compute::kernels::{cast, take};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UnionFields,
};
use datafusion_common::format::{DEFAULT_CAST_OPTIONS, DEFAULT_FORMAT_OPTIONS};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::expr::Cast;
use datafusion_expr::function::Hint;
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
    HigherOrderSignature, HigherOrderUDFImpl, LambdaParametersProgress, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDFImpl, ValueOrLambda, Volatility,
};
use datafusion_expr_common::signature::Signature;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::calendar::{
    MICROS_PER_MILLI, MICROS_PER_SECOND, NANOS_PER_MICRO, ticks_per_second, unit_rank,
};
use sail_common::datetime::parse::TimestampParseError;
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};
use sail_common_datafusion::array::container_walk::{
    StructMatchMode, WalkConfig, cast_timestamp_relaxed_tz_euclid, cast_with_options_euclid,
    mask_inactive_slots, restore_inactive_nulls_after_mask, walk_arrow_array,
};
use sail_common_datafusion::array::encoding::{
    try_new_null_array, unpack_encoded_array, unpack_encoded_scalar_ref,
};
use sail_common_datafusion::array::timestamp_shift::{
    TimestampShiftDirection, cast_date_to_timestamp_masked,
    cast_timestamp_array_tz_and_unit_masked, shift_timestamp_array_ticks_masked,
};
use sail_common_datafusion::data_type::{logical_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::display::FormatOptions;
use sail_common_datafusion::metadata::contains_time_precision_metadata;
use sail_common_datafusion::time_truncate::truncate_array_time_to_field;
use sail_common_datafusion::utils::scalar::scalar_from_array;

use crate::scalar::conversion::to_string::format_array_to_string;
use crate::scalar::datetime::timestamp::parse_iso_timestamp_array;
use crate::scalar::utils::lambda::{evaluate_lambdas_until_null, scatter_active_rows};

/// How [`ConvertTz`] converts values, which differs for Spark's casts between TIMESTAMP_NTZ and
/// TIMESTAMP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ConvertTzMode {
    /// The `convert_timezone`, `from_utc_timestamp` and `to_utc_timestamp` functions.
    #[default]
    Function,
    /// A cast, which fails for a value out of range, like Spark.
    Cast,
    /// A `try_cast`, which is NULL for a value out of range.
    TryCast,
}

/// A helper scalar UDF for converting time zones for timestamps.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTz {
    /// Whether to use the "classic" algorithm to convert time zone.
    /// The "classic" algorithm is used by the `convert_timezone` function in Spark,
    /// while the "non-classic" algorithm is used by the `from_utc_timestamp` and
    /// `to_utc_timestamp` functions in Spark.
    classic: bool,
    /// Whether NULL rows short-circuit before parsing their time zones.
    null_short_circuit: bool,
    mode: ConvertTzMode,
    /// The time zone that labels the converted values, which makes them TIMESTAMP values.
    output_timezone: Option<Arc<str>>,
    /// Explicit target [`FieldRef`] when lowering scalar or nested session-timezone `CAST` /
    /// `TRY_CAST` nodes in a single pass.
    target_field: Option<FieldRef>,
    signature: Signature,
}

impl ConvertTz {
    pub fn new(classic: bool) -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
            classic,
            null_short_circuit: false,
            mode: ConvertTzMode::Function,
            output_timezone: None,
            target_field: None,
        }
    }

    /// A cast between TIMESTAMP_NTZ / DATE and TIMESTAMP, which reads wall-clock times of values
    /// in the `to` time zone as wall-clock times in the `from` time zone, like Spark's
    /// `convertTz`. It supports fixed offsets, SystemV zones, and the full range of ticks, and a
    /// comparison of it with a constant can be unwrapped.
    pub fn cast(is_try: bool) -> Self {
        Self {
            mode: if is_try {
                ConvertTzMode::TryCast
            } else {
                ConvertTzMode::Cast
            },
            ..Self::new(false)
        }
    }

    pub fn with_output_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.output_timezone = timezone;
        self
    }

    pub fn with_target_field(mut self, target_field: Option<FieldRef>) -> Self {
        self.target_field = target_field;
        self
    }

    pub fn mode(&self) -> ConvertTzMode {
        self.mode
    }

    pub fn output_timezone(&self) -> Option<&Arc<str>> {
        self.output_timezone.as_ref()
    }

    pub fn target_field(&self) -> Option<&FieldRef> {
        self.target_field.as_ref()
    }

    pub fn with_null_short_circuit(mut self) -> Self {
        self.null_short_circuit = true;
        self
    }

    pub fn classic(&self) -> bool {
        self.classic
    }

    pub fn null_short_circuit(&self) -> bool {
        self.null_short_circuit
    }

    fn output_data_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [_, _, ts] = arg_types else {
            return plan_err!("`convert_tz` takes 3 arguments: from, to, timestamp");
        };
        if let Some(tf) = &self.target_field {
            return Ok(tf.data_type().clone());
        }
        match unwrap_dictionary_and_ree(ts) {
            DataType::Timestamp(unit, None) => {
                Ok(DataType::Timestamp(*unit, self.output_timezone.clone()))
            }
            DataType::Timestamp(unit, Some(_)) if self.mode != ConvertTzMode::Function => {
                Ok(DataType::Timestamp(*unit, self.output_timezone.clone()))
            }
            DataType::Date32 | DataType::Date64 if self.mode != ConvertTzMode::Function => Ok(
                DataType::Timestamp(TimeUnit::Microsecond, self.output_timezone.clone()),
            ),
            _ if has_timestamp_ntz(ts)
                || (self.mode != ConvertTzMode::Function && has_convertible_cast_leaf(ts)) =>
            {
                Ok(default_cast_target_type(ts, self.output_timezone.as_ref()))
            }
            _ => plan_err!("`convert_tz` expects NTZ timestamp but got {ts:?}"),
        }
    }
}

/// Evaluates `convert_timezone` arguments from left to right and stops at the first NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConvertTzLazy {
    signature: HigherOrderSignature,
    convert_tz: ConvertTz,
}

impl ConvertTzLazy {
    pub fn new(convert_tz: ConvertTz) -> Self {
        Self {
            signature: HigherOrderSignature::variadic_any(Volatility::Immutable),
            convert_tz,
        }
    }

    pub fn classic(&self) -> bool {
        self.convert_tz.classic()
    }

    pub fn null_short_circuit(&self) -> bool {
        self.convert_tz.null_short_circuit()
    }
}

impl HigherOrderUDFImpl for ConvertTzLazy {
    fn name(&self) -> &str {
        "convert_tz_lazy"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        check_lazy_convert_tz_args(fields)?;
        let dummy = Arc::new(Field::new("", DataType::Null, true));
        Ok(LambdaParametersProgress::Complete(
            fields.iter().map(|_| vec![Arc::clone(&dummy)]).collect(),
        ))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        check_lazy_convert_tz_args(args.arg_fields)?;
        let fields = args
            .arg_fields
            .iter()
            .map(|arg| match arg {
                ValueOrLambda::Lambda(field) => Ok(Arc::clone(field)),
                ValueOrLambda::Value(_) => {
                    exec_err!("convert_timezone expected lambda arguments")
                }
            })
            .collect::<Result<Vec<_>>>()?;

        ScalarUDFImpl::return_field_from_args(
            &self.convert_tz,
            ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: args.scalar_arguments,
            },
        )
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        check_lazy_convert_tz_args(&args.args)?;
        let lambdas = args
            .args
            .iter()
            .map(|arg| match arg {
                ValueOrLambda::Lambda(lambda) => Ok(lambda),
                ValueOrLambda::Value(_) => {
                    exec_err!("convert_timezone expected lambda arguments")
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let arg_fields = args
            .arg_fields
            .iter()
            .map(|arg| match arg {
                ValueOrLambda::Lambda(field) => Ok(Arc::clone(field)),
                ValueOrLambda::Value(_) => {
                    exec_err!("convert_timezone expected lambda arguments")
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let (values, active_rows) = evaluate_lambdas_until_null(&lambdas, args.number_rows)?;
        if active_rows.is_empty() {
            return Ok(ColumnarValue::Array(new_null_array(
                args.return_type(),
                args.number_rows,
            )));
        }

        let value = ScalarUDFImpl::invoke_with_args(
            &self.convert_tz,
            ScalarFunctionArgs {
                args: values.into_iter().map(ColumnarValue::Array).collect(),
                arg_fields,
                number_rows: active_rows.len(),
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            },
        )?
        .into_array(active_rows.len())?;

        Ok(ColumnarValue::Array(scatter_active_rows(
            value,
            &active_rows,
            args.number_rows,
        )?))
    }
}

fn check_lazy_convert_tz_args<V, L>(args: &[ValueOrLambda<V, L>]) -> Result<()> {
    if args.len() != 3 {
        return exec_err!(
            "convert_timezone takes 3 internal arguments, got {}",
            args.len()
        );
    }
    if args
        .iter()
        .any(|arg| matches!(arg, ValueOrLambda::Value(_)))
    {
        return exec_err!("convert_timezone expected lambda arguments");
    }
    Ok(())
}

impl ScalarUDFImpl for ConvertTz {
    fn name(&self) -> &str {
        "convert_tz"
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
        // TRY_CAST returns NULL for a value out of range, so its result is nullable even when its
        // input is not. This is an intentional divergence from Spark: Sail has the right answer and
        // Spark has the wrong answer. Spark declares this TRY_CAST nullable only when its input is
        // (`Cast.nullable`, since TIMESTAMP and TIMESTAMP_NTZ cast to each other with `canUpCast`),
        // so it folds `IS NULL` of the NULL result to false.
        let nullable = self.mode == ConvertTzMode::TryCast
            || args
                .arg_fields
                .iter()
                .any(|field| field.is_nullable() || logical_values_nullable(field.data_type()));
        if let Some(tf) = &self.target_field {
            let [_, _, _] = args.arg_fields else {
                return plan_err!("`convert_tz` takes 3 arguments: from, to, timestamp");
            };
            return Ok(Arc::new(
                Field::new(self.name(), tf.data_type().clone(), nullable)
                    .with_metadata(tf.metadata().clone()),
            ));
        }
        let arg_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = self.output_data_type(&arg_types)?;
        Ok(Arc::new(Field::new(self.name(), data_type, nullable)))
    }

    // Like the Arrow cast it replaces, a cast returns NULL for a NULL value, which lets the
    // optimizer eliminate an outer join under a comparison of the result.
    fn is_strict(&self) -> bool {
        self.mode != ConvertTzMode::Function
    }

    // DataFusion's default bounds have the NULL type, which its ordering analysis fails to compare
    // with other TIMESTAMP bounds, so a sort by a comparison of the result fails the plan's sanity
    // check. DataFusion main fixes the default in afe4a63d0.
    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let data_type = if let Some(tf) = &self.target_field {
            tf.data_type().clone()
        } else {
            match input {
                // The value has the default bounds of a function without bounds of its own.
                // Arrow's cast, which this conversion replaces, has bounds of its type,
                // and the result of a cast is in microseconds.
                [_, _, value] if value.data_type().is_null() => {
                    DataType::Timestamp(TimeUnit::Microsecond, self.output_timezone.clone())
                }
                _ => {
                    let arg_types = input
                        .iter()
                        .map(|interval| interval.data_type())
                        .collect::<Vec<_>>();
                    self.output_data_type(&arg_types)?
                }
            }
        };
        if matches!(
            unwrap_dictionary_and_ree(&data_type),
            DataType::ListView(_) | DataType::LargeListView(_)
        ) {
            return Interval::make_unbounded(&DataType::Null);
        }
        Interval::make_unbounded(&data_type).or_else(|_| Interval::make_unbounded(&DataType::Null))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.mode != ConvertTzMode::Function {
            return self.invoke_cast_with_fields(
                &args.args,
                Some(&args.arg_fields),
                Some(&args.return_field),
                args.number_rows,
            );
        }
        make_scalar_function(
            |args| convert_tz_inner(args, self.classic, self.null_short_circuit),
            [Hint::AcceptsSingular].repeat(args.args.len()),
        )(args.args.as_slice())
    }

    /// Spark unwraps a cast in a comparison with a constant when the constant casts back to
    /// itself (`UnwrapCastInBinaryComparison`), which keeps the comparison prunable. A wall-clock
    /// constant repeated in a DST overlap is compared per row instead, since it is more than one
    /// instant.
    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        if self.mode != ConvertTzMode::Cast {
            return Ok(PreimageResult::None);
        }
        let [from, to, value] = args else {
            return Ok(PreimageResult::None);
        };
        let (Some(Ok(from)), Some(Ok(to))) = (
            literal_string(from).map(parse_cast_zone),
            literal_string(to).map(parse_cast_zone),
        ) else {
            return Ok(PreimageResult::None);
        };
        let target_is_microsecond_ts = self.target_field.as_ref().is_none_or(|tf| {
            matches!(
                tf.data_type(),
                DataType::Timestamp(TimeUnit::Microsecond, _)
            )
        });
        if !target_is_microsecond_ts {
            return Ok(PreimageResult::None);
        }
        let Some(converted) = literal_timestamp_micros(lit_expr) else {
            return Ok(PreimageResult::None);
        };
        match value.get_type(info.schema())? {
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                let Some(start) = convert_cast_micros(converted, &to, &from) else {
                    return Ok(PreimageResult::None);
                };
                if convert_cast_micros(start, &from, &to) != Some(converted)
                    || !is_single_local_time(converted, &to)
                    || !has_bijective_preimage(converted, start, &from, &to)
                {
                    return Ok(PreimageResult::None);
                }
                let Some(end) = start.checked_add(1) else {
                    return Ok(PreimageResult::None);
                };
                Ok(PreimageResult::Range {
                    expr: value.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::TimestampMicrosecond(Some(start), None),
                        ScalarValue::TimestampMicrosecond(Some(end), None),
                    )?),
                })
            }
            DataType::Date32 if to.0.is_fixed_zero_offset() => {
                let Some(d0) = from.0.utc_ticks_to_days(converted, TimeUnit::Microsecond) else {
                    return Ok(PreimageResult::None);
                };
                let (Some(d_prev), Some(d_next)) = (d0.checked_sub(1), d0.checked_add(1)) else {
                    return Ok(PreimageResult::None);
                };
                let Some(prev_start_utc) = from.0.days_to_utc_ticks(d_prev, TimeUnit::Microsecond)
                else {
                    return Ok(PreimageResult::None);
                };
                let Some((day_start_utc, next_day_start_utc)) =
                    from.0.date_utc_bounds_ticks(d0, TimeUnit::Microsecond)
                else {
                    return Ok(PreimageResult::None);
                };
                // Require strict neighbor monotonicity and 36-hour offset stability across
                // `d_prev`, `d0`, and `d_next` so anomalous transitions (such as `Pacific/Apia`
                // 2011-12-30/31 or midnight fall-back crossings) evaluate row-by-row.
                if !(prev_start_utc < day_start_utc
                    && day_start_utc <= converted
                    && converted < next_day_start_utc
                    && from
                        .0
                        .is_offset_stable_36h(prev_start_utc, TimeUnit::Microsecond))
                {
                    return Ok(PreimageResult::None);
                }
                let lower = if converted == day_start_utc {
                    d0
                } else {
                    d_next
                };
                Ok(PreimageResult::Range {
                    expr: value.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(lower)),
                        ScalarValue::Date32(Some(d_next)),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }
}

fn shift_cast_timestamp_between_zones(
    source: &ArrayRef,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    dst_tz: Option<Arc<str>>,
    from_zone: SparkTimeZone,
    to_zone: SparkTimeZone,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let cast_options = CastOptions {
        safe: null_on_overflow,
        format_options: DEFAULT_FORMAT_OPTIONS,
    };
    let shift_one = |arr: &ArrayRef,
                     cur_unit: TimeUnit,
                     tz: SparkTimeZone,
                     dir: TimestampShiftDirection,
                     label: Option<Arc<str>>|
     -> Result<ArrayRef> {
        if unit_rank(cur_unit) > unit_rank(to_unit) {
            let downscaled = cast_timestamp_relaxed_tz_euclid(
                arr,
                &DataType::Timestamp(to_unit, None),
                &cast_options,
            )?;
            shift_timestamp_array_ticks_masked(
                &downscaled,
                tz,
                dir,
                label,
                null_on_overflow,
                active_mask,
            )
        } else {
            let shifted = shift_timestamp_array_ticks_masked(
                arr,
                tz,
                dir,
                label.clone(),
                null_on_overflow,
                active_mask,
            )?;
            if cur_unit == to_unit {
                return Ok(shifted);
            }
            let dst_type = DataType::Timestamp(to_unit, label);
            if let Some(active) = active_mask.filter(|n| n.null_count() > 0) {
                let masked = mask_inactive_slots(&shifted, active)?;
                let out = cast_with_options_euclid(&masked, &dst_type, &cast_options)?;
                restore_inactive_nulls_after_mask(&shifted, out, active)
            } else {
                cast_with_options_euclid(&shifted, &dst_type, &cast_options)
            }
        }
    };

    if to_zone.is_fixed_zero_offset() {
        shift_one(
            source,
            from_unit,
            from_zone,
            TimestampShiftDirection::LocalToUtc,
            dst_tz,
        )
    } else if from_zone.is_fixed_zero_offset() {
        shift_one(
            source,
            from_unit,
            to_zone,
            TimestampShiftDirection::UtcToLocal,
            dst_tz,
        )
    } else {
        let local_wall = shift_timestamp_array_ticks_masked(
            source,
            to_zone,
            TimestampShiftDirection::UtcToLocal,
            None,
            null_on_overflow,
            active_mask,
        )?;
        shift_one(
            &local_wall,
            from_unit,
            from_zone,
            TimestampShiftDirection::LocalToUtc,
            dst_tz,
        )
    }
}

impl ConvertTz {
    #[cfg(test)]
    fn invoke_cast(&self, args: &[ColumnarValue]) -> Result<ColumnarValue> {
        self.invoke_cast_with_fields(args, None, None, 1)
    }

    fn invoke_cast_with_fields(
        &self,
        args: &[ColumnarValue],
        arg_fields: Option<&[FieldRef]>,
        return_field: Option<&FieldRef>,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let [from, to, value] = args else {
            return exec_err!("`convert_tz` takes 3 arguments: from, to, timestamp");
        };
        let (from_str, from_cast_zone) = cast_zone_argument_with_str(from)?;
        let from_zone = from_cast_zone.0;
        let to_zone = cast_zone_argument_with_str(to)?.1.0;
        let format_session_tz = self.output_timezone.is_some().then_some(from_str);
        let is_try = self.mode == ConvertTzMode::TryCast;
        let cast_options = CastOptions {
            safe: is_try,
            format_options: DEFAULT_FORMAT_OPTIONS,
        };

        let val_dt = value.data_type();
        let fallback_src;
        let src_field: &Field = match arg_fields.and_then(|fs| fs.get(2)) {
            Some(f) => f.as_ref(),
            None => {
                fallback_src = Field::new("value", val_dt.clone(), true);
                &fallback_src
            }
        };

        let fallback_dst;
        let dst_field: &Field = if let Some(tf) = &self.target_field {
            tf.as_ref()
        } else if let Some(rf) = return_field {
            rf.as_ref()
        } else {
            let out_dt = self.output_data_type(&[from.data_type(), to.data_type(), val_dt])?;
            fallback_dst = Field::new(self.name(), out_dt, true);
            &fallback_dst
        };

        let has_nested_or_encoded_target = self
            .target_field
            .as_ref()
            .is_some_and(|tf| !matches!(tf.data_type(), DataType::Timestamp(_, _)));
        let needs_time_trunc = contains_time_precision_metadata(dst_field);
        let resolve_target_tz = |dst_tz: &Option<Arc<str>>| -> Result<SparkTimeZone> {
            match dst_tz {
                Some(label) => {
                    if self
                        .output_timezone
                        .as_deref()
                        .is_some_and(|session_label| session_label == label.as_ref())
                    {
                        Ok(from_zone)
                    } else {
                        parse_cast_zone(label).map(|z| z.0)
                    }
                }
                None => Ok(from_zone),
            }
        };

        let convert_array = |array: &ArrayRef| -> Result<ArrayRef> {
            let effective_src_owned;
            let effective_src = if array.data_type() == src_field.data_type() {
                src_field
            } else {
                effective_src_owned = src_field.clone().with_data_type(array.data_type().clone());
                &effective_src_owned
            };
            let converted = walk_arrow_array(
                array,
                effective_src,
                dst_field,
                None,
                WalkConfig {
                    cast_options: &cast_options,
                    mask_inactive: true,
                    compact_inactive_buffers: false,
                    try_cast_bubble_up: is_try,
                    struct_matching: StructMatchMode::ArrowCast,
                },
                &mut |arr, _, tf, active_mask| {
                    if arr.data_type().is_null() {
                        return Ok(Some(try_new_null_array(tf.data_type(), arr.len())?));
                    }
                    match (arr.data_type(), tf.data_type()) {
                        (
                            DataType::Date32 | DataType::Date64,
                            DataType::Timestamp(to_unit, dst_tz),
                        ) => {
                            let target_tz = resolve_target_tz(dst_tz)?;
                            if to_zone.is_fixed_zero_offset() || dst_tz.is_none() {
                                return Ok(Some(cast_date_to_timestamp_masked(
                                    arr,
                                    *to_unit,
                                    dst_tz.clone(),
                                    target_tz,
                                    is_try,
                                    active_mask,
                                )?));
                            }
                            let ntz = cast_date_to_timestamp_masked(
                                arr,
                                *to_unit,
                                None,
                                SparkTimeZone::UTC,
                                is_try,
                                active_mask,
                            )?;
                            Ok(Some(shift_cast_timestamp_between_zones(
                                &ntz,
                                *to_unit,
                                *to_unit,
                                dst_tz.clone(),
                                target_tz,
                                to_zone,
                                is_try,
                                active_mask,
                            )?))
                        }
                        (
                            DataType::Timestamp(from_unit, _),
                            DataType::Timestamp(to_unit, dst_tz),
                        ) => {
                            let target_tz = resolve_target_tz(dst_tz)?;
                            if has_nested_or_encoded_target && to_zone.is_fixed_zero_offset() {
                                return Ok(Some(cast_timestamp_array_tz_and_unit_masked(
                                    arr,
                                    tf.data_type(),
                                    target_tz,
                                    is_try,
                                    active_mask,
                                )?));
                            }
                            Ok(Some(shift_cast_timestamp_between_zones(
                                arr,
                                *from_unit,
                                *to_unit,
                                dst_tz.clone(),
                                target_tz,
                                to_zone,
                                is_try,
                                active_mask,
                            )?))
                        }
                        (
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                            DataType::Timestamp(to_unit, dst_tz),
                        ) => {
                            let (is_ltz, parse_tz) = match dst_tz {
                                Some(_) => (true, resolve_target_tz(dst_tz)?),
                                None => (false, SparkTimeZone::UTC),
                            };
                            Ok(Some(cast_string_array_to_timestamp_masked(
                                arr,
                                *to_unit,
                                is_ltz,
                                &parse_tz,
                                dst_tz.clone(),
                                is_try,
                                active_mask,
                            )?))
                        }
                        (
                            DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(_, _),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                        ) => {
                            let format_tz =
                                matches!(arr.data_type(), DataType::Timestamp(_, Some(_)))
                                    .then_some(format_session_tz)
                                    .flatten();
                            Ok(Some(cast_temporal_array_to_string_masked(
                                arr,
                                tf.data_type(),
                                format_tz,
                                is_try,
                                active_mask,
                            )?))
                        }
                        _ => Ok(None),
                    }
                },
            )?;
            if needs_time_trunc {
                truncate_array_time_to_field(&converted, dst_field)
            } else {
                Ok(converted)
            }
        };

        match value {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(convert_array(array)?)),
            ColumnarValue::Scalar(scalar) => {
                if number_rows == 0 {
                    let empty = unpack_encoded_scalar_ref(scalar).to_array_of_size(0)?;
                    return Ok(ColumnarValue::Array(convert_array(&empty)?));
                }
                let single = scalar.to_array_of_size(1)?;
                let converted = convert_array(&single)?;
                let expand_to_rows = |arr: ArrayRef| -> Result<ColumnarValue> {
                    if number_rows == 1 {
                        Ok(ColumnarValue::Array(arr))
                    } else {
                        let idx = Int32Array::from(vec![0i32; number_rows]);
                        Ok(ColumnarValue::Array(take::take(arr.as_ref(), &idx, None)?))
                    }
                };
                if matches!(
                    unwrap_dictionary_and_ree(converted.data_type()),
                    DataType::ListView(_) | DataType::LargeListView(_)
                ) {
                    return expand_to_rows(converted);
                }
                match scalar_from_array(&converted, 0) {
                    Ok(out_scalar) => Ok(ColumnarValue::Scalar(out_scalar)),
                    Err(_) => expand_to_rows(converted),
                }
            }
        }
    }
}

fn cast_string_array_to_timestamp_masked(
    source: &ArrayRef,
    unit: TimeUnit,
    is_ltz: bool,
    default_tz: &SparkTimeZone,
    dst_tz: Option<Arc<str>>,
    is_try: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let active = active_mask.filter(|n| n.null_count() > 0);
    let input = match active {
        Some(mask) => mask_inactive_slots(source, mask)?,
        None => Arc::clone(source),
    };
    let target_name = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    let out = parse_iso_timestamp_array(
        &input,
        unit,
        is_ltz,
        default_tz,
        is_try,
        dst_tz,
        |s, u, err| match err {
            TimestampParseError::InvalidSyntax => exec_datafusion_err!(
                "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"{target_name}\" because it is malformed."
            ),
            TimestampParseError::InvalidTimeZone(tz) => {
                exec_datafusion_err!("[INVALID_TIMEZONE] The timezone: {tz:?} is invalid.")
            }
            TimestampParseError::Overflow => {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting '{s}' to {u:?}."
                )
            }
        },
    )?;
    match active {
        Some(mask) => restore_inactive_nulls_after_mask(source, out, mask),
        None => Ok(out),
    }
}

fn cast_temporal_array_to_string_masked(
    source: &ArrayRef,
    target_type: &DataType,
    timezone: Option<&str>,
    is_try: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let active = active_mask.filter(|n| n.null_count() > 0);
    let input = match active {
        Some(mask) => mask_inactive_slots(source, mask)?,
        None => Arc::clone(source),
    };
    let options = FormatOptions::default()
        .with_null("null")
        .with_timezone(timezone);
    let out = format_array_to_string(input.as_ref(), target_type, &options, is_try)?;
    match active {
        Some(mask) => restore_inactive_nulls_after_mask(source, out, mask),
        None => Ok(out),
    }
}

/// A time zone of a cast, backed by [`SparkTimeZone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CastZone(pub(crate) SparkTimeZone);

pub(crate) fn parse_cast_zone(timezone: &str) -> Result<CastZone> {
    SparkTimeZone::parse(timezone).map(CastZone).map_err(|_| {
        exec_datafusion_err!("[INVALID_TIMEZONE] The timezone: {timezone:?} is invalid.")
    })
}

fn cast_zone_argument_with_str(value: &ColumnarValue) -> Result<(&str, CastZone)> {
    match value {
        ColumnarValue::Scalar(scalar) => {
            match unpack_encoded_scalar_ref(scalar).try_as_str().flatten() {
                Some(timezone) => Ok((timezone, parse_cast_zone(timezone)?)),
                None => exec_err!("`convert_tz` expects a time zone but got {scalar:?}"),
            }
        }
        ColumnarValue::Array(_) => exec_err!("`convert_tz` casts expect constant time zones"),
    }
}

fn literal_string(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(value, _) => unpack_encoded_scalar_ref(value).try_as_str().flatten(),
        _ => None,
    }
}

fn literal_timestamp_micros(expr: &Expr) -> Option<i64> {
    let value = match expr {
        Expr::Literal(value, _) => unpack_encoded_scalar_ref(value).clone(),
        Expr::Cast(Cast { expr, field }) => match expr.as_ref() {
            Expr::Literal(value, _) => unpack_encoded_scalar_ref(value)
                .cast_to(field.data_type())
                .ok()?,
            _ => return None,
        },
        _ => return None,
    };
    match value {
        ScalarValue::TimestampMicrosecond(Some(micros), _) => Some(micros),
        _ => None,
    }
}

/// The UTC offset of the time zone at an instant in microseconds.
fn cast_zone_offset(zone: &CastZone, utc_micros: i64) -> i64 {
    i64::from(
        zone.0
            .offset_secs_at_utc_ticks(utc_micros, TimeUnit::Microsecond),
    ) * MICROS_PER_SECOND
}

/// Spark's `convertTz` for casts, which takes the wall-clock time of the instant `micros` in `to`
/// and returns the instant of that wall-clock time in `from`. Returns `None` out of range.
fn convert_cast_micros(micros: i64, from: &CastZone, to: &CastZone) -> Option<i64> {
    let local = i128::from(micros) + i128::from(cast_zone_offset(to, micros));
    from.0.local_to_utc_micros_i128(local)
}

fn has_bijective_preimage(converted: i64, start: i64, from: &CastZone, to: &CastZone) -> bool {
    let Some(local) = from
        .0
        .bijective_monotone_local_ticks(converted, TimeUnit::Microsecond)
    else {
        return false;
    };
    to.0.bijective_monotone_local_ticks(start, TimeUnit::Microsecond) == Some(local)
}

/// Whether the wall-clock time `micros` in the time zone is a single instant.
fn is_single_local_time(micros: i64, zone: &CastZone) -> bool {
    if zone.0.fixed_offset_secs().is_some() {
        return true;
    }
    DateTime::<Utc>::from_timestamp_micros(micros).is_some_and(|datetime| {
        matches!(
            zone.0.local_offset_secs(&datetime.naive_utc()),
            LocalResult::Single(_)
        )
    })
}

/// Whether the type is or contains `TIMESTAMP_NTZ` values across any Arrow container or encoding.
pub fn has_timestamp_ntz(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, None) => true,
        DataType::Dictionary(_, inner) => has_timestamp_ntz(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_timestamp_ntz(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_timestamp_ntz(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_timestamp_ntz(field.data_type())),
        _ => false,
    }
}

fn has_convertible_cast_leaf(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64 => true,
        DataType::Dictionary(_, inner) => has_convertible_cast_leaf(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_convertible_cast_leaf(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_convertible_cast_leaf(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_convertible_cast_leaf(field.data_type())),
        _ => false,
    }
}

fn default_cast_target_type(data_type: &DataType, timezone: Option<&Arc<str>>) -> DataType {
    let map_field = |field: &FieldRef| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(default_cast_target_type(field.data_type(), timezone)),
        )
    };
    match data_type {
        DataType::Timestamp(unit, None) => DataType::Timestamp(*unit, timezone.cloned()),
        DataType::Date32 | DataType::Date64 => {
            DataType::Timestamp(TimeUnit::Microsecond, timezone.cloned())
        }
        DataType::List(value) => DataType::List(map_field(value)),
        DataType::LargeList(value) => DataType::LargeList(map_field(value)),
        DataType::FixedSizeList(value, size) => DataType::FixedSizeList(map_field(value), *size),
        DataType::ListView(value) => DataType::ListView(map_field(value)),
        DataType::LargeListView(value) => DataType::LargeListView(map_field(value)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(map_field).collect()),
        DataType::Map(entries, sorted) => DataType::Map(map_field(entries), *sorted),
        DataType::Dictionary(k, v) => DataType::Dictionary(
            k.clone(),
            Box::new(default_cast_target_type(v.as_ref(), timezone)),
        ),
        DataType::RunEndEncoded(re, v) => DataType::RunEndEncoded(Arc::clone(re), map_field(v)),
        DataType::Union(fields, mode) => {
            let (ids, new_fields): (Vec<i8>, Vec<FieldRef>) =
                fields.iter().map(|(id, f)| (id, map_field(f))).unzip();
            UnionFields::try_new(ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        _ => data_type.clone(),
    }
}

fn parse_function_tz(tz_str: &str) -> Result<SparkTimeZone> {
    SparkTimeZone::parse(tz_str).map_err(|_| {
        exec_datafusion_err!(
            "[INVALID_TIMEZONE] The timezone: {tz_str:?} is invalid. \
        The timezone must be either a region-based zone ID or a zone offset. \
        Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. \
        Zone offsets must be in the format '(+|-)HH', '(+|-)HH:mm’ or '(+|-)HH:mm:ss', \
        e.g '-08' , '+01:00' or '-13:33:33', and must be in the range from -18:00 to +18:00. \
        'Z' and 'UTC' are accepted as synonyms for '+00:00'."
        )
    })
}

#[derive(Default)]
struct TzParseCache<'a> {
    last: Option<(&'a str, SparkTimeZone)>,
    utc_span: Option<UtcSpan>,
    local_span: Option<LocalSafeSpan>,
}

impl<'a> TzParseCache<'a> {
    #[inline]
    fn get_or_parse(&mut self, tz_str: &'a str) -> Result<SparkTimeZone> {
        if let Some((prev_str, tz)) = self.last
            && prev_str == tz_str
        {
            return Ok(tz);
        }
        let tz = parse_function_tz(tz_str)?;
        if self.last.map(|(_, prev_tz)| prev_tz) != Some(tz) {
            self.utc_span = None;
            self.local_span = None;
        }
        self.last = Some((tz_str, tz));
        Ok(tz)
    }
}

#[inline]
fn convert_function_ticks(
    ticks: i64,
    unit: TimeUnit,
    classic: bool,
    from_tz: SparkTimeZone,
    from_cache: &mut TzParseCache<'_>,
    to_tz: SparkTimeZone,
    to_cache: &mut TzParseCache<'_>,
) -> Option<i64> {
    let (micros, sub_ns) = match unit {
        TimeUnit::Microsecond => (ticks, 0i64),
        TimeUnit::Nanosecond => (
            ticks.div_euclid(NANOS_PER_MICRO),
            ticks.rem_euclid(NANOS_PER_MICRO),
        ),
        TimeUnit::Millisecond => match ticks.checked_mul(MICROS_PER_MILLI) {
            Some(us) => (us, 0i64),
            None => return convert_function_ticks_wide(ticks, unit, classic, from_tz, to_tz),
        },
        TimeUnit::Second => match ticks.checked_mul(MICROS_PER_SECOND) {
            Some(us) => (us, 0i64),
            None => return convert_function_ticks_wide(ticks, unit, classic, from_tz, to_tz),
        },
    };

    let out_us = if classic {
        if let Some(utc_us) = from_tz.local_to_utc_ticks_with_span(
            micros,
            TimeUnit::Microsecond,
            &mut from_cache.local_span,
        ) {
            let off = to_tz.offset_secs_at_utc_ticks_with_span(
                utc_us,
                TimeUnit::Microsecond,
                &mut to_cache.utc_span,
            );
            utc_us.checked_add(i64::from(off) * MICROS_PER_SECOND)?
        } else {
            return from_tz.convert_between_ticks(&to_tz, ticks, unit);
        }
    } else {
        let off = to_tz.offset_secs_at_utc_ticks_with_span(
            micros,
            TimeUnit::Microsecond,
            &mut to_cache.utc_span,
        );
        if let Some(local_us) = micros.checked_add(i64::from(off) * MICROS_PER_SECOND) {
            from_tz.local_to_utc_ticks_with_span(
                local_us,
                TimeUnit::Microsecond,
                &mut from_cache.local_span,
            )?
        } else {
            from_tz.local_to_utc_micros_i128(
                i128::from(micros) + i128::from(off) * i128::from(MICROS_PER_SECOND),
            )?
        }
    };

    match unit {
        TimeUnit::Microsecond => Some(out_us),
        TimeUnit::Nanosecond => out_us.checked_mul(NANOS_PER_MICRO)?.checked_add(sub_ns),
        TimeUnit::Millisecond => Some(out_us.div_euclid(MICROS_PER_MILLI)),
        TimeUnit::Second => Some(out_us.div_euclid(MICROS_PER_SECOND)),
    }
}

#[cold]
fn convert_function_ticks_wide(
    ticks: i64,
    unit: TimeUnit,
    classic: bool,
    from_tz: SparkTimeZone,
    to_tz: SparkTimeZone,
) -> Option<i64> {
    if classic {
        return from_tz.convert_between_ticks(&to_tz, ticks, unit);
    }
    let scale = i128::from(MICROS_PER_SECOND / ticks_per_second(unit));
    let src_us = i128::from(ticks).checked_mul(scale)?;
    let off = if let Ok(us_i64) = i64::try_from(src_us) {
        to_tz.offset_secs_at_utc_ticks(us_i64, TimeUnit::Microsecond)
    } else {
        to_tz.offset_secs_at_utc_ticks(ticks, unit)
    };
    let local_us = src_us.checked_add(i128::from(off) * i128::from(MICROS_PER_SECOND))?;
    let utc_us = from_tz.local_to_utc_micros_wide_i128(local_us, None, false)?;
    i64::try_from(utc_us.div_euclid(scale)).ok()
}

fn eval_convert_tz_typed<T: ArrowTimestampType>(
    ts_arr: &ArrayRef,
    from_strs: &datafusion::arrow::array::StringArray,
    to_strs: &datafusion::arrow::array::StringArray,
    max_len: usize,
    classic: bool,
    null_short_circuit: bool,
) -> Result<ArrayRef> {
    let ts_prim = ts_arr.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!("expected timestamp array, got {}", ts_arr.data_type())
    })?;
    let from_is_scalar = from_strs.len() == 1;
    let to_is_scalar = to_strs.len() == 1;
    let ts_is_scalar = ts_prim.len() == 1;

    let mut from_cache = TzParseCache::default();
    let mut to_cache = TzParseCache::default();

    let scalar_from_str = (from_is_scalar && !from_strs.is_empty() && from_strs.is_valid(0))
        .then(|| from_strs.value(0));
    let scalar_to_str =
        (to_is_scalar && !to_strs.is_empty() && to_strs.is_valid(0)).then(|| to_strs.value(0));

    let mut eager_scalar_from = None;
    let mut eager_scalar_to = None;
    if !null_short_circuit && max_len > 0 {
        if let Some(s) = scalar_from_str {
            eager_scalar_from = Some(from_cache.get_or_parse(s)?);
        }
        if let Some(s) = scalar_to_str {
            eager_scalar_to = Some(to_cache.get_or_parse(s)?);
        }
    }

    let mut out = Vec::<Option<i64>>::with_capacity(max_len);
    for row in 0..max_len {
        let ts_idx = if ts_is_scalar { 0 } else { row };
        let ts_val =
            (ts_idx < ts_prim.len() && ts_prim.is_valid(ts_idx)).then(|| ts_prim.value(ts_idx));

        let f_str = if from_is_scalar {
            scalar_from_str
        } else {
            (row < from_strs.len() && from_strs.is_valid(row)).then(|| from_strs.value(row))
        };
        let t_str = if to_is_scalar {
            scalar_to_str
        } else {
            (row < to_strs.len() && to_strs.is_valid(row)).then(|| to_strs.value(row))
        };

        if null_short_circuit {
            let (Some(ticks), Some(fs), Some(ts)) = (ts_val, f_str, t_str) else {
                out.push(None);
                continue;
            };
            let from_tz = from_cache.get_or_parse(fs)?;
            let to_tz = to_cache.get_or_parse(ts)?;
            out.push(convert_function_ticks(
                ticks,
                T::UNIT,
                classic,
                from_tz,
                &mut from_cache,
                to_tz,
                &mut to_cache,
            ));
        } else {
            let parsed_from = match (from_is_scalar, f_str) {
                (true, _) => eager_scalar_from,
                (false, Some(fs)) => Some(from_cache.get_or_parse(fs)?),
                (false, None) => None,
            };
            let parsed_to = match (to_is_scalar, t_str) {
                (true, _) => eager_scalar_to,
                (false, Some(ts)) => Some(to_cache.get_or_parse(ts)?),
                (false, None) => None,
            };
            let (Some(ticks), Some(from_tz), Some(to_tz)) = (ts_val, parsed_from, parsed_to) else {
                out.push(None);
                continue;
            };
            out.push(convert_function_ticks(
                ticks,
                T::UNIT,
                classic,
                from_tz,
                &mut from_cache,
                to_tz,
                &mut to_cache,
            ));
        }
    }

    let result: PrimitiveArray<T> = out.into_iter().collect();
    Ok(Arc::new(result))
}

fn convert_tz_inner(
    args: &[ArrayRef],
    classic: bool,
    null_short_circuit: bool,
) -> Result<ArrayRef> {
    let [from_arg, to_arg, ts_raw] = args else {
        return exec_err!("`convert_tz` takes 3 arguments: from, to, timestamp");
    };

    let from_unpacked = unpack_encoded_array(from_arg)?;
    let to_unpacked = unpack_encoded_array(to_arg)?;
    let ts_arr = unpack_encoded_array(ts_raw)?;

    let from_tz_strs_arr =
        cast::cast_with_options(&from_unpacked, &DataType::Utf8, &DEFAULT_CAST_OPTIONS)?;
    let to_tz_strs_arr =
        cast::cast_with_options(&to_unpacked, &DataType::Utf8, &DEFAULT_CAST_OPTIONS)?;

    let (Some(from_tz_strs), Some(to_tz_strs)) = (
        from_tz_strs_arr.as_string_opt::<i32>(),
        to_tz_strs_arr.as_string_opt::<i32>(),
    ) else {
        return exec_err!(
            "`convert_timezone` first and second arguments must be string literal or array, received {:?}, {:?}",
            from_arg.data_type(),
            to_arg.data_type()
        );
    };

    let max_len = from_tz_strs.len().max(to_tz_strs.len()).max(ts_arr.len());

    let time_unit = match ts_arr.data_type() {
        DataType::Timestamp(unit, None) => *unit,
        other => {
            return exec_err!(
                "`convert_timezone`: third argument type must coerce to NTZ timestamp, received {other:?}"
            );
        }
    };

    if max_len == 0 {
        return Ok(new_empty_array(&DataType::Timestamp(time_unit, None)));
    }

    match time_unit {
        TimeUnit::Second => eval_convert_tz_typed::<TimestampSecondType>(
            &ts_arr,
            from_tz_strs,
            to_tz_strs,
            max_len,
            classic,
            null_short_circuit,
        ),
        TimeUnit::Millisecond => eval_convert_tz_typed::<TimestampMillisecondType>(
            &ts_arr,
            from_tz_strs,
            to_tz_strs,
            max_len,
            classic,
            null_short_circuit,
        ),
        TimeUnit::Microsecond => eval_convert_tz_typed::<TimestampMicrosecondType>(
            &ts_arr,
            from_tz_strs,
            to_tz_strs,
            max_len,
            classic,
            null_short_circuit,
        ),
        TimeUnit::Nanosecond => eval_convert_tz_typed::<TimestampNanosecondType>(
            &ts_arr,
            from_tz_strs,
            to_tz_strs,
            max_len,
            classic,
            null_short_circuit,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cast_zone_offset_with_seconds() -> Result<()> {
        for zone in ["+05:30:45", "+053045"] {
            assert_eq!(
                parse_cast_zone(zone)?,
                CastZone(SparkTimeZone::FixedOffset(19_845))
            );
        }
        assert_eq!(
            parse_cast_zone("+08")?,
            CastZone(SparkTimeZone::FixedOffset(28_800))
        );
        assert_eq!(
            parse_cast_zone("-0800")?,
            CastZone(SparkTimeZone::FixedOffset(-28_800))
        );
        Ok(())
    }

    #[test]
    fn test_parse_cast_zone_spark_spellings() -> Result<()> {
        for (zone, secs) in [
            ("Z", 0),
            ("UT", 0),
            ("GMT+8", 28_800),
            ("UTC+08:00", 28_800),
            ("UT-3:30", -12_600),
            ("GMT+05:30:45", 19_845),
            ("MST", -25_200),
            ("SystemV/EST5", -18_000),
        ] {
            assert_eq!(
                parse_cast_zone(zone)?,
                CastZone(SparkTimeZone::FixedOffset(secs)),
                "{zone}"
            );
        }
        assert_eq!(
            parse_cast_zone("PST")?,
            CastZone(SparkTimeZone::Iana(chrono_tz::America::Los_Angeles))
        );
        assert_eq!(
            parse_cast_zone("SystemV/EST5EDT")?,
            CastZone(SparkTimeZone::SystemV(-18_000))
        );
        Ok(())
    }

    #[test]
    fn test_try_cast_result_is_nullable() -> Result<()> {
        let fields = [
            Arc::new(Field::new("from", DataType::Utf8, false)),
            Arc::new(Field::new("to", DataType::Utf8, false)),
            Arc::new(Field::new(
                "value",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            )),
        ];
        let nullable = |convert_tz: ConvertTz| -> Result<bool> {
            Ok(convert_tz
                .return_field_from_args(ReturnFieldArgs {
                    arg_fields: &fields,
                    scalar_arguments: &[None, None, None],
                })?
                .is_nullable())
        };
        assert!(nullable(ConvertTz::cast(true))?);
        assert!(!nullable(ConvertTz::cast(false))?);
        Ok(())
    }

    #[test]
    fn test_parse_cast_zone_utc_is_fixed() -> Result<()> {
        for name in ["UTC", "Etc/UTC", "GMT", "Zulu"] {
            assert_eq!(parse_cast_zone(name)?.0.fixed_offset_secs(), Some(0));
        }
        assert_eq!(
            parse_cast_zone("America/Los_Angeles")?
                .0
                .fixed_offset_secs(),
            None
        );
        assert_eq!(
            parse_cast_zone("SystemV/EST5EDT")?.0.fixed_offset_secs(),
            None
        );
        Ok(())
    }

    #[test]
    fn test_convert_cast_micros() -> Result<()> {
        let los_angeles = parse_cast_zone("America/Los_Angeles")?;
        let utc = parse_cast_zone("UTC")?;
        let fixed = parse_cast_zone("+05:30")?;
        // 2020-03-08 02:30:00 is in a DST gap and moves forward to 10:30:00 UTC.
        assert_eq!(
            convert_cast_micros(1_583_634_600_000_000, &los_angeles, &utc),
            Some(1_583_663_400_000_000)
        );
        assert_eq!(convert_cast_micros(0, &fixed, &utc), Some(-19_800_000_000));
        // Chrono does not represent these instants, but the zone offsets still apply.
        assert!(convert_cast_micros(i64::MAX - 1, &utc, &los_angeles).is_some());
        assert_eq!(convert_cast_micros(i64::MAX, &utc, &fixed), None);
        // The offset past Chrono's dates is the last one in the time zone data.
        let year_2200 = 7_258_118_400_000_000;
        assert_eq!(
            cast_zone_offset(&los_angeles, i64::MAX),
            cast_zone_offset(&los_angeles, year_2200)
        );
        Ok(())
    }

    #[test]
    fn test_cast_mode_out_of_range() -> Result<()> {
        let args = [
            ColumnarValue::Scalar(ScalarValue::from("UTC")),
            ColumnarValue::Scalar(ScalarValue::from("+05:30")),
            ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(i64::MAX), None)),
        ];
        assert!(ConvertTz::cast(false).invoke_cast(&args).is_err());
        let ColumnarValue::Scalar(value) = ConvertTz::cast(true).invoke_cast(&args)? else {
            return exec_err!("expected a scalar");
        };
        assert!(value.is_null());
        Ok(())
    }
}
