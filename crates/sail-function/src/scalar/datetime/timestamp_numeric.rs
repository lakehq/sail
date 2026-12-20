// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, new_null_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Decimal128Type, Field, FieldRef, Float64Type, Int64Type, TimeUnit,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::calendar::ticks_per_second;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unpacked_values_nullable;
use sail_common_datafusion::session::time_zone::{
    effective_query_start_utc_micros, session_spark_time_zone,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::timestamp_cast::cast_time_array_to_timestamp;
use crate::scalar::datetime::utils::common::{
    is_valid_spark_timezone_const, unpack_array_if_encoded, with_time_array, with_timestamp_array,
};

#[inline]
fn wrap_out(array: ArrayRef, is_scalar: bool) -> Result<ColumnarValue> {
    if is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn eval_temporal_to_numeric(
    fn_name: &str,
    args: &ScalarFunctionArgs,
    target_type: &DataType,
    null_on_error: bool,
    is_time: bool,
) -> Result<ColumnarValue> {
    let [arg] = args.args.as_slice() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.args.len()));
    };
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let rows = if is_scalar { 1 } else { args.number_rows };
    let unpacked = unpack_array_if_encoded(&arg.to_array(rows)?)?;
    if unpacked.data_type() == &DataType::Null {
        return wrap_out(new_null_array(target_type, unpacked.len()), is_scalar);
    }

    let (ticks, unit): (Int64Array, TimeUnit) = if is_time {
        with_time_array!(&unpacked, |_T, arr, unit| {
            Ok((arr.unary::<_, Int64Type>(i64::from), unit))
        })?
    } else {
        match unpacked.data_type() {
            DataType::Timestamp(_, None) => {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIMESTAMP_NTZ to {target_type}"
                );
            }
            DataType::Timestamp(_, Some(_)) => with_timestamp_array!(&unpacked, |T, arr| {
                Ok((
                    Int64Array::new(arr.values().clone(), arr.nulls().cloned()),
                    <T as ArrowTimestampType>::UNIT,
                ))
            })?,
            other => {
                return Err(unsupported_data_type_exec_err(
                    fn_name,
                    "TIMESTAMP_LTZ",
                    other,
                ));
            }
        }
    };

    let factor = ticks_per_second(unit);
    let src_scale: i8 = match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    let opts = CastOptions {
        safe: null_on_error,
        ..Default::default()
    };

    let out_arr: ArrayRef = match target_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let secs = if factor == 1 {
                ticks
            } else {
                ticks.unary::<_, Int64Type>(|t| t.div_euclid(factor))
            };
            if target_type == &DataType::Int64 {
                Arc::new(secs)
            } else {
                cast_with_options(&secs, target_type, &opts).map_err(|e| {
                    exec_datafusion_err!(
                        "[CAST_OVERFLOW] Cannot cast temporal value to \"{target_type}\": {e}"
                    )
                })?
            }
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            if is_time {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIME to {target_type}"
                );
            }
            let f64_arr: Float64Array =
                ticks.unary::<_, Float64Type>(|t| (t as f64) / (factor as f64));
            if target_type == &DataType::Float64 {
                Arc::new(f64_arr)
            } else {
                cast_with_options(&f64_arr, target_type, &opts)?
            }
        }
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => {
            let dec128: Decimal128Array = ticks
                .unary::<_, Decimal128Type>(i128::from)
                .with_precision_and_scale(20, src_scale)?;
            cast_with_options(&dec128, target_type, &opts).map_err(|e| {
                exec_datafusion_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE] Cannot represent temporal value as {target_type}: {e}"
                )
            })?
        }
        other => {
            return Err(unsupported_data_type_exec_err(
                fn_name,
                if is_time {
                    "integral or decimal target"
                } else {
                    "numeric or decimal target"
                },
                other,
            ));
        }
    };
    wrap_out(out_arr, is_scalar)
}

macro_rules! define_temporal_to_numeric_udf {
    ($name:ident, $sql:expr_2021, $is_time:expr_2021, $extra_null:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            target_type: DataType,
            ansi_mode: bool,
            is_try: bool,
            signature: Signature,
        }
        impl $name {
            pub fn new(target_type: DataType, ansi_mode: bool, is_try: bool) -> Self {
                Self {
                    target_type,
                    ansi_mode,
                    is_try,
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
            pub fn target_type(&self) -> &DataType {
                &self.target_type
            }
            pub fn ansi_mode(&self) -> bool {
                self.ansi_mode
            }
            pub fn is_try(&self) -> bool {
                self.is_try
            }
            pub fn null_on_error(&self) -> bool {
                self.is_try || !self.ansi_mode
            }
        }
        impl ScalarUDFImpl for $name {
            fn name(&self) -> &str {
                $sql
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let in_null = args
                    .arg_fields
                    .first()
                    .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
                let nullable =
                    in_null || self.is_try || ($extra_null)(&self.target_type, self.ansi_mode);
                Ok(Arc::new(Field::new(
                    self.name(),
                    self.target_type.clone(),
                    nullable,
                )))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                eval_temporal_to_numeric(
                    self.name(),
                    &args,
                    &self.target_type,
                    self.null_on_error(),
                    $is_time,
                )
            }
        }
    };
}

define_temporal_to_numeric_udf!(
    TimestampToNumeric,
    "spark_timestamp_to_numeric",
    false,
    |dt: &DataType, _: bool| !matches!(
        dt,
        DataType::Int64 | DataType::Float16 | DataType::Float32 | DataType::Float64
    )
);

define_temporal_to_numeric_udf!(
    TimeToNumeric,
    "spark_time_to_numeric",
    true,
    |dt: &DataType, ansi: bool| (!ansi && matches!(dt, DataType::UInt32 | DataType::UInt64))
        || matches!(
            dt,
            DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
);

/// Spark-compatible `CAST` / `TRY_CAST` from `TIME` to `TIMESTAMP_LTZ` / `TIMESTAMP_NTZ` (`tag 112`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToTimestamp {
    timezone: Option<Arc<str>>,
    parsed_tz: Option<SparkTimeZone>,
    is_ltz: bool,
    precision: u8,
    is_try: bool,
    current_date_days: Option<i32>,
    signature: Signature,
}

impl TimeToTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, precision: u8, is_try: bool) -> Self {
        let parsed_tz = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            timezone,
            parsed_tz,
            is_ltz,
            precision,
            is_try,
            current_date_days: None,
            signature: Signature::any(1, Volatility::Stable),
        }
    }
    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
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
    pub fn precision(&self) -> u8 {
        self.precision
    }
    pub fn is_try(&self) -> bool {
        self.is_try
    }
    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }
    fn output_unit(&self) -> TimeUnit {
        match self.precision {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        }
    }
    fn output_data_type(&self) -> DataType {
        DataType::Timestamp(self.output_unit(), self.is_ltz.then(|| Arc::from("UTC")))
    }
    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        if let Some(tz) = self.parsed_tz {
            return Ok(tz);
        }
        match self.timezone.as_deref() {
            Some(tz) => is_valid_spark_timezone_const(tz),
            None => Ok(session_spark_time_zone(config)),
        }
    }
}

impl ScalarUDFImpl for TimeToTimestamp {
    fn name(&self) -> &str {
        "spark_time_to_timestamp"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = self.is_try
            || args
                .arg_fields
                .first()
                .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_data_type(),
            nullable,
        )))
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.current_date_days.is_none()
            && let [arg] = args.as_slice()
        {
            let tz = self.resolve_spark_tz(info.config_options())?;
            let now_us = info
                .query_execution_start_time()
                .map(|dt| dt.timestamp_micros())
                .unwrap_or_else(|| effective_query_start_utc_micros(info.config_options(), None));
            let seeded = TimeToTimestamp::new(
                self.timezone.clone(),
                self.is_ltz,
                self.precision,
                self.is_try,
            )
            .with_current_date_days(Some(tz.current_date_days(now_us).unwrap_or(0)));
            return Ok(ExprSimplifyResult::Simplified(
                ScalarUDF::from(seeded).call(vec![arg.clone()]),
            ));
        }
        Ok(ExprSimplifyResult::Original(args))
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
        let unpacked = unpack_array_if_encoded(&arg.to_array(rows)?)?;
        if unpacked.data_type() == &DataType::Null {
            return wrap_out(
                new_null_array(&self.output_data_type(), unpacked.len()),
                is_scalar,
            );
        }
        let tz = self.resolve_spark_tz(&args.config_options)?;
        let days = self.current_date_days.unwrap_or_else(|| {
            tz.current_date_days(effective_query_start_utc_micros(&args.config_options, None))
                .unwrap_or(0)
        });
        let out = cast_time_array_to_timestamp(
            &unpacked,
            self.output_unit(),
            self.is_ltz,
            Some(self.precision),
            tz,
            days,
            self.is_try,
        )?;
        wrap_out(out, is_scalar)
    }
}
