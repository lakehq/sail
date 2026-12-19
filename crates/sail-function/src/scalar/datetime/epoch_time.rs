// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;

use crate::scalar::datetime::time::time_data_type_for_precision;
use crate::scalar::datetime::utils::exec::local_date_for_utc_micros;

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

fn truncate_nanos_to_precision(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos.div_euclid(factor) * factor
    }
}

/// Spark-compatible `current_date` / `curdate` (`tag 120`), returning `Date32` (`nullable = false`)
/// in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CurrentDate {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl CurrentDate {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn eval_days(&self, now_utc_micros: i64) -> Result<i32> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(local_date_for_utc_micros(now_utc_micros, &tz))
    }
}

impl ScalarUDFImpl for CurrentDate {
    fn name(&self) -> &str {
        "current_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Date32, false)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let days = self.eval_days(system_now_utc_micros())?;
        Ok(ColumnarValue::Scalar(ScalarValue::Date32(Some(days))))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();
        let days = self.eval_days(now_utc_micros)?;
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            ScalarValue::Date32(Some(days)),
            None,
        )))
    }
}

/// Spark-compatible `current_time` / `localtime` (`tag 121`), returning `Time32`/`Time64`
/// (`nullable = false`) in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CurrentTime {
    session_timezone: Arc<str>,
    precision: u8,
    signature: Signature,
}

impl CurrentTime {
    pub fn new(session_timezone: Arc<str>, precision: u8) -> Self {
        Self {
            session_timezone,
            precision: precision.min(9),
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    fn eval_scalar(&self, now_utc_micros: i64) -> Result<ScalarValue> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let off_secs = tz.offset_secs_at_utc_ticks(now_utc_micros, TimeUnit::Microsecond);
        let local_us = i128::from(now_utc_micros) + i128::from(off_secs) * 1_000_000;
        let tod_ns = ((local_us.rem_euclid(86_400_000_000)) * 1_000) as i64;
        let trunc_ns = truncate_nanos_to_precision(tod_ns, self.precision);
        Ok(match self.precision {
            0 => ScalarValue::Time32Second(Some((trunc_ns.div_euclid(1_000_000_000)) as i32)),
            1..=3 => ScalarValue::Time32Millisecond(Some((trunc_ns.div_euclid(1_000_000)) as i32)),
            4..=6 => ScalarValue::Time64Microsecond(Some(trunc_ns.div_euclid(1_000))),
            _ => ScalarValue::Time64Nanosecond(Some(trunc_ns)),
        })
    }
}

impl ScalarUDFImpl for CurrentTime {
    fn name(&self) -> &str {
        "current_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            time_data_type_for_precision(self.precision),
            false,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(
            self.eval_scalar(system_now_utc_micros())?,
        ))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            self.eval_scalar(now_utc_micros)?,
            None,
        )))
    }
}

/// Spark-compatible `localtimestamp` (`tag 122`), returning `TIMESTAMP_NTZ` (`nullable = false`)
/// in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LocalTimestamp {
    session_timezone: Arc<str>,
    precision: u8,
    signature: Signature,
}

impl LocalTimestamp {
    pub fn new(session_timezone: Arc<str>, precision: u8) -> Self {
        Self {
            session_timezone,
            precision: precision.min(9),
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    fn unit(&self) -> TimeUnit {
        match self.precision {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        }
    }

    fn eval_scalar(&self, now_utc_micros: i64) -> Result<ScalarValue> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let local_us = tz
            .utc_to_local_ticks(now_utc_micros, TimeUnit::Microsecond)
            .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] localtimestamp overflow"))?;
        let factor_us: i64 = match self.precision {
            0 => 1_000_000,
            1 => 100_000,
            2 => 10_000,
            3 => 1_000,
            4 => 100,
            5 => 10,
            _ => 1,
        };
        let trunc_us = local_us.div_euclid(factor_us) * factor_us;
        Ok(match self.unit() {
            TimeUnit::Second => {
                ScalarValue::TimestampSecond(Some(trunc_us.div_euclid(1_000_000)), None)
            }
            TimeUnit::Millisecond => {
                ScalarValue::TimestampMillisecond(Some(trunc_us.div_euclid(1_000)), None)
            }
            TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(trunc_us), None),
            TimeUnit::Nanosecond => {
                let ns = trunc_us.checked_mul(1_000).ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] localtimestamp nanosecond overflow")
                })?;
                ScalarValue::TimestampNanosecond(Some(ns), None)
            }
        })
    }
}

impl ScalarUDFImpl for LocalTimestamp {
    fn name(&self) -> &str {
        "localtimestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(self.unit(), None),
            false,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(
            self.eval_scalar(system_now_utc_micros())?,
        ))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            self.eval_scalar(now_utc_micros)?,
            None,
        )))
    }
}

/// Spark-compatible `from_unixtime(sec[, format])` (`tag 123`, `nullable = true` unconditionally).
/// Full lazy-D2 wide-calendar kernel populated in `M4`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromUnixTime {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl FromUnixTime {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for FromUnixTime {
    fn name(&self) -> &str {
        "from_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`from_unixtime` kernel is wired in Milestone M4")
    }
}

macro_rules! define_m4_standard_stub {
    ($struct_name:ident, $udf_name:expr_2021, $ret_type:expr_2021, $always_nullable:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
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
                let nullable =
                    $always_nullable || args.arg_fields.first().is_none_or(|f| f.is_nullable());
                Ok(Arc::new(Field::new(self.name(), $ret_type, nullable)))
            }

            fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                exec_err!("`{}` kernel is wired in Milestone M4", self.name())
            }
        }
    };
}

macro_rules! define_m4_ansi_stub {
    ($struct_name:ident, $udf_name:expr_2021, $ret_type:expr_2021, $always_nullable:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
            ansi_mode: bool,
        }

        impl $struct_name {
            pub fn new(ansi_mode: bool) -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                    ansi_mode,
                }
            }

            pub fn ansi_mode(&self) -> bool {
                self.ansi_mode
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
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
                let nullable = !self.ansi_mode
                    || $always_nullable
                    || args.arg_fields.first().is_none_or(|f| f.is_nullable());
                Ok(Arc::new(Field::new(self.name(), $ret_type, nullable)))
            }

            fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                exec_err!("`{}` kernel is wired in Milestone M4", self.name())
            }
        }
    };
}

define_m4_ansi_stub!(
    TimestampSeconds,
    "spark_timestamp_seconds",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    true
);
define_m4_ansi_stub!(
    TimestampMillis,
    "spark_timestamp_millis",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    false
);
define_m4_standard_stub!(
    TimestampMicros,
    "spark_timestamp_micros",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    false
);
define_m4_standard_stub!(UnixSeconds, "spark_unix_seconds", DataType::Int64, false);
define_m4_standard_stub!(UnixMillis, "spark_unix_millis", DataType::Int64, false);
define_m4_standard_stub!(UnixMicros, "spark_unix_micros", DataType::Int64, false);
define_m4_standard_stub!(
    TimeToSeconds,
    "spark_time_to_seconds",
    DataType::Decimal128(14, 6),
    false
);
define_m4_standard_stub!(TimeToMillis, "spark_time_to_millis", DataType::Int64, false);
define_m4_standard_stub!(TimeToMicros, "spark_time_to_micros", DataType::Int64, false);
define_m4_ansi_stub!(
    TimeFromSeconds,
    "spark_time_from_seconds",
    DataType::Time64(TimeUnit::Microsecond),
    false
);
define_m4_ansi_stub!(
    TimeFromMillis,
    "spark_time_from_millis",
    DataType::Time64(TimeUnit::Microsecond),
    false
);
define_m4_ansi_stub!(
    TimeFromMicros,
    "spark_time_from_micros",
    DataType::Time64(TimeUnit::Microsecond),
    false
);
