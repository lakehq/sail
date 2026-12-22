// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_SECOND, NANOS_PER_MICRO,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::metadata::{field_with_time_precision, time_data_type_for_precision};
use sail_common_datafusion::session::time_zone::{
    QueryStartTimestamp, effective_query_start, query_start, session_time_zone,
};

use crate::scalar::datetime::utils::common::resolve_optional_spark_tz;

#[inline]
const fn local_ts_unit(precision: u8) -> TimeUnit {
    match precision {
        0 => TimeUnit::Second,
        1..=3 => TimeUnit::Millisecond,
        4..=6 => TimeUnit::Microsecond,
        _ => TimeUnit::Nanosecond,
    }
}

#[inline]
fn trunc_prec(ticks: i64, unit_digits: u8, precision: u8) -> i64 {
    let p = precision.min(unit_digits);
    if p == unit_digits {
        ticks
    } else {
        let factor = 10_i64.pow(u32::from(unit_digits - p));
        ticks.div_euclid(factor).saturating_mul(factor)
    }
}

/// Unified clock and query-start-dependent SQL literal kinds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ClockKind {
    /// `current_timezone()` — reads query-time `session_time_zone` (never pinned to a view's TZ).
    CurrentTimeZone,
    /// `current_timestamp()` / `now()` / `TIMESTAMP 'now'` — UTC epoch ticks at query start.
    CurrentTimestamp { time_unit: TimeUnit },
    /// `current_date()` (`day_offset = 0`) and `DATE 'today'|'tomorrow'|'yesterday'`.
    CurrentDate { day_offset: i8 },
    /// `current_time(precision)` — local wall-clock time at query start with `sail:time_precision`.
    CurrentTime { precision: u8 },
    /// `localtimestamp(precision)` / `TIMESTAMP_NTZ 'now'` — local wall-clock timestamp at query start.
    LocalTimestamp { precision: u8 },
    /// `TIMESTAMP` (`is_ltz = true`) or `TIMESTAMP_NTZ` (`is_ltz = false`) `'today'|'tomorrow'|'yesterday'`.
    LocalDateMidnight { day_offset: i8, is_ltz: bool },
    /// Validated `TIMESTAMP '10:00:00'` (`just_time` typed SQL literal) resolved against query-start date.
    LocalTimeToday {
        tod_micros: i64,
        embedded_tz: Option<Arc<str>>,
    },
}

/// Unified Spark clock UDF replacing `TimestampNow`, `CurrentDate`, `CurrentTime`,
/// `LocalTimestamp`, `current_timezone()`, and clock-dependent typed SQL literals.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SparkClock {
    kind: ClockKind,
    session_timezone: Option<Arc<str>>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl SparkClock {
    pub fn new(kind: ClockKind, session_timezone: Option<Arc<str>>) -> Self {
        let parsed_tz = session_timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            kind,
            session_timezone,
            parsed_tz,
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn current_timezone() -> Self {
        Self::new(ClockKind::CurrentTimeZone, None)
    }

    pub fn current_timestamp(time_unit: TimeUnit) -> Self {
        Self::new(ClockKind::CurrentTimestamp { time_unit }, None)
    }

    pub fn current_date(session_timezone: Arc<str>, day_offset: i8) -> Self {
        Self::new(
            ClockKind::CurrentDate { day_offset },
            Some(session_timezone),
        )
    }

    pub fn current_time(session_timezone: Arc<str>, precision: u8) -> Self {
        Self::new(
            ClockKind::CurrentTime {
                precision: precision.min(9),
            },
            Some(session_timezone),
        )
    }

    pub fn local_timestamp(session_timezone: Arc<str>, precision: u8) -> Self {
        Self::new(
            ClockKind::LocalTimestamp {
                precision: precision.min(9),
            },
            Some(session_timezone),
        )
    }

    pub fn local_date_midnight(session_timezone: Arc<str>, day_offset: i8, is_ltz: bool) -> Self {
        Self::new(
            ClockKind::LocalDateMidnight { day_offset, is_ltz },
            Some(session_timezone),
        )
    }

    pub fn local_time_today(
        session_timezone: Arc<str>,
        tod_micros: i64,
        embedded_tz: Option<Arc<str>>,
    ) -> Self {
        Self::new(
            ClockKind::LocalTimeToday {
                tod_micros,
                embedded_tz,
            },
            Some(session_timezone),
        )
    }

    pub fn kind(&self) -> &ClockKind {
        &self.kind
    }

    pub fn session_timezone(&self) -> Option<&str> {
        self.session_timezone.as_deref()
    }

    fn return_field(&self) -> Field {
        match &self.kind {
            ClockKind::CurrentTimeZone => Field::new(self.name(), DataType::Utf8, false),
            ClockKind::CurrentTimestamp { time_unit } => Field::new(
                self.name(),
                DataType::Timestamp(*time_unit, Some(Arc::from("UTC"))),
                false,
            ),
            ClockKind::CurrentDate { .. } => Field::new(self.name(), DataType::Date32, false),
            ClockKind::CurrentTime { precision } => {
                let p = (*precision).min(9);
                field_with_time_precision(
                    Field::new(self.name(), time_data_type_for_precision(p), false),
                    p,
                )
            }
            ClockKind::LocalTimestamp { precision } => {
                let p = (*precision).min(9);
                Field::new(
                    self.name(),
                    DataType::Timestamp(local_ts_unit(p), None),
                    false,
                )
            }
            ClockKind::LocalDateMidnight { is_ltz, .. } => Field::new(
                self.name(),
                DataType::Timestamp(TimeUnit::Microsecond, is_ltz.then(|| Arc::from("UTC"))),
                false,
            ),
            ClockKind::LocalTimeToday { .. } => Field::new(
                self.name(),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                false,
            ),
        }
    }

    fn evaluate_at(
        &self,
        config_options: &datafusion_common::config::ConfigOptions,
        start: QueryStartTimestamp,
    ) -> Result<ScalarValue> {
        let utc_micros = start.utc_micros();
        let sub_micro_nanos = start.sub_micro_nanos();
        let utc_label: Option<Arc<str>> = Some(Arc::from("UTC"));

        match &self.kind {
            ClockKind::CurrentTimeZone => {
                let tz = session_time_zone(config_options).unwrap_or("UTC");
                Ok(ScalarValue::Utf8(Some(tz.to_string())))
            }
            ClockKind::CurrentTimestamp { time_unit } => match time_unit {
                TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                    Some(utc_micros.div_euclid(MICROS_PER_SECOND)),
                    utc_label,
                )),
                TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                    Some(utc_micros.div_euclid(MICROS_PER_MILLI)),
                    utc_label,
                )),
                TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
                    Some(utc_micros),
                    utc_label,
                )),
                TimeUnit::Nanosecond => {
                    let nanos = utc_micros
                        .checked_mul(NANOS_PER_MICRO)
                        .and_then(|ns| ns.checked_add(i64::from(sub_micro_nanos)))
                        .ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] current timestamp overflows Timestamp(Nanosecond)"
                            )
                        })?;
                    Ok(ScalarValue::TimestampNanosecond(Some(nanos), utc_label))
                }
            },
            ClockKind::CurrentDate { day_offset } => {
                let tz = resolve_optional_spark_tz(
                    self.parsed_tz,
                    self.session_timezone.as_deref(),
                    config_options,
                )?;
                let days = tz
                    .current_date_days(utc_micros)
                    .and_then(|d| d.checked_add(i32::from(*day_offset)))
                    .ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] current_date overflow")
                    })?;
                Ok(ScalarValue::Date32(Some(days)))
            }
            ClockKind::CurrentTime { precision } => {
                let p = (*precision).min(9);
                let tz = resolve_optional_spark_tz(
                    self.parsed_tz,
                    self.session_timezone.as_deref(),
                    config_options,
                )?;
                let off = tz.offset_secs_at_utc_ticks(utc_micros, TimeUnit::Microsecond);
                let local_us =
                    i128::from(utc_micros) + i128::from(off) * i128::from(MICROS_PER_SECOND);
                let tod_ns = (local_us.rem_euclid(i128::from(MICROS_PER_DAY)) * 1_000) as i64
                    + i64::from(sub_micro_nanos % 1_000);
                let ns = trunc_prec(tod_ns, 9, p);
                Ok(match p {
                    0 => ScalarValue::Time32Second(Some(
                        i32::try_from(ns.div_euclid(1_000_000_000)).map_err(|_| {
                            exec_datafusion_err!("[DATETIME_OVERFLOW] current_time overflow")
                        })?,
                    )),
                    1..=3 => ScalarValue::Time32Millisecond(Some(
                        i32::try_from(ns.div_euclid(1_000_000)).map_err(|_| {
                            exec_datafusion_err!("[DATETIME_OVERFLOW] current_time overflow")
                        })?,
                    )),
                    4..=6 => ScalarValue::Time64Microsecond(Some(ns.div_euclid(1_000))),
                    _ => ScalarValue::Time64Nanosecond(Some(ns)),
                })
            }
            ClockKind::LocalTimestamp { precision } => {
                let p = (*precision).min(9);
                let tz = resolve_optional_spark_tz(
                    self.parsed_tz,
                    self.session_timezone.as_deref(),
                    config_options,
                )?;
                let local_us = tz
                    .utc_to_local_ticks(utc_micros, TimeUnit::Microsecond)
                    .ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] localtimestamp overflow")
                    })?;
                Ok(match local_ts_unit(p) {
                    TimeUnit::Second => ScalarValue::TimestampSecond(
                        Some(local_us.div_euclid(MICROS_PER_SECOND)),
                        None,
                    ),
                    TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(
                        Some(trunc_prec(local_us, 6, p).div_euclid(1_000)),
                        None,
                    ),
                    TimeUnit::Microsecond => {
                        ScalarValue::TimestampMicrosecond(Some(trunc_prec(local_us, 6, p)), None)
                    }
                    TimeUnit::Nanosecond => {
                        let ns = local_us
                            .checked_mul(NANOS_PER_MICRO)
                            .and_then(|v| v.checked_add(i64::from(sub_micro_nanos % 1_000)))
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[DATETIME_OVERFLOW] localtimestamp nanosecond overflow"
                                )
                            })?;
                        ScalarValue::TimestampNanosecond(Some(trunc_prec(ns, 9, p)), None)
                    }
                })
            }
            ClockKind::LocalDateMidnight { day_offset, is_ltz } => {
                let tz = resolve_optional_spark_tz(
                    self.parsed_tz,
                    self.session_timezone.as_deref(),
                    config_options,
                )?;
                let days = tz
                    .current_date_days(utc_micros)
                    .and_then(|d| d.checked_add(i32::from(*day_offset)))
                    .ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] date literal overflow")
                    })?;
                if *is_ltz {
                    let us = tz.days_to_utc_micros(days).ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp literal overflow")
                    })?;
                    Ok(ScalarValue::TimestampMicrosecond(Some(us), utc_label))
                } else {
                    let us = i64::from(days).checked_mul(MICROS_PER_DAY).ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp_ntz literal overflow")
                    })?;
                    Ok(ScalarValue::TimestampMicrosecond(Some(us), None))
                }
            }
            ClockKind::LocalTimeToday {
                tod_micros,
                embedded_tz,
            } => {
                let eff_tz = match embedded_tz.as_deref() {
                    Some(raw) => SparkTimeZone::parse_embedded(raw)
                        .or_else(|_| SparkTimeZone::parse(raw))
                        .map_err(|e| exec_datafusion_err!("{e}"))?,
                    None => resolve_optional_spark_tz(
                        self.parsed_tz,
                        self.session_timezone.as_deref(),
                        config_options,
                    )?,
                };
                let days = eff_tz.current_date_days(utc_micros).ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] current date overflow")
                })?;
                let local_us =
                    i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(*tod_micros);
                let utc_us = eff_tz
                    .local_to_utc_micros_wide_i128(local_us, None, false)
                    .and_then(|v| i64::try_from(v).ok())
                    .ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp literal overflow")
                    })?;
                Ok(ScalarValue::TimestampMicrosecond(Some(utc_us), utc_label))
            }
        }
    }
}

impl ScalarUDFImpl for SparkClock {
    fn name(&self) -> &str {
        match &self.kind {
            ClockKind::CurrentTimeZone => "current_timezone",
            ClockKind::CurrentTimestamp { .. } => "timestamp_now",
            ClockKind::CurrentDate { .. } => "current_date",
            ClockKind::CurrentTime { .. } => "current_time",
            ClockKind::LocalTimestamp { .. } => "localtimestamp",
            ClockKind::LocalDateMidnight { is_ltz: true, .. } => "spark_local_date_midnight_ltz",
            ClockKind::LocalDateMidnight { is_ltz: false, .. } => "spark_local_date_midnight_ntz",
            ClockKind::LocalTimeToday { .. } => "spark_local_time_today",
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

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(self.return_field()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let start = effective_query_start(&args.config_options, None);
        Ok(ColumnarValue::Scalar(
            self.evaluate_at(&args.config_options, start)?,
        ))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if matches!(self.kind, ClockKind::CurrentTimeZone) {
            let tz = session_time_zone(info.config_options()).unwrap_or("UTC");
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                ScalarValue::Utf8(Some(tz.to_string())),
                None,
            )));
        }
        // Check `query_start(info.config_options())` FIRST so folded literals match runtime
        // execution to the exact nanosecond.
        let start = if let Some(qs) = query_start(info.config_options()) {
            qs
        } else if let Some(now) = info.query_execution_start_time() {
            QueryStartTimestamp::try_new(now.timestamp(), now.timestamp_subsec_nanos())
                .unwrap_or_else(|_| effective_query_start(info.config_options(), None))
        } else {
            effective_query_start(info.config_options(), None)
        };
        let scalar = self.evaluate_at(info.config_options(), start)?;
        let field = self.return_field();
        let meta =
            (!field.metadata().is_empty()).then(|| FieldMetadata::from(field.metadata().clone()));
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(scalar, meta)))
    }
}
