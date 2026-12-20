// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl};
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval as DfSparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval as DfSparkMakeInterval;
use sail_function::scalar::datetime::date_arithmetic::{
    DateArithmetic, DateArithmeticOp, DayName, MonthName, MonthsBetween, TimestampDiff, UnixDate,
    WeekOfYear,
};
use sail_function::scalar::datetime::epoch_time::{
    CurrentDate, CurrentTime, FromUnixTime, LocalTimestamp, TimeFromMicros, TimeFromMillis,
    TimeFromSeconds, TimeToMicros, TimeToMillis, TimeToSeconds, TimestampMicros, TimestampMillis,
    TimestampSeconds, UnixMicros, UnixMillis, UnixSeconds,
};
use sail_function::scalar::datetime::interval_arithmetic::{
    DateAddCalendarInterval, IntervalMathOp, IntervalMathUdf,
};
use sail_function::scalar::datetime::make_date::MakeDate;
use sail_function::scalar::datetime::make_dt_interval::SparkMakeDtInterval;
use sail_function::scalar::datetime::make_interval::SparkMakeInterval;
use sail_function::scalar::datetime::make_timestamp::MakeTimestamp;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp_numeric::{
    TimeToNumeric, TimeToTimestamp, TimestampToNumeric,
};
use sail_function::scalar::datetime::trunc_date::TruncDate;

use crate::plan::r#gen;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;
use crate::proto::codec::RemoteExecutionCodec;

pub(super) fn is_standard_udf(node_inner: &Arc<dyn ScalarUDFImpl>) -> bool {
    node_inner.is::<TimestampMicros>()
        || node_inner.is::<UnixSeconds>()
        || node_inner.is::<UnixMillis>()
        || node_inner.is::<UnixMicros>()
        || node_inner.is::<TimeToSeconds>()
        || node_inner.is::<TimeToMillis>()
        || node_inner.is::<TimeToMicros>()
        || node_inner.is::<DayName>()
        || node_inner.is::<MonthName>()
        || node_inner.is::<WeekOfYear>()
        || node_inner.is::<UnixDate>()
}

pub(super) fn try_decode_standard_udf(name: &str) -> Option<Arc<ScalarUDF>> {
    match name {
        "spark_timestamp_micros" | "timestamp_micros" => {
            Some(Arc::new(ScalarUDF::from(TimestampMicros::new())))
        }
        "spark_unix_seconds" | "unix_seconds" => {
            Some(Arc::new(ScalarUDF::from(UnixSeconds::new())))
        }
        "spark_unix_millis" | "unix_millis" => Some(Arc::new(ScalarUDF::from(UnixMillis::new()))),
        "spark_unix_micros" | "unix_micros" => Some(Arc::new(ScalarUDF::from(UnixMicros::new()))),
        "spark_time_to_seconds" | "time_to_seconds" => {
            Some(Arc::new(ScalarUDF::from(TimeToSeconds::new())))
        }
        "spark_time_to_millis" | "time_to_millis" => {
            Some(Arc::new(ScalarUDF::from(TimeToMillis::new())))
        }
        "spark_time_to_micros" | "time_to_micros" => {
            Some(Arc::new(ScalarUDF::from(TimeToMicros::new())))
        }
        "spark_dayname" | "dayname" => Some(Arc::new(ScalarUDF::from(DayName::new()))),
        "spark_monthname" | "monthname" => Some(Arc::new(ScalarUDF::from(MonthName::new()))),
        "spark_weekofyear" | "weekofyear" => Some(Arc::new(ScalarUDF::from(WeekOfYear::new()))),
        "spark_unix_date" | "unix_date" => Some(Arc::new(ScalarUDF::from(UnixDate::new()))),
        "spark_make_dt_interval" | "make_dt_interval" => {
            Some(Arc::new(ScalarUDF::from(SparkMakeDtInterval::new())))
        }
        "spark_make_interval" | "make_interval" | "try_make_interval" => {
            Some(Arc::new(ScalarUDF::from(SparkMakeInterval::new())))
        }
        "spark_make_ym_interval" | "make_ym_interval" => {
            Some(Arc::new(ScalarUDF::from(MakeYmInterval::new())))
        }
        _ => None,
    }
}

pub(super) fn try_encode_udf(
    codec: &RemoteExecutionCodec,
    node_inner: &Arc<dyn ScalarUDFImpl>,
) -> Result<Option<UdfKind>> {
    if let Some(func) = node_inner.downcast_ref::<TimestampToNumeric>() {
        Ok(Some(UdfKind::SparkTimestampToNumeric(
            r#gen::SparkTimestampToNumericUdf {
                target_type: codec.try_encode_data_type(func.target_type())?,
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<TimeToNumeric>() {
        Ok(Some(UdfKind::SparkTimeToNumeric(
            r#gen::SparkTimeToNumericUdf {
                target_type: codec.try_encode_data_type(func.target_type())?,
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<TimeToTimestamp>() {
        Ok(Some(UdfKind::SparkTimeToTimestamp(
            r#gen::SparkTimeToTimestampUdf {
                timezone: func.timezone().map(str::to_owned),
                is_ltz: func.is_ltz(),
                precision: u32::from(func.precision()),
                current_date_days: func.current_date_days(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<DateAddCalendarInterval>() {
        Ok(Some(UdfKind::SparkDateAddCalendarInterval(
            r#gen::SparkDateAddCalendarIntervalUdf {
                session_timezone: func.session_timezone().to_owned(),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
                negated: func.negated(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<IntervalMathUdf>() {
        Ok(Some(UdfKind::SparkIntervalMath(
            r#gen::SparkIntervalMathUdf {
                op: func.op().to_proto_tag(),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
                qualifier: func.qualifier().map(str::to_owned),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<Time>() {
        Ok(Some(UdfKind::SparkTime(r#gen::SparkTimeUdf {
            is_try: func.is_try(),
            timezone: func.timezone().map(str::to_owned),
            ansi_mode: func.ansi_mode(),
            precision: u32::from(func.precision()),
            is_cast: func.is_cast(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<CurrentDate>() {
        Ok(Some(UdfKind::SparkCurrentDate(
            r#gen::SparkCurrentDateUdf {
                session_timezone: func.session_timezone().to_owned(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<CurrentTime>() {
        Ok(Some(UdfKind::SparkCurrentTime(
            r#gen::SparkCurrentTimeUdf {
                session_timezone: func.session_timezone().to_owned(),
                precision: u32::from(func.precision()),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<LocalTimestamp>() {
        Ok(Some(UdfKind::SparkLocalTimestamp(
            r#gen::SparkLocalTimestampUdf {
                session_timezone: func.session_timezone().to_owned(),
                precision: u32::from(func.precision()),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<FromUnixTime>() {
        Ok(Some(UdfKind::SparkFromUnixTime(
            r#gen::SparkFromUnixTimeUdf {
                session_timezone: func.session_timezone().to_owned(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampSeconds>() {
        Ok(Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 0,
            ansi_mode: func.ansi_mode(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampMillis>() {
        Ok(Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 1,
            ansi_mode: func.ansi_mode(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<TimeFromSeconds>() {
        Ok(Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 2,
            ansi_mode: func.ansi_mode(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<TimeFromMillis>() {
        Ok(Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 3,
            ansi_mode: func.ansi_mode(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<TimeFromMicros>() {
        Ok(Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 4,
            ansi_mode: func.ansi_mode(),
        })))
    } else if node_inner.is::<TruncDate>() {
        Ok(Some(UdfKind::SparkTruncDate(r#gen::SparkTruncDateUdf {})))
    } else if let Some(func) = node_inner.downcast_ref::<MakeDate>() {
        Ok(Some(UdfKind::SparkMakeDate(r#gen::SparkMakeDateUdf {
            ansi_mode: func.ansi_mode(),
        })))
    } else if let Some(func) = node_inner.downcast_ref::<MakeTimestamp>() {
        Ok(Some(UdfKind::SparkMakeTimestamp(
            r#gen::SparkMakeTimestampUdf {
                timezone: func.timezone().map(str::to_owned),
                is_ltz: func.is_ltz(),
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<SparkMakeInterval>() {
        Ok(Some(UdfKind::SparkMakeInterval(
            r#gen::SparkMakeIntervalUdf {
                ansi_mode: func.ansi_mode(),
                is_try: func.is_try(),
            },
        )))
    } else if node_inner.is::<DfSparkMakeInterval>() {
        Ok(Some(UdfKind::SparkMakeInterval(
            r#gen::SparkMakeIntervalUdf {
                ansi_mode: true,
                is_try: false,
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<SparkMakeDtInterval>() {
        Ok(Some(UdfKind::SparkMakeDtInterval(
            r#gen::SparkMakeDtIntervalUdf {
                ansi_mode: func.ansi_mode(),
            },
        )))
    } else if node_inner.is::<DfSparkMakeDtInterval>() {
        Ok(Some(UdfKind::SparkMakeDtInterval(
            r#gen::SparkMakeDtIntervalUdf { ansi_mode: true },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<MakeYmInterval>() {
        Ok(Some(UdfKind::SparkMakeYmInterval(
            r#gen::SparkMakeYmIntervalUdf {
                ansi_mode: func.ansi_mode(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampDiff>() {
        Ok(Some(UdfKind::SparkTimestampDiff(
            r#gen::SparkTimestampDiffUdf {
                session_timezone: func.session_timezone().to_owned(),
            },
        )))
    } else if let Some(func) = node_inner.downcast_ref::<DateArithmetic>() {
        Ok(Some(UdfKind::SparkDateArithmetic(
            r#gen::SparkDateArithmeticUdf {
                op: func.op().to_proto_tag(),
                ansi_mode: func.ansi_mode(),
            },
        )))
    } else {
        Ok(node_inner.downcast_ref::<MonthsBetween>().map(|func| {
            UdfKind::SparkMonthsBetween(r#gen::SparkMonthsBetweenUdf {
                session_timezone: func.session_timezone().to_owned(),
            })
        }))
    }
}

pub(super) fn try_decode_udf(
    codec: &RemoteExecutionCodec,
    udf_kind: &UdfKind,
) -> Result<Option<Arc<ScalarUDF>>> {
    match udf_kind {
        UdfKind::SparkTimestampToNumeric(r#gen::SparkTimestampToNumericUdf {
            target_type,
            ansi_mode,
            is_try,
        }) => {
            let target_type = codec.try_decode_data_type(target_type)?;
            Ok(Some(Arc::new(ScalarUDF::from(TimestampToNumeric::new(
                target_type,
                *ansi_mode,
                *is_try,
            )))))
        }
        UdfKind::SparkTimeToNumeric(r#gen::SparkTimeToNumericUdf {
            target_type,
            ansi_mode,
            is_try,
        }) => {
            let target_type = codec.try_decode_data_type(target_type)?;
            Ok(Some(Arc::new(ScalarUDF::from(TimeToNumeric::new(
                target_type,
                *ansi_mode,
                *is_try,
            )))))
        }
        UdfKind::SparkTimeToTimestamp(r#gen::SparkTimeToTimestampUdf {
            timezone,
            is_ltz,
            precision,
            current_date_days,
        }) => {
            let precision = u8::try_from(*precision)
                .map_err(|_| plan_datafusion_err!("invalid time precision: {precision}"))?;
            let udf = TimeToTimestamp::new(timezone.as_deref().map(Arc::from), *is_ltz, precision)
                .with_current_date_days(*current_date_days);
            Ok(Some(Arc::new(ScalarUDF::from(udf))))
        }
        UdfKind::SparkDateAddCalendarInterval(r#gen::SparkDateAddCalendarIntervalUdf {
            session_timezone,
            ansi_mode,
            is_try,
            negated,
        }) => Ok(Some(Arc::new(ScalarUDF::from(
            DateAddCalendarInterval::new(
                Arc::from(session_timezone.as_str()),
                *ansi_mode,
                *is_try,
                *negated,
            ),
        )))),
        UdfKind::SparkIntervalMath(r#gen::SparkIntervalMathUdf {
            op,
            ansi_mode,
            is_try,
            qualifier,
        }) => {
            let op = IntervalMathOp::from_proto_tag(*op)?;
            Ok(Some(Arc::new(ScalarUDF::from(IntervalMathUdf::new(
                op,
                *ansi_mode,
                *is_try,
                qualifier.as_deref().map(Arc::from),
            )))))
        }
        UdfKind::SparkTime(r#gen::SparkTimeUdf {
            is_try,
            timezone,
            ansi_mode,
            precision,
            is_cast,
        }) => {
            let precision = u8::try_from(*precision)
                .map_err(|_| plan_datafusion_err!("invalid time precision: {precision}"))?;
            Ok(Some(Arc::new(ScalarUDF::from(Time::from_parts(
                *is_try,
                timezone.as_deref().map(Arc::from),
                *ansi_mode,
                precision,
                *is_cast,
            )))))
        }
        UdfKind::SparkCurrentDate(r#gen::SparkCurrentDateUdf { session_timezone }) => {
            Ok(Some(Arc::new(ScalarUDF::from(CurrentDate::new(
                Arc::from(session_timezone.as_str()),
            )))))
        }
        UdfKind::SparkCurrentTime(r#gen::SparkCurrentTimeUdf {
            session_timezone,
            precision,
        }) => {
            let precision = u8::try_from(*precision)
                .map_err(|_| plan_datafusion_err!("invalid current_time precision: {precision}"))?;
            Ok(Some(Arc::new(ScalarUDF::from(CurrentTime::new(
                Arc::from(session_timezone.as_str()),
                precision,
            )))))
        }
        UdfKind::SparkLocalTimestamp(r#gen::SparkLocalTimestampUdf {
            session_timezone,
            precision,
        }) => {
            let precision = u8::try_from(*precision).map_err(|_| {
                plan_datafusion_err!("invalid localtimestamp precision: {precision}")
            })?;
            Ok(Some(Arc::new(ScalarUDF::from(LocalTimestamp::new(
                Arc::from(session_timezone.as_str()),
                precision,
            )))))
        }
        UdfKind::SparkFromUnixTime(r#gen::SparkFromUnixTimeUdf { session_timezone }) => {
            Ok(Some(Arc::new(ScalarUDF::from(FromUnixTime::new(
                Arc::from(session_timezone.as_str()),
            )))))
        }
        UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf { op, ansi_mode }) => {
            let udf: Arc<ScalarUDF> = match *op {
                0 => Arc::new(ScalarUDF::from(TimestampSeconds::new(*ansi_mode))),
                1 => Arc::new(ScalarUDF::from(TimestampMillis::new(*ansi_mode))),
                2 => Arc::new(ScalarUDF::from(TimeFromSeconds::new(*ansi_mode))),
                3 => Arc::new(ScalarUDF::from(TimeFromMillis::new(*ansi_mode))),
                4 => Arc::new(ScalarUDF::from(TimeFromMicros::new(*ansi_mode))),
                other => {
                    return Err(plan_datafusion_err!(
                        "invalid SparkEpochTimeUdf op: {other}"
                    ));
                }
            };
            Ok(Some(udf))
        }
        UdfKind::SparkTruncDate(r#gen::SparkTruncDateUdf {}) => {
            Ok(Some(Arc::new(ScalarUDF::from(TruncDate::new()))))
        }
        UdfKind::SparkMakeDate(r#gen::SparkMakeDateUdf { ansi_mode }) => {
            Ok(Some(Arc::new(ScalarUDF::from(MakeDate::new(*ansi_mode)))))
        }
        UdfKind::SparkMakeTimestamp(r#gen::SparkMakeTimestampUdf {
            timezone,
            is_ltz,
            ansi_mode,
            is_try,
        }) => Ok(Some(Arc::new(ScalarUDF::from(MakeTimestamp::new(
            timezone.as_deref().map(Arc::from),
            *is_ltz,
            *ansi_mode,
            *is_try,
        ))))),
        UdfKind::SparkMakeInterval(r#gen::SparkMakeIntervalUdf { ansi_mode, is_try }) => {
            Ok(Some(Arc::new(ScalarUDF::from(
                SparkMakeInterval::from_parts(*ansi_mode, *is_try),
            ))))
        }
        UdfKind::SparkMakeDtInterval(r#gen::SparkMakeDtIntervalUdf { ansi_mode }) => {
            Ok(Some(Arc::new(ScalarUDF::from(
                SparkMakeDtInterval::new().with_ansi_mode(*ansi_mode),
            ))))
        }
        UdfKind::SparkMakeYmInterval(r#gen::SparkMakeYmIntervalUdf { ansi_mode }) => {
            Ok(Some(Arc::new(ScalarUDF::from(
                MakeYmInterval::new().with_ansi_mode(*ansi_mode),
            ))))
        }
        UdfKind::SparkTimestampDiff(r#gen::SparkTimestampDiffUdf { session_timezone }) => {
            Ok(Some(Arc::new(ScalarUDF::from(TimestampDiff::new(
                Arc::from(session_timezone.as_str()),
            )))))
        }
        UdfKind::SparkDateArithmetic(r#gen::SparkDateArithmeticUdf { op, ansi_mode }) => {
            let op = DateArithmeticOp::from_proto_tag(*op)?;
            Ok(Some(Arc::new(ScalarUDF::from(DateArithmetic::new(
                op, *ansi_mode,
            )))))
        }
        UdfKind::SparkMonthsBetween(r#gen::SparkMonthsBetweenUdf { session_timezone }) => {
            Ok(Some(Arc::new(ScalarUDF::from(MonthsBetween::new(
                Arc::from(session_timezone.as_str()),
            )))))
        }
        _ => Ok(None),
    }
}
