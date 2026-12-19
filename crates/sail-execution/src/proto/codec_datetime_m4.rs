// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl};
use sail_function::scalar::datetime::epoch_time::{
    CurrentDate, CurrentTime, FromUnixTime, LocalTimestamp, TimeFromMicros, TimeFromMillis,
    TimeFromSeconds, TimeToMicros, TimeToMillis, TimeToSeconds, TimestampMicros, TimestampMillis,
    TimestampSeconds, UnixMicros, UnixMillis, UnixSeconds,
};
use sail_function::scalar::datetime::time::Time;

use crate::plan::r#gen;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;

pub(super) fn is_standard_udf(node_inner: &Arc<dyn ScalarUDFImpl>) -> bool {
    node_inner.is::<TimestampMicros>()
        || node_inner.is::<UnixSeconds>()
        || node_inner.is::<UnixMillis>()
        || node_inner.is::<UnixMicros>()
        || node_inner.is::<TimeToSeconds>()
        || node_inner.is::<TimeToMillis>()
        || node_inner.is::<TimeToMicros>()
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
        _ => None,
    }
}

pub(super) fn try_encode_udf(node_inner: &Arc<dyn ScalarUDFImpl>) -> Option<UdfKind> {
    if let Some(func) = node_inner.downcast_ref::<Time>() {
        Some(UdfKind::SparkTime(r#gen::SparkTimeUdf {
            is_try: func.is_try(),
            timezone: func.timezone().map(str::to_owned),
            ansi_mode: func.ansi_mode(),
            precision: u32::from(func.precision()),
            is_cast: func.is_cast(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<CurrentDate>() {
        Some(UdfKind::SparkCurrentDate(r#gen::SparkCurrentDateUdf {
            session_timezone: func.session_timezone().to_owned(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<CurrentTime>() {
        Some(UdfKind::SparkCurrentTime(r#gen::SparkCurrentTimeUdf {
            session_timezone: func.session_timezone().to_owned(),
            precision: u32::from(func.precision()),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<LocalTimestamp>() {
        Some(UdfKind::SparkLocalTimestamp(
            r#gen::SparkLocalTimestampUdf {
                session_timezone: func.session_timezone().to_owned(),
                precision: u32::from(func.precision()),
            },
        ))
    } else if let Some(func) = node_inner.downcast_ref::<FromUnixTime>() {
        Some(UdfKind::SparkFromUnixTime(r#gen::SparkFromUnixTimeUdf {
            session_timezone: func.session_timezone().to_owned(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampSeconds>() {
        Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 0,
            ansi_mode: func.ansi_mode(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampMillis>() {
        Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 1,
            ansi_mode: func.ansi_mode(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<TimeFromSeconds>() {
        Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 2,
            ansi_mode: func.ansi_mode(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<TimeFromMillis>() {
        Some(UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
            op: 3,
            ansi_mode: func.ansi_mode(),
        }))
    } else {
        node_inner.downcast_ref::<TimeFromMicros>().map(|func| {
            UdfKind::SparkEpochTime(r#gen::SparkEpochTimeUdf {
                op: 4,
                ansi_mode: func.ansi_mode(),
            })
        })
    }
}

pub(super) fn try_decode_udf(udf_kind: &UdfKind) -> Result<Option<Arc<ScalarUDF>>> {
    match udf_kind {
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
        _ => Ok(None),
    }
}
