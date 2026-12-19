// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl};
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval as DfSparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval as DfSparkMakeInterval;
use sail_function::scalar::datetime::date_arithmetic::{
    DateArithmetic, DateArithmeticOp, DayName, MonthName, MonthsBetween, TimestampDiff, UnixDate,
    WeekOfYear,
};
use sail_function::scalar::datetime::make_date::MakeDate;
use sail_function::scalar::datetime::make_dt_interval::SparkMakeDtInterval;
use sail_function::scalar::datetime::make_interval::SparkMakeInterval;
use sail_function::scalar::datetime::make_timestamp::MakeTimestamp;
use sail_function::scalar::datetime::make_timestamp_ntz::MakeTimestampNtz;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::trunc_date::TruncDate;

use crate::plan::r#gen;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;

pub(super) fn is_standard_udf(node_inner: &Arc<dyn ScalarUDFImpl>) -> bool {
    node_inner.is::<DayName>()
        || node_inner.is::<MonthName>()
        || node_inner.is::<WeekOfYear>()
        || node_inner.is::<UnixDate>()
}

pub(super) fn try_decode_standard_udf(name: &str) -> Option<Arc<ScalarUDF>> {
    match name {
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

pub(super) fn try_encode_udf(node_inner: &Arc<dyn ScalarUDFImpl>) -> Option<UdfKind> {
    if let Some(func) = node_inner.downcast_ref::<MakeTimestampNtz>() {
        Some(UdfKind::SparkMakeTimestampNtz(
            r#gen::SparkMakeTimestampNtzUdf {
                is_try: func.is_try(),
            },
        ))
    } else if node_inner.is::<TruncDate>() {
        Some(UdfKind::SparkTruncDate(r#gen::SparkTruncDateUdf {}))
    } else if let Some(func) = node_inner.downcast_ref::<MakeDate>() {
        Some(UdfKind::SparkMakeDate(r#gen::SparkMakeDateUdf {
            ansi_mode: func.ansi_mode(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<MakeTimestamp>() {
        Some(UdfKind::SparkMakeTimestamp(r#gen::SparkMakeTimestampUdf {
            timezone: func.timezone().map(str::to_owned),
            is_ltz: func.is_ltz(),
            ansi_mode: func.ansi_mode(),
            is_try: func.is_try(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<SparkMakeInterval>() {
        Some(UdfKind::SparkMakeInterval(r#gen::SparkMakeIntervalUdf {
            ansi_mode: func.ansi_mode(),
            is_try: func.is_try(),
        }))
    } else if node_inner.is::<DfSparkMakeInterval>() {
        Some(UdfKind::SparkMakeInterval(r#gen::SparkMakeIntervalUdf {
            ansi_mode: true,
            is_try: false,
        }))
    } else if let Some(func) = node_inner.downcast_ref::<SparkMakeDtInterval>() {
        Some(UdfKind::SparkMakeDtInterval(
            r#gen::SparkMakeDtIntervalUdf {
                ansi_mode: func.ansi_mode(),
            },
        ))
    } else if node_inner.is::<DfSparkMakeDtInterval>() {
        Some(UdfKind::SparkMakeDtInterval(
            r#gen::SparkMakeDtIntervalUdf { ansi_mode: true },
        ))
    } else if let Some(func) = node_inner.downcast_ref::<MakeYmInterval>() {
        Some(UdfKind::SparkMakeYmInterval(
            r#gen::SparkMakeYmIntervalUdf {
                ansi_mode: func.ansi_mode(),
            },
        ))
    } else if let Some(func) = node_inner.downcast_ref::<TimestampDiff>() {
        Some(UdfKind::SparkTimestampDiff(r#gen::SparkTimestampDiffUdf {
            session_timezone: func.session_timezone().to_owned(),
        }))
    } else if let Some(func) = node_inner.downcast_ref::<DateArithmetic>() {
        Some(UdfKind::SparkDateArithmetic(
            r#gen::SparkDateArithmeticUdf {
                op: func.op().to_proto_tag(),
                ansi_mode: func.ansi_mode(),
            },
        ))
    } else {
        node_inner.downcast_ref::<MonthsBetween>().map(|func| {
            UdfKind::SparkMonthsBetween(r#gen::SparkMonthsBetweenUdf {
                session_timezone: func.session_timezone().to_owned(),
            })
        })
    }
}

pub(super) fn try_decode_udf(udf_kind: &UdfKind) -> Result<Option<Arc<ScalarUDF>>> {
    match udf_kind {
        UdfKind::SparkMakeTimestampNtz(r#gen::SparkMakeTimestampNtzUdf { is_try }) => Ok(Some(
            Arc::new(ScalarUDF::from(MakeTimestampNtz::new(*is_try))),
        )),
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
