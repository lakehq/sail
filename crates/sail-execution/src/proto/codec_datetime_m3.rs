// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl};
use sail_function::scalar::datetime::interval_arithmetic::{
    DateAddCalendarInterval, IntervalMathOp, IntervalMathUdf,
};
use sail_function::scalar::datetime::timestamp_numeric::{
    TimeToNumeric, TimeToTimestamp, TimestampToNumeric,
};

use crate::plan::r#gen;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;
use crate::proto::codec::RemoteExecutionCodec;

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
    } else {
        Ok(None)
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
        _ => Ok(None),
    }
}
