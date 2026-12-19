// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampNow {
    signature: Signature,
    session_timezone: Arc<str>,
    time_unit: TimeUnit,
}

impl TimestampNow {
    pub fn new(session_timezone: Arc<str>, time_unit: TimeUnit) -> Self {
        Self {
            signature: Signature::nullary(Volatility::Stable),
            session_timezone,
            time_unit,
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn time_unit(&self) -> &TimeUnit {
        &self.time_unit
    }

    fn build_scalar(&self, utc_micros: i64, sub_micro_nanos: u32) -> Result<ScalarValue> {
        let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
        match self.time_unit {
            TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                Some(utc_micros.div_euclid(1_000_000)),
                utc,
            )),
            TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                Some(utc_micros.div_euclid(1_000)),
                utc,
            )),
            TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(Some(utc_micros), utc)),
            TimeUnit::Nanosecond => {
                let nanos = utc_micros
                    .checked_mul(1_000)
                    .and_then(|ns| ns.checked_add(i64::from(sub_micro_nanos)))
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] current timestamp overflows Timestamp(Nanosecond)"
                        )
                    })?;
                Ok(ScalarValue::TimestampNanosecond(Some(nanos), utc))
            }
        }
    }
}

impl ScalarUDFImpl for TimestampNow {
    fn name(&self) -> &str {
        "timestamp_now"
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
            DataType::Timestamp(*self.time_unit(), Some(Arc::from("UTC"))),
            false,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (utc_micros, sub_micro_nanos) = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => {
                let micros = i64::try_from(d.as_micros()).map_err(|_| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] system clock overflows i64 micros")
                })?;
                (micros, d.subsec_nanos() % 1_000)
            }
            Err(err) => {
                let d = err.duration();
                let total_nanos =
                    i128::from(d.as_secs()) * 1_000_000_000 + i128::from(d.subsec_nanos());
                let signed_nanos = -total_nanos;
                let micros = i64::try_from(signed_nanos.div_euclid(1_000)).map_err(|_| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] system clock overflows i64 micros")
                })?;
                let rem = signed_nanos.rem_euclid(1_000) as u32;
                (micros, rem)
            }
        };
        Ok(ColumnarValue::Scalar(
            self.build_scalar(utc_micros, sub_micro_nanos)?,
        ))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now);
        let sub_micro_nanos = chrono::Timelike::nanosecond(&now) % 1_000;
        let scalar = self.build_scalar(now.timestamp_micros(), sub_micro_nanos)?;
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(scalar, None)))
    }
}
