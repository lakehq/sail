// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;

/// Spark-compatible `DATE +/- CalendarInterval` (`tag 113`), declared `Volatility::Immutable`
/// so constant `DATE +/- INTERVAL` filters constant-fold for Parquet pruning.
/// Full kernel populated in `M3` (`interval_arithmetic.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateAddCalendarInterval {
    session_timezone: Arc<str>,
    ansi_mode: bool,
    is_try: bool,
    negated: bool,
    signature: Signature,
}

impl DateAddCalendarInterval {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool, is_try: bool, negated: bool) -> Self {
        Self {
            session_timezone,
            ansi_mode,
            is_try,
            negated,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn negated(&self) -> bool {
        self.negated
    }
}

impl ScalarUDFImpl for DateAddCalendarInterval {
    fn name(&self) -> &str {
        "spark_date_add_calendar_interval"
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
        let inputs_nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        let nullable = !self.ansi_mode || self.is_try || inputs_nullable;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`spark_date_add_calendar_interval` kernel is wired in Milestone M3")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntervalMathOp {
    Multiply,
    Divide,
    TimeAdd,
    TimeSub,
    SubtractDates,
    SubtractTimes,
    SubtractTimestamps,
}

impl IntervalMathOp {
    pub fn to_proto_tag(self) -> u32 {
        match self {
            Self::Multiply => 0,
            Self::Divide => 1,
            Self::TimeAdd => 2,
            Self::TimeSub => 3,
            Self::SubtractDates => 4,
            Self::SubtractTimes => 5,
            Self::SubtractTimestamps => 6,
        }
    }

    pub fn from_proto_tag(tag: u32) -> Result<Self> {
        match tag {
            0 => Ok(Self::Multiply),
            1 => Ok(Self::Divide),
            2 => Ok(Self::TimeAdd),
            3 => Ok(Self::TimeSub),
            4 => Ok(Self::SubtractDates),
            5 => Ok(Self::SubtractTimes),
            6 => Ok(Self::SubtractTimestamps),
            other => exec_err!("unknown SparkIntervalMathUdf op tag: {other}"),
        }
    }
}

/// Unified Spark interval/time/date binary arithmetic UDF (`tag 114`: `IntervalMultiply`,
/// `IntervalDivide`, `TimeAddInterval`, `SubtractDates`, `SubtractTimes`, `SubtractTimestamps`).
/// Full kernel populated in `M3` (`interval_arithmetic.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IntervalMathUdf {
    op: IntervalMathOp,
    ansi_mode: bool,
    is_try: bool,
    qualifier: Option<Arc<str>>,
    signature: Signature,
}

impl IntervalMathUdf {
    pub fn new(
        op: IntervalMathOp,
        ansi_mode: bool,
        is_try: bool,
        qualifier: Option<Arc<str>>,
    ) -> Self {
        Self {
            op,
            ansi_mode,
            is_try,
            qualifier,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub fn multiply(ansi_mode: bool, is_try: bool, qualifier: Option<Arc<str>>) -> Self {
        Self::new(IntervalMathOp::Multiply, ansi_mode, is_try, qualifier)
    }

    pub fn divide(ansi_mode: bool, is_try: bool, qualifier: Option<Arc<str>>) -> Self {
        Self::new(IntervalMathOp::Divide, ansi_mode, is_try, qualifier)
    }

    pub fn time_add(ansi_mode: bool, is_try: bool, negated: bool) -> Self {
        let op = if negated {
            IntervalMathOp::TimeSub
        } else {
            IntervalMathOp::TimeAdd
        };
        Self::new(op, ansi_mode, is_try, None)
    }

    pub fn subtract_dates(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractDates, ansi_mode, is_try, None)
    }

    pub fn subtract_times(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractTimes, ansi_mode, is_try, None)
    }

    pub fn subtract_timestamps(ansi_mode: bool, is_try: bool) -> Self {
        Self::new(IntervalMathOp::SubtractTimestamps, ansi_mode, is_try, None)
    }

    pub fn op(&self) -> IntervalMathOp {
        self.op
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn qualifier(&self) -> Option<&str> {
        self.qualifier.as_deref()
    }

    pub fn qualifier_arc(&self) -> Option<&Arc<str>> {
        self.qualifier.as_ref()
    }
}

impl ScalarUDFImpl for IntervalMathUdf {
    fn name(&self) -> &str {
        match self.op {
            IntervalMathOp::Multiply => "spark_interval_multiply",
            IntervalMathOp::Divide => "spark_interval_divide",
            IntervalMathOp::TimeAdd => "spark_time_add_interval",
            IntervalMathOp::TimeSub => "spark_time_sub_interval",
            IntervalMathOp::SubtractDates => "spark_subtract_dates",
            IntervalMathOp::SubtractTimes => "spark_subtract_times",
            IntervalMathOp::SubtractTimestamps => "spark_subtract_timestamps",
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

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let inputs_nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        let nullable = self.is_try || !self.ansi_mode || inputs_nullable;
        let dt = match self.op {
            IntervalMathOp::Multiply | IntervalMathOp::Divide => args
                .arg_fields
                .iter()
                .find_map(|f| match f.data_type() {
                    DataType::Interval(_) | DataType::Duration(_) => Some(f.data_type().clone()),
                    _ => None,
                })
                .unwrap_or(DataType::Interval(IntervalUnit::MonthDayNano)),
            IntervalMathOp::TimeAdd | IntervalMathOp::TimeSub => {
                DataType::Time64(TimeUnit::Microsecond)
            }
            IntervalMathOp::SubtractDates
            | IntervalMathOp::SubtractTimes
            | IntervalMathOp::SubtractTimestamps => DataType::Duration(TimeUnit::Microsecond),
        };
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`{}` kernel is wired in Milestone M3", self.name())
    }
}
