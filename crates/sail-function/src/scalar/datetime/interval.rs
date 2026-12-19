// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, Field, FieldRef, Int32Type, IntervalMonthDayNano,
    IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::arrow::array::{AsArray, PrimitiveArray};
use datafusion_common::arrow::datatypes::IntervalMonthDayNanoType;
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_sql_analyzer::literal::interval::{IntervalValue, parse_interval_with_qualifier};
use sail_sql_analyzer::parser::parse_interval;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::{StringColumnAccessor, scalar_string_value};

macro_rules! define_interval_udf {
    ($udf:ident, $name:expr_2021, $return_type:expr_2021, $primitive_type:ty, $func:expr_2021, $scalar:expr_2021 $(,)?) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: Signature,
            qualifier: Option<SparkIntervalMetadata>,
            safe: bool,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self::new(None, false)
            }
        }

        impl $udf {
            pub fn new(qualifier: Option<SparkIntervalMetadata>, safe: bool) -> Self {
                Self {
                    signature: Signature::user_defined(Volatility::Immutable),
                    qualifier,
                    safe,
                }
            }

            pub fn qualifier(&self) -> Option<SparkIntervalMetadata> {
                self.qualifier
            }

            pub fn safe(&self) -> bool {
                self.safe
            }
        }

        impl ScalarUDFImpl for $udf {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }

            fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
                let [arg] = arg_types else {
                    return Err(invalid_arg_count_exec_err(
                        self.name(),
                        (1, 1),
                        arg_types.len(),
                    ));
                };
                match unwrap_dictionary_and_ree(arg) {
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        Ok(arg_types.to_vec())
                    }
                    DataType::Null => Ok(vec![DataType::Utf8]),
                    other => Err(unsupported_data_type_exec_err(self.name(), "STRING", other)),
                }
            }

            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let _ = args;
                let mut field = Field::new(self.name(), $return_type, true);
                if matches!(
                    field.data_type(),
                    DataType::Interval(IntervalUnit::YearMonth)
                        | DataType::Duration(TimeUnit::Microsecond)
                ) && let Some(qualifier) = self.qualifier
                {
                    let json = qualifier
                        .to_json()
                        .map_err(|e| DataFusionError::Internal(e.to_string()))?;
                    field = field.with_metadata(HashMap::from([(
                        SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                        json,
                    )]));
                }
                Ok(Arc::new(field))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                let ScalarFunctionArgs { args, .. } = args;
                let arg = args.one()?;
                let parse = |value: Option<&str>| {
                    let result = value.map(|x| $func(x, self.qualifier)).transpose();
                    if self.safe {
                        result.or(Ok(None))
                    } else {
                        result
                    }
                };
                match arg {
                    ColumnarValue::Array(array) => {
                        let accessor = StringColumnAccessor::try_new(array.as_ref())?;
                        let array: PrimitiveArray<$primitive_type> = (0..accessor.len())
                            .map(|i| parse(accessor.value_at(i)))
                            .collect::<Result<_>>()?;
                        Ok(ColumnarValue::Array(Arc::new(array)))
                    }
                    ColumnarValue::Scalar(scalar) => {
                        let value = parse(scalar_string_value(&scalar)?)?;
                        Ok(ColumnarValue::Scalar($scalar(value)))
                    }
                }
            }
        }
    };
}

define_interval_udf!(
    YearMonthInterval,
    "spark_year_month_interval",
    DataType::Interval(IntervalUnit::YearMonth),
    IntervalYearMonthType,
    string_to_year_month_interval,
    ScalarValue::IntervalYearMonth,
);

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct YearMonthIntervalMonths {
    signature: Signature,
}

impl Default for YearMonthIntervalMonths {
    fn default() -> Self {
        Self::new()
    }
}

impl YearMonthIntervalMonths {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for YearMonthIntervalMonths {
    fn name(&self) -> &str {
        "year_month_interval_months"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [arg] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        };
        match unwrap_dictionary_and_ree(arg) {
            DataType::Interval(IntervalUnit::YearMonth) | DataType::Null => {
                Ok(vec![DataType::Interval(IntervalUnit::YearMonth)])
            }
            other => Err(unsupported_data_type_exec_err(
                self.name(),
                "INTERVAL YEAR TO MONTH",
                other,
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
        // The numeric output must not retain interval qualifier metadata.
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.one()? {
            ColumnarValue::Scalar(ScalarValue::IntervalYearMonth(months)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::Int32(months)))
            }
            ColumnarValue::Array(array)
                if array.data_type() == &DataType::Interval(IntervalUnit::YearMonth) =>
            {
                Ok(ColumnarValue::Array(Arc::new(
                    array
                        .as_primitive::<IntervalYearMonthType>()
                        .reinterpret_cast::<Int32Type>(),
                )))
            }
            _ => exec_err!("expected year month interval"),
        }
    }
}

define_interval_udf!(
    DayTimeInterval,
    "spark_day_time_interval",
    DataType::Duration(TimeUnit::Microsecond),
    DurationMicrosecondType,
    string_to_day_time_interval,
    ScalarValue::DurationMicrosecond,
);

define_interval_udf!(
    CalendarInterval,
    "spark_calendar_interval",
    DataType::Interval(IntervalUnit::MonthDayNano),
    IntervalMonthDayNanoType,
    string_to_calendar_interval,
    ScalarValue::IntervalMonthDayNano,
);

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DayTimeIntervalToCalendarInterval {
    signature: Signature,
}

impl Default for DayTimeIntervalToCalendarInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl DayTimeIntervalToCalendarInterval {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DayTimeIntervalToCalendarInterval {
    fn name(&self) -> &str {
        "spark_day_time_interval_to_calendar_interval"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [arg] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        };
        match unwrap_dictionary_and_ree(arg) {
            DataType::Duration(TimeUnit::Microsecond) | DataType::Null => {
                Ok(vec![DataType::Duration(TimeUnit::Microsecond)])
            }
            other => Err(unsupported_data_type_exec_err(
                self.name(),
                "INTERVAL DAY TO SECOND",
                other,
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
        // CalendarInterval is unqualified; do not retain `SAIL::spark::interval`.
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Interval(IntervalUnit::MonthDayNano),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let arg = args.one()?;
        match arg {
            ColumnarValue::Array(array) => {
                let array = match array.data_type() {
                    DataType::Duration(TimeUnit::Microsecond) => array
                        .as_primitive::<DurationMicrosecondType>()
                        .iter()
                        .map(|value| {
                            value
                                .map(day_time_interval_to_calendar_interval)
                                .transpose()
                        })
                        .collect::<Result<PrimitiveArray<IntervalMonthDayNanoType>>>()?,
                    data_type => {
                        return exec_err!(
                            "expected microsecond day-time interval, got {data_type}"
                        );
                    }
                };
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(value)) => {
                let value = value
                    .map(day_time_interval_to_calendar_interval)
                    .transpose()?;
                Ok(ColumnarValue::Scalar(ScalarValue::IntervalMonthDayNano(
                    value,
                )))
            }
            value => exec_err!("expected microsecond day-time interval, got {value:?}"),
        }
    }
}

fn parse_interval_string(
    value: &str,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<IntervalValue> {
    match qualifier {
        Some(qualifier) => parse_interval_with_qualifier(value, qualifier),
        None => parse_interval(value),
    }
    .map_err(|e| exec_datafusion_err!("{e}"))
}

pub(crate) fn string_to_year_month_interval(
    value: &str,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<i32> {
    let interval = parse_interval_string(value, qualifier)?;
    match interval {
        IntervalValue::YearMonth { months, .. } => Ok(months),
        IntervalValue::Microsecond { .. } | IntervalValue::MonthDayNanosecond { .. } => {
            exec_err!("expected year month interval, but got: {value}")
        }
    }
}

pub(crate) fn string_to_day_time_interval(
    value: &str,
    qualifier: Option<SparkIntervalMetadata>,
) -> Result<i64> {
    let interval = parse_interval_string(value, qualifier)?;
    match interval {
        IntervalValue::Microsecond { microseconds, .. } => Ok(microseconds),
        IntervalValue::YearMonth { .. } | IntervalValue::MonthDayNanosecond { .. } => {
            exec_err!("expected day time interval, but got: {value}")
        }
    }
}

fn string_to_calendar_interval(
    value: &str,
    _qualifier: Option<SparkIntervalMetadata>,
) -> Result<IntervalMonthDayNano> {
    let interval = parse_interval(value).map_err(|e| exec_datafusion_err!("{e}"))?;
    match interval {
        IntervalValue::YearMonth { months, .. } => Ok(IntervalMonthDayNano {
            months,
            days: 0,
            nanoseconds: 0,
        }),
        IntervalValue::Microsecond { microseconds, .. } => {
            day_time_interval_to_calendar_interval(microseconds)
        }
        IntervalValue::MonthDayNanosecond {
            months,
            days,
            nanoseconds,
        } => Ok(IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        }),
    }
}

fn day_time_interval_to_calendar_interval(microseconds: i64) -> Result<IntervalMonthDayNano> {
    const MICROSECONDS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

    let days = i32::try_from(microseconds / MICROSECONDS_PER_DAY).map_err(|_| {
        exec_datafusion_err!(
            "[INTERVAL_ARITHMETIC_OVERFLOW] microseconds overflow for calendar interval: {microseconds}"
        )
    })?;
    let nanoseconds = (microseconds % MICROSECONDS_PER_DAY)
        .checked_mul(1_000)
        .ok_or_else(|| {
            exec_datafusion_err!(
                "[INTERVAL_ARITHMETIC_OVERFLOW] nanoseconds overflow for calendar interval: {microseconds}"
            )
        })?;
    Ok(IntervalMonthDayNano {
        months: 0,
        days,
        nanoseconds,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_time_interval_preserves_calendar_days_and_microsecond_remainder() -> Result<()> {
        const MICROSECONDS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000;

        assert_eq!(
            day_time_interval_to_calendar_interval(MICROSECONDS_PER_DAY + 5)?,
            IntervalMonthDayNano::new(0, 1, 5_000)
        );
        assert_eq!(
            day_time_interval_to_calendar_interval(-MICROSECONDS_PER_DAY - 5)?,
            IntervalMonthDayNano::new(0, -1, -5_000)
        );
        Ok(())
    }
}
