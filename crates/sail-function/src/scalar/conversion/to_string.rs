// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, DurationMicrosecondArray, GenericStringBuilder, IntervalYearMonthArray,
    OffsetSizeTrait, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, exec_err, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_expr::ScalarFunctionArgs;
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common_datafusion::array::encoding::{extract_union_cast_array, unpack_encoded_array};
use sail_common_datafusion::data_type::{logical_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::display::{ArrayFormatter, FormatOptions};
use sail_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use sail_common_datafusion::utils::items::ItemTaker;

macro_rules! define_to_string_udf {
    ($udf:ident, $name:expr_2021, $return_type:expr_2021, $func:expr_2021 $(,)?) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: Signature,
            options: FormatOptions<'static>,
            timezone: Option<Arc<str>>,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $udf {
            pub fn new() -> Self {
                Self {
                    signature: Signature::one_of(
                        vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                        Volatility::Immutable,
                    ),
                    // Spark's CAST renders NULL values in arrays, maps and structs as `null`.
                    options: FormatOptions::default().with_null("null"),
                    timezone: None,
                }
            }

            /// Renders timestamps with a timezone in `timezone`, such as Spark's session time zone.
            pub fn with_timezone(self, timezone: Option<Arc<str>>) -> Self {
                Self { timezone, ..self }
            }

            pub fn timezone(&self) -> Option<&Arc<str>> {
                self.timezone.as_ref()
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

            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let ([arg] | [arg, _]) = args.arg_fields else {
                    return exec_err!(
                        "{} expects one or two arguments, got {}",
                        self.name(),
                        args.arg_fields.len()
                    );
                };
                let union_extraction_nullable = matches!(
                    unwrap_dictionary_and_ree(arg.data_type()),
                    DataType::Union(fields, _) if fields.len() > 1
                );
                let nullable = arg.is_nullable()
                    || logical_values_nullable(arg.data_type())
                    || union_extraction_nullable;
                Ok(Arc::new(Field::new(self.name(), $return_type, nullable)))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                let ScalarFunctionArgs {
                    mut args,
                    arg_fields,
                    ..
                } = args;
                let (mut arg_field, _) = arg_fields.at_least_one()?;
                if args.len() == 2 {
                    // An explicit qualifier survives serialization of intermediate UDF fields.
                    let metadata = match args.pop() {
                        Some(ColumnarValue::Scalar(value)) => {
                            value.try_as_str().flatten().map(str::to_owned)
                        }
                        _ => None,
                    }
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "interval metadata must be a non-null constant string".to_string(),
                        )
                    })?;
                    let mut field = arg_field.as_ref().clone();
                    field
                        .metadata_mut()
                        .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), metadata);
                    arg_field = Arc::new(field);
                }
                let args = ColumnarValue::values_to_arrays(&args)?;
                let arg = args.one()?;
                let options = self.options.clone().with_timezone(self.timezone.as_deref());
                let array = $func(&arg, &options, &arg_field)?;
                Ok(ColumnarValue::Array(array))
            }
        }
    };
}

define_to_string_udf!(
    ToUtf8,
    "spark_to_utf8",
    DataType::Utf8,
    value_to_string::<i32>,
);

define_to_string_udf!(
    ToLargeUtf8,
    "spark_to_large_utf8",
    DataType::LargeUtf8,
    value_to_string::<i64>,
);

define_to_string_udf!(
    ToUtf8View,
    "spark_to_utf8_view",
    DataType::Utf8View,
    value_to_string_view,
);

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/arrow-rs/blob/9322547590ab32efeff8c0486e4a3a2cb5887a26/arrow-cast/src/cast/string.rs#L21-L63

fn value_to_string<O: OffsetSizeTrait>(
    array: &ArrayRef,
    options: &FormatOptions<'_>,
    field: &Field,
) -> Result<ArrayRef> {
    if let Some(interval) = spark_interval_metadata(field)? {
        let unpacked = unpack_encoded_array(array)?;
        return interval_value_to_string::<O>(unpacked.as_ref(), interval);
    }
    if matches!(
        unwrap_dictionary_and_ree(array.data_type()),
        DataType::Union(_, _)
    ) {
        let target_type = if O::IS_LARGE {
            DataType::LargeUtf8
        } else {
            DataType::Utf8
        };
        let extracted = extract_union_cast_array(array, &target_type)?;
        return format_to_generic_string::<O>(extracted.as_ref(), options, false);
    }
    format_to_generic_string::<O>(array.as_ref(), options, false)
}

fn value_to_string_view(
    array: &ArrayRef,
    options: &FormatOptions<'_>,
    field: &Field,
) -> Result<ArrayRef> {
    if let Some(interval) = spark_interval_metadata(field)? {
        let unpacked = unpack_encoded_array(array)?;
        return interval_value_to_string_view(unpacked.as_ref(), interval);
    }
    if matches!(
        unwrap_dictionary_and_ree(array.data_type()),
        DataType::Union(_, _)
    ) {
        let extracted = extract_union_cast_array(array, &DataType::Utf8View)?;
        return format_to_string_view(extracted.as_ref(), options, false);
    }
    format_to_string_view(array.as_ref(), options, false)
}

fn format_to_generic_string<O: OffsetSizeTrait>(
    array: &dyn Array,
    options: &FormatOptions<'_>,
    is_try: bool,
) -> Result<ArrayRef> {
    let mut builder = GenericStringBuilder::<O>::new();
    let formatter = ArrayFormatter::try_new(array, options)?;
    let nulls = array.logical_nulls();
    let mut buf = String::new();
    for i in 0..array.len() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            builder.append_null();
        } else if is_try {
            buf.clear();
            match formatter.value(i).write(&mut buf) {
                Ok(()) => builder.append_value(&buf),
                Err(_) => builder.append_null(),
            }
        } else {
            formatter.value(i).write(&mut builder)?;
            // tell the builder the row is finished
            builder.append_value("");
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn format_to_string_view(
    array: &dyn Array,
    options: &FormatOptions<'_>,
    is_try: bool,
) -> Result<ArrayRef> {
    let mut builder = StringViewBuilder::with_capacity(array.len());
    let formatter = ArrayFormatter::try_new(array, options)?;
    let nulls = array.logical_nulls();
    // buffer to avoid reallocating on each value
    // TODO: replace with write to builder after https://github.com/apache/arrow-rs/issues/6373
    let mut buffer = String::new();
    for i in 0..array.len() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            builder.append_null();
        } else {
            // write to buffer first and then copy into target array
            buffer.clear();
            match formatter.value(i).write(&mut buffer) {
                Ok(()) => builder.append_value(&buffer),
                Err(_) if is_try => builder.append_null(),
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}
// SPDX-SnippetEnd

pub(crate) fn format_array_to_string(
    array: &dyn Array,
    target_type: &DataType,
    options: &FormatOptions<'_>,
    is_try: bool,
) -> Result<ArrayRef> {
    match target_type {
        DataType::LargeUtf8 => format_to_generic_string::<i64>(array, options, is_try),
        DataType::Utf8View => format_to_string_view(array, options, is_try),
        _ => format_to_generic_string::<i32>(array, options, is_try),
    }
}

fn spark_interval_metadata(field: &Field) -> Result<Option<SparkIntervalMetadata>> {
    field
        .metadata()
        .get(SAIL_SPARK_INTERVAL_METADATA_KEY)
        .map(|value| {
            SparkIntervalMetadata::from_json(value)
                .map_err(|error| DataFusionError::Execution(error.to_string()))
        })
        .transpose()
}

enum SparkIntervalArray<'a> {
    YearMonth(&'a IntervalYearMonthArray),
    DayTime(&'a DurationMicrosecondArray),
}

impl<'a> SparkIntervalArray<'a> {
    fn try_new(array: &'a dyn Array, metadata: SparkIntervalMetadata) -> Result<Self> {
        match metadata {
            SparkIntervalMetadata::YearMonth { .. } => array
                .as_any()
                .downcast_ref::<IntervalYearMonthArray>()
                .map(Self::YearMonth)
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Spark year-month interval metadata requires Interval(YearMonth), got {}",
                        array.data_type()
                    ))
                }),
            SparkIntervalMetadata::DayTime { .. } => array
                .as_any()
                .downcast_ref::<DurationMicrosecondArray>()
                .map(Self::DayTime)
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Spark day-time interval metadata requires Duration(Microsecond), got {}",
                        array.data_type()
                    ))
                }),
        }
    }

    fn is_null(&self, index: usize) -> bool {
        match self {
            Self::YearMonth(array) => array.is_null(index),
            Self::DayTime(array) => array.is_null(index),
        }
    }

    fn format(&self, index: usize, metadata: SparkIntervalMetadata) -> Result<String> {
        match self {
            Self::YearMonth(array) => format_year_month_interval(array.value(index), metadata),
            Self::DayTime(array) => format_day_time_interval(array.value(index), metadata),
        }
    }
}

fn interval_value_to_string<O: OffsetSizeTrait>(
    array: &dyn Array,
    metadata: SparkIntervalMetadata,
) -> Result<ArrayRef> {
    let interval = SparkIntervalArray::try_new(array, metadata)?;
    let mut builder = GenericStringBuilder::<O>::new();
    for index in 0..array.len() {
        if interval.is_null(index) {
            builder.append_null();
        } else {
            builder.append_value(interval.format(index, metadata)?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn interval_value_to_string_view(
    array: &dyn Array,
    metadata: SparkIntervalMetadata,
) -> Result<ArrayRef> {
    let interval = SparkIntervalArray::try_new(array, metadata)?;
    let mut builder = StringViewBuilder::with_capacity(array.len());
    for index in 0..array.len() {
        if interval.is_null(index) {
            builder.append_null();
        } else {
            builder.append_value(interval.format(index, metadata)?);
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn format_year_month_interval(value: i32, metadata: SparkIntervalMetadata) -> Result<String> {
    match metadata {
        SparkIntervalMetadata::YearMonth {
            start_field,
            end_field,
        } => Ok(SparkYearMonthIntervalFormatter(value, start_field, end_field).to_string()),
        SparkIntervalMetadata::DayTime { .. } => {
            exec_err!("year-month interval value has day-time interval metadata")
        }
    }
}

fn format_day_time_interval(value: i64, metadata: SparkIntervalMetadata) -> Result<String> {
    match metadata {
        SparkIntervalMetadata::DayTime {
            start_field,
            end_field,
        } => Ok(SparkDayTimeIntervalFormatter(value, start_field, end_field).to_string()),
        SparkIntervalMetadata::YearMonth { .. } => {
            exec_err!("day-time interval value has year-month interval metadata")
        }
    }
}

#[cfg(test)]
mod tests {
    use sail_common::spec::{IntervalFieldType, IntervalUnit};

    use super::*;

    fn metadata(
        interval_unit: IntervalUnit,
        start_field: IntervalFieldType,
        end_field: IntervalFieldType,
    ) -> Result<SparkIntervalMetadata> {
        SparkIntervalMetadata::try_new(interval_unit, Some(start_field), Some(end_field))
            .map_err(|error| DataFusionError::Execution(error.to_string()))?
            .ok_or_else(|| {
                DataFusionError::Execution("qualified interval metadata is required".to_string())
            })
    }

    #[test]
    fn test_year_month_interval_string() -> Result<()> {
        assert_eq!(
            format_year_month_interval(
                24,
                metadata(
                    IntervalUnit::YearMonth,
                    IntervalFieldType::Year,
                    IntervalFieldType::Year,
                )?,
            )?,
            "INTERVAL '2' YEAR"
        );
        assert_eq!(
            format_year_month_interval(
                -14,
                metadata(
                    IntervalUnit::YearMonth,
                    IntervalFieldType::Month,
                    IntervalFieldType::Month,
                )?,
            )?,
            "INTERVAL '-14' MONTH"
        );
        assert_eq!(
            format_year_month_interval(
                27,
                metadata(
                    IntervalUnit::YearMonth,
                    IntervalFieldType::Year,
                    IntervalFieldType::Month,
                )?,
            )?,
            "INTERVAL '2-3' YEAR TO MONTH"
        );
        Ok(())
    }

    #[test]
    fn test_day_time_interval_string() -> Result<()> {
        let cases = [
            (
                2 * 86_400_000_000,
                IntervalFieldType::Day,
                IntervalFieldType::Day,
                "INTERVAL '2' DAY",
            ),
            (
                (2 * 24 + 3) * 3_600_000_000,
                IntervalFieldType::Day,
                IntervalFieldType::Hour,
                "INTERVAL '2 03' DAY TO HOUR",
            ),
            (
                ((2 * 24 + 3) * 60 + 4) * 60_000_000,
                IntervalFieldType::Day,
                IntervalFieldType::Minute,
                "INTERVAL '2 03:04' DAY TO MINUTE",
            ),
            (
                (((2 * 24 + 3) * 60 + 4) * 60 + 5) * 1_000_000 + 6_007,
                IntervalFieldType::Day,
                IntervalFieldType::Second,
                "INTERVAL '2 03:04:05.006007' DAY TO SECOND",
            ),
            (
                27 * 3_600_000_000,
                IntervalFieldType::Hour,
                IntervalFieldType::Hour,
                "INTERVAL '27' HOUR",
            ),
            (
                (27 * 60 + 4) * 60_000_000,
                IntervalFieldType::Hour,
                IntervalFieldType::Minute,
                "INTERVAL '27:04' HOUR TO MINUTE",
            ),
            (
                ((27 * 60 + 4) * 60 + 5) * 1_000_000 + 6_007,
                IntervalFieldType::Hour,
                IntervalFieldType::Second,
                "INTERVAL '27:04:05.006007' HOUR TO SECOND",
            ),
            (
                64 * 60_000_000,
                IntervalFieldType::Minute,
                IntervalFieldType::Minute,
                "INTERVAL '64' MINUTE",
            ),
            (
                (64 * 60 + 5) * 1_000_000 + 6_007,
                IntervalFieldType::Minute,
                IntervalFieldType::Second,
                "INTERVAL '64:05.006007' MINUTE TO SECOND",
            ),
            (
                -(65 * 1_000_000 + 6_007),
                IntervalFieldType::Second,
                IntervalFieldType::Second,
                "INTERVAL '-65.006007' SECOND",
            ),
        ];

        for (value, start, end, expected) in cases {
            assert_eq!(
                format_day_time_interval(value, metadata(IntervalUnit::DayTime, start, end)?)?,
                expected
            );
        }
        Ok(())
    }
}
