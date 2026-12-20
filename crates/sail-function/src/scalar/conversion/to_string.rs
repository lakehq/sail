// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, GenericStringBuilder, OffsetSizeTrait, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_expr::ScalarFunctionArgs;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::data_type::unpacked_values_nullable;
use sail_common_datafusion::display::{ArrayFormatter, FormatOptions};
use sail_common_datafusion::utils::items::ItemTaker;

pub(crate) fn logical_values_nullable(data_type: &DataType) -> bool {
    if unpacked_values_nullable(data_type) {
        return true;
    }
    match data_type {
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| f.is_nullable() || logical_values_nullable(f.data_type())),
        _ => false,
    }
}

pub(crate) fn format_array_to_string_type(
    array: &ArrayRef,
    field: &Field,
    target_type: &DataType,
    timezone: Option<&str>,
) -> Result<ArrayRef> {
    let options = FormatOptions::default()
        .with_null("null")
        .with_timezone(timezone);
    match target_type {
        DataType::Utf8 => value_to_string::<i32>(array.as_ref(), &options, field),
        DataType::LargeUtf8 => value_to_string::<i64>(array.as_ref(), &options, field),
        DataType::Utf8View => value_to_string_view(array.as_ref(), &options, field),
        other => exec_err!("expected string target type, got {other}"),
    }
}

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
                let nullable = arg.is_nullable() || logical_values_nullable(arg.data_type());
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
                let is_scalar = matches!(args.first(), Some(ColumnarValue::Scalar(_)));
                let args = ColumnarValue::values_to_arrays(&args)?;
                let arg = args.one()?;
                let options = self.options.clone().with_timezone(self.timezone.as_deref());
                let array = $func(&arg, &options, &arg_field)?;
                if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &array, 0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(array))
                }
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
    array: &dyn Array,
    options: &FormatOptions<'_>,
    field: &Field,
) -> Result<ArrayRef> {
    let mut builder = GenericStringBuilder::<O>::new();
    let options = options.clone().with_field(Some(field));
    let formatter = ArrayFormatter::try_new(array, &options)?;
    let nulls = array.logical_nulls();
    for i in 0..array.len() {
        match nulls.as_ref().is_some_and(|x| x.is_null(i)) {
            true => builder.append_null(),
            false => {
                formatter.value(i).write(&mut builder)?;
                // tell the builder the row is finished
                builder.append_value("");
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn value_to_string_view(
    array: &dyn Array,
    options: &FormatOptions<'_>,
    field: &Field,
) -> Result<ArrayRef> {
    let mut builder = StringViewBuilder::with_capacity(array.len());
    let options = options.clone().with_field(Some(field));
    let formatter = ArrayFormatter::try_new(array, &options)?;
    let nulls = array.logical_nulls();
    // buffer to avoid reallocating on each value
    // TODO: replace with write to builder after https://github.com/apache/arrow-rs/issues/6373
    let mut buffer = String::new();
    for i in 0..array.len() {
        match nulls.as_ref().is_some_and(|x| x.is_null(i)) {
            true => builder.append_null(),
            false => {
                // write to buffer first and then copy into target array
                buffer.clear();
                formatter.value(i).write(&mut buffer)?;
                builder.append_value(&buffer)
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}
// SPDX-SnippetEnd
