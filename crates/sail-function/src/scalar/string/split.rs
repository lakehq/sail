// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, GenericStringArray, Int32Array, ListArray, ListBuilder, OffsetSizeTrait,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};
use datafusion_functions::utils::make_scalar_function;
use regex::Regex;

use crate::error::{generic_exec_err, generic_internal_err, unsupported_data_types_exec_err};
use crate::scalar::string::utils::memo::StrMemo;
use crate::utils::nested::opt_downcast_arg;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Split {
    signature: Signature,
}

impl Default for Split {
    fn default() -> Self {
        Self::new()
    }
}
impl Split {
    pub const NAME: &'static str = "split";
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Split {
    fn name(&self) -> &str {
        Self::NAME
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
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, false))),
            nullable,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let err = || {
            Err(unsupported_data_types_exec_err(
                Self::NAME,
                "Expected (STRING, STRING) or (STRING, STRING, INT). Adjust the value to match the syntax, or change its target type. Use try_cast to handle malformed input and return NULL instead",
                arg_types,
            ))
        };

        let mut res_types = vec![];
        for i in 0..=1 {
            res_types.push(match arg_types.get(i) {
                Some(DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => {
                    Ok(arg_types[i].clone())
                }
                Some(DataType::Null) => Ok(DataType::Utf8),
                _ => err(),
            });
        }
        if arg_types.len() == 3 {
            res_types.push(if arg_types[2].is_null() || arg_types[2].is_integer() {
                Ok(DataType::Int32)
            } else {
                err()
            });
        }
        res_types.into_iter().collect::<Result<Vec<_>>>()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(ScalarValue::Int32(Some(-1))));
        }
        make_scalar_function(
            spark_split_inner,
            vec![Hint::Pad, Hint::AcceptsSingular, Hint::AcceptsSingular],
        )(&args)
    }
}

fn spark_split_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    match (args[0].data_type(), args[1].data_type()) {
        (DataType::LargeUtf8, DataType::LargeUtf8) => spark_split_inner_downcast::<i64, i64>(args),
        (_, DataType::LargeUtf8) => spark_split_inner_downcast::<i32, i64>(args),
        (DataType::LargeUtf8, _) => spark_split_inner_downcast::<i64, i32>(args),
        _ => spark_split_inner_downcast::<i32, i32>(args),
    }
}

fn spark_split_inner_downcast<FirstOffset, SecondOffset>(args: &[ArrayRef]) -> Result<ArrayRef>
where
    FirstOffset: OffsetSizeTrait,
    SecondOffset: OffsetSizeTrait,
{
    let [values_arr, format_arr, limit_arr] = take_function_args(Split::NAME, args)?;
    let values: Arc<Option<&GenericStringArray<FirstOffset>>> = Arc::new(
        values_arr
            .as_any()
            .downcast_ref::<GenericStringArray<FirstOffset>>(),
    );
    let format: Arc<Option<&GenericStringArray<SecondOffset>>> = Arc::new(
        format_arr
            .as_any()
            .downcast_ref::<GenericStringArray<SecondOffset>>(),
    );
    let limit = opt_downcast_arg!(limit_arr, Int32Array);

    match (values.as_ref(), format.as_ref(), limit.as_ref()) {
        (Some(values), Some(format), Some(limit)) => {
            let format_scalar_opt = (format.len() == 1 && format.is_valid(0))
                .then(|| parse_regex(format.value(0)))
                .transpose()?;
            let limit_scalar_opt = (limit.len() == 1 && limit.is_valid(0)).then(|| limit.value(0));
            let is_format_null = format.len() == 1 && format.is_null(0);
            let is_limit_null = limit.len() == 1 && limit.is_null(0);

            let mut builder = ListBuilder::new(StringBuilder::new())
                .with_field(Arc::new(Field::new_list_field(DataType::Utf8, false)));
            // Compile each distinct column pattern once per batch, not per row.
            let mut regex_memo = StrMemo::new();
            for i in 0..args[0].len() {
                if is_format_null
                    || is_limit_null
                    || values.is_null(i)
                    || format.is_null(i)
                    || limit.is_null(i)
                {
                    builder.append_null();
                } else {
                    let format_regex = regex_memo.resolve(
                        format_scalar_opt.as_ref(),
                        || format.value(i),
                        parse_regex,
                    )?;
                    let limit = limit_scalar_opt.unwrap_or_else(|| limit.value(i));

                    let values_format: Vec<Option<String>> =
                        split_to_array(values.value(i), format_regex, limit)?;
                    builder.append_value(values_format);
                }
            }
            let array: ListArray = builder.finish();
            Ok(Arc::new(array))
        }
        _ => Err(generic_internal_err(
            Split::NAME,
            "Could not downcast arguments to arrow arrays",
        )),
    }
}

pub fn parse_regex(format: &str) -> Result<Regex> {
    Regex::new(format).map_err(|_| generic_exec_err(Split::NAME, "Invalid regex"))
}

/// Split `value` with the semantics of `java.util.regex.Pattern.split`, which Spark uses.
///
/// Unlike [`Regex::split`], an empty match at the start of the string is ignored,
/// and an empty match can directly follow a non-empty one.
/// An empty pattern splits the string into characters.
pub fn split_to_array(value: &str, format: &Regex, limit: i32) -> Result<Vec<Option<String>>> {
    let mut limit = usize::try_from(limit).unwrap_or(0);
    if format.as_str().is_empty() {
        let num_chars = value.chars().count();
        if limit == 0 || limit > num_chars {
            limit = num_chars;
        }
    }

    let mut parts = vec![];
    let mut part_start = 0;
    let mut search_start = 0;
    while limit == 0 || parts.len() + 1 < limit {
        let Some(m) = format.find_at(value, search_start) else {
            break;
        };
        if m.end() > 0 {
            parts.push(Some(value[part_start..m.start()].to_string()));
            part_start = m.end();
        }
        search_start = m.end();
        if m.is_empty() {
            let Some(c) = value[m.end()..].chars().next() else {
                break;
            };
            search_start += c.len_utf8();
        }
    }
    parts.push(Some(value[part_start..].to_string()));
    Ok(parts)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{Int32Array, ListArray, StringArray};

    use super::*;

    /// A delimiter supplied as a column selects the split pattern per row;
    /// null inputs yield null outputs.
    #[test]
    fn split_with_column_pattern() -> Result<()> {
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a-b-c"),
            Some("a:b"),
            None,
            Some("x-y"),
        ]));
        let formats: ArrayRef = Arc::new(StringArray::from(vec![
            Some("-"),
            Some(":"),
            Some("-"),
            Some("-"),
        ]));
        let limits: ArrayRef = Arc::new(Int32Array::from(vec![-1, -1, -1, -1]));
        let output = spark_split_inner(&[values, formats, limits])?;
        let output = output
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("list output");
        assert_eq!(output.len(), 4);
        let first = output.value(0);
        let first = first
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (first.len(), first.value(0), first.value(1), first.value(2)),
            (3, "a", "b", "c")
        );
        let second = output.value(1);
        let second = second
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (second.len(), second.value(0), second.value(1)),
            (2, "a", "b")
        );
        assert!(output.is_null(2));
        // Row 3 reuses "-" after row 0 compiled it: the memoized regex must
        // split exactly as a fresh compile would.
        let fourth = output.value(3);
        let fourth = fourth
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string parts");
        assert_eq!(
            (fourth.len(), fourth.value(0), fourth.value(1)),
            (2, "x", "y")
        );
        Ok(())
    }
}
