// SPDX-License-Identifier: Apache-2.0

//! Spark-compatible `concat_ws` function that handles arrays and all Arrow string/list/encoding types.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericListArray, GenericListViewArray,
    LargeStringArray, StringArray, StringBuilder, StringViewArray, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::StringColumnAccessor;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ConcatWs {
    signature: Signature,
}

impl Default for ConcatWs {
    fn default() -> Self {
        Self::new()
    }
}

impl ConcatWs {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn coerce_list_element_field(field: &FieldRef, parent_arg_type: &DataType) -> Result<FieldRef> {
    let elem_leaf = unwrap_dictionary_and_ree(field.data_type());
    let target_elem_dt = match elem_leaf {
        DataType::Null => DataType::Null,
        DataType::Utf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeUtf8 => DataType::LargeUtf8,
        DataType::FixedSizeBinary(_)
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => DataType::Binary,
        other if other.is_nested() => {
            return Err(unsupported_data_type_exec_err(
                "concat_ws",
                "STRING or ARRAY<STRING>",
                parent_arg_type,
            ));
        }
        _ => DataType::Utf8,
    };
    let nullable = field.is_nullable() || unpacked_values_nullable(field.data_type());
    Ok(Arc::new(Field::new(field.name(), target_elem_dt, nullable)))
}

impl ScalarUDFImpl for ConcatWs {
    fn name(&self) -> &str {
        "spark_concat_ws"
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
            .first()
            .is_none_or(|sep| sep.is_nullable() || unpacked_values_nullable(sep.data_type()));
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, nullable)))
    }

    fn simplify(&self, args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if matches!(args.first(), Some(Expr::Literal(scalar, _)) if scalar.is_null()) {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                ScalarValue::Utf8(None),
                None,
            )));
        }

        let args: Vec<Expr> = args
            .into_iter()
            .enumerate()
            .filter(|(i, arg)| {
                *i == 0 || !matches!(arg, Expr::Literal(scalar, _) if scalar.is_null())
            })
            .map(|(_, arg)| arg)
            .collect();

        if matches!(args.as_slice(), [Expr::Literal(_, _)]) {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                ScalarValue::Utf8(Some(String::new())),
                None,
            )));
        }

        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(concat_ws_inner, vec![])(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return Err(invalid_arg_count_exec_err("concat_ws", (1, i32::MAX), 0));
        }
        arg_types
            .iter()
            .enumerate()
            .map(|(idx, arg_type)| {
                let leaf = unwrap_dictionary_and_ree(arg_type);
                if idx == 0 {
                    // Separator must be scalar/atomic (not an array/struct/map/union).
                    return match leaf {
                        DataType::Null => Ok(DataType::Null),
                        DataType::Utf8 | DataType::Utf8View => Ok(DataType::Utf8),
                        DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
                        DataType::FixedSizeBinary(_) => Ok(DataType::Binary),
                        other if other.is_nested() => Err(unsupported_data_type_exec_err(
                            "concat_ws",
                            "STRING",
                            arg_type,
                        )),
                        _ => Ok(DataType::Utf8),
                    };
                }
                match leaf {
                    DataType::Null => Ok(DataType::Null),
                    DataType::Utf8 | DataType::Utf8View => Ok(DataType::Utf8),
                    DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
                    DataType::FixedSizeBinary(_) => Ok(DataType::Binary),
                    DataType::List(field)
                    | DataType::ListView(field)
                    | DataType::FixedSizeList(field, _) => {
                        Ok(DataType::List(coerce_list_element_field(field, arg_type)?))
                    }
                    DataType::LargeList(field) | DataType::LargeListView(field) => Ok(
                        DataType::LargeList(coerce_list_element_field(field, arg_type)?),
                    ),
                    other if other.is_nested() => Err(unsupported_data_type_exec_err(
                        "concat_ws",
                        "STRING or ARRAY<STRING>",
                        arg_type,
                    )),
                    _ => Ok(DataType::Utf8),
                }
            })
            .collect()
    }
}

fn concat_ws_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [separator_arg, value_args @ ..] = args else {
        return Err(invalid_arg_count_exec_err(
            "concat_ws",
            (1, i32::MAX),
            args.len(),
        ));
    };
    let num_rows = separator_arg.len();

    if unwrap_dictionary_and_ree(separator_arg.data_type()) == &DataType::Null {
        return Ok(new_null_array(&DataType::Utf8, num_rows));
    }

    let separator = StrCol::try_new(separator_arg)?;
    let values = value_args
        .iter()
        .map(ConcatArg::try_new)
        .collect::<Result<Vec<_>>>()?;

    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut row_buf = String::new();

    for row in 0..num_rows {
        if separator.is_null(row) {
            builder.append_null();
            continue;
        }
        let sep = separator.value(row);
        row_buf.clear();
        let mut first = true;
        for arg in &values {
            arg.write_row(row, sep, &mut row_buf, &mut first)?;
        }
        builder.append_value(&row_buf);
    }

    Ok(Arc::new(builder.finish()))
}

enum StrCol<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    OwnedUtf8(StringArray),
    Accessor(StringColumnAccessor<'a>),
}

impl<'a> StrCol<'a> {
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        match arr.data_type() {
            DataType::Utf8 => {
                Ok(Self::Utf8(arr.as_string_opt::<i32>().ok_or_else(|| {
                    exec_datafusion_err!("expected Utf8 array")
                })?))
            }
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(
                arr.as_string_opt::<i64>()
                    .ok_or_else(|| exec_datafusion_err!("expected LargeUtf8 array"))?,
            )),
            DataType::Utf8View => Ok(Self::Utf8View(
                arr.as_string_view_opt()
                    .ok_or_else(|| exec_datafusion_err!("expected Utf8View array"))?,
            )),
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
                if unwrap_dictionary_and_ree(arr.data_type()).is_string() =>
            {
                Ok(Self::Accessor(StringColumnAccessor::try_new(arr.as_ref())?))
            }
            dt if matches!(
                unwrap_dictionary_and_ree(dt),
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            ) =>
            {
                let bin = if matches!(unwrap_dictionary_and_ree(dt), DataType::FixedSizeBinary(_))
                    || unwrap_dictionary_and_ree(dt) != dt
                {
                    cast(arr.as_ref(), &DataType::Binary)?
                } else {
                    Arc::clone(arr)
                };
                let utf8 = cast(bin.as_ref(), &DataType::Utf8)?;
                let owned = utf8
                    .as_string_opt::<i32>()
                    .ok_or_else(|| exec_datafusion_err!("expected Utf8 array from Binary cast"))?
                    .clone();
                Ok(Self::OwnedUtf8(owned))
            }
            other => Err(unsupported_data_type_exec_err("concat_ws", "STRING", other)),
        }
    }

    fn value(&self, row: usize) -> &str {
        match self {
            Self::Utf8(a) => a.value(row),
            Self::LargeUtf8(a) => a.value(row),
            Self::Utf8View(a) => a.value(row),
            Self::OwnedUtf8(a) => a.value(row),
            Self::Accessor(a) => a.value_at(row).unwrap_or(""),
        }
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Utf8(a) => a.is_null(row),
            Self::LargeUtf8(a) => a.is_null(row),
            Self::Utf8View(a) => a.is_null(row),
            Self::OwnedUtf8(a) => a.is_null(row),
            Self::Accessor(a) => a.is_null_at(row),
        }
    }
}

enum ConcatArg<'a> {
    Null,
    Str(StrCol<'a>),
    List(&'a GenericListArray<i32>),
    LargeList(&'a GenericListArray<i64>),
    FixedSizeList(&'a FixedSizeListArray),
    ListView(&'a GenericListViewArray<i32>),
    LargeListView(&'a GenericListViewArray<i64>),
    Unpacked(ArrayRef),
}

impl<'a> ConcatArg<'a> {
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        match arr.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Ok(Self::Str(StrCol::try_new(arr)?)),
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => {
                let leaf = unwrap_dictionary_and_ree(arr.data_type()).clone();
                if leaf.is_string() {
                    Ok(Self::Str(StrCol::try_new(arr)?))
                } else if leaf == DataType::Null {
                    Ok(Self::Null)
                } else {
                    Ok(Self::Unpacked(cast(arr.as_ref(), &leaf)?))
                }
            }
            DataType::List(_) => {
                Ok(Self::List(arr.as_list_opt::<i32>().ok_or_else(|| {
                    exec_datafusion_err!("expected ListArray")
                })?))
            }
            DataType::LargeList(_) => Ok(Self::LargeList(
                arr.as_list_opt::<i64>()
                    .ok_or_else(|| exec_datafusion_err!("expected LargeListArray"))?,
            )),
            DataType::FixedSizeList(_, _) => Ok(Self::FixedSizeList(
                arr.as_fixed_size_list_opt()
                    .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?,
            )),
            DataType::ListView(_) => Ok(Self::ListView(
                arr.as_list_view_opt::<i32>()
                    .ok_or_else(|| exec_datafusion_err!("expected ListViewArray"))?,
            )),
            DataType::LargeListView(_) => Ok(Self::LargeListView(
                arr.as_list_view_opt::<i64>()
                    .ok_or_else(|| exec_datafusion_err!("expected LargeListViewArray"))?,
            )),
            other => Err(unsupported_data_type_exec_err(
                "concat_ws",
                "STRING or ARRAY<STRING>",
                other,
            )),
        }
    }

    fn write_row(&self, row: usize, sep: &str, buf: &mut String, first: &mut bool) -> Result<()> {
        match self {
            Self::Null => {}
            Self::Str(col) => {
                if !col.is_null(row) {
                    push_part(buf, col.value(row), sep, first);
                }
            }
            Self::List(list) => {
                if !list.is_null(row) {
                    write_element_slice(&list.value(row), sep, buf, first)?;
                }
            }
            Self::LargeList(list) => {
                if !list.is_null(row) {
                    write_element_slice(&list.value(row), sep, buf, first)?;
                }
            }
            Self::FixedSizeList(fsl) => {
                if !fsl.is_null(row) {
                    write_element_slice(&fsl.value(row), sep, buf, first)?;
                }
            }
            Self::ListView(lv) => {
                if !lv.is_null(row) {
                    write_element_slice(&lv.value(row), sep, buf, first)?;
                }
            }
            Self::LargeListView(lv) => {
                if !lv.is_null(row) {
                    write_element_slice(&lv.value(row), sep, buf, first)?;
                }
            }
            Self::Unpacked(unpacked) => {
                let delegated = ConcatArg::try_new(unpacked)?;
                delegated.write_row(row, sep, buf, first)?;
            }
        }
        Ok(())
    }
}

fn write_element_slice(
    elements: &ArrayRef,
    sep: &str,
    buf: &mut String,
    first: &mut bool,
) -> Result<()> {
    if elements.is_empty() || unwrap_dictionary_and_ree(elements.data_type()) == &DataType::Null {
        return Ok(());
    }
    let len = elements.len();
    let cols = StrCol::try_new(elements)?;
    for i in 0..len {
        if !cols.is_null(i) {
            push_part(buf, cols.value(i), sep, first);
        }
    }
    Ok(())
}

fn push_part(buf: &mut String, part: &str, sep: &str, first: &mut bool) {
    if !*first {
        buf.push_str(sep);
    }
    *first = false;
    buf.push_str(part);
}
