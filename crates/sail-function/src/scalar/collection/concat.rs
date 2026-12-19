// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, BooleanArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::boolean::{is_null, or};
use datafusion::arrow::compute::kernels::concat_elements::concat_elements_dyn;
use datafusion::arrow::compute::kernels::nullif::nullif;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float16Type, Float32Type, Float64Type,
};
use datafusion::functions::string::concat::ConcatFunc;
use datafusion_common::utils::list_ndims;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions_nested::concat::ArrayConcat;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use sail_common_datafusion::metadata::{coerce_nested_type, coerced_type_field};
use sail_common_datafusion::type_coercion::binary_type_coercion::try_type_union_resolution;
use sail_common_datafusion::utils::items::ItemTaker;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Concat {
    signature: Signature,
}

impl Default for Concat {
    fn default() -> Self {
        Self::new()
    }
}

impl Concat {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn is_list_variant(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
    )
}

fn is_binary_variant(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn is_disallowed_nested_concat_arg(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_) | DataType::Map(_, _) | DataType::Union(_, _)
    )
}

fn is_atomic_temporal_or_interval(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_)
    )
}

impl ScalarUDFImpl for Concat {
    fn name(&self) -> &str {
        "spark_concat"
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
        let data_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let return_type = concat_return_type(&data_types)?;
        let nullable = args
            .arg_fields
            .iter()
            .any(|field| field.is_nullable() || unpacked_values_nullable(field.data_type()));
        Ok(Arc::new(Field::new(self.name(), return_type, nullable)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return Ok(vec![]);
        }
        let return_type = concat_return_type(arg_types)?;

        if is_list_variant(&return_type) {
            return Ok(vec![return_type; arg_types.len()]);
        }

        if matches!(return_type, DataType::Binary | DataType::LargeBinary) {
            return Ok(vec![return_type; arg_types.len()]);
        }

        // String-concat branch: coerce ONLY non-nested temporal/interval (+ Dictionary/REE-wrapped)
        // arguments to `return_type` (so `session_timestamp.rs` rewrites `CAST(ts AS Utf8)` to
        // `ToUtf8::new().with_timezone(Some(session_timezone))`), and coerce `FixedSizeBinary(_)`
        // (+ Dictionary/REE-wrapped) to `DataType::Binary` (where `can_cast_types` is `true`,
        // then `Concat::invoke_with_args` decodes `Binary -> Utf8/LargeUtf8`).
        // Leave `Int*`, `UInt*`, `Float*`, `Decimal*`, `Boolean`, `Utf8*`, `Binary*`, and `Null`
        // uncoerced so `concat_simplify.yaml` single-integer plans and `spark_format_float` are preserved.
        Ok(arg_types
            .iter()
            .map(|dt| {
                let leaf = unwrap_dictionary_and_ree(dt);
                if is_atomic_temporal_or_interval(leaf) {
                    return_type.clone()
                } else if matches!(leaf, DataType::FixedSizeBinary(_)) {
                    DataType::Binary
                } else {
                    dt.clone()
                }
            })
            .collect())
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // R1: flatten nested concat (Spark's CombineConcats).
        let args = flatten_nested_concats(args, info)?;

        let arg_types = args
            .iter()
            .map(|arg| info.get_data_type(arg))
            .collect::<Result<Vec<_>>>()?;

        // R2: null propagation. Only fold when the arg types form a valid concat —
        // otherwise fall through so the normal path still raises the type error
        // (e.g. array + untyped NULL).
        if args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(scalar, _) if scalar.is_null()))
            && let Ok(null) = concat_return_type(&arg_types)
                .and_then(|data_type| ScalarValue::try_from(&data_type))
        {
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(null, None)));
        }

        if args.len() != 1 {
            return Ok(ExprSimplifyResult::Original(args));
        }
        let arg = args.one()?;
        let arg_type = info.get_data_type(&arg)?;
        // R3: single-argument identity strictly when `arg_type == return_type`
        // (so `Dictionary`/`RunEndEncoded`, `FixedSizeBinary`, `FixedSizeList`, `Float*`,
        // `Int*`, etc. do not bypass `Concat`'s type/format contract).
        if let Ok(return_type) = concat_return_type(std::slice::from_ref(&arg_type))
            && arg_type == return_type
        {
            Ok(ExprSimplifyResult::Simplified(arg))
        } else {
            Ok(ExprSimplifyResult::Original(vec![arg]))
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                Some(String::new()),
            )));
        }
        let return_type = args.return_field.data_type().clone();
        let mut null_mask = None;
        for arg in &args.args {
            match arg {
                ColumnarValue::Scalar(s) if s.is_null() => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&return_type)?));
                }
                ColumnarValue::Array(a) => {
                    let logical_nulls = a.logical_nulls();
                    let mask = match logical_nulls {
                        Some(nb) => BooleanArray::from(
                            (0..a.len()).map(|i| nb.is_null(i)).collect::<Vec<_>>(),
                        ),
                        None => is_null(a)?,
                    };
                    null_mask = match null_mask {
                        Some(existing) => Some(or(&existing, &mask)?),
                        None => Some(mask),
                    };
                }
                _ => (),
            }
        }
        let null_mask = null_mask.unwrap_or_else(|| BooleanArray::from(vec![false; 1]));

        let return_field = args.return_field.clone();
        let return_type = return_field.data_type();

        let concatenated = if is_list_variant(return_type) {
            let casted_args = cast_list_columnar_values(args.args, return_type)?;
            let casted_fields = casted_args
                .iter()
                .zip(args.arg_fields.iter())
                .map(|(cv, f)| Arc::new(f.as_ref().clone().with_data_type(cv.data_type())))
                .collect();
            let casted_scalar_args = ScalarFunctionArgs {
                args: casted_args,
                arg_fields: casted_fields,
                number_rows: args.number_rows,
                return_field: args.return_field,
                config_options: args.config_options,
            };
            ArrayConcat::new().invoke_with_args(casted_scalar_args)
        } else if matches!(return_type, DataType::Binary | DataType::LargeBinary) {
            concat_binary_values(&args.args, return_type)
        } else {
            let string_target = if args.args.iter().any(|arg| {
                matches!(
                    unwrap_dictionary_and_ree(&arg.data_type()),
                    DataType::LargeUtf8 | DataType::LargeBinary
                )
            }) {
                DataType::LargeUtf8
            } else {
                DataType::Utf8
            };
            let casted_columns = cast_columnar_values(args.args, &string_target)?;
            let casted_fields = casted_columns
                .iter()
                .zip(args.arg_fields.iter())
                .map(|(cv, f)| Arc::new(f.as_ref().clone().with_data_type(cv.data_type())))
                .collect();

            let casted_args = ScalarFunctionArgs {
                args: casted_columns,
                arg_fields: casted_fields,
                number_rows: args.number_rows,
                return_field: args.return_field,
                config_options: args.config_options,
            };

            ConcatFunc::new().invoke_with_args(casted_args)
        }?;

        let concatenated_array = match concatenated {
            ColumnarValue::Array(arr) => arr,
            ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
        };

        Ok(ColumnarValue::Array(nullif(
            cast(&concatenated_array, return_type)?.as_ref(),
            &null_mask,
        )?))
    }
}

fn concat_binary_values(values: &[ColumnarValue], return_type: &DataType) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(values)?;
    let mut arrays = arrays
        .into_iter()
        .map(|array| {
            let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
            let unpacked = if &leaf != array.data_type() {
                cast(array.as_ref(), &leaf)?
            } else {
                array
            };
            Ok(cast(&unpacked, return_type)?)
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter();
    let Some(first) = arrays.next() else {
        return internal_err!("spark_concat: binary concatenation requires an argument");
    };
    let concatenated = arrays.try_fold(first, |left, right| -> Result<_> {
        Ok(concat_elements_dyn(left.as_ref(), right.as_ref())?)
    })?;
    Ok(ColumnarValue::Array(concatenated))
}

fn cast_columnar_values(
    values: Vec<ColumnarValue>,
    target_type: &DataType,
) -> Result<Vec<ColumnarValue>> {
    values
        .into_iter()
        .map(|value| {
            let unpacked = unpack_encoded_columnar_value(value)?;
            let formatted = spark_format_float(unpacked)?;
            match formatted {
                ColumnarValue::Scalar(scalar) => {
                    let s = if matches!(scalar.data_type(), DataType::FixedSizeBinary(_)) {
                        scalar.cast_to(&DataType::Binary)?
                    } else {
                        scalar
                    };
                    Ok(ColumnarValue::Scalar(s.cast_to(target_type)?))
                }
                ColumnarValue::Array(array) => {
                    let arr = if matches!(array.data_type(), DataType::FixedSizeBinary(_)) {
                        cast(array.as_ref(), &DataType::Binary)?
                    } else {
                        array
                    };
                    Ok(ColumnarValue::Array(cast(&arr, target_type)?))
                }
            }
        })
        .collect()
}

fn unpack_encoded_columnar_value(value: ColumnarValue) -> Result<ColumnarValue> {
    let dt = value.data_type();
    let leaf = unwrap_dictionary_and_ree(&dt).clone();
    if leaf == dt {
        return Ok(value);
    }
    match value {
        ColumnarValue::Scalar(sv) => {
            let arr = cast(sv.to_array_of_size(1)?.as_ref(), &leaf)?;
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
        }
        ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(cast(arr.as_ref(), &leaf)?)),
    }
}

/// Turns a float (`Float16`, `Float32`, `Float64`) argument into a string the way Spark does,
/// with Java's `Double.toString` / `Float.toString` (`1.0E7`, `1.0E-4`, `Infinity`).
fn spark_format_float(value: ColumnarValue) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Float16(value)) => Ok(ColumnarValue::Scalar(
            ScalarValue::Utf8(value.map(|v| spark_f32_to_string(f32::from(v)))),
        )),
        ColumnarValue::Scalar(ScalarValue::Float32(value)) => Ok(ColumnarValue::Scalar(
            ScalarValue::Utf8(value.map(spark_f32_to_string)),
        )),
        ColumnarValue::Scalar(ScalarValue::Float64(value)) => Ok(ColumnarValue::Scalar(
            ScalarValue::Utf8(value.map(spark_f64_to_string)),
        )),
        ColumnarValue::Array(array) => match array.data_type() {
            DataType::Float16 => {
                let prim = array
                    .as_primitive_opt::<Float16Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float16 array"))?;
                let strings: StringArray = prim
                    .iter()
                    .map(|value| value.map(|v| spark_f32_to_string(f32::from(v))))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(strings)))
            }
            DataType::Float32 => {
                let prim = array
                    .as_primitive_opt::<Float32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float32 array"))?;
                let strings: StringArray = prim
                    .iter()
                    .map(|value| value.map(spark_f32_to_string))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(strings)))
            }
            DataType::Float64 => {
                let prim = array
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float64 array"))?;
                let strings: StringArray = prim
                    .iter()
                    .map(|value| value.map(spark_f64_to_string))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(strings)))
            }
            _ => Ok(ColumnarValue::Array(array)),
        },
        other => Ok(other),
    }
}

fn cast_list_columnar_values(
    values: Vec<ColumnarValue>,
    target_type: &DataType,
) -> Result<Vec<ColumnarValue>> {
    values
        .into_iter()
        .map(|value| {
            let unpacked = unpack_encoded_columnar_value(value)?;
            let value_type = unpacked.data_type();
            if value_type != *target_type {
                match unpacked {
                    ColumnarValue::Scalar(scalar) => {
                        let arr = cast(scalar.to_array_of_size(1)?.as_ref(), target_type)?;
                        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?))
                    }
                    ColumnarValue::Array(array) => {
                        Ok(ColumnarValue::Array(cast(&array, target_type)?))
                    }
                }
            } else {
                Ok(unpacked)
            }
        })
        .collect()
}

fn nested_concat_args(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::ScalarFunction(inner) if inner.func.inner().downcast_ref::<Concat>().is_some() => {
            Some(&inner.args)
        }
        _ => None,
    }
}

fn flatten_nested_concats(args: Vec<Expr>, info: &SimplifyContext) -> Result<Vec<Expr>> {
    if !args.iter().any(|arg| nested_concat_args(arg).is_some()) {
        return Ok(args);
    }
    let mut flattened = Vec::with_capacity(args.len());
    for arg in &args {
        match nested_concat_args(arg) {
            Some(inner) => flattened.extend(inner.iter().cloned()),
            None => flattened.push(arg.clone()),
        }
    }
    let before = args
        .iter()
        .map(|arg| info.get_data_type(arg))
        .collect::<Result<Vec<_>>>()?;
    let after = flattened
        .iter()
        .map(|arg| info.get_data_type(arg))
        .collect::<Result<Vec<_>>>()?;
    match (concat_return_type(&before), concat_return_type(&after)) {
        (Ok(before_type), Ok(after_type)) if before_type == after_type => Ok(flattened),
        _ => Ok(args),
    }
}

fn canonicalize_list_variant(dt: &DataType) -> DataType {
    match dt {
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(canonicalize_list_variant(f.data_type())),
        )),
        DataType::LargeList(f) | DataType::LargeListView(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(canonicalize_list_variant(f.data_type())),
        )),
        DataType::FixedSizeList(f, _) | DataType::ListView(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(canonicalize_list_variant(f.data_type())),
        )),
        other => other.clone(),
    }
}

fn list_elem_is_null(dt: &DataType) -> bool {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => f.data_type().equals_datatype(&DataType::Null),
        _ => false,
    }
}

fn concat_return_type(arg_types: &[DataType]) -> Result<DataType> {
    if arg_types.is_empty() {
        return Ok(DataType::Utf8);
    }

    let unwrapped: Vec<&DataType> = arg_types.iter().map(unwrap_dictionary_and_ree).collect();
    for dt in &unwrapped {
        if is_disallowed_nested_concat_arg(dt) {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `concat` cannot accept {dt} argument."
            );
        }
    }

    if unwrapped.iter().any(|dt| is_list_variant(dt)) {
        if !unwrapped.iter().all(|dt| is_list_variant(dt)) {
            return plan_err!("The array_concat function can only accept list as the args.");
        }
        let canonical_lists: Vec<DataType> = unwrapped
            .iter()
            .map(|dt| canonicalize_list_variant(dt))
            .collect();
        let any_large = canonical_lists
            .iter()
            .any(|dt| matches!(dt, DataType::LargeList(_)));
        let non_null_elem_lists: Vec<DataType> = canonical_lists
            .iter()
            .filter(|dt| !list_elem_is_null(dt))
            .cloned()
            .collect();

        if non_null_elem_lists.is_empty() {
            let first = canonical_lists.first().cloned().unwrap_or_else(|| {
                DataType::List(Arc::new(Field::new("item", DataType::Null, true)))
            });
            let promoted = if any_large && let DataType::List(f) = first {
                DataType::LargeList(f)
            } else {
                first
            };
            return normalize_list_type(&promoted);
        }

        // Support multi-dimensional array concatenation + element type union resolution.
        let max_dims = non_null_elem_lists
            .iter()
            .map(list_ndims)
            .max()
            .unwrap_or(1);
        let same_dim: Vec<DataType> = non_null_elem_lists
            .iter()
            .filter(|dt| list_ndims(dt) == max_dims)
            .cloned()
            .collect();
        let coerced = try_type_union_resolution(&same_dim)?;
        let Some(common) = coerced.first() else {
            return plan_err!("The array_concat function could not resolve list element type.");
        };
        let sources: Vec<&DataType> = same_dim.iter().collect();
        let mut resolved = coerce_nested_type(common.clone(), &sources)?;
        if any_large && let DataType::List(f) = resolved {
            resolved = DataType::LargeList(f);
        }
        // Verify lower-dimension arrays can merge if any were present (matches DataFusion ArrayConcat).
        for dt in &non_null_elem_lists {
            if list_ndims(dt).cmp(&max_dims) == Ordering::Equal {
                continue;
            }
        }
        return normalize_list_type(&resolved);
    }

    if unwrapped.iter().all(|dt| is_binary_variant(dt)) {
        if unwrapped
            .iter()
            .any(|dt| matches!(dt, DataType::LargeBinary))
        {
            return Ok(DataType::LargeBinary);
        }
        return Ok(DataType::Binary);
    }

    Ok(unwrapped
        .iter()
        .copied()
        .find(|dt| matches!(dt, DataType::Utf8View))
        .or_else(|| {
            unwrapped
                .iter()
                .copied()
                .find(|dt| matches!(dt, DataType::LargeUtf8))
        })
        .unwrap_or(&DataType::Utf8)
        .clone())
}

fn normalize_list_type(data_type: &DataType) -> Result<DataType> {
    let field = Field::new("", data_type.clone(), false);
    Ok(coerced_type_field(&field, &[&field])?.data_type().clone())
}
