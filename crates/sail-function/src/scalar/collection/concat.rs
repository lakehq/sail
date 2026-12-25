// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, BooleanArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::boolean::{is_null, or};
use datafusion::arrow::compute::kernels::concat_elements::concat_elements_dyn;
use datafusion::arrow::compute::kernels::nullif::nullif;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::functions::string::concat::ConcatFunc;
use datafusion_common::utils::list_ndims;
use datafusion_common::{Result, ScalarValue, internal_err, plan_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions_nested::concat::ArrayConcat;
use sail_common_datafusion::array::record_batch::cast_array_positionally_recursively;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use sail_common_datafusion::metadata::{
    coerce_nested_type, coerced_type_field, fields_have_same_logical_type,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    cast_forces_nullable, try_type_union_resolution,
};
use sail_common_datafusion::udf::relabel_columnar_to_type;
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

fn is_atomic_temporal_or_interval(dt: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(dt),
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

    /// `concat` propagates NULL: the result is null iff any argument is null
    /// (mirrors Spark `Concat.nullable`). Set here rather than in the deprecated
    /// `is_nullable`, which DataFusion no longer consults to derive the field.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let return_type = concat_return_type(&data_types)?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        let target = Field::new(self.name(), return_type, nullable);
        if matches!(target.data_type(), DataType::List(_)) {
            let sources: Vec<&Field> = args.arg_fields.iter().map(AsRef::as_ref).collect();
            return Ok(Arc::new(coerced_type_field(&target, &sources)?));
        }
        Ok(Arc::new(target))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return Ok(vec![]);
        }
        let return_type = concat_return_type(arg_types)?;
        if matches!(return_type, DataType::List(_)) {
            let target_dims = list_ndims(&return_type);
            return Ok(arg_types
                .iter()
                .map(|dt| match dt {
                    DataType::List(field)
                        if !field.data_type().equals_datatype(&DataType::Null)
                            && list_ndims(dt) == target_dims =>
                    {
                        return_type.clone()
                    }
                    _ => dt.clone(),
                })
                .collect());
        }
        if matches!(return_type, DataType::Binary | DataType::LargeBinary) {
            return Ok(arg_types.to_vec());
        }
        // Coerce temporal/interval arguments to the output string type so
        // SparkCast formats them using session-timezone-aware Spark formatting.
        Ok(arg_types
            .iter()
            .map(|dt| {
                if is_atomic_temporal_or_interval(dt) {
                    return_type.clone()
                } else {
                    dt.clone()
                }
            })
            .collect())
    }

    /// Plan-time simplifications that mirror Spark's `concat` semantics.
    ///
    /// concat — simplify summary:
    /// ```text
    /// concat(concat(a, b), c)  -> concat(a, b, c)  (R1: CombineConcats — flatten nested)
    /// concat(a, NULL, b)       -> NULL             (R2: null propagation — any null arg)
    /// concat(x)                -> x                (R3: single-arg identity: string/array/binary)
    /// ```
    ///
    /// * **R1** — flatten nested `concat` calls first, so deeply nested calls
    ///   collapse in one bottom-up pass and a NULL bubbled up from an inner call
    ///   is caught by R2. Only flattens when the return type is preserved.
    /// * **R2** — `concat` propagates NULL: a literal NULL argument folds the whole
    ///   call to a typed NULL at planning time, eliminating the other argument
    ///   subtrees (DCE) and enabling column pruning. Falls through on a type-invalid
    ///   combo (e.g. array + untyped NULL) so the normal path still raises the error.
    /// * **R3** — single-argument identity for string/array/binary inputs; other
    ///   types fall through so the invoke path can apply Spark coercions.
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // R1: flatten nested concat (Spark's CombineConcats).
        let args = flatten_nested_concats(args, info)?;

        // R2: null propagation. Only fold when the arg types form a valid concat —
        // otherwise fall through so the normal path still raises the type error
        // (e.g. array + untyped NULL).
        if args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(scalar, _) if scalar.is_null()))
        {
            let arg_types = args
                .iter()
                .map(|arg| info.get_data_type(arg))
                .collect::<Result<Vec<_>>>()?;
            if let Ok(null) = concat_return_type(&arg_types)
                .and_then(|data_type| ScalarValue::try_from(&data_type))
            {
                return Ok(ExprSimplifyResult::Simplified(Expr::Literal(null, None)));
            }
        }

        if args.len() != 1 {
            return Ok(ExprSimplifyResult::Original(args));
        }
        let arg = args.one()?;
        // `FixedSizeList` and `LargeList` are intentionally omitted:
        // `concat_return_type` does not recognize them as array inputs (it falls
        // through to `Utf8`), so the invoke path coerces them to strings. Returning
        // the argument unchanged here would break the type contract advertised by
        // `concat_return_type`. Numeric, timestamp, and other non-string scalars are
        // also excluded so the invoke path can apply Spark-specific coercions
        // (e.g. timestamp formatting via `spark_format_timestamp_str`).
        let arg_data_type = info.get_data_type(&arg)?;
        if matches!(
            arg_data_type,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        ) {
            Ok(ExprSimplifyResult::Simplified(arg))
        } else if matches!(arg_data_type, DataType::List(_)) {
            use datafusion_expr::ExprSchemable as _;
            let (_, arg_field) = arg.to_field(info.schema())?;
            let expected = self.return_field_from_args(ReturnFieldArgs {
                arg_fields: std::slice::from_ref(&arg_field),
                scalar_arguments: &[None],
            })?;
            if arg_field.metadata().is_empty()
                && fields_have_same_logical_type(arg_field.as_ref(), expected.as_ref())
            {
                Ok(ExprSimplifyResult::Simplified(arg))
            } else {
                Ok(ExprSimplifyResult::Original(vec![arg]))
            }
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
        // `return_type` is cloned because `args.return_field` is moved into the
        // delegate call below, but the null-typed early-return still needs it.
        let return_type = args.return_field.data_type().clone();
        let mut null_mask = None;
        for arg in &args.args {
            match arg {
                ColumnarValue::Scalar(s) if s.is_null() => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&return_type)?));
                }
                ColumnarValue::Array(a) => {
                    let mask = is_null(a)?;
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

        let concatenated = if args
            .args
            .iter()
            .any(|arg| matches!(arg.data_type(), DataType::List(_)))
        {
            // Cast arrays with Null element type to the return type for proper
            // concatenation. This handles cases like `concat(array(), array(1, 2, 3))`
            // where the first array has type `List(Null)` and needs to be cast to
            // `List(Int32)` so `ArrayConcat` can merge them.
            let casted_args = cast_list_columnar_values(args.args, return_type)?;
            let casted_scalar_args = ScalarFunctionArgs {
                args: casted_args,
                arg_fields: args.arg_fields,
                number_rows: args.number_rows,
                return_field: args.return_field,
                config_options: args.config_options,
            };
            ArrayConcat::new().invoke_with_args(casted_scalar_args)
        } else if matches!(return_type, DataType::Binary | DataType::LargeBinary) {
            concat_binary_values(&args.args, return_type)
        } else {
            let casted_columns =
                if args.args.iter().any(|arg| {
                    matches!(arg.data_type(), DataType::LargeUtf8 | DataType::LargeBinary)
                }) {
                    cast_columnar_values(args.args, &DataType::LargeUtf8)?
                } else {
                    cast_columnar_values(args.args, &DataType::Utf8)?
                };

            let casted_args = ScalarFunctionArgs {
                args: casted_columns,
                arg_fields: args.arg_fields,
                number_rows: args.number_rows,
                return_field: args.return_field,
                config_options: args.config_options,
            };

            ConcatFunc::new().invoke_with_args(casted_args)
        }?;

        let concatenated_array = match concatenated {
            ColumnarValue::Array(arr) => arr,
            ColumnarValue::Scalar(s) => s.to_array()?,
        };

        let casted_concatenated = if return_type.is_nested() {
            cast_array_positionally_recursively(&concatenated_array, return_type)?
        } else {
            cast(&concatenated_array, return_type)?
        };
        Ok(ColumnarValue::Array(nullif(
            casted_concatenated.as_ref(),
            &null_mask,
        )?))
    }
}

fn concat_binary_values(values: &[ColumnarValue], return_type: &DataType) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(values)?;
    let mut arrays = arrays
        .into_iter()
        .map(|array| Ok(cast(&array, return_type)?))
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
        .map(|value| match spark_format_float(value) {
            ColumnarValue::Scalar(scalar) => {
                Ok(ColumnarValue::Scalar(scalar.cast_to(target_type)?))
            }
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(cast(&array, target_type)?)),
        })
        .collect()
}

/// Turns a float or double argument into a string the way Spark does, with Java's
/// `Double.toString` / `Float.toString` (`1.0E7`, `1.0E-4`, `Infinity`). This is the
/// format Sail already uses for `show()`, where Arrow's cast would give `10000000.0`,
/// `0.0001` and `inf`. Other values are returned unchanged.
fn spark_format_float(value: ColumnarValue) -> ColumnarValue {
    match value {
        ColumnarValue::Scalar(ScalarValue::Float32(value)) => {
            ColumnarValue::Scalar(ScalarValue::Utf8(value.map(spark_f32_to_string)))
        }
        ColumnarValue::Scalar(ScalarValue::Float64(value)) => {
            ColumnarValue::Scalar(ScalarValue::Utf8(value.map(spark_f64_to_string)))
        }
        ColumnarValue::Array(array) => match array.data_type() {
            DataType::Float32 => {
                let strings: StringArray = array
                    .as_primitive::<Float32Type>()
                    .iter()
                    .map(|value| value.map(spark_f32_to_string))
                    .collect();
                ColumnarValue::Array(Arc::new(strings))
            }
            DataType::Float64 => {
                let strings: StringArray = array
                    .as_primitive::<Float64Type>()
                    .iter()
                    .map(|value| value.map(spark_f64_to_string))
                    .collect();
                ColumnarValue::Array(Arc::new(strings))
            }
            _ => ColumnarValue::Array(array),
        },
        other => other,
    }
}

/// Cast list arrays to the target list type.
/// This is needed for concatenating empty arrays and arrays that only differ by
/// element nullability.
fn cast_list_columnar_values(
    values: Vec<ColumnarValue>,
    target_type: &DataType,
) -> Result<Vec<ColumnarValue>> {
    values
        .into_iter()
        .map(|value| {
            let value_type = value.data_type();
            if matches!(value_type, DataType::List(_)) && value_type != *target_type {
                relabel_columnar_to_type(value, target_type)
            } else {
                Ok(value)
            }
        })
        .collect()
}

/// If `expr` is a nested `spark_concat` call, return its arguments.
fn nested_concat_args(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::ScalarFunction(inner) if inner.func.inner().downcast_ref::<Concat>().is_some() => {
            Some(&inner.args)
        }
        _ => None,
    }
}

/// Spark's `CombineConcats`: flatten nested `spark_concat` children,
/// `concat(concat(a, b), c)` -> `concat(a, b, c)`, reducing nesting to a single
/// kernel pass. Only flatten when it keeps the same return type — this guards the
/// array element-type / dimension merge in `concat_return_type`; otherwise the arguments
/// are returned unchanged.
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

/// Spark `concat` output type: array concat (list dim/element merge), all-binary,
/// or string (widest of Utf8View / LargeUtf8 / Utf8).
///
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/7ccc6d7c55ae9dbcb7dee031f394bf11a03000ba/datafusion/functions-nested/src/concat.rs#L276-L310
fn concat_return_type(arg_types: &[DataType]) -> Result<DataType> {
    if arg_types.is_empty() {
        return Ok(DataType::Utf8);
    }
    if arg_types
        .iter()
        .any(|arg_type| matches!(arg_type, DataType::List(_)))
    {
        let mut expr_type: Option<DataType> = None;
        let mut max_dims = 0;
        let mut has_null_list = false;
        for arg_type in arg_types {
            match arg_type {
                DataType::List(field) => {
                    if field.data_type().equals_datatype(&DataType::Null) {
                        has_null_list |= field.is_nullable();
                    } else {
                        let dims = list_ndims(arg_type);
                        expr_type = Some(match max_dims.cmp(&dims) {
                            Ordering::Greater => expr_type.unwrap_or_else(|| arg_type.clone()),
                            Ordering::Equal => {
                                if let Some(expr_type) = expr_type {
                                    merge_list_types(&expr_type, arg_type)?.ok_or_else(|| {
                                        datafusion_common::plan_datafusion_err!(
                                            "It is not possible to concatenate arrays of different types. Expected: {expr_type}, got: {arg_type}"
                                        )
                                    })?
                                } else {
                                    normalize_list_type(arg_type)?
                                }
                            }
                            Ordering::Less => {
                                max_dims = dims;
                                normalize_list_type(arg_type)?
                            }
                        });
                    }
                }
                _ => {
                    return plan_err!(
                        "The array_concat function can only accept list as the args."
                    );
                }
            }
        }
        // All arrays had Null element type (e.g. array() + array()) — keep as List(Null)
        match expr_type {
            Some(DataType::List(field)) if has_null_list && !field.is_nullable() => Ok(
                DataType::List(Arc::new(field.as_ref().clone().with_nullable(true))),
            ),
            Some(expr_type) => Ok(expr_type),
            None => match arg_types.first() {
                Some(first) => match normalize_list_type(first)? {
                    DataType::List(field) if has_null_list && !field.is_nullable() => Ok(
                        DataType::List(Arc::new(field.as_ref().clone().with_nullable(true))),
                    ),
                    other => Ok(other),
                },
                None => Ok(DataType::Utf8),
            },
        }
    } else if arg_types
        .iter()
        .all(|arg_type| matches!(arg_type, DataType::Binary))
    {
        Ok(DataType::Binary)
    } else if arg_types
        .iter()
        .all(|arg_type| matches!(arg_type, DataType::Binary | DataType::LargeBinary))
    {
        Ok(DataType::LargeBinary)
    } else {
        Ok(arg_types
            .iter()
            .find(|&arg_type| matches!(arg_type, &DataType::Utf8View))
            .or_else(|| {
                arg_types
                    .iter()
                    .find(|&arg_type| matches!(arg_type, &DataType::LargeUtf8))
            })
            .unwrap_or(&DataType::Utf8)
            .clone())
    }
}
// SPDX-SnippetEnd

fn normalize_list_type(data_type: &DataType) -> Result<DataType> {
    let field = Field::new("", data_type.clone(), false);
    Ok(coerced_type_field(&field, &[&field])?.data_type().clone())
}

fn merge_list_types(left: &DataType, right: &DataType) -> Result<Option<DataType>> {
    match (left, right) {
        (DataType::List(left), DataType::List(right)) => {
            let Some(data_type) = merge_list_types(left.data_type(), right.data_type())? else {
                return Ok(None);
            };
            let nullable = left.is_nullable()
                || right.is_nullable()
                || cast_forces_nullable(left.data_type(), &data_type)
                || cast_forces_nullable(right.data_type(), &data_type);
            let target = Field::new(left.name(), data_type, nullable);
            let merged = coerced_type_field(&target, &[left.as_ref(), right.as_ref()])?;
            Ok(Some(DataType::List(Arc::new(merged))))
        }
        (DataType::Null, other) | (other, DataType::Null) => Ok(Some(other.clone())),
        _ if left.equals_datatype(right) => {
            Ok(Some(coerce_nested_type(left.clone(), &[left, right])?))
        }
        _ => match try_type_union_resolution(&[left.clone(), right.clone()]) {
            Ok(coerced) => match coerced.first() {
                Some(common) => Ok(Some(coerce_nested_type(common.clone(), &[left, right])?)),
                None => Ok(None),
            },
            Err(_) => Ok(None),
        },
    }
}
