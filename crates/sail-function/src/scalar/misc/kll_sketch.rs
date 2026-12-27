// SPDX-License-Identifier: Apache-2.0

//! The `kll_sketch_to_string_*`, `kll_sketch_get_n_*`, `kll_sketch_merge_*`,
//! `kll_sketch_get_quantile_*` and `kll_sketch_get_rank_*` scalar functions.
//!
//! See [`crate::utils::kll_sketch`] for the sketch.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Int64Array, ListArray, StringArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};

use crate::utils::kll_sketch::{KllAny, KllItem, KllKind, count_from_bytes, items_to_array};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KllScalarOp {
    ToString,
    GetN,
    Merge,
    GetQuantile,
    GetRank,
}

impl KllScalarOp {
    fn prefix(&self) -> &'static str {
        match self {
            KllScalarOp::ToString => "kll_sketch_to_string",
            KllScalarOp::GetN => "kll_sketch_get_n",
            KllScalarOp::Merge => "kll_sketch_merge",
            KllScalarOp::GetQuantile => "kll_sketch_get_quantile",
            KllScalarOp::GetRank => "kll_sketch_get_rank",
        }
    }

    fn arity(&self) -> usize {
        match self {
            KllScalarOp::ToString | KllScalarOp::GetN => 1,
            _ => 2,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct KllSketchScalar {
    name: String,
    op: KllScalarOp,
    kind: KllKind,
    signature: Signature,
}

impl KllSketchScalar {
    /// Creates the function for a name such as `kll_sketch_get_n_bigint`.
    pub fn from_name(name: &str) -> Option<Self> {
        let (prefix, kind) = KllKind::split_name(name)?;
        [
            KllScalarOp::ToString,
            KllScalarOp::GetN,
            KllScalarOp::Merge,
            KllScalarOp::GetQuantile,
            KllScalarOp::GetRank,
        ]
        .into_iter()
        .find(|op| op.prefix() == prefix)
        .map(|op| Self::new(op, kind))
    }

    pub fn new(op: KllScalarOp, kind: KllKind) -> Self {
        Self {
            name: format!("{}_{}", op.prefix(), kind.suffix()),
            op,
            kind,
            signature: Signature::new(TypeSignature::Any(op.arity()), Volatility::Immutable),
        }
    }

    /// Whether the second argument of a quantile or rank function is an array.
    fn is_array_arg(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
        )
    }

    /// The scalar type of the second argument: `double` for quantiles, the item type for ranks.
    fn argument_type(&self) -> DataType {
        match self.op {
            KllScalarOp::GetQuantile => DataType::Float64,
            _ => self.kind.value_type(),
        }
    }

    fn list_of(data_type: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", data_type, false)))
    }
}

impl ScalarUDFImpl for KllSketchScalar {
    fn name(&self) -> &str {
        &self.name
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
        let fields = args.arg_fields;
        if fields.len() != self.op.arity() {
            return exec_err!(
                "{} requires {} argument(s), got {}",
                self.name,
                self.op.arity(),
                fields.len()
            );
        }
        let binary = |data_type: &DataType| matches!(data_type, DataType::Binary | DataType::Null);
        let sketch_arguments = match self.op {
            KllScalarOp::Merge => 2,
            _ => 1,
        };
        for field in &fields[..sketch_arguments] {
            if !binary(field.data_type()) {
                return exec_err!(
                    "{} requires a binary sketch, got {}",
                    self.name,
                    field.data_type()
                );
            }
        }
        let data_type = match self.op {
            KllScalarOp::ToString => DataType::Utf8,
            KllScalarOp::GetN => DataType::Int64,
            KllScalarOp::Merge => DataType::Binary,
            KllScalarOp::GetQuantile | KllScalarOp::GetRank => {
                let second = fields[1].data_type();
                let element = match self.op {
                    KllScalarOp::GetQuantile => self.kind.value_type(),
                    _ => DataType::Float64,
                };
                if Self::is_array_arg(second) {
                    Self::list_of(element)
                } else if second.is_null() || self.accepts_scalar(second) {
                    element
                } else {
                    return exec_err!("{} does not support the argument type {second}", self.name);
                }
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let all_scalar = args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args)?;
        let result = self.evaluate(&arrays, number_rows)?;
        if all_scalar {
            Ok(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

impl KllSketchScalar {
    fn accepts_scalar(&self, data_type: &DataType) -> bool {
        match self.op {
            KllScalarOp::GetQuantile => data_type.is_numeric(),
            _ => self.kind.accepts(data_type),
        }
    }

    fn binary<'a>(&self, array: &'a ArrayRef) -> Result<Option<&'a BinaryArray>> {
        if array.data_type().is_null() {
            return Ok(None);
        }
        match array.as_binary_opt::<i32>() {
            Some(array) => Ok(Some(array)),
            None => exec_err!(
                "{} requires a binary sketch, got {}",
                self.name,
                array.data_type()
            ),
        }
    }

    fn sketch(&self, array: &BinaryArray, row: usize) -> Result<Option<KllAny>> {
        if array.is_null(row) {
            return Ok(None);
        }
        KllAny::from_bytes(self.kind, array.value(row), &self.name).map(Some)
    }

    fn evaluate(&self, arrays: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
        let Some(first) = self.binary(&arrays[0])? else {
            return Ok(arrow::array::new_null_array(
                &self.output_type(arrays),
                rows,
            ));
        };
        match self.op {
            KllScalarOp::ToString => {
                let mut out = Vec::with_capacity(first.len());
                for row in 0..first.len() {
                    out.push(self.sketch(first, row)?.map(|s| s.summary()));
                }
                Ok(Arc::new(StringArray::from(out)))
            }
            KllScalarOp::GetN => {
                let mut out = Vec::with_capacity(first.len());
                for row in 0..first.len() {
                    out.push(if first.is_null(row) {
                        None
                    } else {
                        let n = count_from_bytes(first.value(row), &self.name)?;
                        Some(i64::try_from(n).unwrap_or(i64::MAX))
                    });
                }
                Ok(Arc::new(Int64Array::from(out)))
            }
            KllScalarOp::Merge => {
                let Some(second) = self.binary(&arrays[1])? else {
                    return Ok(arrow::array::new_null_array(&DataType::Binary, rows));
                };
                let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(first.len());
                for row in 0..first.len() {
                    let (left, right) = (self.sketch(first, row)?, self.sketch(second, row)?);
                    out.push(match (left, right) {
                        (Some(mut left), Some(right)) => {
                            left.merge(&right, &self.name)?;
                            Some(left.to_bytes())
                        }
                        _ => None,
                    });
                }
                Ok(Arc::new(BinaryArray::from_iter(out)))
            }
            KllScalarOp::GetQuantile | KllScalarOp::GetRank => {
                self.evaluate_query(first, &arrays[1])
            }
        }
    }

    fn output_type(&self, arrays: &[ArrayRef]) -> DataType {
        match self.op {
            KllScalarOp::ToString => DataType::Utf8,
            KllScalarOp::GetN => DataType::Int64,
            KllScalarOp::Merge => DataType::Binary,
            KllScalarOp::GetQuantile | KllScalarOp::GetRank => {
                let element = match self.op {
                    KllScalarOp::GetQuantile => self.kind.value_type(),
                    _ => DataType::Float64,
                };
                if Self::is_array_arg(arrays[1].data_type()) {
                    Self::list_of(element)
                } else {
                    element
                }
            }
        }
    }

    /// Evaluates one quantile or rank for a value, as the output item.
    fn query(&self, sketch: &KllAny, arguments: &ArrayRef, index: usize) -> Result<KllItem> {
        match self.op {
            KllScalarOp::GetQuantile => {
                // A NULL array element is read as zero, as in Spark.
                let rank = arguments.as_primitive::<arrow::datatypes::Float64Type>();
                let rank = if rank.is_null(index) {
                    0.0
                } else {
                    rank.value(index)
                };
                sketch.quantile(rank, &self.name)
            }
            _ => {
                // A NULL array element is read as zero, as in Spark.
                let null = arguments.is_null(index);
                let value = match self.kind {
                    KllKind::Bigint => KllItem::Long(if null {
                        0
                    } else {
                        arguments
                            .as_primitive::<arrow::datatypes::Int64Type>()
                            .value(index)
                    }),
                    KllKind::Float => KllItem::Float(if null {
                        0.0
                    } else {
                        arguments
                            .as_primitive::<arrow::datatypes::Float32Type>()
                            .value(index)
                    }),
                    KllKind::Double => KllItem::Double(if null {
                        0.0
                    } else {
                        arguments
                            .as_primitive::<arrow::datatypes::Float64Type>()
                            .value(index)
                    }),
                };
                sketch.rank(value, &self.name).map(KllItem::Double)
            }
        }
    }

    fn evaluate_query(&self, sketches: &BinaryArray, second: &ArrayRef) -> Result<ArrayRef> {
        let scalar_type = self.argument_type();
        // The result element type: the item type for quantiles, `double` for ranks.
        let result_kind = match self.op {
            KllScalarOp::GetQuantile => self.kind,
            _ => KllKind::Double,
        };
        if Self::is_array_arg(second.data_type()) {
            // NULL elements are allowed in the argument array (they are read as zero).
            let nullable = DataType::List(Arc::new(Field::new("item", scalar_type.clone(), true)));
            let list = cast(second, &nullable)?;
            let list: &ListArray = list.as_list();
            let mut offsets = Vec::with_capacity(sketches.len() + 1);
            offsets.push(0_i32);
            let mut valid = Vec::with_capacity(sketches.len());
            let mut items: Vec<Option<KllItem>> = Vec::new();
            for row in 0..sketches.len() {
                let sketch = self.sketch(sketches, row)?;
                if let (Some(sketch), false) = (sketch, list.is_null(row)) {
                    sketch.require_non_empty(&self.name)?;
                    let values = list.value(row);
                    for index in 0..values.len() {
                        items.push(Some(self.query(&sketch, &values, index)?));
                    }
                    valid.push(true);
                } else {
                    valid.push(false);
                }
                offsets.push(i32::try_from(items.len()).map_err(|_| {
                    datafusion_common::DataFusionError::Execution(format!(
                        "{}: the result is too large",
                        self.name
                    ))
                })?);
            }
            let values = items_to_array(result_kind, &items);
            let field = Arc::new(Field::new("item", result_kind.value_type(), false));
            Ok(Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::new(offsets.into()),
                values,
                Some(NullBuffer::from(valid)),
            )?))
        } else {
            let arguments = cast(second, &scalar_type)?;
            let mut items: Vec<Option<KllItem>> = Vec::with_capacity(sketches.len());
            for row in 0..sketches.len() {
                let sketch = self.sketch(sketches, row)?;
                items.push(match sketch {
                    Some(sketch) if !arguments.is_null(row) => {
                        sketch.require_non_empty(&self.name)?;
                        Some(self.query(&sketch, &arguments, row)?)
                    }
                    _ => None,
                });
            }
            Ok(items_to_array(result_kind, &items))
        }
    }
}
