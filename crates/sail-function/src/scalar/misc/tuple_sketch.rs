// SPDX-License-Identifier: Apache-2.0

//! The scalar tuple sketch functions: `tuple_sketch_estimate_*`, `tuple_sketch_summary_*`,
//! `tuple_sketch_theta_*`, `tuple_union_*`, `tuple_intersection_*`, `tuple_difference_*` and the
//! `*_theta_*` variants that take a theta sketch as the second argument.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Float64Array, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::utils::tuple_sketch::{
    DEFAULT_LG, Mode, Summary, SummaryKind, difference_bytes, estimate, from_theta_bytes, identity,
    intersect_bytes, parse_mode, summary_value, theta, union_bytes, validate_lg,
};
use crate::with_summary;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TupleSketchOp {
    Estimate,
    Summary,
    Theta,
    Union,
    UnionTheta,
    Intersection,
    IntersectionTheta,
    Difference,
    DifferenceTheta,
}

const OPS: [TupleSketchOp; 9] = [
    TupleSketchOp::Estimate,
    TupleSketchOp::Summary,
    TupleSketchOp::Theta,
    TupleSketchOp::Union,
    TupleSketchOp::UnionTheta,
    TupleSketchOp::Intersection,
    TupleSketchOp::IntersectionTheta,
    TupleSketchOp::Difference,
    TupleSketchOp::DifferenceTheta,
];

impl TupleSketchOp {
    fn name(self, kind: SummaryKind) -> &'static str {
        use SummaryKind::{Double, Integer};
        use TupleSketchOp::*;
        match (self, kind) {
            (Estimate, Double) => "tuple_sketch_estimate_double",
            (Estimate, Integer) => "tuple_sketch_estimate_integer",
            (Summary, Double) => "tuple_sketch_summary_double",
            (Summary, Integer) => "tuple_sketch_summary_integer",
            (Theta, Double) => "tuple_sketch_theta_double",
            (Theta, Integer) => "tuple_sketch_theta_integer",
            (Union, Double) => "tuple_union_double",
            (Union, Integer) => "tuple_union_integer",
            (UnionTheta, Double) => "tuple_union_theta_double",
            (UnionTheta, Integer) => "tuple_union_theta_integer",
            (Intersection, Double) => "tuple_intersection_double",
            (Intersection, Integer) => "tuple_intersection_integer",
            (IntersectionTheta, Double) => "tuple_intersection_theta_double",
            (IntersectionTheta, Integer) => "tuple_intersection_theta_integer",
            (Difference, Double) => "tuple_difference_double",
            (Difference, Integer) => "tuple_difference_integer",
            (DifferenceTheta, Double) => "tuple_difference_theta_double",
            (DifferenceTheta, Integer) => "tuple_difference_theta_integer",
        }
    }

    /// The number of sketch arguments.
    fn sketches(self) -> usize {
        match self {
            Self::Estimate | Self::Summary | Self::Theta => 1,
            _ => 2,
        }
    }

    /// The accepted number of arguments.
    fn arity(self) -> std::ops::RangeInclusive<usize> {
        match self {
            Self::Estimate | Self::Theta => 1..=1,
            Self::Summary => 1..=2,
            Self::Union | Self::UnionTheta => 2..=4,
            Self::Intersection | Self::IntersectionTheta => 2..=3,
            Self::Difference | Self::DifferenceTheta => 2..=2,
        }
    }

    /// The position of the `lgNomEntries` argument, if any.
    fn lg_position(self) -> Option<usize> {
        matches!(self, Self::Union | Self::UnionTheta).then_some(2)
    }

    /// The position of the summary mode argument, if any.
    fn mode_position(self) -> Option<usize> {
        match self {
            Self::Summary => Some(1),
            Self::Union | Self::UnionTheta => Some(3),
            Self::Intersection | Self::IntersectionTheta => Some(2),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchScalar {
    op: TupleSketchOp,
    kind: SummaryKind,
    signature: Signature,
}

impl TupleSketchScalar {
    pub fn new(op: TupleSketchOp, kind: SummaryKind) -> Self {
        Self {
            op,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    /// The function with the given SQL name, such as `tuple_union_double`.
    pub fn from_name(name: &str) -> Option<Self> {
        for op in OPS {
            for kind in [SummaryKind::Double, SummaryKind::Integer] {
                if op.name(kind) == name {
                    return Some(Self::new(op, kind));
                }
            }
        }
        None
    }

    fn result_type(&self) -> DataType {
        match (self.op, self.kind) {
            (TupleSketchOp::Estimate | TupleSketchOp::Theta, _) => DataType::Float64,
            (TupleSketchOp::Summary, SummaryKind::Double) => DataType::Float64,
            (TupleSketchOp::Summary, SummaryKind::Integer) => DataType::Int64,
            _ => DataType::Binary,
        }
    }
}

enum Output {
    Bytes(Vec<u8>),
    Long(i64),
    Double(f64),
}

fn constant<'a>(
    args: &'a [ColumnarValue],
    index: usize,
    what: &str,
) -> Result<Option<&'a ScalarValue>> {
    match args.get(index) {
        None => Ok(None),
        Some(ColumnarValue::Scalar(value)) => Ok(Some(value)),
        Some(ColumnarValue::Array(_)) => exec_err!("{what} must be a constant"),
    }
}

fn int_value(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int8(v) => v.map(i64::from),
        ScalarValue::Int16(v) => v.map(i64::from),
        ScalarValue::Int32(v) => v.map(i64::from),
        ScalarValue::Int64(v) => *v,
        _ => None,
    }
}

fn text_value(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => v.as_deref(),
        _ => None,
    }
}

impl ScalarUDFImpl for TupleSketchScalar {
    fn name(&self) -> &str {
        self.op.name(self.kind)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let name = self.name();
        if !self.op.arity().contains(&args.arg_fields.len()) {
            return plan_err!(
                "[WRONG_NUM_ARGS] `{name}` does not accept {} arguments",
                args.arg_fields.len()
            );
        }
        for (i, field) in args.arg_fields.iter().enumerate() {
            let data_type = field.data_type();
            let ok = if i < self.op.sketches() {
                matches!(data_type, DataType::Binary | DataType::Null)
            } else if Some(i) == self.op.lg_position() {
                data_type.is_integer() || matches!(data_type, DataType::Null)
            } else {
                matches!(
                    data_type,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
                )
            };
            if !ok {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] argument {} of `{name}` has the \
                     unexpected type \"{data_type}\".",
                    i + 1
                );
            }
        }
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(name, self.result_type(), nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let name = self.name();
        let rows = args.number_rows;
        let lg = match self
            .op
            .lg_position()
            .map(|i| constant(&args.args, i, "lgNomEntries"))
        {
            Some(Ok(Some(value))) => match int_value(value) {
                Some(v) => validate_lg(v, name)?,
                None => return exec_err!("{name} requires a non-null lgNomEntries"),
            },
            Some(Err(e)) => return Err(e),
            _ => DEFAULT_LG as u8,
        };
        let mode = match self
            .op
            .mode_position()
            .map(|i| constant(&args.args, i, "the mode"))
        {
            Some(Ok(Some(value))) => match text_value(value) {
                Some(v) => parse_mode(name, v)?,
                None => return exec_err!("{name} requires a non-null summary mode"),
            },
            Some(Err(e)) => return Err(e),
            _ => Mode::Sum,
        };
        let mut arrays: Vec<ArrayRef> = Vec::new();
        for value in args.args.iter().take(self.op.sketches()) {
            let array = value.to_array(rows)?;
            arrays.push(cast(&array, &DataType::Binary)?);
        }
        let first = arrays[0].as_binary::<i32>();
        let second = arrays.get(1).map(|a| a.as_binary::<i32>());
        let mut out: Vec<Option<Output>> = Vec::with_capacity(rows);
        for row in 0..first.len() {
            let right = second.map(|s| (!s.is_null(row)).then(|| s.value(row)));
            if first.is_null(row) || right == Some(None) {
                out.push(None);
                continue;
            }
            let left = first.value(row);
            let right = right.flatten();
            out.push(Some(with_summary!(self.kind, S => {
                row_op::<S>(self.op, self.kind, left, right, lg, mode, name)?
            })));
        }
        let array: ArrayRef = match self.result_type() {
            DataType::Binary => {
                Arc::new(BinaryArray::from_iter(out.into_iter().map(|o| match o {
                    Some(Output::Bytes(b)) => Some(b),
                    _ => None,
                })))
            }
            DataType::Int64 => Arc::new(Int64Array::from_iter(out.into_iter().map(|o| match o {
                Some(Output::Long(v)) => Some(v),
                _ => None,
            }))),
            _ => Arc::new(Float64Array::from_iter(out.into_iter().map(|o| match o {
                Some(Output::Double(v)) => Some(v),
                _ => None,
            }))),
        };
        if args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)))
            && array.len() == 1
        {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?));
        }
        Ok(ColumnarValue::Array(array))
    }
}

fn row_op<S: Summary>(
    op: TupleSketchOp,
    kind: SummaryKind,
    left: &[u8],
    right: Option<&[u8]>,
    lg: u8,
    mode: Mode,
    name: &str,
) -> Result<Output> {
    let theta_as_tuple = |bytes: &[u8]| from_theta_bytes::<S>(bytes, identity::<S>(mode), name);
    let right = right.unwrap_or_default();
    Ok(match op {
        TupleSketchOp::Estimate => Output::Double(estimate::<S>(left, name)?),
        TupleSketchOp::Summary => {
            let value = summary_value::<S>(left, mode, name)?;
            match kind {
                SummaryKind::Double => Output::Double(value),
                SummaryKind::Integer => Output::Long(value.round() as i64),
            }
        }
        TupleSketchOp::Theta => Output::Double(theta::<S>(left, name)?),
        TupleSketchOp::Union => Output::Bytes(union_bytes::<S, _>([left, right], lg, mode, name)?),
        TupleSketchOp::UnionTheta => {
            let right = theta_as_tuple(right)?;
            Output::Bytes(union_bytes::<S, _>(
                [left, right.as_slice()],
                lg,
                mode,
                name,
            )?)
        }
        TupleSketchOp::Intersection => {
            Output::Bytes(intersect_bytes::<S>(left, right, mode, name)?)
        }
        TupleSketchOp::IntersectionTheta => {
            let right = theta_as_tuple(right)?;
            Output::Bytes(intersect_bytes::<S>(left, &right, mode, name)?)
        }
        TupleSketchOp::Difference => Output::Bytes(difference_bytes::<S>(left, right, name)?),
        TupleSketchOp::DifferenceTheta => {
            let right = theta_as_tuple(right)?;
            Output::Bytes(difference_bytes::<S>(left, &right, name)?)
        }
    })
}
