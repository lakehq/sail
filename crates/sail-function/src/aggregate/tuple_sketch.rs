// SPDX-License-Identifier: Apache-2.0

//! The tuple sketch aggregates: `tuple_sketch_agg_*`, `tuple_union_agg_*` and
//! `tuple_intersection_agg_*`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err};
use datasketches::tuple::TupleSketch;

use super::utils::get_scalar_value;
use crate::utils::tuple_sketch::{
    DEFAULT_LG, Mode, ModePolicy, Summary, SummaryKind, empty_bytes, intersect_bytes, new_sketch,
    parse_mode, sketch_bytes, union_bytes, update_from_arrays, validate_lg,
};
use crate::with_summary;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AggKind {
    Sketch,
    Union,
    Intersection,
}

fn agg_name(agg: AggKind, kind: SummaryKind) -> &'static str {
    match (agg, kind) {
        (AggKind::Sketch, SummaryKind::Double) => "tuple_sketch_agg_double",
        (AggKind::Sketch, SummaryKind::Integer) => "tuple_sketch_agg_integer",
        (AggKind::Union, SummaryKind::Double) => "tuple_union_agg_double",
        (AggKind::Union, SummaryKind::Integer) => "tuple_union_agg_integer",
        (AggKind::Intersection, SummaryKind::Double) => "tuple_intersection_agg_double",
        (AggKind::Intersection, SummaryKind::Integer) => "tuple_intersection_agg_integer",
    }
}

/// The position of the `lgNomEntries` and of the mode argument.
fn positions(agg: AggKind) -> (Option<usize>, usize) {
    match agg {
        AggKind::Sketch => (Some(2), 3),
        AggKind::Union => (Some(1), 2),
        AggKind::Intersection => (None, 1),
    }
}

fn arity(agg: AggKind) -> std::ops::RangeInclusive<usize> {
    match agg {
        AggKind::Sketch => 2..=4,
        AggKind::Union => 1..=3,
        AggKind::Intersection => 1..=2,
    }
}

macro_rules! tuple_agg {
    ($(#[$doc:meta])* $name:ident, $agg:expr, $state:literal) => {
        $(#[$doc])*
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            kind: SummaryKind,
            signature: Signature,
        }

        impl $name {
            pub fn new(kind: SummaryKind) -> Self {
                Self {
                    kind,
                    signature: Signature::variadic_any(Volatility::Immutable),
                }
            }
        }

        impl AggregateUDFImpl for $name {
            fn name(&self) -> &str {
                agg_name($agg, self.kind)
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field` is used instead"
                )
            }

            fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
                validate_args(self.name(), $agg, arg_fields)?;
                Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
            }

            fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
                if $agg == AggKind::Intersection {
                    return exec_err!(
                        "{} cannot produce a result without any non-null input sketches",
                        self.name()
                    );
                }
                Ok(ScalarValue::Binary(Some(empty_bytes())))
            }

            fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
                let (lg, mode) = settings(self.name(), $agg, &args)?;
                let name = agg_name($agg, self.kind);
                Ok(with_summary!(self.kind, S => accumulator::<S>($agg, lg, mode, name)?))
            }

            fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
                Ok(vec![
                    Field::new(format_state_name(args.name, $state), DataType::Binary, true)
                        .into(),
                ])
            }
        }
    };
}

tuple_agg!(
    /// `tuple_sketch_agg_*(key, summary[, lgNomEntries[, mode]])`.
    TupleSketchAgg,
    AggKind::Sketch,
    "tuple_sketch"
);
tuple_agg!(
    /// `tuple_union_agg_*(sketch[, lgNomEntries[, mode]])`.
    TupleUnionAgg,
    AggKind::Union,
    "tuple_union"
);
tuple_agg!(
    /// `tuple_intersection_agg_*(sketch[, mode])`.
    TupleIntersectionAgg,
    AggKind::Intersection,
    "tuple_intersection"
);

fn validate_args(name: &str, agg: AggKind, fields: &[FieldRef]) -> Result<()> {
    if !arity(agg).contains(&fields.len()) {
        return exec_err!("{name} does not accept {} arguments", fields.len());
    }
    let (lg, mode) = positions(agg);
    for (i, field) in fields.iter().enumerate() {
        let data_type = field.data_type();
        let ok = if agg == AggKind::Sketch && i == 0 {
            true // validated when rows are added
        } else if agg == AggKind::Sketch && i == 1 {
            data_type.is_numeric() || matches!(data_type, DataType::Null)
        } else if agg != AggKind::Sketch && i == 0 {
            matches!(data_type, DataType::Binary | DataType::Null)
        } else if Some(i) == lg {
            data_type.is_integer() || matches!(data_type, DataType::Null)
        } else if i == mode {
            matches!(
                data_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            )
        } else {
            false
        };
        if !ok {
            return exec_err!("{name} does not support the argument type {data_type}");
        }
    }
    Ok(())
}

fn settings(name: &str, agg: AggKind, args: &AccumulatorArgs) -> Result<(u8, Mode)> {
    let (lg_position, mode_position) = positions(agg);
    let lg = match lg_position.and_then(|i| args.exprs.get(i)) {
        Some(expr) => {
            let value = get_scalar_value(expr).map_err(|_| {
                DataFusionError::Plan(format!("{name} requires lgNomEntries to be a constant"))
            })?;
            let value = match value {
                ScalarValue::Int8(Some(v)) => i64::from(v),
                ScalarValue::Int16(Some(v)) => i64::from(v),
                ScalarValue::Int32(Some(v)) => i64::from(v),
                ScalarValue::Int64(Some(v)) => v,
                other => {
                    return exec_err!(
                        "{name} requires a non-null integer lgNomEntries, got {}",
                        other.data_type()
                    );
                }
            };
            validate_lg(value, name)?
        }
        None => DEFAULT_LG as u8,
    };
    let mode = match args.exprs.get(mode_position) {
        Some(expr) => {
            let value = get_scalar_value(expr).map_err(|_| {
                DataFusionError::Plan(format!("{name} requires the mode to be a constant"))
            })?;
            match value {
                ScalarValue::Utf8(Some(v))
                | ScalarValue::LargeUtf8(Some(v))
                | ScalarValue::Utf8View(Some(v)) => parse_mode(name, &v)?,
                other => {
                    return exec_err!(
                        "{name} requires a non-null string mode, got {}",
                        other.data_type()
                    );
                }
            }
        }
        None => Mode::Sum,
    };
    Ok((lg, mode))
}

fn accumulator<S: Summary>(
    agg: AggKind,
    lg: u8,
    mode: Mode,
    name: &'static str,
) -> Result<Box<dyn Accumulator>> {
    Ok(match agg {
        AggKind::Sketch => Box::new(SketchAccumulator::<S>::new(lg, mode, name)?),
        AggKind::Union => Box::new(UnionAccumulator::<S> {
            sketch: None,
            lg,
            mode,
            name,
            marker: std::marker::PhantomData,
        }),
        AggKind::Intersection => Box::new(IntersectionAccumulator::<S> {
            sketch: None,
            mode,
            name,
            marker: std::marker::PhantomData,
        }),
    })
}

fn binary_rows<'a>(array: &'a ArrayRef, name: &str) -> Result<Vec<Option<&'a [u8]>>> {
    match array.data_type() {
        DataType::Null => Ok(vec![None; array.len()]),
        DataType::Binary => Ok(array.as_binary::<i32>().iter().collect()),
        other => Err(DataFusionError::Internal(format!(
            "{name} expected a binary sketch, got {other}"
        ))),
    }
}

struct SketchAccumulator<S: Summary> {
    sketch: TupleSketch<ModePolicy<S>>,
    merged: Option<Vec<u8>>,
    lg: u8,
    mode: Mode,
    name: &'static str,
}

impl<S: Summary> std::fmt::Debug for SketchAccumulator<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SketchAccumulator")
            .field("name", &self.name)
            .finish()
    }
}

impl<S: Summary> SketchAccumulator<S> {
    fn new(lg: u8, mode: Mode, name: &'static str) -> Result<Self> {
        Ok(Self {
            sketch: new_sketch::<S>(lg, mode)?,
            merged: None,
            lg,
            mode,
            name,
        })
    }

    fn bytes(&self) -> Result<Vec<u8>> {
        let own = sketch_bytes(&self.sketch);
        match &self.merged {
            Some(merged) => union_bytes::<S, _>(
                [merged.as_slice(), own.as_slice()],
                self.lg,
                self.mode,
                self.name,
            ),
            None => Ok(own),
        }
    }
}

impl<S: Summary> Accumulator for SketchAccumulator<S> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        update_from_arrays::<S>(&mut self.sketch, &values[0], &values[1], self.name)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bytes()?)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.sketch.estimated_size()
            + self.merged.as_ref().map_or(0, Vec::capacity)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.bytes()?))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for bytes in binary_rows(&states[0], self.name)?.into_iter().flatten() {
            let merged = match &self.merged {
                Some(current) => {
                    union_bytes::<S, _>([current.as_slice(), bytes], self.lg, self.mode, self.name)?
                }
                None => union_bytes::<S, _>([bytes], self.lg, self.mode, self.name)?,
            };
            self.merged = Some(merged);
        }
        Ok(())
    }
}

#[derive(Debug)]
struct UnionAccumulator<S: Summary> {
    sketch: Option<Vec<u8>>,
    lg: u8,
    mode: Mode,
    name: &'static str,
    marker: std::marker::PhantomData<fn() -> S>,
}

impl<S: Summary> UnionAccumulator<S> {
    fn merge(&mut self, array: &ArrayRef) -> Result<()> {
        for bytes in binary_rows(array, self.name)?.into_iter().flatten() {
            let merged = match &self.sketch {
                Some(current) => {
                    union_bytes::<S, _>([current.as_slice(), bytes], self.lg, self.mode, self.name)?
                }
                None => union_bytes::<S, _>([bytes], self.lg, self.mode, self.name)?,
            };
            self.sketch = Some(merged);
        }
        Ok(())
    }

    fn bytes(&self) -> Vec<u8> {
        self.sketch.clone().unwrap_or_else(empty_bytes)
    }
}

impl<S: Summary> Accumulator for UnionAccumulator<S> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.merge(&values[0])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bytes())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.as_ref().map_or(0, Vec::capacity)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.bytes()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merge(&states[0])
    }
}

#[derive(Debug)]
struct IntersectionAccumulator<S: Summary> {
    sketch: Option<Vec<u8>>,
    mode: Mode,
    name: &'static str,
    marker: std::marker::PhantomData<fn() -> S>,
}

impl<S: Summary> IntersectionAccumulator<S> {
    fn merge(&mut self, array: &ArrayRef) -> Result<()> {
        for bytes in binary_rows(array, self.name)?.into_iter().flatten() {
            self.sketch = Some(match &self.sketch {
                Some(current) => intersect_bytes::<S>(current, bytes, self.mode, self.name)?,
                // Normalize the first sketch by intersecting it with itself's identity: a
                // single sketch intersected alone is itself.
                None => bytes.to_vec(),
            });
        }
        Ok(())
    }
}

impl<S: Summary> Accumulator for IntersectionAccumulator<S> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.merge(&values[0])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        match &self.sketch {
            Some(sketch) => Ok(ScalarValue::Binary(Some(sketch.clone()))),
            None => exec_err!(
                "{} cannot produce a result without any non-null input sketches",
                self.name
            ),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.as_ref().map_or(0, Vec::capacity)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(self.sketch.clone())])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merge(&states[0])
    }
}
