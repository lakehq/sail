// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashSet, VecDeque};
use std::fmt::{Debug, Formatter};
use std::hash::Hash;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float32Type, Float64Type, Int32Type, Int64Type,
};
use datafusion_common::cast::{as_binary_array, as_float64_array, as_list_array};
use datafusion_common::utils::SingleRowListArrayBuilder;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, internal_err, not_impl_err, plan_datafusion_err,
    plan_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datasketches::hash::value::{canonical_float, raw_bytes};
use datasketches::tuple::{TupleSketch, TupleSketchBuilder, TupleUnion, TupleUnionBuilder};

use super::utils::get_scalar_value;
use crate::error::invalid_arg_count_exec_err;
use crate::scalar::conversion::cast_string_to_int32::cast_spark_legacy_constant_to_int32;
use crate::utils::theta_sketch::{DEFAULT_LG_NOM_ENTRIES, MAX_LG_NOM_ENTRIES, MIN_LG_NOM_ENTRIES};
use crate::utils::tuple_sketch::{
    DoubleSummaryPolicy, MAX_THETA, SummaryMode, deserialize_double_sketch, nominal_theta,
    serialize_double_sketch,
};

const NAME: &str = "tuple_sketch_agg_double";

/// The smallest size that the sketch library supports, while Spark accepts 4.
const MIN_LIBRARY_LG_NOM_ENTRIES: u8 = 5;

/// The number of entries that the Java sketch retains for the smallest size before it is
/// trimmed to 16 entries, which is 15/16 of its 32 slots.
const SMALLEST_SKETCH_CAPACITY: usize = 30;

/// The Spark `tuple_sketch_agg_double(key, summary[, lgNomEntries[, mode]])` function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchAggDouble {
    signature: Signature,
}

impl Default for TupleSketchAggDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl TupleSketchAggDouble {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for TupleSketchAggDouble {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, _arg_fields: &[FieldRef]) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
        // The empty sketch does not depend on the sketch size or the mode.
        TupleSketchAccumulator::try_new(DEFAULT_LG_NOM_ENTRIES as u8, SummaryMode::Sum)?.evaluate()
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let accumulator =
            TupleSketchAccumulator::try_new(resolve_lg_nom_entries(&args)?, resolve_mode(&args)?)?;
        if args.is_distinct {
            Ok(Box::new(TupleSketchDistinctAccumulator {
                key_type: args.expr_fields[0].data_type().clone(),
                seen: HashSet::new(),
                accumulator,
            }))
        } else {
            Ok(Box::new(accumulator))
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct {
            return not_impl_err!("{NAME}(DISTINCT ...) over a sliding window frame");
        }
        Ok(Box::new(TupleSketchSlidingAccumulator {
            rows: VecDeque::new(),
            accumulator: TupleSketchAccumulator::try_new(
                resolve_lg_nom_entries(&args)?,
                resolve_mode(&args)?,
            )?,
            is_stale: false,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            let list = |name: &str, data_type: DataType| -> FieldRef {
                let item = Arc::new(Field::new_list_field(data_type, true));
                Field::new(
                    format_state_name(args.name, name),
                    DataType::List(item),
                    true,
                )
                .into()
            };
            return Ok(vec![
                list("distinct_keys", args.input_fields[0].data_type().clone()),
                list("distinct_summaries", DataType::Float64),
            ]);
        }
        Ok(vec![
            Field::new(
                format_state_name(args.name, "tuple_sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(2..=4).contains(&arg_types.len()) {
            return Err(invalid_arg_count_exec_err(NAME, (2, 4), arg_types.len()));
        }
        let mut types = vec![
            coerce_key_type(&arg_types[0])?,
            coerce_number_type(&arg_types[1], DataType::Float64, "second")?,
        ];
        if let Some(lg_nom_entries) = arg_types.get(2) {
            types.push(coerce_number_type(
                lg_nom_entries,
                DataType::Int32,
                "third",
            )?);
        }
        if arg_types.len() > 3 {
            types.push(DataType::Utf8);
        }
        Ok(types)
    }
}

/// Follows the implicit casts of Spark, which hashes small integers and decimals as doubles,
/// and booleans and dates as strings.
fn coerce_key_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::Null
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Binary
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => Ok(data_type.clone()),
        DataType::LargeBinary | DataType::BinaryView => Ok(DataType::Binary),
        DataType::Int8
        | DataType::Int16
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Ok(DataType::Float64),
        DataType::Boolean | DataType::Date32 => Ok(DataType::Utf8),
        DataType::List(item) | DataType::LargeList(item) => {
            let item_type = match item.data_type() {
                DataType::Int64 => DataType::Int64,
                x if x.is_numeric() || x.is_null() => DataType::Int32,
                _ => {
                    return unexpected_input_type(
                        "first",
                        "ARRAY<INT> or ARRAY<BIGINT>",
                        data_type,
                    );
                }
            };
            Ok(DataType::List(Arc::new(Field::new_list_field(
                item_type, true,
            ))))
        }
        _ => unexpected_input_type(
            "first",
            "ARRAY<INT>, ARRAY<BIGINT>, BINARY, DOUBLE, FLOAT, INT, BIGINT or STRING",
            data_type,
        ),
    }
}

fn coerce_number_type(data_type: &DataType, target: DataType, position: &str) -> Result<DataType> {
    if data_type.is_numeric() || data_type.is_string() || data_type.is_null() {
        Ok(target)
    } else {
        unexpected_input_type(position, &target.to_string(), data_type)
    }
}

fn unexpected_input_type<T>(position: &str, expected: &str, actual: &DataType) -> Result<T> {
    plan_err!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The {position} parameter of `{NAME}` requires the {expected} type, but got {actual}"
    )
}

fn resolve_constant(args: &AccumulatorArgs, index: usize, name: &str) -> Result<ScalarValue> {
    get_scalar_value(&args.exprs[index]).map_err(|_| {
        plan_datafusion_err!(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The {name} of `{NAME}` must be a constant"
        )
    })
}

fn resolve_lg_nom_entries(args: &AccumulatorArgs) -> Result<u8> {
    if args.exprs.len() < 3 {
        return Ok(DEFAULT_LG_NOM_ENTRIES as u8);
    }
    // The planner has already cast the value.
    parse_lg_nom_entries(&resolve_constant(args, 2, "lgNomEntries")?, true)
}

/// Parses the constant `lgNomEntries` argument, which can have any type that Spark casts to INT.
pub fn parse_lg_nom_entries(value: &ScalarValue, ansi_mode: bool) -> Result<u8> {
    let target = coerce_number_type(&value.data_type(), DataType::Int32, "third")?;
    let value = if ansi_mode {
        value.cast_to(&target)?
    } else {
        cast_spark_legacy_constant_to_int32(value)?
    };
    match value {
        ScalarValue::Int32(Some(value))
            if (MIN_LG_NOM_ENTRIES..=MAX_LG_NOM_ENTRIES).contains(&value) =>
        {
            Ok(value as u8)
        }
        ScalarValue::Int32(Some(value)) => plan_err!(
            "[SKETCH_INVALID_LG_NOM_ENTRIES] Invalid call to `{NAME}`; the `lgNomEntries` value must be between {MIN_LG_NOM_ENTRIES} and {MAX_LG_NOM_ENTRIES}, inclusive: {value}"
        ),
        ScalarValue::Int32(None) => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_NULL] Invalid call to `{NAME}`: the lgNomEntries must not be null"
        ),
        value => internal_err!("unexpected lgNomEntries for {NAME}: {value:?}"),
    }
}

fn resolve_mode(args: &AccumulatorArgs) -> Result<SummaryMode> {
    if args.exprs.len() < 4 {
        return Ok(SummaryMode::Sum);
    }
    parse_mode(&resolve_constant(args, 3, "mode")?)
}

/// Parses the constant `mode` argument, which can have any type that Spark casts to STRING.
pub fn parse_mode(value: &ScalarValue) -> Result<SummaryMode> {
    match value.cast_to(&DataType::Utf8)? {
        ScalarValue::Utf8(mode) => SummaryMode::parse(mode.as_deref(), NAME),
        value => internal_err!("unexpected mode for {NAME}: {value:?}"),
    }
}

/// Collects rows in an update sketch, and merges partial sketches in a union. The evaluation
/// moves the collected rows to the union, if there is one.
///
/// As in Spark, only the union trims its result to the nominal number of entries.
struct TupleSketchAccumulator {
    lg_nom_entries: u8,
    policy: DoubleSummaryPolicy,
    sketch: TupleSketch<DoubleSummaryPolicy>,
    /// The theta that the Java sketch of the smallest size has for the collected rows. The sketch
    /// of the library is larger, so it still retains all entries below this value.
    smallest_theta: u64,
    union: Option<TupleUnion<DoubleSummaryPolicy>>,
}

impl Debug for TupleSketchAccumulator {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TupleSketchAccumulator")
            .field("lg_nom_entries", &self.lg_nom_entries)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl TupleSketchAccumulator {
    fn try_new(lg_nom_entries: u8, mode: SummaryMode) -> Result<Self> {
        let policy = DoubleSummaryPolicy(mode);
        let sketch = TupleSketchBuilder::new(policy)
            .lg_k(lg_nom_entries.max(MIN_LIBRARY_LG_NOM_ENTRIES))
            .build()
            .map_err(|e| exec_datafusion_err!("{NAME} could not create a sketch: {e}"))?;
        Ok(Self {
            lg_nom_entries,
            policy,
            sketch,
            smallest_theta: MAX_THETA,
            union: None,
        })
    }

    /// Returns the union of the merged sketches, and creates it for the first merge.
    fn union(&mut self) -> Result<&mut TupleUnion<DoubleSummaryPolicy>> {
        let union = match self.union.take() {
            Some(union) => union,
            None => TupleUnionBuilder::new(self.policy)
                .lg_k(self.sketch.lg_k())
                .build()
                .map_err(|e| exec_datafusion_err!("{NAME} could not create a union: {e}"))?,
        };
        Ok(self.union.insert(union))
    }

    fn update_all<K: Hash>(
        &mut self,
        keys: impl Iterator<Item = Option<K>>,
        summaries: &Float64Array,
    ) {
        for (key, summary) in keys.zip(summaries) {
            if let (Some(key), Some(summary)) = (key, summary) {
                let num_retained = self.sketch.num_retained();
                self.sketch.update(key, summary);
                if self.lg_nom_entries < MIN_LIBRARY_LG_NOM_ENTRIES
                    && self.sketch.num_retained() != num_retained
                {
                    self.update_smallest_theta();
                }
            }
        }
    }

    fn update_smallest_theta(&mut self) {
        let mut hashes = self
            .sketch
            .iter()
            .map(|entry| entry.hash())
            .filter(|hash| *hash < self.smallest_theta)
            .collect::<Vec<_>>();
        if hashes.len() > SMALLEST_SKETCH_CAPACITY {
            self.smallest_theta = *hashes.select_nth_unstable(1 << self.lg_nom_entries).1;
        }
    }

    fn reset_sketch(&mut self) {
        self.sketch.reset();
        self.smallest_theta = MAX_THETA;
    }

    fn update(&mut self, keys: &ArrayRef, summaries: &Float64Array) -> Result<()> {
        // Spark ignores empty strings, binary values and arrays.
        match keys.data_type() {
            DataType::Null => {}
            DataType::Int32 => {
                let keys = keys.as_primitive::<Int32Type>().iter();
                self.update_all(keys.map(|x| x.map(i64::from)), summaries)
            }
            DataType::Int64 => {
                self.update_all(keys.as_primitive::<Int64Type>().iter(), summaries);
            }
            DataType::Float32 => {
                let keys = keys.as_primitive::<Float32Type>().iter();
                self.update_all(keys.map(|x| x.map(canonical_float::from_f32)), summaries)
            }
            DataType::Float64 => {
                let keys = keys.as_primitive::<Float64Type>().iter();
                self.update_all(keys.map(|x| x.map(canonical_float::from_f64)), summaries)
            }
            DataType::Binary => {
                let keys = keys.as_binary::<i32>().iter();
                self.update_all(
                    keys.map(|x| x.filter(|x| !x.is_empty()).map(raw_bytes::from_slice)),
                    summaries,
                )
            }
            DataType::Utf8 => {
                let keys = keys.as_string::<i32>().iter();
                self.update_all(
                    keys.map(|x| x.filter(|x| !x.is_empty()).map(raw_bytes::from_str)),
                    summaries,
                )
            }
            DataType::LargeUtf8 => {
                let keys = keys.as_string::<i64>().iter();
                self.update_all(
                    keys.map(|x| x.filter(|x| !x.is_empty()).map(raw_bytes::from_str)),
                    summaries,
                )
            }
            DataType::Utf8View => {
                let keys = keys.as_string_view().iter();
                self.update_all(
                    keys.map(|x| x.filter(|x| !x.is_empty()).map(raw_bytes::from_str)),
                    summaries,
                )
            }
            DataType::List(_) => {
                let keys = as_list_array(keys)?
                    .iter()
                    .map(|x| x.map(|x| array_key_bytes(&x)).transpose())
                    .collect::<Result<Vec<_>>>()?;
                self.update_all(
                    keys.into_iter()
                        .map(|x| x.filter(|x| !x.is_empty()).map(raw_bytes::from_vec)),
                    summaries,
                )
            }
            data_type => return internal_err!("unexpected key type for {NAME}: {data_type}"),
        }
        Ok(())
    }
}

/// Returns the bytes of the array elements, where Spark reads null elements as zero.
fn array_key_bytes(array: &ArrayRef) -> Result<Vec<u8>> {
    match array.data_type() {
        DataType::Int32 => Ok(array
            .as_primitive::<Int32Type>()
            .iter()
            .flat_map(|x| x.unwrap_or_default().to_le_bytes())
            .collect()),
        DataType::Int64 => Ok(array
            .as_primitive::<Int64Type>()
            .iter()
            .flat_map(|x| x.unwrap_or_default().to_le_bytes())
            .collect()),
        data_type => internal_err!("unexpected array element type for {NAME}: {data_type}"),
    }
}

impl Accumulator for TupleSketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.update(&values[0], as_float64_array(&values[1])?)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if let Some(union) = &mut self.union {
            if !self.sketch.is_empty() {
                union
                    .update(&self.sketch)
                    .map_err(|e| exec_datafusion_err!("{NAME} could not merge sketches: {e}"))?;
            }
            self.reset_sketch();
        }
        let (sketch, theta) = match &self.union {
            Some(union) => {
                let sketch = union.to_sketch(false);
                let theta = if self.lg_nom_entries < MIN_LIBRARY_LG_NOM_ENTRIES {
                    nominal_theta(&sketch, self.lg_nom_entries)
                } else {
                    sketch.theta64()
                };
                (sketch, theta)
            }
            None => {
                let sketch = self.sketch.compact(false);
                let theta = sketch.theta64().min(self.smallest_theta);
                (sketch, theta)
            }
        };
        Ok(ScalarValue::Binary(Some(serialize_double_sketch(
            &sketch, theta,
        ))))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.sketch.estimated_size()
            + self.union.as_ref().map_or(0, TupleUnion::estimated_size)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let union = self.union()?;
        for state in as_binary_array(&states[0])?.iter().flatten() {
            let sketch = deserialize_double_sketch(state, NAME)?;
            union
                .update(&sketch)
                .map_err(|e| exec_datafusion_err!("{NAME} could not merge sketches: {e}"))?;
        }
        Ok(())
    }
}

/// Adds rows to the sketch while the window frame grows, and rebuilds the sketch from the rows
/// of the frame after some rows leave it, since rows cannot be removed from a sketch.
#[derive(Debug)]
struct TupleSketchSlidingAccumulator {
    /// The keys and summaries of the current frame, in the order in which they leave it.
    rows: VecDeque<[ArrayRef; 2]>,
    accumulator: TupleSketchAccumulator,
    /// Whether rows left the frame after the sketch was built.
    is_stale: bool,
}

impl Accumulator for TupleSketchSlidingAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if !values[0].is_empty() {
            self.rows
                .push_back([Arc::clone(&values[0]), Arc::clone(&values[1])]);
            if !self.is_stale {
                self.accumulator.update_batch(values)?;
            }
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let mut count = values[0].len();
        self.is_stale |= count > 0;
        while count > 0 {
            let Some([keys, summaries]) = self.rows.pop_front() else {
                return internal_err!("{NAME} cannot remove rows from an empty window frame");
            };
            let len = keys.len();
            if len > count {
                let rest = len - count;
                self.rows
                    .push_front([keys.slice(count, rest), summaries.slice(count, rest)]);
            }
            count = count.saturating_sub(len);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // The replay is quadratic for frames such as `1 FOLLOWING AND UNBOUNDED FOLLOWING`, as in
        // Spark. Reading the rows in reverse or merging cached sketches would be faster, but gives
        // different estimates than Spark, since a sketch above its nominal size depends on the
        // order of the rows and on merging.
        // https://github.com/apache/spark/blob/v4.1.0/sql/core/src/main/scala/org/apache/spark/sql/execution/window/WindowFunctionFrame.scala#L636-L638
        if self.is_stale {
            self.accumulator.reset_sketch();
            for rows in &self.rows {
                self.accumulator.update_batch(rows)?;
            }
            self.is_stale = false;
        }
        self.accumulator.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.accumulator)
            + self.accumulator.size()
            + self.rows.capacity() * size_of::<[ArrayRef; 2]>()
            + self
                .rows
                .iter()
                .flatten()
                .map(|x| x.to_data().get_slice_memory_size().unwrap_or_default())
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        internal_err!("{NAME} over a sliding window frame has no partial state")
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        internal_err!("{NAME} over a sliding window frame has no partial state")
    }
}

/// Adds each distinct pair of key and summary to the sketch once.
#[derive(Debug)]
struct TupleSketchDistinctAccumulator {
    key_type: DataType,
    seen: HashSet<(ScalarValue, ScalarValue)>,
    accumulator: TupleSketchAccumulator,
}

/// Makes equal floating-point values in Spark (zeros and NaNs) have the same bits.
fn normalize(value: ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Float32(Some(x)) if x.is_nan() => ScalarValue::Float32(Some(f32::NAN)),
        ScalarValue::Float32(Some(x)) => ScalarValue::Float32(Some(x + 0.0)),
        ScalarValue::Float64(Some(x)) if x.is_nan() => ScalarValue::Float64(Some(f64::NAN)),
        ScalarValue::Float64(Some(x)) => ScalarValue::Float64(Some(x + 0.0)),
        value => value,
    }
}

impl Accumulator for TupleSketchDistinctAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (keys, summaries) = (&values[0], &values[1]);
        let mut is_new = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            let pair = (
                normalize(ScalarValue::try_from_array(keys, row)?),
                normalize(ScalarValue::try_from_array(summaries, row)?),
            );
            is_new.push(!pair.0.is_null() && !pair.1.is_null() && self.seen.insert(pair));
        }
        let is_new = is_new.into();
        self.accumulator.update_batch(&[
            datafusion::arrow::compute::filter(keys, &is_new)?,
            datafusion::arrow::compute::filter(summaries, &is_new)?,
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.accumulator.evaluate()
    }

    fn size(&self) -> usize {
        size_of_val(self) - size_of_val(&self.accumulator)
            + self.accumulator.size()
            + self.seen.capacity() * size_of::<(ScalarValue, ScalarValue)>()
            + self
                .seen
                .iter()
                .map(|(key, _)| key.size() - size_of_val(key))
                .sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list = |values: Vec<ScalarValue>, data_type: &DataType| -> Result<ScalarValue> {
            let array = if values.is_empty() {
                datafusion::arrow::array::new_empty_array(data_type)
            } else {
                ScalarValue::iter_to_array(values)?
            };
            Ok(SingleRowListArrayBuilder::new(array).build_list_scalar())
        };
        let (keys, summaries) = self.seen.iter().cloned().unzip();
        Ok(vec![
            list(keys, &self.key_type)?,
            list(summaries, &DataType::Float64)?,
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let keys = as_list_array(&states[0])?.iter();
        let summaries = as_list_array(&states[1])?.iter();
        for (keys, summaries) in keys.zip(summaries) {
            if let (Some(keys), Some(summaries)) = (keys, summaries) {
                self.update_batch(&[keys, summaries])?;
            }
        }
        // As in Spark, merging partial results trims the sketch to its nominal size.
        self.accumulator.union()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;

    use super::*;

    fn rows(key: i64, summary: f64) -> Vec<ArrayRef> {
        vec![
            Arc::new(Int64Array::from(vec![key])),
            Arc::new(Float64Array::from(vec![summary])),
        ]
    }

    fn summaries(accumulator: &mut TupleSketchAccumulator) -> Result<Vec<f64>> {
        let ScalarValue::Binary(Some(bytes)) = accumulator.evaluate()? else {
            return internal_err!("expected a sketch");
        };
        let mut summaries = deserialize_double_sketch(&bytes, NAME)?
            .iter()
            .map(|entry| entry.summary().value())
            .collect::<Vec<_>>();
        summaries.sort_by(f64::total_cmp);
        Ok(summaries)
    }

    #[test]
    fn test_update_after_merge() -> Result<()> {
        let create =
            || TupleSketchAccumulator::try_new(DEFAULT_LG_NOM_ENTRIES as u8, SummaryMode::Sum);
        let mut partial = create()?;
        partial.update_batch(&rows(1, 1.0))?;
        let state = partial.state()?.remove(0).to_array()?;

        let mut accumulator = create()?;
        accumulator.update_batch(&rows(3, 30.0))?;
        accumulator.merge_batch(&[Arc::clone(&state)])?;
        accumulator.update_batch(&rows(1, 10.0))?;
        accumulator.update_batch(&rows(2, 20.0))?;
        assert_eq!(summaries(&mut accumulator)?, vec![11.0, 20.0, 30.0]);
        // Evaluation does not add the rows again.
        assert_eq!(summaries(&mut accumulator)?, vec![11.0, 20.0, 30.0]);

        accumulator.merge_batch(&[state])?;
        accumulator.update_batch(&rows(2, 5.0))?;
        assert_eq!(summaries(&mut accumulator)?, vec![12.0, 25.0, 30.0]);
        Ok(())
    }
}
