// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, Date32Array, Date64Array,
    Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, DictionaryArray,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, PrimitiveArray, RecordBatch, StringArray,
    StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowPrimitiveType, DataType, Field, Int8Type, Int16Type, Int32Type,
    Int64Type, Schema as ArrowSchema, SchemaRef, TimeUnit, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use datafusion::common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions, execute_stream,
};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use sail_common::config::IcebergStatisticsConfig;
use serde::{Deserialize, Serialize};
use url::Url;

use super::alpha::{AlphaSketch, CompactSketchUnion, compact_sketch_estimate};
use crate::datasource::IcebergScan;
use crate::io::StoreContext;
use crate::io::puffin::{
    MAX_PUFFIN_STATS_BYTES, PUFFIN_MAGIC, append_puffin_footer_with_properties,
    is_replace_ancestor, read_puffin_blobs, read_puffin_file, read_puffin_file_with_limit,
};
use crate::operations::PreparedSnapshotCommit;
use crate::physical_plan::IcebergTableStatsExec;
use crate::physical_plan::write_location::resolve_metadata_directory;
use crate::procedure::rewrite_data_files::RewriteStatisticsMode;
use crate::spec::{
    BlobMetadata, Datum, Literal, Operation, PrimitiveLiteral, PrimitiveType, Schema, Snapshot,
    StatisticsFile, TableMetadata, TableUpdate, Type,
};
use crate::utils::conversions::array_value_to_literal;
use crate::wap::SnapshotCommitTarget;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableStatsColumnSpec {
    pub root_column: String,
    pub nested_path: Vec<String>,
    pub field_id: i32,
    pub primitive: PrimitiveType,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableStatsPlan {
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub field_ids: Vec<i32>,
}

/// Coordinator-planned write-time Puffin NDV collection settings carried to writers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteStatisticsPlan {
    pub columns: Vec<TableStatsColumnSpec>,
    pub min_rows: u64,
    pub max_value_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SketchUpdateOutcome {
    Updated,
    ValueTooLarge,
}

pub(crate) struct PrecomputedTableStats {
    pub(crate) snapshot_id: i64,
    pub(crate) sequence_number: i64,
    pub(crate) per_column_sketches: Vec<(i32, (Vec<u8>, i64))>,
}

impl PrecomputedTableStats {
    pub(crate) async fn to_statistics_file(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        metadata: &TableMetadata,
        snapshot: &Snapshot,
        path: String,
    ) -> Result<(StatisticsFile, Vec<u8>)> {
        let schema = snapshot_schema(metadata, snapshot).ok_or_else(|| {
            plan_datafusion_err!("Missing schema for snapshot {}", self.snapshot_id)
        })?;
        build_puffin_file(
            ctx,
            store,
            metadata
                .statistics
                .iter()
                .find(|file| file.snapshot_id == self.snapshot_id && file.key_metadata.is_none()),
            schema,
            self,
            path,
        )
        .await
    }
}

pub(crate) fn table_stats_sketch_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("field_id", DataType::Int32, false),
        Field::new("sketch_bytes", DataType::Binary, false),
    ]))
}

pub(crate) struct TableStatsPartitionAccumulator {
    columns: Vec<ColumnSketch>,
}

impl TableStatsPartitionAccumulator {
    pub(crate) fn try_new(
        input_schema: &ArrowSchema,
        specs: &[TableStatsColumnSpec],
    ) -> Result<Self> {
        let columns = specs
            .iter()
            .map(|spec| {
                let root_index = input_schema.index_of(&spec.root_column)?;
                Ok(ColumnSketch {
                    target: ColumnTarget {
                        root_index,
                        nested_path: spec.nested_path.clone(),
                        field_id: spec.field_id,
                        primitive: spec.primitive.clone(),
                    },
                    sketch: AlphaSketch::default(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { columns })
    }

    pub(crate) fn update(&mut self, batch: &RecordBatch) -> Result<()> {
        for col in &mut self.columns {
            col.update(batch)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<RecordBatch> {
        let count = self.columns.len();
        let mut field_ids = Vec::with_capacity(count);
        let mut sketches = BinaryBuilder::with_capacity(count, count.saturating_mul(1024));
        for col in self.columns {
            let field_id = col.target.field_id;
            let (compact, _) = col.sketch.compact();
            field_ids.push(field_id);
            sketches.append_value(&compact);
        }
        Ok(RecordBatch::try_new(
            table_stats_sketch_schema(),
            vec![
                Arc::new(Int32Array::from(field_ids)),
                Arc::new(sketches.finish()),
            ],
        )?)
    }
}

#[derive(Clone)]
struct ColumnTarget {
    root_index: usize,
    nested_path: Vec<String>,
    field_id: i32,
    primitive: PrimitiveType,
}

struct ColumnSketch {
    target: ColumnTarget,
    sketch: AlphaSketch,
}

#[inline]
fn validate_utc_timezone(timezone: Option<&str>, primitive: &PrimitiveType) -> Result<()> {
    if let Some(tz) = timezone
        && !["UTC", "+00:00", "Etc/UTC", "Z"]
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(tz.trim()))
    {
        return Err(DataFusionError::Execution(format!(
            "Arrow timestamp timezone {tz:?} is incompatible with Iceberg type {primitive}"
        )));
    }
    Ok(())
}

#[inline]
fn decimal_i128_minimal_be_bytes(value: i128) -> ([u8; 16], usize) {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start < bytes.len() - 1 {
        let current = bytes[start];
        let next = bytes[start + 1];
        let redundant_positive = current == 0x00 && (next & 0x80) == 0;
        let redundant_negative = current == 0xff && (next & 0x80) != 0;
        if redundant_positive || redundant_negative {
            start += 1;
        } else {
            break;
        }
    }
    (bytes, start)
}

#[inline]
fn for_each_valid_primitive<T: ArrowPrimitiveType>(
    array: &PrimitiveArray<T>,
    nulls: Option<&NullBuffer>,
    mut f: impl FnMut(T::Native) -> Result<()>,
) -> Result<SketchUpdateOutcome> {
    let values = array.values();
    match nulls {
        None => {
            for &value in values.iter() {
                f(value)?;
            }
        }
        Some(nulls) if nulls.null_count() == 0 => {
            for &value in values.iter() {
                f(value)?;
            }
        }
        Some(nulls) => {
            for (idx, &value) in values.iter().enumerate() {
                if nulls.is_valid(idx) {
                    f(value)?;
                }
            }
        }
    }
    Ok(SketchUpdateOutcome::Updated)
}

#[inline]
fn update_sketch_from_dictionary<K: ArrowDictionaryKeyType>(
    sketch: &mut AlphaSketch,
    primitive: &PrimitiveType,
    array: &ArrayRef,
    nulls: Option<&NullBuffer>,
    max_value_bytes: Option<usize>,
) -> Result<SketchUpdateOutcome>
where
    usize: TryFrom<K::Native>,
{
    let dict = array
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| DataFusionError::Internal("Expected DictionaryArray".to_string()))?;
    let values = dict.values();
    if values.is_empty() {
        return Ok(SketchUpdateOutcome::Updated);
    }
    let keys = dict.keys().values();
    let valid_keys = keys.len() - nulls.map_or(0, NullBuffer::null_count);
    let indices = keys.iter().enumerate().filter_map(|(row, &key)| {
        if nulls.is_some_and(|n| n.is_null(row)) {
            return None;
        }
        usize::try_from(key).ok().filter(|&idx| idx < values.len())
    });

    // A small slice can retain a large dictionary. When the indices fit in
    // less space than the dense mask, visit only the referenced values.
    if valid_keys < values.len() / size_of::<usize>() {
        let mut referenced = Vec::with_capacity(valid_keys);
        referenced.extend(indices);
        // Preserve dictionary order and avoid copying variable-width values.
        referenced.sort_unstable();
        referenced.dedup();
        for idx in referenced {
            let outcome = update_sketch_from_array_with_limit(
                sketch,
                primitive,
                &values.slice(idx, 1),
                None,
                max_value_bytes,
            )?;
            if outcome == SketchUpdateOutcome::ValueTooLarge {
                return Ok(outcome);
            }
        }
        return Ok(SketchUpdateOutcome::Updated);
    }

    let mut referenced = vec![false; values.len()];
    for idx in indices {
        referenced[idx] = true;
    }
    let referenced_mask = NullBuffer::new(BooleanBuffer::from(referenced));
    update_sketch_from_array_with_limit(
        sketch,
        primitive,
        values,
        Some(&referenced_mask),
        max_value_bytes,
    )
}

#[inline(always)]
fn update_var_bytes<'a>(
    sketch: &mut AlphaSketch,
    bytes: &'a [u8],
    prev: &mut Option<&'a [u8]>,
    max_value_bytes: Option<usize>,
) -> bool {
    if let Some(limit) = max_value_bytes
        && bytes.len() > limit
    {
        return false;
    }
    if *prev == Some(bytes) {
        return true;
    }
    sketch.update_bytes(bytes);
    *prev = Some(bytes);
    true
}

fn update_sketch_from_array(
    sketch: &mut AlphaSketch,
    primitive: &PrimitiveType,
    array: &ArrayRef,
    enclosing_nulls: Option<&NullBuffer>,
) -> Result<()> {
    let _ = update_sketch_from_array_with_limit(sketch, primitive, array, enclosing_nulls, None)?;
    Ok(())
}

fn update_sketch_from_array_with_limit(
    sketch: &mut AlphaSketch,
    primitive: &PrimitiveType,
    array: &ArrayRef,
    enclosing_nulls: Option<&NullBuffer>,
    max_value_bytes: Option<usize>,
) -> Result<SketchUpdateOutcome> {
    if array.is_empty() {
        return Ok(SketchUpdateOutcome::Updated);
    }
    let combined_nulls = NullBuffer::union(enclosing_nulls, array.logical_nulls().as_ref());
    let nulls = combined_nulls.as_ref();
    if nulls.is_some_and(|n| n.null_count() == array.len()) {
        return Ok(SketchUpdateOutcome::Updated);
    }

    if let DataType::Dictionary(key_type, _) = array.data_type() {
        return match key_type.as_ref() {
            DataType::Int8 => update_sketch_from_dictionary::<Int8Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::Int16 => update_sketch_from_dictionary::<Int16Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::Int32 => update_sketch_from_dictionary::<Int32Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::Int64 => update_sketch_from_dictionary::<Int64Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::UInt8 => update_sketch_from_dictionary::<UInt8Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::UInt16 => update_sketch_from_dictionary::<UInt16Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::UInt32 => update_sketch_from_dictionary::<UInt32Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            DataType::UInt64 => update_sketch_from_dictionary::<UInt64Type>(
                sketch,
                primitive,
                array,
                nulls,
                max_value_bytes,
            ),
            _ => Err(DataFusionError::Execution(format!(
                "Unsupported Arrow dictionary key type {key_type:?}"
            ))),
        };
    }

    match (primitive, array.data_type()) {
        (PrimitiveType::Unknown, _) => {
            return Err(DataFusionError::Execution(
                "Iceberg unknown type cannot contain a non-null value".to_string(),
            ));
        }
        (PrimitiveType::Boolean, DataType::Boolean) => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected BooleanArray".to_string()))?;
            let mut seen_false = false;
            let mut seen_true = false;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if arr.value(row) {
                            seen_true = true;
                        } else {
                            seen_false = true;
                        }
                        if seen_false && seen_true {
                            break;
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            if arr.value(row) {
                                seen_true = true;
                            } else {
                                seen_false = true;
                            }
                            if seen_false && seen_true {
                                break;
                            }
                        }
                    }
                }
            }
            if seen_false {
                sketch.update_u8(0);
            }
            if seen_true {
                sketch.update_u8(1);
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (PrimitiveType::Int, DataType::Int32) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(v as u32);
                Ok(())
            });
        }
        (PrimitiveType::Int, DataType::Int16) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int16Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(i32::from(v) as u32);
                Ok(())
            });
        }
        (PrimitiveType::Int, DataType::Int8) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int8Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(i32::from(v) as u32);
                Ok(())
            });
        }
        (PrimitiveType::Int, DataType::UInt16) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected UInt16Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(i32::from(v) as u32);
                Ok(())
            });
        }
        (PrimitiveType::Int, DataType::UInt8) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected UInt8Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(i32::from(v) as u32);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::Int64) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int64Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(v as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::Int32) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::Int16) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int16Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::Int8) => {
            let arr = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Int8Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::UInt32) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected UInt32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::UInt16) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected UInt16Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Long, DataType::UInt8) => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected UInt8Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(i64::from(v) as u64);
                Ok(())
            });
        }
        (PrimitiveType::Float, DataType::Float32) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Float32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(v.to_bits());
                Ok(())
            });
        }
        (PrimitiveType::Double, DataType::Float64) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Float64Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(v.to_bits());
                Ok(())
            });
        }
        (PrimitiveType::Double, DataType::Float32) => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Float32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u64_le(f64::from(v).to_bits());
                Ok(())
            });
        }
        (PrimitiveType::Date, DataType::Date32) => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Date32Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                sketch.update_u32_le(v as u32);
                Ok(())
            });
        }
        (PrimitiveType::Date, DataType::Date64) => {
            const MILLIS_PER_DAY: i64 = 86_400_000;
            let arr = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| DataFusionError::Internal("Expected Date64Array".to_string()))?;
            return for_each_valid_primitive(arr, nulls, |v| {
                if v.rem_euclid(MILLIS_PER_DAY) != 0 {
                    return Err(DataFusionError::Execution(
                        "Arrow Date64 value has a time-of-day component and cannot represent an Iceberg date".to_string(),
                    ));
                }
                let days = i32::try_from(v / MILLIS_PER_DAY).map_err(|_| {
                    DataFusionError::Execution(
                        "Arrow Date64 value is outside the Iceberg date range".to_string(),
                    )
                })?;
                sketch.update_u32_le(days as u32);
                Ok(())
            });
        }
        (PrimitiveType::Time, DataType::Time64(TimeUnit::Microsecond)) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected Time64MicrosecondArray".to_string())
                })?;
            return for_each_valid_primitive(arr, nulls, |v| {
                if !(0..86_400_000_000).contains(&v) {
                    return Err(DataFusionError::Execution(format!(
                        "Arrow time value {v} is outside the Iceberg time-of-day range"
                    )));
                }
                sketch.update_u64_le(v as u64);
                Ok(())
            });
        }
        (PrimitiveType::Time, DataType::Time32(TimeUnit::Second)) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected Time32SecondArray".to_string())
                })?;
            return for_each_valid_primitive(arr, nulls, |v| {
                let micros = i64::from(v).checked_mul(1_000_000).ok_or_else(|| {
                    DataFusionError::Execution(
                        "Arrow time value overflows Iceberg time".to_string(),
                    )
                })?;
                if !(0..86_400_000_000).contains(&micros) {
                    return Err(DataFusionError::Execution(format!(
                        "Arrow time value {micros} is outside the Iceberg time-of-day range"
                    )));
                }
                sketch.update_u64_le(micros as u64);
                Ok(())
            });
        }
        (PrimitiveType::Time, DataType::Time32(TimeUnit::Millisecond)) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected Time32MillisecondArray".to_string())
                })?;
            return for_each_valid_primitive(arr, nulls, |v| {
                let micros = i64::from(v).checked_mul(1_000).ok_or_else(|| {
                    DataFusionError::Execution(
                        "Arrow time value overflows Iceberg time".to_string(),
                    )
                })?;
                if !(0..86_400_000_000).contains(&micros) {
                    return Err(DataFusionError::Execution(format!(
                        "Arrow time value {micros} is outside the Iceberg time-of-day range"
                    )));
                }
                sketch.update_u64_le(micros as u64);
                Ok(())
            });
        }
        (PrimitiveType::Time, DataType::Time64(TimeUnit::Nanosecond)) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected Time64NanosecondArray".to_string())
                })?;
            return for_each_valid_primitive(arr, nulls, |v| {
                if v.rem_euclid(1_000) != 0 {
                    return Err(DataFusionError::Execution(
                        "Arrow Nanosecond value cannot be represented as Iceberg time without precision loss".to_string(),
                    ));
                }
                let micros = v / 1_000;
                if !(0..86_400_000_000).contains(&micros) {
                    return Err(DataFusionError::Execution(format!(
                        "Arrow time value {micros} is outside the Iceberg time-of-day range"
                    )));
                }
                sketch.update_u64_le(micros as u64);
                Ok(())
            });
        }
        (PrimitiveType::Timestamp | PrimitiveType::Timestamptz, DataType::Timestamp(unit, tz)) => {
            validate_utc_timezone(tz.as_deref(), primitive)?;
            match unit {
                TimeUnit::Microsecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampMicrosecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        sketch.update_u64_le(v as u64);
                        Ok(())
                    });
                }
                TimeUnit::Millisecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampMillisecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let scaled = v.checked_mul(1_000).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Millisecond value overflows Iceberg {primitive}"
                            ))
                        })?;
                        sketch.update_u64_le(scaled as u64);
                        Ok(())
                    });
                }
                TimeUnit::Second => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected TimestampSecondArray".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let scaled = v.checked_mul(1_000_000).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Second value overflows Iceberg {primitive}"
                            ))
                        })?;
                        sketch.update_u64_le(scaled as u64);
                        Ok(())
                    });
                }
                TimeUnit::Nanosecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampNanosecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        if v.rem_euclid(1_000) != 0 {
                            return Err(DataFusionError::Execution(format!(
                                "Arrow Nanosecond value cannot be represented as Iceberg {primitive} without precision loss"
                            )));
                        }
                        sketch.update_u64_le((v / 1_000) as u64);
                        Ok(())
                    });
                }
            }
        }
        (
            PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs,
            DataType::Timestamp(unit, tz),
        ) => {
            validate_utc_timezone(tz.as_deref(), primitive)?;
            match unit {
                TimeUnit::Nanosecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampNanosecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        sketch.update_u64_le(v as u64);
                        Ok(())
                    });
                }
                TimeUnit::Microsecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampMicrosecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let scaled = v.checked_mul(1_000).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Microsecond value overflows Iceberg {primitive}"
                            ))
                        })?;
                        sketch.update_u64_le(scaled as u64);
                        Ok(())
                    });
                }
                TimeUnit::Millisecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal(
                                "Expected TimestampMillisecondArray".to_string(),
                            )
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let scaled = v.checked_mul(1_000_000).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Millisecond value overflows Iceberg {primitive}"
                            ))
                        })?;
                        sketch.update_u64_le(scaled as u64);
                        Ok(())
                    });
                }
                TimeUnit::Second => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected TimestampSecondArray".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let scaled = v.checked_mul(1_000_000_000).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Second value overflows Iceberg {primitive}"
                            ))
                        })?;
                        sketch.update_u64_le(scaled as u64);
                        Ok(())
                    });
                }
            }
        }
        (
            PrimitiveType::Decimal {
                precision: target_precision,
                scale: target_scale,
            },
            DataType::Decimal128(source_precision, source_scale)
            | DataType::Decimal64(source_precision, source_scale)
            | DataType::Decimal32(source_precision, source_scale)
            | DataType::Decimal256(source_precision, source_scale),
        ) => {
            let source_scale = u32::try_from(*source_scale).map_err(|_| {
                DataFusionError::Execution(format!(
                    "Arrow decimal scale {source_scale} is invalid for Iceberg type {primitive}"
                ))
            })?;
            if source_scale != *target_scale {
                return Err(DataFusionError::Execution(format!(
                    "Arrow decimal scale {source_scale} does not match Iceberg scale {target_scale}"
                )));
            }
            if u32::from(*source_precision) > *target_precision {
                return Err(DataFusionError::Execution(format!(
                    "Arrow decimal precision {source_precision} exceeds Iceberg precision {target_precision}"
                )));
            }
            if *target_scale > *target_precision {
                return Err(DataFusionError::Execution(format!(
                    "Iceberg decimal scale {target_scale} exceeds precision {target_precision}"
                )));
            }
            match array.data_type() {
                DataType::Decimal128(_, _) => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<Decimal128Array>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected Decimal128Array".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let (bytes, start) = decimal_i128_minimal_be_bytes(v);
                        sketch.update_bytes(&bytes[start..]);
                        Ok(())
                    });
                }
                DataType::Decimal64(_, _) => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<Decimal64Array>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected Decimal64Array".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let (bytes, start) = decimal_i128_minimal_be_bytes(i128::from(v));
                        sketch.update_bytes(&bytes[start..]);
                        Ok(())
                    });
                }
                DataType::Decimal32(_, _) => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<Decimal32Array>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected Decimal32Array".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let (bytes, start) = decimal_i128_minimal_be_bytes(i128::from(v));
                        sketch.update_bytes(&bytes[start..]);
                        Ok(())
                    });
                }
                DataType::Decimal256(_, _) => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<Decimal256Array>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("Expected Decimal256Array".to_string())
                        })?;
                    return for_each_valid_primitive(arr, nulls, |v| {
                        let value = v.to_i128().ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Arrow Decimal256 value overflows Iceberg type {primitive}"
                            ))
                        })?;
                        let (bytes, start) = decimal_i128_minimal_be_bytes(value);
                        sketch.update_bytes(&bytes[start..]);
                        Ok(())
                    });
                }
                _ => unreachable!(),
            }
        }
        (PrimitiveType::String, DataType::Utf8) => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected StringArray".to_string()))?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(
                            sketch,
                            arr.value(row).as_bytes(),
                            &mut prev,
                            max_value_bytes,
                        ) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(
                                sketch,
                                arr.value(row).as_bytes(),
                                &mut prev,
                                max_value_bytes,
                            )
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (PrimitiveType::String, DataType::LargeUtf8) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected LargeStringArray".to_string())
                })?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(
                            sketch,
                            arr.value(row).as_bytes(),
                            &mut prev,
                            max_value_bytes,
                        ) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(
                                sketch,
                                arr.value(row).as_bytes(),
                                &mut prev,
                                max_value_bytes,
                            )
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (PrimitiveType::String, DataType::Utf8View) => {
            let arr = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected StringViewArray".to_string()))?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(
                            sketch,
                            arr.value(row).as_bytes(),
                            &mut prev,
                            max_value_bytes,
                        ) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(
                                sketch,
                                arr.value(row).as_bytes(),
                                &mut prev,
                                max_value_bytes,
                            )
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (PrimitiveType::Uuid, DataType::FixedSizeBinary(size)) => {
            if *size != 16 {
                return Err(DataFusionError::Execution(format!(
                    "Arrow fixed-size binary width {size} does not match Iceberg width 16"
                )));
            }
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected FixedSizeBinaryArray".to_string())
                })?;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        let bytes: [u8; 16] = arr.value(row).try_into().map_err(|_| {
                            DataFusionError::Execution(
                                "Iceberg UUID value must contain exactly 16 bytes".to_string(),
                            )
                        })?;
                        sketch.update_bytes_16(bytes);
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            let bytes: [u8; 16] = arr.value(row).try_into().map_err(|_| {
                                DataFusionError::Execution(
                                    "Iceberg UUID value must contain exactly 16 bytes".to_string(),
                                )
                            })?;
                            sketch.update_bytes_16(bytes);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (PrimitiveType::Fixed(expected), DataType::FixedSizeBinary(size)) => {
            let physical_size = u64::try_from(*size).map_err(|_| {
                DataFusionError::Execution(format!(
                    "Arrow fixed-size binary width {size} is invalid for {primitive}"
                ))
            })?;
            if physical_size != *expected {
                return Err(DataFusionError::Execution(format!(
                    "Arrow fixed-size binary width {physical_size} does not match Iceberg width {expected}"
                )));
            }
            if let Some(limit) = max_value_bytes
                && physical_size > limit as u64
            {
                return Ok(SketchUpdateOutcome::ValueTooLarge);
            }
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected FixedSizeBinaryArray".to_string())
                })?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        let _ = update_var_bytes(sketch, arr.value(row), &mut prev, None);
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            let _ = update_var_bytes(sketch, arr.value(row), &mut prev, None);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (
            PrimitiveType::Binary
            | PrimitiveType::Geometry { .. }
            | PrimitiveType::Geography { .. },
            DataType::Binary,
        ) => {
            let arr = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected BinaryArray".to_string()))?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes)
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (
            PrimitiveType::Binary
            | PrimitiveType::Geometry { .. }
            | PrimitiveType::Geography { .. },
            DataType::LargeBinary,
        ) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected LargeBinaryArray".to_string())
                })?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes)
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        (
            PrimitiveType::Binary
            | PrimitiveType::Geometry { .. }
            | PrimitiveType::Geography { .. },
            DataType::BinaryView,
        ) => {
            let arr = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryViewArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected BinaryViewArray".to_string()))?;
            let mut prev = None;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        if !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes) {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row)
                            && !update_var_bytes(sketch, arr.value(row), &mut prev, max_value_bytes)
                        {
                            return Ok(SketchUpdateOutcome::ValueTooLarge);
                        }
                    }
                }
            }
            return Ok(SketchUpdateOutcome::Updated);
        }
        _ => {}
    }

    // Fallback for uncommon Arrow array encodings (e.g. variable binary for UUID/Fixed).
    let check_var_limit = matches!(
        primitive,
        PrimitiveType::String
            | PrimitiveType::Binary
            | PrimitiveType::Fixed(_)
            | PrimitiveType::Geometry { .. }
            | PrimitiveType::Geography { .. }
    );
    let ty = Type::Primitive(primitive.clone());
    for row in 0..array.len() {
        if nulls.is_some_and(|n| n.is_null(row)) {
            continue;
        }
        if let Some(Literal::Primitive(value)) =
            array_value_to_literal(array, row, &ty).map_err(DataFusionError::Execution)?
        {
            let bytes = Datum::new(primitive.clone(), value)
                .to_bytes()
                .map_err(DataFusionError::Execution)?;
            if check_var_limit
                && let Some(limit) = max_value_bytes
                && bytes.len() > limit
            {
                return Ok(SketchUpdateOutcome::ValueTooLarge);
            }
            sketch.update_bytes(&bytes);
        }
    }
    Ok(SketchUpdateOutcome::Updated)
}

impl ColumnSketch {
    fn update(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut array: &ArrayRef = batch.column(self.target.root_index);
        let mut enclosing_nulls: Option<NullBuffer> = None;
        for field_name in &self.target.nested_path {
            let parent = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| plan_datafusion_err!("Expected struct parent for {field_name}"))?;
            // The child's validity must include all enclosing nullable structs without flattening
            // unrelated sibling fields.
            enclosing_nulls = NullBuffer::union(enclosing_nulls.as_ref(), parent.nulls());
            let index = parent
                .fields()
                .find(field_name)
                .ok_or_else(|| plan_datafusion_err!("Missing struct field {field_name}"))?
                .0;
            array = parent.column(index);
        }
        update_sketch_from_array(
            &mut self.sketch,
            &self.target.primitive,
            array,
            enclosing_nulls.as_ref(),
        )
    }
}

pub(crate) fn select_columns(
    schema: &Schema,
    names: Option<&[String]>,
) -> Result<Vec<TableStatsColumnSpec>> {
    let fields = match names {
        Some(names) => names
            .iter()
            .map(|name| {
                schema
                    .field_by_name(name)
                    .ok_or_else(|| plan_datafusion_err!("Can't find column {name}"))
            })
            .collect::<Result<Vec<_>>>()?,
        None => schema
            .fields()
            .iter()
            .filter(|f| matches!(f.field_type.as_ref(), Type::Primitive(p) if *p != PrimitiveType::Variant))
            .collect(),
    };
    if fields.is_empty() {
        return plan_err!("No columns found to compute stats");
    }
    let mut seen = HashSet::new();
    fields
        .into_iter()
        .filter(|f| seen.insert(f.id))
        .map(|f| {
            let primitive = match f.field_type.as_ref() {
                Type::Primitive(p) if *p != PrimitiveType::Variant => p,
                _ => {
                    return plan_err!(
                        "Can't compute stats on non-primitive type column: {}",
                        f.name
                    );
                }
            };
            let path = schema
                .field_path_by_id(f.id)
                .ok_or_else(|| plan_datafusion_err!("Expected a row-level field: {}", f.name))?;
            Ok(TableStatsColumnSpec {
                field_id: f.id,
                primitive: primitive.clone(),
                root_column: path[0].name.clone(),
                nested_path: path[1..].iter().map(|field| field.name.clone()).collect(),
            })
        })
        .collect()
}

fn select_eligible_columns_by_field_ids(
    schema: &Schema,
    candidate_ids: impl IntoIterator<Item = i32>,
    max_columns: usize,
) -> Vec<TableStatsColumnSpec> {
    let mut seen = HashSet::new();
    let mut specs = Vec::new();
    for id in candidate_ids {
        if !seen.insert(id) {
            continue;
        }
        let Some(field) = schema.field_by_id(id) else {
            continue;
        };
        let Type::Primitive(primitive) = field.field_type.as_ref() else {
            continue;
        };
        if *primitive == PrimitiveType::Variant {
            continue;
        }
        let Some(path) = schema.field_path_by_id(id) else {
            continue;
        };
        specs.push(TableStatsColumnSpec {
            field_id: id,
            primitive: primitive.clone(),
            root_column: path[0].name.clone(),
            nested_path: path[1..].iter().map(|f| f.name.clone()).collect(),
        });
        if max_columns > 0 && specs.len() == max_columns {
            break;
        }
    }
    specs
}

pub(crate) fn repartition_scan_for_stats(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
    config: &datafusion::config::ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    if target_partitions <= 1 {
        return Ok(plan);
    }
    if plan.children().is_empty() {
        return Ok(plan
            .repartitioned(target_partitions, config)?
            .unwrap_or(plan));
    }
    let can_descend = plan
        .downcast_ref::<datafusion::physical_plan::projection::ProjectionExec>()
        .is_some()
        || plan
            .downcast_ref::<datafusion::physical_plan::filter::FilterExec>()
            .is_some()
        || plan
            .downcast_ref::<datafusion::physical_plan::union::UnionExec>()
            .is_some()
        || plan.is::<crate::physical_plan::IcebergStatisticsExec>();
    if !can_descend {
        return Ok(plan);
    }
    let mut changed = false;
    let mut new_children = Vec::with_capacity(plan.children().len());
    for child in plan.children() {
        let updated = repartition_scan_for_stats(Arc::clone(child), target_partitions, config)?;
        changed |= !Arc::ptr_eq(&updated, child);
        new_children.push(updated);
    }
    if changed {
        plan.replace_children(
            new_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    } else {
        Ok(plan)
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/NDVSketchUtil.java
pub(super) async fn compute(
    ctx: &TaskContext,
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    names: Option<&[String]>,
    path: String,
) -> Result<(StatisticsFile, Vec<u8>)> {
    let schema = snapshot_schema(metadata, snapshot).ok_or_else(|| {
        plan_datafusion_err!("Missing schema for snapshot {}", snapshot.snapshot_id())
    })?;
    let selected = select_columns(schema, names)?;
    compute_for_selected_columns(ctx, url, metadata, snapshot, schema, selected)
        .await?
        .to_statistics_file(ctx, store, metadata, snapshot, path)
        .await
}

async fn compute_for_selected_columns(
    ctx: &TaskContext,
    url: &Url,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    schema: &Schema,
    selected: Vec<TableStatsColumnSpec>,
) -> Result<PrecomputedTableStats> {
    let mut scan = IcebergScan::new(
        url,
        schema.clone(),
        snapshot.clone(),
        metadata.partition_specs.clone(),
        metadata.default_spec_id,
    )?;
    scan.set_table_metadata(metadata)?;
    let projection: Vec<usize> = selected
        .iter()
        .map(|col| scan.schema().index_of(&col.root_column))
        .collect::<std::result::Result<BTreeSet<_>, _>>()?
        .into_iter()
        .collect();
    let session = SessionStateBuilder::new()
        .with_default_features()
        .with_session_id(ctx.session_id())
        .with_config(ctx.session_config().clone())
        .with_runtime_env(ctx.runtime_env())
        .build();
    let plan = scan
        .create_physical_plan(&session, Some(&projection), &[], None, None)
        .await?;
    let plan = repartition_scan_for_stats(
        plan,
        session.config().target_partitions(),
        session.config_options(),
    )?;
    let stats_plan = TableStatsPlan {
        snapshot_id: snapshot.snapshot_id(),
        sequence_number: snapshot.sequence_number(),
        field_ids: selected.iter().map(|col| col.field_id).collect(),
    };
    let worker = Arc::new(IcebergTableStatsExec::try_new(plan, selected)?);
    let stream = execute_stream(worker, session.task_ctx())?;
    merge_sketch_stream(&stats_plan, stream).await
}
// SPDX-SnippetEnd

const THETA_BLOB_TYPE: &str = "apache-datasketches-theta-v1";
const UUID_ENCODING: &str = "sail.uuid-encoding";

fn snapshot_schema<'a>(metadata: &'a TableMetadata, snapshot: &Snapshot) -> Option<&'a Schema> {
    match snapshot.schema_id() {
        Some(id) => metadata.schemas.iter().find(|s| s.schema_id() == id),
        None => metadata.current_schema(),
    }
}

fn statistics_file_path(
    metadata: &TableMetadata,
    table_url: &Url,
    snapshot_id: i64,
) -> Result<String> {
    let filename = format!("{snapshot_id}-{}.stats", uuid::Uuid::new_v4());
    let directory = resolve_metadata_directory(&metadata.properties, table_url)?;
    match &directory {
        Some(url) => url
            .join(&filename)
            .map(|url| url.to_string())
            .map_err(|error| plan_datafusion_err!("Invalid metadata path: {error}")),
        None => crate::table::metadata_loader::relative_metadata_location(
            table_url,
            &format!("metadata/{filename}"),
        ),
    }
}

struct ExactStatistics<'a> {
    file: &'a StatisticsFile,
    replace_chain_ids: HashSet<i64>,
    snapshots_by_id: HashMap<i64, &'a Snapshot>,
    schemas_by_id: HashMap<i32, &'a Schema>,
}

/// Walks the `parent_snapshot_id` chain crossing only `Operation::Replace` steps to find an
/// exact, unencrypted `StatisticsFile` whose logical data matches `starting_snapshot_id`.
fn find_exact_replace_chain_statistics(
    metadata: &TableMetadata,
    starting_snapshot_id: i64,
) -> Option<ExactStatistics<'_>> {
    let snapshots_by_id: HashMap<i64, &Snapshot> = metadata
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s))
        .collect();
    let mut replace_chain_ids = HashSet::new();
    let mut current = Some(starting_snapshot_id);
    while let Some(snapshot_id) = current {
        if !replace_chain_ids.insert(snapshot_id) {
            break;
        }
        if let Some(file) = metadata
            .statistics
            .iter()
            .find(|f| f.snapshot_id == snapshot_id)
        {
            if file.key_metadata.is_some() {
                return None;
            }
            let mut replace_ancestor_cache = HashMap::new();
            let has_stale_theta = file.blob_metadata.iter().any(|blob| {
                !valid_for_replace_chain(
                    &snapshots_by_id,
                    &replace_chain_ids,
                    snapshot_id,
                    blob,
                    &mut replace_ancestor_cache,
                )
            });
            if has_stale_theta {
                return None;
            }
            return Some(ExactStatistics {
                file,
                replace_chain_ids,
                snapshots_by_id,
                schemas_by_id: metadata
                    .schemas
                    .iter()
                    .map(|s| (s.schema_id(), s))
                    .collect(),
            });
        }
        let Some(snapshot) = snapshots_by_id.get(&snapshot_id) else {
            break;
        };
        if snapshot.summary().operation != Operation::Replace {
            break;
        }
        current = snapshot.parent_snapshot_id();
    }
    None
}

fn valid_for_replace_chain(
    snapshots_by_id: &HashMap<i64, &Snapshot>,
    replace_chain_ids: &HashSet<i64>,
    file_snapshot_id: i64,
    blob: &BlobMetadata,
    replace_ancestor_cache: &mut HashMap<(i64, i64), bool>,
) -> bool {
    if blob.r#type != THETA_BLOB_TYPE
        || blob.fields.len() != 1
        || replace_chain_ids.contains(&blob.snapshot_id)
    {
        return true;
    }
    *replace_ancestor_cache
        .entry((file_snapshot_id, blob.snapshot_id))
        .or_insert_with(|| {
            is_replace_ancestor(file_snapshot_id, blob.snapshot_id, |id| {
                snapshots_by_id.get(&id).copied()
            })
        })
}

/// Per the Iceberg table specification, `TableMetadata.statistics[*].blob_metadata[*].properties`
/// may store a subset of the corresponding Puffin footer blob's `properties`.
fn blob_metadata_matches_footer_blob(
    table_blob: &BlobMetadata,
    footer_blob: &BlobMetadata,
) -> bool {
    table_blob.r#type == footer_blob.r#type
        && table_blob.snapshot_id == footer_blob.snapshot_id
        && table_blob.sequence_number == footer_blob.sequence_number
        && table_blob.fields == footer_blob.fields
        && table_blob
            .properties
            .iter()
            .all(|(k, v)| footer_blob.properties.get(k) == Some(v))
}

fn take_matching_table_blob_metadata<'a>(
    source_metadata: &'a [BlobMetadata],
    unmatched: &mut [bool],
    footer_blob: &BlobMetadata,
) -> Option<&'a BlobMetadata> {
    let best_idx = source_metadata
        .iter()
        .enumerate()
        .filter(|&(idx, candidate)| {
            unmatched[idx] && blob_metadata_matches_footer_blob(candidate, footer_blob)
        })
        .max_by_key(|(_, candidate)| candidate.properties.len())
        .map(|(idx, _)| idx)?;
    unmatched[best_idx] = false;
    Some(&source_metadata[best_idx])
}

/// Walks the `parent_snapshot_id` chain across any operation to find the nearest unencrypted
/// ancestor `StatisticsFile`.
pub(crate) fn find_nearest_ancestor_statistics(
    metadata: &TableMetadata,
    starting_snapshot_id: i64,
) -> Option<&StatisticsFile> {
    let snapshots_by_id: HashMap<i64, &Snapshot> = metadata
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s))
        .collect();
    let mut visited = HashSet::new();
    let mut current = Some(starting_snapshot_id);
    while let Some(snapshot_id) = current {
        if !visited.insert(snapshot_id) {
            break;
        }
        if let Some(file) = metadata
            .statistics
            .iter()
            .find(|f| f.snapshot_id == snapshot_id && f.key_metadata.is_none())
        {
            return Some(file);
        }
        let Some(snapshot) = snapshots_by_id.get(&snapshot_id) else {
            break;
        };
        current = snapshot.parent_snapshot_id();
    }
    None
}

pub(crate) struct PuffinInheritanceTarget<'a> {
    pub(crate) snapshots: &'a [Snapshot],
    pub(crate) replace_chain_ids: &'a HashSet<i64>,
    pub(crate) new_snapshot_id: i64,
    pub(crate) schema: &'a Schema,
    pub(crate) target_path: String,
}

/// Copies retained Puffin blobs from `source` to a new Puffin file for `target.new_snapshot_id`
/// by transferring each blob's raw stored (still compressed) bytes verbatim without
/// decompressing or recompressing.
pub(crate) async fn inherit_puffin_raw(
    ctx: &TaskContext,
    store: &StoreContext,
    source: &StatisticsFile,
    target: PuffinInheritanceTarget<'_>,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    inherit_puffin_raw_with_limit(ctx, store, source, target, MAX_PUFFIN_STATS_BYTES).await
}

async fn inherit_puffin_raw_with_limit(
    ctx: &TaskContext,
    store: &StoreContext,
    source: &StatisticsFile,
    target: PuffinInheritanceTarget<'_>,
    max_bytes: u64,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    if source.key_metadata.is_some() {
        return Ok(None);
    }
    let (storage, object) = store.statistics_object(ctx, &source.statistics_path)?;
    let response = storage.get(&object).await?;
    if response.meta.size > max_bytes {
        log::warn!(
            "Skipping Iceberg Puffin inheritance because source statistics file '{}' size {} exceeds limit {max_bytes}",
            source.statistics_path,
            response.meta.size
        );
        return Ok(None);
    }
    let content = response.bytes().await?;
    if content.len() as u64 > max_bytes {
        log::warn!(
            "Skipping Iceberg Puffin inheritance because source statistics file '{}' size {} exceeds limit {max_bytes}",
            source.statistics_path,
            content.len()
        );
        return Ok(None);
    }
    let stored =
        read_puffin_file_with_limit(&content, usize::try_from(max_bytes).unwrap_or(usize::MAX))?;
    let snapshots_by_id: HashMap<i64, &Snapshot> = target
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s))
        .collect();

    let mut bytes = PUFFIN_MAGIC.to_vec();
    let mut descriptors = Vec::with_capacity(stored.blobs.len());
    let mut blob_metadata = Vec::with_capacity(source.blob_metadata.len());
    let mut unmatched_source_metadata = vec![true; source.blob_metadata.len()];
    let mut replace_ancestor_cache = HashMap::new();

    for (mut descriptor, payload) in stored.blobs {
        let blob: BlobMetadata = serde_json::from_value(descriptor.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if !valid_for_replace_chain(
            &snapshots_by_id,
            target.replace_chain_ids,
            source.snapshot_id,
            &blob,
            &mut replace_ancestor_cache,
        ) {
            return Ok(None);
        }
        // Retain all non-Theta blobs verbatim; for single-field Theta sketches, drop fields
        // that no longer exist in the target schema.
        if blob.r#type == THETA_BLOB_TYPE
            && blob.fields.len() == 1
            && target.schema.field_by_id(blob.fields[0]).is_none()
        {
            continue;
        }
        descriptor["offset"] = bytes.len().into();
        bytes.extend_from_slice(&payload);
        let matched = take_matching_table_blob_metadata(
            &source.blob_metadata,
            &mut unmatched_source_metadata,
            &blob,
        )
        .cloned();
        descriptors.push(descriptor);
        blob_metadata.extend(matched);
    }

    if descriptors.is_empty() {
        return Ok(None);
    }

    let footer = append_puffin_footer_with_properties(&mut bytes, descriptors, stored.properties)?;
    Ok(Some((
        StatisticsFile {
            snapshot_id: target.new_snapshot_id,
            statistics_path: target.target_path,
            file_size_in_bytes: bytes.len() as i64,
            file_footer_size_in_bytes: footer,
            key_metadata: None,
            blob_metadata,
        },
        bytes,
    )))
}

/// Prepares a Puffin `StatisticsFile` and raw bytes for a `rewrite_data_files` snapshot:
/// - Pure file reorganization (or when an exact `Replace`-chain Puffin already exists):
///   raw compressed blob bytes are passed through without decompression or recompression.
/// - MoR delete digestion without exact parent stats: when enabled by `mode`, bypass-recomputes
///   fresh Theta sketches on `new_snapshot` to self-heal stale statistics.
pub(crate) async fn prepare_rewrite_statistics(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    metadata: &TableMetadata,
    new_snapshot: &Snapshot,
    mode: RewriteStatisticsMode,
    digested_deletes: bool,
    allow_inline_recompute: bool,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    if mode == RewriteStatisticsMode::None {
        return Ok(None);
    }
    let Some(parent_id) = new_snapshot.parent_snapshot_id() else {
        return Ok(None);
    };
    let schema = match new_snapshot.schema_id() {
        Some(id) => metadata.schemas.iter().find(|s| s.schema_id() == id),
        None => metadata.current_schema(),
    };
    let Some(schema) = schema else {
        return Ok(None);
    };

    if !(digested_deletes && mode == RewriteStatisticsMode::Refresh)
        && let Some(exact) = find_exact_replace_chain_statistics(metadata, parent_id)
    {
        let target_path = statistics_file_path(metadata, table_url, new_snapshot.snapshot_id())?;
        crate::procedure::expire_snapshots::checked_metadata_path(store, table_url, &target_path)?;
        return match inherit_puffin_raw(
            ctx,
            store,
            exact.file,
            PuffinInheritanceTarget {
                snapshots: &metadata.snapshots,
                replace_chain_ids: &exact.replace_chain_ids,
                new_snapshot_id: new_snapshot.snapshot_id(),
                schema,
                target_path,
            },
        )
        .await
        {
            Ok(result) => Ok(result),
            Err(error) => {
                log::warn!(
                    "Skipping Iceberg Puffin inheritance during rewrite_data_files because source statistics file '{}' could not be read: {error}",
                    exact.file.statistics_path
                );
                Ok(None)
            }
        };
    }

    if !digested_deletes || !allow_inline_recompute || mode == RewriteStatisticsMode::Inherit {
        return Ok(None);
    }

    prepare_rewrite_refresh(
        ctx,
        store,
        table_url,
        metadata,
        new_snapshot,
        mode,
        &mut None,
    )
    .await
}

/// Refresh statistics inline or once after partial-progress batches consumed deletes.
///
/// When `cached` is provided across optimistic commit retries for the same snapshot, the
/// computed sketches are reused without rescanning the snapshot while still checking for
/// already-published statistics and building the Puffin attachment against fresh metadata.
pub(crate) async fn prepare_rewrite_refresh(
    ctx: &TaskContext,
    store: &StoreContext,
    table_url: &Url,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    mode: RewriteStatisticsMode,
    cached: &mut Option<PrecomputedTableStats>,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    if !matches!(
        mode,
        RewriteStatisticsMode::Auto | RewriteStatisticsMode::Refresh
    ) {
        return Ok(None);
    }
    // Check each commit attempt, including retries after a concurrent
    // compute_table_stats published a file for the same snapshot.
    if metadata
        .statistics
        .iter()
        .any(|file| file.snapshot_id == snapshot.snapshot_id())
    {
        return Ok(None);
    }
    let Some(schema) = snapshot_schema(metadata, snapshot) else {
        return Ok(None);
    };
    let (computed, target_path) = if cached
        .as_ref()
        .is_some_and(|stats| stats.snapshot_id == snapshot.snapshot_id())
    {
        let target_path = statistics_file_path(metadata, table_url, snapshot.snapshot_id())?;
        crate::procedure::expire_snapshots::checked_metadata_path(store, table_url, &target_path)?;
        let computed = cached.as_ref().ok_or_else(|| {
            DataFusionError::Internal("Expected cached rewrite refresh statistics".to_string())
        })?;
        (computed, target_path)
    } else {
        let ancestor_stats = snapshot
            .parent_snapshot_id()
            .and_then(|parent_id| find_nearest_ancestor_statistics(metadata, parent_id));
        let mut ids = match ancestor_stats {
            Some(ancestor) => tracked_theta_field_ids(ctx, store, ancestor).await,
            None => Vec::new(),
        };
        // Refresh expands the tracked set, which can include explicitly selected
        // nested fields, with the default top-level primitives.
        if mode == RewriteStatisticsMode::Refresh {
            ids.extend(schema.fields().iter().map(|field| field.id));
        }
        let selected = select_eligible_columns_by_field_ids(schema, ids, 0);
        if selected.is_empty() {
            return Ok(None);
        }
        let target_path = statistics_file_path(metadata, table_url, snapshot.snapshot_id())?;
        crate::procedure::expire_snapshots::checked_metadata_path(store, table_url, &target_path)?;
        let stats =
            compute_for_selected_columns(ctx, table_url, metadata, snapshot, schema, selected)
                .await?;
        (&*cached.insert(stats), target_path)
    };
    let exact_parent = snapshot
        .parent_snapshot_id()
        .and_then(|id| find_exact_replace_chain_statistics(metadata, id).map(|exact| exact.file));
    let (file, bytes) =
        build_puffin_file(ctx, store, exact_parent, schema, computed, target_path).await?;
    Ok(Some((file, bytes)))
}

async fn tracked_theta_field_ids(
    ctx: &TaskContext,
    store: &StoreContext,
    source: &StatisticsFile,
) -> Vec<i32> {
    let mut ids: Vec<i32> = source
        .blob_metadata
        .iter()
        .filter(|blob| blob.r#type == THETA_BLOB_TYPE && blob.fields.len() == 1)
        .map(|blob| blob.fields[0])
        .collect();
    if !ids.is_empty() || source.key_metadata.is_some() {
        return ids;
    }
    if let Ok((storage, object)) = store.statistics_object(ctx, &source.statistics_path)
        && let Ok(response) = storage.get(&object).await
    {
        if response.meta.size > MAX_PUFFIN_STATS_BYTES {
            log::warn!(
                "Skipping Puffin tracked-column inspection for '{}' because size {} exceeds limit {MAX_PUFFIN_STATS_BYTES}",
                source.statistics_path,
                response.meta.size
            );
            return ids;
        }
        if let Ok(content) = response.bytes().await
            && content.len() as u64 <= MAX_PUFFIN_STATS_BYTES
            && let Ok(blobs) = read_puffin_blobs(&content)
        {
            for (descriptor, _) in blobs {
                if let Ok(blob) = serde_json::from_value::<BlobMetadata>(descriptor)
                    && blob.r#type == THETA_BLOB_TYPE
                    && blob.fields.len() == 1
                {
                    ids.push(blob.fields[0]);
                }
            }
        }
    }
    ids
}

fn is_uuid_column(schema: &Schema, field_id: i32) -> bool {
    schema.field_by_id(field_id).is_some_and(|field| {
        matches!(
            field.field_type.as_ref(),
            Type::Primitive(PrimitiveType::Uuid)
        )
    })
}

fn append_theta_blob(
    bytes: &mut Vec<u8>,
    schema: &Schema,
    snapshot_id: i64,
    sequence_number: i64,
    field_id: i32,
    compact: &[u8],
    estimate: i64,
) -> Result<(BlobMetadata, serde_json::Value)> {
    let mut properties = HashMap::from([("ndv".into(), estimate.to_string())]);
    if is_uuid_column(schema, field_id) {
        properties.insert(UUID_ENCODING.into(), "iceberg".into());
    }
    let payload = zstd::bulk::compress(compact, 0)?;
    let blob = BlobMetadata {
        r#type: THETA_BLOB_TYPE.into(),
        snapshot_id,
        sequence_number,
        fields: vec![field_id],
        properties,
    };
    let mut descriptor =
        serde_json::to_value(&blob).map_err(|e| DataFusionError::External(Box::new(e)))?;
    descriptor["compression-codec"] = "zstd".into();
    descriptor["offset"] = bytes.len().into();
    descriptor["length"] = payload.len().into();
    bytes.extend_from_slice(&payload);
    Ok((blob, descriptor))
}

async fn build_puffin_file(
    ctx: &TaskContext,
    store: &StoreContext,
    existing: Option<&StatisticsFile>,
    schema: &Schema,
    stats: &PrecomputedTableStats,
    path: String,
) -> Result<(StatisticsFile, Vec<u8>)> {
    let snapshot_id = stats.snapshot_id;
    let sequence_number = stats.sequence_number;
    let per_column_sketches = &stats.per_column_sketches;
    let mut bytes = PUFFIN_MAGIC.to_vec();
    let mut blob_metadata = Vec::with_capacity(per_column_sketches.len());
    let mut descriptors = Vec::with_capacity(per_column_sketches.len());
    for (field_id, (compact, estimate)) in per_column_sketches {
        let (blob, descriptor) = append_theta_blob(
            &mut bytes,
            schema,
            snapshot_id,
            sequence_number,
            *field_id,
            compact,
            *estimate,
        )?;
        descriptors.push(descriptor);
        blob_metadata.push(blob);
    }
    // For refresh, retain opaque blobs from an exact parent. An unavailable
    // parent file must not prevent publishing newly computed sketches.
    let mut properties = None;
    if let Some(existing) = existing {
        let computed = blob_metadata.len();
        let inherited = existing.snapshot_id != snapshot_id;
        let stored = async {
            let (storage, object) = store.statistics_object(ctx, &existing.statistics_path)?;
            let response = storage.get(&object).await?;
            if inherited && response.meta.size > MAX_PUFFIN_STATS_BYTES {
                return datafusion_common::exec_err!(
                    "Iceberg Puffin file exceeds the inheritance size limit"
                );
            }
            let content = response.bytes().await?;
            if inherited {
                if content.len() as u64 > MAX_PUFFIN_STATS_BYTES {
                    return datafusion_common::exec_err!(
                        "Iceberg Puffin file exceeds the inheritance size limit"
                    );
                }
                read_puffin_file(&content)
            } else {
                read_puffin_file_with_limit(&content, content.len())
            }
        }
        .await;
        let stored = match stored {
            Ok(file) => file,
            Err(error) if inherited => {
                log::warn!("Skipping unreadable parent Puffin file during refresh: {error}");
                crate::io::puffin::StoredPuffinFile {
                    blobs: vec![],
                    properties: None,
                }
            }
            Err(error) => return Err(error),
        };
        properties = stored.properties;
        let mut unmatched_existing_metadata = vec![true; existing.blob_metadata.len()];
        for (mut descriptor, payload) in stored.blobs {
            let blob: BlobMetadata = serde_json::from_value(descriptor.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if inherited && blob.r#type == THETA_BLOB_TYPE && blob.fields.len() == 1 {
                continue;
            }
            if blob_metadata[..computed]
                .iter()
                .any(|new| new.r#type == blob.r#type && new.fields == blob.fields)
            {
                continue;
            }
            descriptor["offset"] = bytes.len().into();
            bytes.extend_from_slice(&payload);
            // Some readers reject blob types they do not know, so a blob that its writer left out
            // of the table metadata stays out.
            let matched = take_matching_table_blob_metadata(
                &existing.blob_metadata,
                &mut unmatched_existing_metadata,
                &blob,
            )
            .cloned();
            descriptors.push(descriptor);
            blob_metadata.extend(matched);
        }
    }
    let footer = append_puffin_footer_with_properties(&mut bytes, descriptors, properties)?;
    Ok((
        StatisticsFile {
            snapshot_id,
            statistics_path: path,
            file_size_in_bytes: bytes.len() as i64,
            file_footer_size_in_bytes: footer,
            key_metadata: None,
            blob_metadata,
        },
        bytes,
    ))
}

pub(crate) async fn merge_sketch_stream(
    plan: &TableStatsPlan,
    mut stream: SendableRecordBatchStream,
) -> Result<PrecomputedTableStats> {
    let mut by_field: HashMap<i32, CompactSketchUnion> = plan
        .field_ids
        .iter()
        .map(|&field_id| (field_id, CompactSketchUnion::default()))
        .collect();
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let field_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("Table stats stream column 0 must be Int32".into())
            })?;
        let sketches = batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("Table stats stream column 1 must be Binary".into())
            })?;
        for row in 0..batch.num_rows() {
            let field_id = field_ids.value(row);
            let entry = by_field.get_mut(&field_id).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Unexpected field_id {field_id} in table stats sketch stream"
                ))
            })?;
            entry
                .update(sketches.value(row))
                .map_err(DataFusionError::Execution)?;
        }
    }
    let mut merged = Vec::with_capacity(plan.field_ids.len());
    for &field_id in &plan.field_ids {
        let union = by_field.remove(&field_id).unwrap_or_default();
        merged.push((field_id, union.compact()));
    }
    Ok(PrecomputedTableStats {
        snapshot_id: plan.snapshot_id,
        sequence_number: plan.sequence_number,
        per_column_sketches: merged,
    })
}

const MAX_THETA_DECOMPRESSED_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteStatisticsCommitMode {
    /// CTAS, RTAS, empty-table first write, or full `INSERT OVERWRITE`.
    Replace,
    /// Pure `INSERT` (`FastAppend`) onto an existing table.
    IncrementalAppend,
}

struct WriteColumnSketch {
    target: ColumnTarget,
    sketch: AlphaSketch,
    disqualified: bool,
    max_value_bytes: Option<usize>,
}

/// Inline best-effort Puffin Theta sketch accumulator run per writer partition.
pub(crate) struct WriteTableStatsAccumulator {
    columns: Vec<WriteColumnSketch>,
}

impl WriteTableStatsAccumulator {
    pub(crate) fn try_new(table_schema: &ArrowSchema, plan: &WriteStatisticsPlan) -> Result<Self> {
        let max_value_bytes = (plan.max_value_bytes > 0).then_some(plan.max_value_bytes);
        let mut columns = Vec::with_capacity(plan.columns.len());
        for spec in &plan.columns {
            let Ok(root_index) = table_schema.index_of(&spec.root_column) else {
                continue;
            };
            columns.push(WriteColumnSketch {
                target: ColumnTarget {
                    root_index,
                    nested_path: spec.nested_path.clone(),
                    field_id: spec.field_id,
                    primitive: spec.primitive.clone(),
                },
                sketch: AlphaSketch::default(),
                disqualified: false,
                max_value_bytes,
            });
        }
        Ok(Self { columns })
    }

    /// Updates sketches from an aligned batch (with Iceberg defaults materialized and types cast).
    /// When `raw_padded` preserves a dictionary array whose value type matches the aligned target
    /// type, the dictionary array is hashed directly via the dictionary fast-path.
    pub(crate) fn update_batch(&mut self, raw_padded: Option<&RecordBatch>, aligned: &RecordBatch) {
        if aligned.num_rows() == 0 {
            return;
        }
        for col in &mut self.columns {
            if col.disqualified {
                continue;
            }
            let result = if col.target.nested_path.is_empty()
                && let Some(raw) = raw_padded
                && col.target.root_index < raw.num_columns()
                && let DataType::Dictionary(_, value_type) =
                    raw.column(col.target.root_index).data_type()
                && value_type.as_ref() == aligned.schema().field(col.target.root_index).data_type()
            {
                update_sketch_from_array_with_limit(
                    &mut col.sketch,
                    &col.target.primitive,
                    raw.column(col.target.root_index),
                    None,
                    col.max_value_bytes,
                )
            } else {
                update_column_sketch_with_limit(
                    &mut col.sketch,
                    &col.target,
                    aligned,
                    col.max_value_bytes,
                )
            };
            match result {
                Ok(SketchUpdateOutcome::Updated) => {}
                Ok(SketchUpdateOutcome::ValueTooLarge) => {
                    col.disqualified = true;
                    col.sketch = AlphaSketch::default();
                }
                Err(error) => {
                    log::warn!(
                        "Disqualifying write-time Puffin sketch for field {} due to error: {error}",
                        col.target.field_id
                    );
                    col.disqualified = true;
                    col.sketch = AlphaSketch::default();
                }
            }
        }
    }

    pub(crate) fn finish(self) -> Vec<(i32, Option<Vec<u8>>)> {
        self.columns
            .into_iter()
            .map(|col| {
                let field_id = col.target.field_id;
                if col.disqualified {
                    (field_id, None)
                } else {
                    let (compact, _) = col.sketch.compact();
                    (field_id, Some(compact))
                }
            })
            .collect()
    }
}

fn update_column_sketch_with_limit(
    sketch: &mut AlphaSketch,
    target: &ColumnTarget,
    batch: &RecordBatch,
    max_value_bytes: Option<usize>,
) -> Result<SketchUpdateOutcome> {
    let mut array: &ArrayRef = batch.column(target.root_index);
    let mut enclosing_nulls: Option<NullBuffer> = None;
    for field_name in &target.nested_path {
        let parent = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| plan_datafusion_err!("Expected struct parent for {field_name}"))?;
        enclosing_nulls = NullBuffer::union(enclosing_nulls.as_ref(), parent.nulls());
        let index = parent
            .fields()
            .find(field_name)
            .ok_or_else(|| plan_datafusion_err!("Missing struct field {field_name}"))?
            .0;
        array = parent.column(index);
    }
    update_sketch_from_array_with_limit(
        sketch,
        &target.primitive,
        array,
        enclosing_nulls.as_ref(),
        max_value_bytes,
    )
}

/// Merge batches as they arrive so the commit retains only one union per field.
/// A disqualification from any partition permanently excludes that field.
#[derive(Default)]
pub(crate) struct WriteTableStatsMerger {
    unions: BTreeMap<i32, Option<CompactSketchUnion>>,
}

impl WriteTableStatsMerger {
    pub(crate) fn update(&mut self, entries: impl IntoIterator<Item = (i32, Option<Vec<u8>>)>) {
        for (field_id, sketch_bytes) in entries {
            let state = self
                .unions
                .entry(field_id)
                .or_insert_with(|| Some(CompactSketchUnion::default()));
            let Some(union) = state else {
                continue;
            };
            let Some(bytes) = sketch_bytes else {
                *state = None;
                continue;
            };
            if let Err(error) = union.update(&bytes) {
                log::warn!(
                    "Disqualifying write-time Puffin sketch for field {field_id} during partition merge: {error}"
                );
                *state = None;
            }
        }
    }

    pub(crate) fn finish(self) -> BTreeMap<i32, Vec<u8>> {
        self.unions
            .into_iter()
            .filter_map(|(id, state)| Some((id, state?.compact().0)))
            .collect()
    }
}

/// Returns `false` only when the snapshot summary explicitly proves zero data records.
pub(crate) fn snapshot_may_have_rows(snapshot: &Snapshot) -> bool {
    snapshot
        .summary()
        .additional_properties
        .get("total-records")
        .and_then(|value| value.parse::<u64>().ok())
        != Some(0)
}

fn primitive_types_hash_compatibly(old: &PrimitiveType, new: &PrimitiveType) -> bool {
    if old == new {
        return true;
    }
    matches!(
        (old, new),
        (
            PrimitiveType::Decimal { scale: s1, .. },
            PrimitiveType::Decimal { scale: s2, .. }
        ) if s1 == s2
    )
}

/// A concurrent promotion can preserve data-file compatibility but change the bytes
/// hashed by the writer. Recheck each attempt without altering sketches needed on retry.
pub(crate) fn compatible_write_sketches<'a>(
    sketches: &'a BTreeMap<i32, Vec<u8>>,
    writer: &Schema,
    current: &Schema,
) -> Cow<'a, BTreeMap<i32, Vec<u8>>> {
    let mut compatible = Cow::Borrowed(sketches);
    for &id in sketches.keys() {
        if let Some(old) = writer.field_by_id(id)
            && let Some(new) = current.field_by_id(id)
            && let (Type::Primitive(old), Type::Primitive(new)) =
                (old.field_type.as_ref(), new.field_type.as_ref())
            && primitive_types_hash_compatibly(old, new)
        {
            continue;
        }
        compatible.to_mut().remove(&id);
    }
    compatible
}

fn field_type_compatible_for_theta_merge(
    exact: &ExactStatistics<'_>,
    blob: &BlobMetadata,
    parent: &Snapshot,
    new_schema: &Schema,
    field_id: i32,
) -> bool {
    let Some(new_field) = new_schema.field_by_id(field_id) else {
        return false;
    };
    let Type::Primitive(new_prim) = new_field.field_type.as_ref() else {
        return false;
    };
    if *new_prim == PrimitiveType::Variant {
        return false;
    }

    // A compaction while a nullable field was dropped can discard its values,
    // even if a later schema restores the same ID. Check every replacement
    // back to the blob's source, which can predate the statistics file.
    let mut current = parent.snapshot_id();
    let mut remaining = exact.snapshots_by_id.len();
    while let Some(snapshot) = exact.snapshots_by_id.get(&current) {
        let Some(schema) = snapshot
            .schema_id()
            .and_then(|id| exact.schemas_by_id.get(&id))
        else {
            return false;
        };
        let Some(field) = schema.field_by_id(field_id) else {
            return false;
        };
        let Type::Primitive(primitive) = field.field_type.as_ref() else {
            return false;
        };
        if !primitive_types_hash_compatibly(primitive, new_prim) {
            return false;
        }
        if current == blob.snapshot_id {
            return true;
        }
        let Some(parent_id) = snapshot.parent_snapshot_id() else {
            return false;
        };
        if remaining == 0 || snapshot.summary().operation != Operation::Replace {
            return false;
        }
        remaining -= 1;
        current = parent_id;
    }
    if current != blob.snapshot_id {
        return false;
    }

    // Expiration can remove both the source snapshot and its schema. Retained schemas
    // cannot rule out an earlier int, float, or date with a different hash encoding.
    if matches!(
        new_prim,
        PrimitiveType::Long
            | PrimitiveType::Double
            | PrimitiveType::Timestamp
            | PrimitiveType::TimestampNs
    ) {
        return false;
    }
    let mut saw_any = false;
    for schema in exact.schemas_by_id.values() {
        if let Some(old_field) = schema.field_by_id(field_id) {
            saw_any = true;
            let Type::Primitive(old_prim) = old_field.field_type.as_ref() else {
                return false;
            };
            if !primitive_types_hash_compatibly(old_prim, new_prim) {
                return false;
            }
        }
    }
    saw_any
}

fn decompress_puffin_blob_with_limit(
    descriptor: &serde_json::Value,
    payload: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>> {
    match descriptor
        .get("compression-codec")
        .and_then(serde_json::Value::as_str)
    {
        None | Some("none") => {
            if payload.len() > max_bytes {
                return datafusion_common::exec_err!(
                    "Puffin Theta sketch blob exceeds size limit {max_bytes}"
                );
            }
            Ok(payload.to_vec())
        }
        Some("zstd") => {
            let decoder = zstd::stream::Decoder::new(payload)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let mut decoded = Vec::new();
            let limit = u64::try_from(max_bytes)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            decoder
                .take(limit)
                .read_to_end(&mut decoded)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            if decoded.len() > max_bytes {
                return datafusion_common::exec_err!(
                    "Decompressed Puffin Theta sketch blob exceeds size limit {max_bytes}"
                );
            }
            Ok(decoded)
        }
        Some(codec) => datafusion_common::exec_err!(
            "Unsupported Puffin compression codec '{codec}' for incremental Theta merge"
        ),
    }
}

/// Plans write-time Puffin NDV collection for an Iceberg write operation.
///
/// - For CTAS, RTAS, empty-table first writes, or full `INSERT OVERWRITE`, selects eligible
///   top-level primitive columns up to `collect_on_write_max_columns`.
/// - For pure `INSERT` appends onto a non-empty table, selects only columns tracked in an
///   exact parent (or `Replace`-chain) Puffin file with hash-compatible types, plus newly added
///   primitive columns absent from the parent snapshot schema. If no exact parent Puffin exists,
///   returns `None` so writers pay zero sketching overhead.
pub(crate) fn plan_write_statistics(
    config: &IcebergStatisticsConfig,
    writer_schema: &Schema,
    base_metadata: Option<&TableMetadata>,
    commit_target: &SnapshotCommitTarget,
    is_full_replace: bool,
) -> Option<WriteStatisticsPlan> {
    if !config.collect_on_write {
        return None;
    }
    let max_columns = config.collect_on_write_max_columns;
    let parent_snapshot = if is_full_replace {
        None
    } else {
        base_metadata.and_then(|meta| {
            crate::wap::target_snapshot(meta, commit_target)
                .ok()
                .flatten()
        })
    };
    let parent_may_have_rows = parent_snapshot.is_some_and(snapshot_may_have_rows);

    let columns = if !parent_may_have_rows {
        select_eligible_columns_by_field_ids(
            writer_schema,
            writer_schema.fields().iter().map(|field| field.id),
            max_columns,
        )
    } else {
        let metadata = base_metadata?;
        let parent = parent_snapshot?;
        let exact = find_exact_replace_chain_statistics(metadata, parent.snapshot_id())?;
        let parent_schema = exact.schemas_by_id.get(&parent.schema_id()?)?;

        let tracked = exact.file.blob_metadata.iter().filter_map(|blob| {
            let &[field_id] = blob.fields.as_slice() else {
                return None;
            };
            (blob.r#type == THETA_BLOB_TYPE
                && field_type_compatible_for_theta_merge(
                    &exact,
                    blob,
                    parent,
                    writer_schema,
                    field_id,
                ))
            .then_some(field_id)
        });
        // Newly added top-level columns absent from the parent snapshot schema can be computed
        // completely from the new rows (plus optional V3 `initial_default`).
        let added = writer_schema.fields().iter().filter_map(|field| {
            if parent_schema.field_by_id(field.id).is_some() {
                return None;
            }
            // The initial default is hashed at commit time, outside the writer's value guard.
            let default_size = match &field.initial_default {
                Some(Literal::Primitive(PrimitiveLiteral::String(value))) => value.len(),
                Some(Literal::Primitive(PrimitiveLiteral::Binary(value))) => value.len(),
                _ => 0,
            };
            let limit = config.collect_on_write_max_value_bytes;
            (limit == 0 || default_size <= limit).then_some(field.id)
        });
        select_eligible_columns_by_field_ids(writer_schema, tracked.chain(added), max_columns)
    };

    if columns.is_empty() {
        return None;
    }
    Some(WriteStatisticsPlan {
        columns,
        min_rows: config.collect_on_write_min_rows,
        max_value_bytes: config.collect_on_write_max_value_bytes,
    })
}

/// A dropped nullable field can be restored with its original ID. Only seed a
/// sketch from new rows if no earlier snapshot could have written that field.
fn newly_added_sketches<'a>(
    metadata: &TableMetadata,
    snapshots: &HashMap<i64, &Snapshot>,
    parent: &Snapshot,
    parent_schema: &Schema,
    delta: &'a BTreeMap<i32, Vec<u8>>,
) -> Vec<(i32, &'a [u8])> {
    let mut added: Vec<_> = delta
        .iter()
        .filter(|&(id, _)| parent_schema.field_by_id(*id).is_none())
        .map(|(&id, bytes)| (id, bytes.as_slice()))
        .collect();
    if added.is_empty() {
        return added;
    }

    let mut schema_ids = HashSet::new();
    let mut current = Some(parent.snapshot_id());
    let mut remaining = snapshots.len();
    while let Some(id) = current {
        let Some(&snapshot) = snapshots.get(&id) else {
            return Vec::new();
        };
        if !snapshot_may_have_rows(snapshot) {
            break;
        }
        current = snapshot.parent_snapshot_id();
        // A cherry-pick reuses files written under the source schema, which may
        // contain a dropped field absent from every snapshot on this branch.
        let mut origin = snapshot;
        loop {
            let Some(schema_id) = origin.schema_id() else {
                return Vec::new();
            };
            if remaining == 0 {
                return Vec::new();
            }
            remaining -= 1;
            schema_ids.insert(schema_id);
            let Some(source) = origin
                .summary()
                .additional_properties
                .get(crate::spec::snapshots::SOURCE_SNAPSHOT_ID)
            else {
                break;
            };
            let Some(&source) = source.parse::<i64>().ok().and_then(|id| snapshots.get(&id)) else {
                return Vec::new();
            };
            origin = source;
        }
    }
    for schema in &metadata.schemas {
        if schema_ids.remove(&schema.schema_id()) {
            added.retain(|(id, _)| schema.field_by_id(*id).is_none());
        }
    }
    if !schema_ids.is_empty() {
        return Vec::new();
    }
    added
}

/// Builds a Puffin `StatisticsFile` and serialized bytes for a write commit using pre-merged
/// writer delta sketches.
///
/// - `Replace` mode (or empty parent): publishes fresh sketches directly.
/// - `IncrementalAppend` mode: reads the exact parent (or `Replace`-chain) Puffin file, unions
///   tracked columns with hash-compatible types, handles newly added columns (including V3
///   `initial_default`), drops removed/retyped/unupdated Theta blobs, and preserves foreign blobs
///   verbatim without decompression.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn prepare_write_statistics(
    ctx: Option<&TaskContext>,
    store: &StoreContext,
    table_url: &Url,
    metadata: &TableMetadata,
    new_snapshot: &Snapshot,
    mode: WriteStatisticsCommitMode,
    delta_sketches: &BTreeMap<i32, Vec<u8>>,
    row_count: u64,
    min_rows: u64,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    if row_count == 0 || row_count < min_rows || delta_sketches.is_empty() {
        return Ok(None);
    }
    let Some(new_schema) = snapshot_schema(metadata, new_snapshot) else {
        return Ok(None);
    };

    let parent_snapshot = new_snapshot.parent_snapshot_id().and_then(|parent_id| {
        metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id() == parent_id)
    });
    let effective_replace = mode == WriteStatisticsCommitMode::Replace
        || new_snapshot.parent_snapshot_id().is_none()
        || parent_snapshot.is_some_and(|parent| !snapshot_may_have_rows(parent));

    let target_path = statistics_file_path(metadata, table_url, new_snapshot.snapshot_id())?;
    crate::procedure::expire_snapshots::checked_metadata_path(store, table_url, &target_path)?;

    if effective_replace {
        let mut per_column_sketches = Vec::with_capacity(delta_sketches.len());
        for (&field_id, compact) in delta_sketches {
            if new_schema.field_by_id(field_id).is_none() {
                continue;
            }
            let estimate = match compact_sketch_estimate(compact) {
                Ok(est) => est,
                Err(error) => {
                    log::warn!(
                        "Skipping invalid write-time Theta sketch for field {field_id}: {error}"
                    );
                    continue;
                }
            };
            per_column_sketches.push((field_id, (compact.clone(), estimate)));
        }
        if per_column_sketches.is_empty() {
            return Ok(None);
        }
        return build_puffin_from_sketches_and_foreign(
            new_schema,
            new_snapshot.snapshot_id(),
            new_snapshot.sequence_number(),
            &per_column_sketches,
            Vec::new(),
            None,
            target_path,
        );
    }

    // IncrementalAppend onto a non-empty parent snapshot: require an exact unencrypted parent
    // Puffin along a pure Replace chain and known parent schema.
    let Some(parent) = parent_snapshot else {
        return Ok(None);
    };
    let Some(exact) = find_exact_replace_chain_statistics(metadata, parent.snapshot_id()) else {
        return Ok(None);
    };
    let parent_stats = exact.file;
    let Some(parent_schema) = parent
        .schema_id()
        .and_then(|id| exact.schemas_by_id.get(&id))
    else {
        return Ok(None);
    };
    let Some(ctx) = ctx else {
        return Ok(None);
    };
    let (storage, object) = store.statistics_object(ctx, &parent_stats.statistics_path)?;
    let response = storage.get(&object).await?;
    if response.meta.size > MAX_PUFFIN_STATS_BYTES {
        log::warn!(
            "Skipping write-time Puffin incremental union because parent statistics file '{}' size {} exceeds limit {MAX_PUFFIN_STATS_BYTES}",
            parent_stats.statistics_path,
            response.meta.size
        );
        return Ok(None);
    }
    let content = response.bytes().await?;
    if content.len() as u64 > MAX_PUFFIN_STATS_BYTES {
        log::warn!(
            "Skipping write-time Puffin incremental union because parent statistics file '{}' size {} exceeds limit {MAX_PUFFIN_STATS_BYTES}",
            parent_stats.statistics_path,
            content.len()
        );
        return Ok(None);
    }
    let stored = read_puffin_file_with_limit(
        &content,
        usize::try_from(MAX_PUFFIN_STATS_BYTES).unwrap_or(usize::MAX),
    )?;
    let mut unmatched_parent_metadata = vec![true; parent_stats.blob_metadata.len()];
    let mut replace_ancestor_cache = HashMap::new();
    let mut merged_sketches: BTreeMap<i32, (Vec<u8>, i64)> = BTreeMap::new();
    let mut retained_foreign: Vec<(serde_json::Value, Vec<u8>, Option<BlobMetadata>)> = Vec::new();

    for (descriptor, payload) in stored.blobs {
        let blob: BlobMetadata = serde_json::from_value(descriptor.clone())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if !valid_for_replace_chain(
            &exact.snapshots_by_id,
            &exact.replace_chain_ids,
            parent_stats.snapshot_id,
            &blob,
            &mut replace_ancestor_cache,
        ) {
            return Ok(None);
        }
        // Matching scans the parent metadata. Skip that scan for Theta fields outside
        // the writer's column limit or disqualified by a partition.
        let mut take_match = || {
            take_matching_table_blob_metadata(
                &parent_stats.blob_metadata,
                &mut unmatched_parent_metadata,
                &blob,
            )
        };
        if blob.r#type != THETA_BLOB_TYPE || blob.fields.len() != 1 {
            retained_foreign.push((descriptor, payload, take_match().cloned()));
            continue;
        }
        let field_id = blob.fields[0];
        let Some(delta_bytes) = delta_sketches.get(&field_id) else {
            continue;
        };
        if take_match().is_none()
            || !field_type_compatible_for_theta_merge(&exact, &blob, parent, new_schema, field_id)
        {
            continue;
        }
        // Spark can hash UUIDs as UTF-8 text. Only merge UUID blobs known to use
        // Iceberg's 16-byte representation, even after a partial statistics refresh.
        if is_uuid_column(new_schema, field_id)
            && blob.properties.get(UUID_ENCODING).map(String::as_str) != Some("iceberg")
        {
            continue;
        }
        let parent_compact = match decompress_puffin_blob_with_limit(
            &descriptor,
            &payload,
            MAX_THETA_DECOMPRESSED_BYTES,
        ) {
            Ok(bytes) => bytes,
            Err(error) => {
                log::warn!(
                    "Skipping write-time Puffin union for field {field_id} because parent blob could not be decoded: {error}"
                );
                continue;
            }
        };
        let mut union = CompactSketchUnion::default();
        if let Err(error) = union
            .update(&parent_compact)
            .and_then(|()| union.update(delta_bytes))
        {
            log::warn!(
                "Skipping write-time Puffin union for field {field_id} because Theta union failed: {error}"
            );
            continue;
        }
        merged_sketches.insert(field_id, union.compact());
    }

    // Handle newly added columns absent from parent_schema:
    // - without `initial_default`, all parent rows are NULL, so delta_bytes is complete;
    // - a non-null initial default occurs only if at least one parent row survives deletes.
    let has_live_rows =
        crate::datasource::scan::snapshot_has_live_rows(parent, metadata.format_version);
    for (field_id, delta_bytes) in newly_added_sketches(
        metadata,
        &exact.snapshots_by_id,
        parent,
        parent_schema,
        delta_sketches,
    ) {
        let Some(path) = new_schema.field_path_by_id(field_id) else {
            continue;
        };
        let Some(field) = path.last() else {
            continue;
        };
        let Type::Primitive(primitive) = field.field_type.as_ref() else {
            continue;
        };
        if *primitive == PrimitiveType::Variant {
            continue;
        }
        let mut union = CompactSketchUnion::default();
        match &field.initial_default {
            None => {
                if let Err(error) = union.update(delta_bytes) {
                    log::warn!(
                        "Skipping write-time Puffin sketch for newly added field {field_id}: {error}"
                    );
                    continue;
                }
            }
            Some(Literal::Primitive(default_lit)) => {
                if !has_live_rows
                    || !path[..path.len() - 1]
                        .iter()
                        .all(|ancestor| ancestor.required)
                {
                    continue;
                }
                let default_bytes = match Datum::new(primitive.clone(), default_lit.clone())
                    .to_bytes()
                {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        log::warn!(
                            "Skipping write-time Puffin sketch for newly added field {field_id} with unencodable initial-default: {error}"
                        );
                        continue;
                    }
                };
                let mut seed_sketch = AlphaSketch::default();
                seed_sketch.update_bytes(&default_bytes);
                let (seed_compact, _) = seed_sketch.compact();
                if let Err(error) = union
                    .update(&seed_compact)
                    .and_then(|()| union.update(delta_bytes))
                {
                    log::warn!(
                        "Skipping write-time Puffin sketch for newly added field {field_id}: {error}"
                    );
                    continue;
                }
            }
            Some(_) => continue,
        }
        merged_sketches.insert(field_id, union.compact());
    }

    if merged_sketches.is_empty() {
        return Ok(None);
    }

    let per_column_sketches: Vec<(i32, (Vec<u8>, i64))> = merged_sketches.into_iter().collect();
    build_puffin_from_sketches_and_foreign(
        new_schema,
        new_snapshot.snapshot_id(),
        new_snapshot.sequence_number(),
        &per_column_sketches,
        retained_foreign,
        stored.properties,
        target_path,
    )
}

fn build_puffin_from_sketches_and_foreign(
    schema: &Schema,
    snapshot_id: i64,
    sequence_number: i64,
    per_column_sketches: &[(i32, (Vec<u8>, i64))],
    retained_foreign: Vec<(serde_json::Value, Vec<u8>, Option<BlobMetadata>)>,
    properties: Option<serde_json::Map<String, serde_json::Value>>,
    path: String,
) -> Result<Option<(StatisticsFile, Vec<u8>)>> {
    let mut bytes = PUFFIN_MAGIC.to_vec();
    let mut blob_metadata = Vec::with_capacity(per_column_sketches.len() + retained_foreign.len());
    let mut descriptors = Vec::with_capacity(per_column_sketches.len() + retained_foreign.len());
    for (field_id, (compact, estimate)) in per_column_sketches {
        let (blob, descriptor) = append_theta_blob(
            &mut bytes,
            schema,
            snapshot_id,
            sequence_number,
            *field_id,
            compact,
            *estimate,
        )?;
        descriptors.push(descriptor);
        blob_metadata.push(blob);
    }
    for (mut descriptor, payload, matched) in retained_foreign {
        descriptor["offset"] = bytes.len().into();
        bytes.extend_from_slice(&payload);
        descriptors.push(descriptor);
        blob_metadata.extend(matched);
    }
    let footer = append_puffin_footer_with_properties(&mut bytes, descriptors, properties)?;
    if bytes.len() as u64 > MAX_PUFFIN_STATS_BYTES {
        log::warn!(
            "Skipping write-time Puffin statistics attachment for snapshot {snapshot_id} because file size {} exceeds limit {MAX_PUFFIN_STATS_BYTES}",
            bytes.len()
        );
        return Ok(None);
    }
    Ok(Some((
        StatisticsFile {
            snapshot_id,
            statistics_path: path,
            file_size_in_bytes: bytes.len() as i64,
            file_footer_size_in_bytes: footer,
            key_metadata: None,
            blob_metadata,
        },
        bytes,
    )))
}

/// Best-effort staging helper for write-time Puffin statistics.
/// Builds the Puffin file, uploads it to object storage, registers its path on
/// `prepared_snapshot` for automatic cleanup on commit failure/conflict, and returns
/// `Some(TableUpdate::SetStatistics { .. })` on success. Never fails the caller's write.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn stage_write_statistics(
    ctx: Option<&TaskContext>,
    store: &StoreContext,
    table_url: &Url,
    metadata: &TableMetadata,
    new_snapshot: &Snapshot,
    mode: WriteStatisticsCommitMode,
    delta_sketches: &BTreeMap<i32, Vec<u8>>,
    row_count: u64,
    min_rows: u64,
    prepared_snapshot: &mut PreparedSnapshotCommit,
) -> Option<TableUpdate> {
    let prepared = match prepare_write_statistics(
        ctx,
        store,
        table_url,
        metadata,
        new_snapshot,
        mode,
        delta_sketches,
        row_count,
        min_rows,
    )
    .await
    {
        Ok(Some(prepared)) => prepared,
        Ok(None) => return None,
        Err(error) => {
            log::warn!(
                "Skipping write-time Puffin statistics attachment for snapshot {}: {error}",
                new_snapshot.snapshot_id()
            );
            return None;
        }
    };
    let (stats_file, stats_bytes) = prepared;
    let resolved = match ctx {
        Some(ctx) => store.statistics_object(ctx, &stats_file.statistics_path),
        None => store
            .resolve(&stats_file.statistics_path)
            .map(|(s, path)| (Arc::clone(s), path)),
    };
    let (stats_store, stats_path) = match resolved {
        Ok(pair) => pair,
        Err(error) => {
            log::warn!(
                "Skipping write-time Puffin statistics attachment because resolving '{}' failed: {error}",
                stats_file.statistics_path
            );
            return None;
        }
    };
    if let Err(error) = stats_store.put(&stats_path, stats_bytes.into()).await {
        log::warn!(
            "Skipping write-time Puffin statistics attachment because staging '{}' failed: {error}",
            stats_file.statistics_path
        );
        return None;
    }
    prepared_snapshot.register_created_path(stats_store, stats_path);
    Some(TableUpdate::SetStatistics {
        statistics: stats_file,
    })
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{BinaryArray, BinaryViewArray};
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;
    use crate::io::puffin::append_puffin_footer;

    #[test]
    fn repartition_preserves_distinct_counts_above_union() -> Result<()> {
        use datafusion::common::stats::Precision;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::union::UnionExec;

        use crate::physical_plan::IcebergStatisticsExec;

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file(PartitionedFile::new("clean.parquet", 8 * 1024 * 1024))
        .build();
        let union = UnionExec::try_new(vec![
            DataSourceExec::from_data_source(scan),
            Arc::new(EmptyExec::new(schema)),
        ])?;
        let counts = vec![Precision::Inexact(42)];
        let plan = Arc::new(IcebergStatisticsExec::new(union, counts.clone()));
        let updated = repartition_scan_for_stats(plan, 4, &Default::default())?;
        let stats = updated
            .downcast_ref::<IcebergStatisticsExec>()
            .expect("statistics wrapper");
        assert_eq!(stats.distinct_counts(), counts);
        assert_eq!(
            stats.input().children()[0]
                .output_partitioning()
                .partition_count(),
            4
        );
        Ok(())
    }

    fn reference_compact(array: &ArrayRef, primitive: &PrimitiveType) -> (Vec<u8>, i64) {
        let mut sketch = AlphaSketch::default();
        let ty = Type::Primitive(primitive.clone());
        for row in 0..array.len() {
            if let Some(Literal::Primitive(value)) =
                array_value_to_literal(array, row, &ty).expect("literal")
            {
                let bytes = Datum::new(primitive.clone(), value)
                    .to_bytes()
                    .expect("bytes");
                sketch.update(&bytes).expect("update");
            }
        }
        sketch.compact()
    }

    #[test]
    fn vectorized_update_matches_reference_across_all_primitive_types() {
        let cases: Vec<(PrimitiveType, ArrayRef)> = vec![
            (
                PrimitiveType::Boolean,
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                ])),
            ),
            (
                PrimitiveType::Int,
                Arc::new(Int32Array::from(vec![Some(-5), Some(0), None, Some(42)])),
            ),
            (
                PrimitiveType::Int,
                Arc::new(Int8Array::from(vec![Some(-1), Some(7), None])),
            ),
            (
                PrimitiveType::Long,
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(0),
                    None,
                    Some(i64::MAX),
                ])),
            ),
            (
                PrimitiveType::Float,
                Arc::new(Float32Array::from(vec![Some(-0.5), Some(1.25), None])),
            ),
            (
                PrimitiveType::Double,
                Arc::new(Float64Array::from(vec![Some(-3.5), Some(2.75), None])),
            ),
            (
                PrimitiveType::Date,
                Arc::new(Date32Array::from(vec![Some(-10), Some(19000), None])),
            ),
            (
                PrimitiveType::Time,
                Arc::new(Time64MicrosecondArray::from(vec![
                    Some(0),
                    Some(3_600_000_000),
                    None,
                ])),
            ),
            (
                PrimitiveType::Timestamp,
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(-1_000),
                    Some(1_700_000_000_000_000),
                    None,
                ])),
            ),
            (
                PrimitiveType::Timestamptz,
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(100), Some(200), None])
                        .with_timezone("UTC"),
                ),
            ),
            (
                PrimitiveType::TimestampNs,
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(1),
                    Some(2_000_000_000),
                    None,
                ])),
            ),
            (
                PrimitiveType::Decimal {
                    precision: 18,
                    scale: 3,
                },
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(-123_456),
                        Some(-1),
                        Some(0),
                        Some(127),
                        Some(128),
                        Some(-128),
                        Some(-129),
                        None,
                    ])
                    .with_precision_and_scale(18, 3)
                    .expect("dec"),
                ),
            ),
            (
                PrimitiveType::String,
                Arc::new(StringArray::from(vec![
                    Some(""),
                    Some("alpha"),
                    Some("beta"),
                    None,
                ])),
            ),
            (
                PrimitiveType::String,
                Arc::new(StringViewArray::from(vec![
                    Some("short"),
                    Some("a much longer string that does not inline"),
                    None,
                ])),
            ),
            (
                PrimitiveType::Uuid,
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                        vec![Some([1u8; 16].as_slice()), None, Some([2u8; 16].as_slice())]
                            .into_iter(),
                        16,
                    )
                    .expect("uuid"),
                ),
            ),
            (
                PrimitiveType::Fixed(4),
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                        vec![Some(b"abcd".as_slice()), None, Some(b"wxyz".as_slice())].into_iter(),
                        4,
                    )
                    .expect("fixed"),
                ),
            ),
            (
                PrimitiveType::Binary,
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b""),
                    Some(b"hello"),
                    None,
                ])),
            ),
            (
                PrimitiveType::Binary,
                Arc::new(BinaryViewArray::from(vec![
                    Some(b"bin1".as_slice()),
                    Some(b"bin2_long_payload_bytes".as_slice()),
                    None,
                ])),
            ),
        ];

        for (primitive, array) in cases {
            let mut fast = AlphaSketch::default();
            update_sketch_from_array(&mut fast, &primitive, &array, None).expect("fast update");
            assert_eq!(
                fast.compact(),
                reference_compact(&array, &primitive),
                "mismatch for {primitive} / {:?}",
                array.data_type()
            );
        }
    }

    #[test]
    fn nested_struct_nulls_propagate_without_flattening_siblings() {
        let child_x: ArrayRef =
            Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(30), None]));
        let child_y: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
        ]));
        let fields = Fields::from(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Utf8, true),
        ]);
        let struct_nulls = NullBuffer::from(vec![true, false, true, true]);
        let struct_arr = Arc::new(
            StructArray::try_new(fields, vec![child_x, child_y], Some(struct_nulls))
                .expect("struct"),
        );
        let batch = RecordBatch::try_new(
            Arc::new(datafusion::arrow::datatypes::Schema::new(vec![Field::new(
                "s",
                struct_arr.data_type().clone(),
                true,
            )])),
            vec![struct_arr],
        )
        .expect("batch");

        let mut col = ColumnSketch {
            target: ColumnTarget {
                root_index: 0,
                nested_path: vec!["x".to_string()],
                field_id: 2,
                primitive: PrimitiveType::Int,
            },
            sketch: AlphaSketch::default(),
        };
        col.update(&batch).expect("update");
        let (bytes, ndv) = col.sketch.compact();
        assert_eq!(ndv, 2);

        let mut expected = AlphaSketch::default();
        expected.update_u32_le(10);
        expected.update_u32_le(30);
        assert_eq!((bytes, ndv), expected.compact());
    }

    #[tokio::test]
    async fn inherit_puffin_raw_skips_files_exceeding_size_limit() -> Result<()> {
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        use crate::spec::NestedField;

        let url = Url::parse("memory:///puffin_limit/")
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;
        let store = Arc::new(InMemory::new());
        let session = SessionStateBuilder::new().with_default_features().build();
        session.runtime_env().register_object_store(
            &url,
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        let store_ctx = StoreContext::new(store.clone(), &url)?;

        let mut bytes = PUFFIN_MAGIC.to_vec();
        bytes.extend_from_slice(&[0u8; 64]);
        let blob = BlobMetadata {
            r#type: THETA_BLOB_TYPE.into(),
            snapshot_id: 1,
            sequence_number: 1,
            fields: vec![1],
            properties: HashMap::from([("ndv".into(), "10".into())]),
        };
        let mut descriptor =
            serde_json::to_value(&blob).map_err(|e| DataFusionError::External(Box::new(e)))?;
        descriptor["offset"] = 4usize.into();
        descriptor["length"] = 64usize.into();
        let mut props = serde_json::Map::new();
        props.insert("created-by".into(), "Apache Iceberg 1.12.0".into());
        let footer = append_puffin_footer_with_properties(
            &mut bytes,
            vec![descriptor],
            Some(props.clone()),
        )?;
        let stats_path = "memory:///puffin_limit/metadata/s1.stats";
        store
            .put(
                &ObjectPath::from("puffin_limit/metadata/s1.stats"),
                bytes.clone().into(),
            )
            .await?;

        let source = StatisticsFile {
            snapshot_id: 1,
            statistics_path: stats_path.into(),
            file_size_in_bytes: bytes.len() as i64,
            file_footer_size_in_bytes: footer,
            key_metadata: None,
            blob_metadata: vec![blob],
        };
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;

        let replace_chain_ids = HashSet::from([1]);
        let skipped = inherit_puffin_raw_with_limit(
            &session.task_ctx(),
            &store_ctx,
            &source,
            PuffinInheritanceTarget {
                snapshots: &[],
                replace_chain_ids: &replace_chain_ids,
                new_snapshot_id: 2,
                schema: &schema,
                target_path: "memory:///puffin_limit/metadata/s2.stats".into(),
            },
            32,
        )
        .await?;
        assert!(skipped.is_none());

        let inherited = inherit_puffin_raw_with_limit(
            &session.task_ctx(),
            &store_ctx,
            &source,
            PuffinInheritanceTarget {
                snapshots: &[],
                replace_chain_ids: &replace_chain_ids,
                new_snapshot_id: 2,
                schema: &schema,
                target_path: "memory:///puffin_limit/metadata/s2.stats".into(),
            },
            (bytes.len() as u64) + 1,
        )
        .await?;
        let (_, inherited_bytes) = inherited.ok_or_else(|| {
            DataFusionError::Internal("expected inherited puffin file".to_string())
        })?;
        assert_eq!(read_puffin_file(&inherited_bytes)?.properties, Some(props));
        Ok(())
    }

    #[tokio::test]
    async fn replace_chain_and_inherit_puffin_reject_expired_stale_theta_and_preserve_subset_props()
    -> Result<()> {
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        use crate::spec::{FormatVersion, NestedField, PartitionSpec, Summary};

        let make_snap = |id: i64, parent: Option<i64>, op: Operation| -> Result<Snapshot> {
            let mut builder = Snapshot::builder()
                .with_snapshot_id(id)
                .with_sequence_number(id)
                .with_timestamp_ms(id * 1000)
                .with_manifest_list(format!("memory:///puffin_r3/metadata/snap-{id}.avro"))
                .with_summary(Summary::new(op))
                .with_schema_id(0);
            if let Some(p) = parent {
                builder = builder.with_parent_snapshot_id(p);
            }
            builder
                .build()
                .map_err(|e| DataFusionError::Internal(e.to_string()))
        };

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;

        let make_metadata = |snapshots: Vec<Snapshot>, statistics: Vec<StatisticsFile>| {
            let current_snapshot_id = snapshots.last().map(Snapshot::snapshot_id);
            TableMetadata {
                format_version: FormatVersion::V2,
                table_uuid: None,
                location: "memory:///puffin_r3".to_string(),
                last_sequence_number: 10,
                last_updated_ms: 10_000,
                last_column_id: 1,
                schemas: vec![schema.clone()],
                current_schema_id: 0,
                partition_specs: vec![PartitionSpec::unpartitioned_spec()],
                default_spec_id: 0,
                last_partition_id: 0,
                properties: HashMap::new(),
                current_snapshot_id,
                snapshots,
                snapshot_log: vec![],
                metadata_log: vec![],
                sort_orders: vec![],
                default_sort_order_id: Some(0),
                refs: HashMap::new(),
                statistics,
                partition_statistics: vec![],
                encryption_keys: vec![],
                next_row_id: Some(0),
            }
        };

        let theta_blob = |snapshot_id: i64| BlobMetadata {
            r#type: THETA_BLOB_TYPE.into(),
            snapshot_id,
            sequence_number: snapshot_id,
            fields: vec![1],
            properties: HashMap::from([("ndv".into(), "4".into())]),
        };

        // 1. Live non-Replace S2 carrying a Theta blob referencing expired S1 is rejected.
        let s2_append = make_snap(2, Some(1), Operation::Append)?;
        let stale_stats_s2 = StatisticsFile {
            snapshot_id: 2,
            statistics_path: "memory:///puffin_r3/metadata/s2.stats".into(),
            file_size_in_bytes: 100,
            file_footer_size_in_bytes: 40,
            key_metadata: None,
            blob_metadata: vec![theta_blob(1)],
        };
        let meta_non_replace = make_metadata(vec![s2_append.clone()], vec![stale_stats_s2.clone()]);
        assert!(find_exact_replace_chain_statistics(&meta_non_replace, 2).is_none());

        // 2. Expired file snapshot S2 under live Replace S3 carrying expired S1 blob is rejected.
        let s3_replace_over_expired = make_snap(3, Some(2), Operation::Replace)?;
        let meta_expired_file_snap =
            make_metadata(vec![s3_replace_over_expired], vec![stale_stats_s2]);
        assert!(find_exact_replace_chain_statistics(&meta_expired_file_snap, 3).is_none());

        // 3. A missing intermediate snapshot requires evidence of exact inheritance.
        let s2_replace = make_snap(2, Some(1), Operation::Replace)?;
        let meta_replace_1hop = make_metadata(
            vec![s2_replace],
            vec![StatisticsFile {
                snapshot_id: 2,
                statistics_path: "memory:///puffin_r3/metadata/s2.stats".into(),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![theta_blob(1)],
            }],
        );
        assert!(find_exact_replace_chain_statistics(&meta_replace_1hop, 2).is_some());

        let s3_replace_multi = make_snap(3, Some(2), Operation::Replace)?;
        let meta_replace_multi = make_metadata(
            vec![s3_replace_multi],
            vec![StatisticsFile {
                snapshot_id: 3,
                statistics_path: "memory:///puffin_r3/metadata/s3.stats".into(),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![theta_blob(1)],
            }],
        );
        assert!(find_exact_replace_chain_statistics(&meta_replace_multi, 3).is_none());

        // 4. Empty table blob_metadata with a stale Theta blob in the Puffin footer is rejected
        //    during raw inheritance, while a valid Puffin footer with extra properties preserves
        //    the table metadata's spec-compliant property subset.
        let url = Url::parse("memory:///puffin_r3/")
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;
        let store = Arc::new(InMemory::new());
        let session = SessionStateBuilder::new().with_default_features().build();
        session.runtime_env().register_object_store(
            &url,
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        );
        let store_ctx = StoreContext::new(store.clone(), &url)?;

        // Skip a deferred refresh on retry before opening the manifest list.
        assert!(
            prepare_rewrite_refresh(
                &session.task_ctx(),
                &store_ctx,
                &url,
                &meta_replace_multi,
                &meta_replace_multi.snapshots[0],
                RewriteStatisticsMode::Refresh,
                &mut None,
            )
            .await?
            .is_none()
        );

        let write_puffin = |blob_snapshot_id: i64, extra_prop: bool| -> Result<(Vec<u8>, i64)> {
            let mut bytes = PUFFIN_MAGIC.to_vec();
            let payload = b"synthetic-theta-payload";
            let offset = bytes.len();
            bytes.extend_from_slice(payload);
            let mut props = HashMap::from([("ndv".to_string(), "4".to_string())]);
            if extra_prop {
                props.insert("sketch-k".to_string(), "4096".to_string());
            }
            let footer_blob = BlobMetadata {
                r#type: THETA_BLOB_TYPE.into(),
                snapshot_id: blob_snapshot_id,
                sequence_number: blob_snapshot_id,
                fields: vec![1],
                properties: props,
            };
            let mut descriptor = serde_json::to_value(&footer_blob)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            descriptor["offset"] = offset.into();
            descriptor["length"] = payload.len().into();
            let footer = append_puffin_footer(&mut bytes, vec![descriptor])?;
            Ok((bytes, footer))
        };

        let (stale_bytes, stale_footer) = write_puffin(1, false)?;
        let stale_path = "memory:///puffin_r3/metadata/s2-empty-meta.stats";
        store
            .put(
                &ObjectPath::from("puffin_r3/metadata/s2-empty-meta.stats"),
                stale_bytes.clone().into(),
            )
            .await?;
        let source_empty_meta = StatisticsFile {
            snapshot_id: 2,
            statistics_path: stale_path.into(),
            file_size_in_bytes: stale_bytes.len() as i64,
            file_footer_size_in_bytes: stale_footer,
            key_metadata: None,
            blob_metadata: vec![],
        };
        let chain_s2 = HashSet::from([2]);
        let rejected = inherit_puffin_raw(
            &session.task_ctx(),
            &store_ctx,
            &source_empty_meta,
            PuffinInheritanceTarget {
                snapshots: std::slice::from_ref(&s2_append),
                replace_chain_ids: &chain_s2,
                new_snapshot_id: 3,
                schema: &schema,
                target_path: "memory:///puffin_r3/metadata/s3-out.stats".into(),
            },
        )
        .await?;
        assert!(rejected.is_none());

        let (subset_bytes, subset_footer) = write_puffin(2, true)?;
        let subset_path = "memory:///puffin_r3/metadata/s2-subset.stats";
        store
            .put(
                &ObjectPath::from("puffin_r3/metadata/s2-subset.stats"),
                subset_bytes.clone().into(),
            )
            .await?;
        let table_blob_subset = theta_blob(2);
        let source_subset = StatisticsFile {
            snapshot_id: 2,
            statistics_path: subset_path.into(),
            file_size_in_bytes: subset_bytes.len() as i64,
            file_footer_size_in_bytes: subset_footer,
            key_metadata: None,
            blob_metadata: vec![table_blob_subset.clone()],
        };
        let (inherited_file, inherited_bytes) = inherit_puffin_raw(
            &session.task_ctx(),
            &store_ctx,
            &source_subset,
            PuffinInheritanceTarget {
                snapshots: std::slice::from_ref(&s2_append),
                replace_chain_ids: &chain_s2,
                new_snapshot_id: 3,
                schema: &schema,
                target_path: "memory:///puffin_r3/metadata/s3-subset.stats".into(),
            },
        )
        .await?
        .ok_or_else(|| DataFusionError::Internal("expected inherited puffin file".to_string()))?;
        assert_eq!(inherited_file.blob_metadata, vec![table_blob_subset]);
        let footer_blobs = read_puffin_blobs(&inherited_bytes)?;
        assert_eq!(footer_blobs.len(), 1);
        assert_eq!(footer_blobs[0].0["properties"]["ndv"], "4");
        assert_eq!(footer_blobs[0].0["properties"]["sketch-k"], "4096");

        // 5. Malformed Puffin files with repeated overlapping blob ranges are rejected before
        //    copying even when the file itself is well below the source-size limit.
        let mut dup_bytes = PUFFIN_MAGIC.to_vec();
        let dup_payload = vec![0xABu8; 64];
        let dup_offset = dup_bytes.len();
        dup_bytes.extend_from_slice(&dup_payload);
        let dup_blob = BlobMetadata {
            r#type: "custom-opaque-v1".into(),
            snapshot_id: 2,
            sequence_number: 2,
            fields: vec![1],
            properties: HashMap::new(),
        };
        let mut dup_desc =
            serde_json::to_value(&dup_blob).map_err(|e| DataFusionError::External(Box::new(e)))?;
        dup_desc["offset"] = dup_offset.into();
        dup_desc["length"] = dup_payload.len().into();
        let dup_footer = append_puffin_footer(&mut dup_bytes, vec![dup_desc.clone(), dup_desc])?;
        let dup_path = "memory:///puffin_r3/metadata/s2-overlap.stats";
        store
            .put(
                &ObjectPath::from("puffin_r3/metadata/s2-overlap.stats"),
                dup_bytes.clone().into(),
            )
            .await?;
        let source_overlap = StatisticsFile {
            snapshot_id: 2,
            statistics_path: dup_path.into(),
            file_size_in_bytes: dup_bytes.len() as i64,
            file_footer_size_in_bytes: dup_footer,
            key_metadata: None,
            blob_metadata: vec![dup_blob.clone(), dup_blob],
        };
        assert!(
            inherit_puffin_raw_with_limit(
                &session.task_ctx(),
                &store_ctx,
                &source_overlap,
                PuffinInheritanceTarget {
                    snapshots: std::slice::from_ref(&s2_append),
                    replace_chain_ids: &chain_s2,
                    new_snapshot_id: 3,
                    schema: &schema,
                    target_path: "memory:///puffin_r3/metadata/s3-overlap-out.stats".into(),
                },
                (dup_bytes.len() as u64) * 4,
            )
            .await
            .is_err()
        );

        // 6. Deferred RewriteRefresh reuses cached sketches across commit retries without
        //    rescanning the snapshot, while still attaching fresh exact-parent opaque blobs and
        //    skipping if another writer published statistics for the same snapshot.
        let s2_for_refresh = make_snap(2, None, Operation::Append)?;
        let s3_for_refresh = make_snap(3, Some(2), Operation::Replace)?;
        let mut parent_opaque_bytes = PUFFIN_MAGIC.to_vec();
        let opaque_payload = b"opaque-parent-blob";
        let opaque_offset = parent_opaque_bytes.len();
        parent_opaque_bytes.extend_from_slice(opaque_payload);
        let opaque_blob = BlobMetadata {
            r#type: "custom-opaque-v1".into(),
            snapshot_id: 2,
            sequence_number: 2,
            fields: vec![1],
            properties: HashMap::from([("k".to_string(), "v".to_string())]),
        };
        let mut opaque_desc = serde_json::to_value(&opaque_blob)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        opaque_desc["offset"] = opaque_offset.into();
        opaque_desc["length"] = opaque_payload.len().into();
        let opaque_footer = append_puffin_footer(&mut parent_opaque_bytes, vec![opaque_desc])?;
        let parent_opaque_path = "memory:///puffin_r3/metadata/s2-opaque.stats";
        store
            .put(
                &ObjectPath::from("puffin_r3/metadata/s2-opaque.stats"),
                parent_opaque_bytes.clone().into(),
            )
            .await?;
        let parent_opaque_stats = StatisticsFile {
            snapshot_id: 2,
            statistics_path: parent_opaque_path.into(),
            file_size_in_bytes: parent_opaque_bytes.len() as i64,
            file_footer_size_in_bytes: opaque_footer,
            key_metadata: None,
            blob_metadata: vec![opaque_blob.clone()],
        };

        // Snapshot 3's manifest list does not exist in `store`; succeeding with a cached sketch
        // proves retry preparation does not rescan snapshot 3.
        let mut sketch = AlphaSketch::default();
        sketch.update_u32_le(1);
        sketch.update_u32_le(2);
        let cached_stats = PrecomputedTableStats {
            snapshot_id: 3,
            sequence_number: 3,
            per_column_sketches: vec![(1, sketch.compact())],
        };
        let mut refresh_op = crate::procedure::stats::ComputeStats::RewriteRefresh {
            snapshot_id: 3,
            mode: RewriteStatisticsMode::Refresh,
            cached: Some(cached_stats),
        };
        let stats_schema = crate::procedure::IcebergProcedureType::ComputeTableStats
            .descriptor()
            .ok_or_else(|| DataFusionError::Internal("missing descriptor".to_string()))?
            .schema();

        let meta_without_parent_stats =
            make_metadata(vec![s2_for_refresh.clone(), s3_for_refresh.clone()], vec![]);
        let prepared_first = refresh_op
            .prepare(
                &session.task_ctx(),
                &store_ctx,
                &url,
                &meta_without_parent_stats,
                stats_schema.clone(),
            )
            .await?;
        assert!(prepared_first.changed);
        assert_eq!(prepared_first.staged_files.len(), 1);
        let first_blobs = read_puffin_blobs(&prepared_first.staged_files[0].1)?;
        assert_eq!(first_blobs.len(), 1);

        // On retry with fresh metadata where the exact parent gained an opaque blob, the cached
        // sketch is reused without rescanning while the attachment reflects the fresh metadata.
        let meta_with_parent_opaque = make_metadata(
            vec![s2_for_refresh.clone(), s3_for_refresh.clone()],
            vec![parent_opaque_stats],
        );
        let prepared_retry = refresh_op
            .prepare(
                &session.task_ctx(),
                &store_ctx,
                &url,
                &meta_with_parent_opaque,
                stats_schema.clone(),
            )
            .await?;
        assert!(prepared_retry.changed);
        assert_eq!(prepared_retry.staged_files.len(), 1);
        let retry_blobs = read_puffin_blobs(&prepared_retry.staged_files[0].1)?;
        assert_eq!(retry_blobs.len(), 2);
        assert!(
            retry_blobs
                .iter()
                .any(|(d, payload)| d["type"] == "custom-opaque-v1" && payload == opaque_payload)
        );

        // On retry after another writer already published stats for snapshot 3, skip cleanly.
        let meta_already_published = make_metadata(
            vec![s2_for_refresh, s3_for_refresh],
            vec![StatisticsFile {
                snapshot_id: 3,
                statistics_path: "memory:///puffin_r3/metadata/s3-existing.stats".into(),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![theta_blob(3)],
            }],
        );
        let prepared_skipped = refresh_op
            .prepare(
                &session.task_ctx(),
                &store_ctx,
                &url,
                &meta_already_published,
                stats_schema,
            )
            .await?;
        assert!(!prepared_skipped.changed);
        assert!(prepared_skipped.staged_files.is_empty());

        // 7. Same-snapshot compute_table_stats updates preserve valid payloads above the
        //    32 MiB inheritance cap while still rejecting overlapping blob ranges.
        let large_len = (MAX_PUFFIN_STATS_BYTES as usize) + 16;
        let mut large_bytes = Vec::with_capacity(large_len + 256);
        large_bytes.extend_from_slice(PUFFIN_MAGIC);
        let large_offset = large_bytes.len();
        large_bytes.resize(large_offset + large_len, 0x5Au8);
        let large_opaque = BlobMetadata {
            r#type: "custom-large-v1".into(),
            snapshot_id: 3,
            sequence_number: 3,
            fields: vec![1],
            properties: HashMap::new(),
        };
        let mut large_desc = serde_json::to_value(&large_opaque)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        large_desc["offset"] = large_offset.into();
        large_desc["length"] = large_len.into();
        let large_footer = append_puffin_footer(&mut large_bytes, vec![large_desc])?;
        let large_path = "memory:///puffin_r3/metadata/s3-large.stats";
        store
            .put(
                &ObjectPath::from("puffin_r3/metadata/s3-large.stats"),
                large_bytes.clone().into(),
            )
            .await?;
        let large_existing = StatisticsFile {
            snapshot_id: 3,
            statistics_path: large_path.into(),
            file_size_in_bytes: large_bytes.len() as i64,
            file_footer_size_in_bytes: large_footer,
            key_metadata: None,
            blob_metadata: vec![large_opaque],
        };
        let mut update_sketch = AlphaSketch::default();
        update_sketch.update_u32_le(42);
        let mut updated_stats = PrecomputedTableStats {
            snapshot_id: 3,
            sequence_number: 3,
            per_column_sketches: vec![(1, update_sketch.compact())],
        };

        // Same-snapshot update succeeds and preserves the > 32 MiB custom blob.
        let (same_snap_file, same_snap_bytes) = build_puffin_file(
            &session.task_ctx(),
            &store_ctx,
            Some(&large_existing),
            &schema,
            &updated_stats,
            "memory:///puffin_r3/metadata/s3-large-updated.stats".into(),
        )
        .await?;
        assert_eq!(same_snap_file.blob_metadata.len(), 2);
        assert!(
            same_snap_file
                .blob_metadata
                .iter()
                .any(|b| b.r#type == "custom-large-v1")
        );
        let same_snap_parsed =
            read_puffin_file_with_limit(&same_snap_bytes, same_snap_bytes.len())?;
        assert_eq!(same_snap_parsed.blobs.len(), 2);

        // Inherited refresh (different snapshot_id) still skips the > 32 MiB parent file.
        updated_stats.snapshot_id = 4;
        updated_stats.sequence_number = 4;
        let (inherited_file, _) = build_puffin_file(
            &session.task_ctx(),
            &store_ctx,
            Some(&large_existing),
            &schema,
            &updated_stats,
            "memory:///puffin_r3/metadata/s4-refresh.stats".into(),
        )
        .await?;
        assert_eq!(inherited_file.blob_metadata.len(), 1);
        assert_eq!(inherited_file.blob_metadata[0].r#type, THETA_BLOB_TYPE);

        // Same-snapshot update still rejects overlapping blob ranges in the existing file.
        updated_stats.snapshot_id = 2;
        updated_stats.sequence_number = 2;
        let same_snap_overlap = StatisticsFile {
            snapshot_id: 2,
            ..source_overlap
        };
        assert!(
            build_puffin_file(
                &session.task_ctx(),
                &store_ctx,
                Some(&same_snap_overlap),
                &schema,
                &updated_stats,
                "memory:///puffin_r3/metadata/s2-overlap-updated.stats".into(),
            )
            .await
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn sparse_dictionary_slice_skips_null_and_unreferenced_values() -> Result<()> {
        let mut values = vec![Some("too large to hash"); 100_000];
        values[99_999] = Some("last");
        values[42] = None;
        values[7] = Some("first");
        let keys = Int32Array::from(vec![
            Some(0),
            Some(99_999),
            None,
            Some(42),
            Some(7),
            Some(99_999),
            Some(1),
        ]);
        let dict = DictionaryArray::try_new(keys, Arc::new(StringArray::from(values)))?;
        let slice = Arc::new(dict.slice(1, 6)) as ArrayRef;
        let parent = NullBuffer::from(vec![true, true, true, true, true, false]);
        let mut sketch = AlphaSketch::default();
        assert_eq!(
            update_sketch_from_array_with_limit(
                &mut sketch,
                &PrimitiveType::String,
                &slice,
                Some(&parent),
                Some(5),
            )?,
            SketchUpdateOutcome::Updated
        );
        let expected = Arc::new(StringArray::from(vec!["last", "first"])) as ArrayRef;
        assert_eq!(
            sketch.compact(),
            reference_compact(&expected, &PrimitiveType::String)
        );
        assert_eq!(
            update_sketch_from_array_with_limit(
                &mut AlphaSketch::default(),
                &PrimitiveType::String,
                &slice,
                None,
                Some(5),
            )?,
            SketchUpdateOutcome::ValueTooLarge
        );
        Ok(())
    }

    #[test]
    fn dictionary_and_boolean_fast_paths_match_reference_and_respect_limits() -> Result<()> {
        // 1. Dictionary with unreferenced values (including an oversized unreferenced string)
        //    and nulls must match row-by-row reference bit-for-bit.
        let dict_values = Arc::new(StringArray::from(vec![
            Some("alpha"),
            Some("beta"),
            Some("unreferenced-very-long-string-exceeding-limit"),
            None,
            Some("gamma"),
        ])) as ArrayRef;
        let keys = Int32Array::from(vec![
            Some(0),
            Some(0),
            Some(1),
            None,
            Some(3),
            Some(4),
            Some(1),
        ]);
        let dict_array = Arc::new(DictionaryArray::try_new(keys, dict_values)?) as ArrayRef;
        let mut fast = AlphaSketch::default();
        let outcome = update_sketch_from_array_with_limit(
            &mut fast,
            &PrimitiveType::String,
            &dict_array,
            None,
            Some(16),
        )?;
        assert_eq!(outcome, SketchUpdateOutcome::Updated);
        let (fast_bytes, fast_ndv) = fast.compact();
        assert_eq!(fast_ndv, 3);
        let unpacked = datafusion::arrow::compute::cast(&dict_array, &DataType::Utf8)?;
        let (ref_bytes, ref_ndv) = reference_compact(&unpacked, &PrimitiveType::String);
        assert_eq!(ref_ndv, 3);
        assert_eq!(fast_bytes, ref_bytes);

        // 2. When a referenced dictionary entry exceeds max_value_bytes, column is disqualified.
        let keys_with_large = Int8Array::from(vec![Some(0), Some(2)]);
        let dict_with_large = Arc::new(DictionaryArray::try_new(
            keys_with_large,
            Arc::new(StringArray::from(vec![
                Some("ok"),
                Some("unused"),
                Some("this-referenced-value-is-too-large"),
            ])) as ArrayRef,
        )?) as ArrayRef;
        let mut oversized = AlphaSketch::default();
        assert_eq!(
            update_sketch_from_array_with_limit(
                &mut oversized,
                &PrimitiveType::String,
                &dict_with_large,
                None,
                Some(16),
            )?,
            SketchUpdateOutcome::ValueTooLarge
        );

        // 3. Boolean O(1) fast-path matches reference bit-for-bit across all combinations.
        for values in [
            vec![Some(true), Some(true), Some(true)],
            vec![Some(false), Some(false)],
            vec![Some(true), None, Some(false), Some(true), Some(false)],
            vec![None, None],
        ] {
            let arr = Arc::new(BooleanArray::from(values)) as ArrayRef;
            let mut fast_bool = AlphaSketch::default();
            update_sketch_from_array(&mut fast_bool, &PrimitiveType::Boolean, &arr, None)?;
            assert_eq!(
                fast_bool.compact(),
                reference_compact(&arr, &PrimitiveType::Boolean)
            );
        }

        // 4. Consecutive-duplicate run-length fast-path matches reference bit-for-bit.
        let run_arr = Arc::new(StringArray::from(vec![
            Some("p1"),
            Some("p1"),
            Some("p1"),
            None,
            Some("p1"),
            Some("p2"),
            Some("p2"),
            Some(""),
            Some("p3"),
        ])) as ArrayRef;
        let mut fast_run = AlphaSketch::default();
        update_sketch_from_array(&mut fast_run, &PrimitiveType::String, &run_arr, None)?;
        assert_eq!(
            fast_run.compact(),
            reference_compact(&run_arr, &PrimitiveType::String)
        );
        Ok(())
    }

    #[test]
    fn column_limit_stops_after_distinct_eligible_fields() {
        let schema = Schema::builder()
            .with_fields((1..=3).map(|id| {
                Arc::new(crate::spec::NestedField::optional(
                    id,
                    format!("c{id}"),
                    Type::Primitive(PrimitiveType::Int),
                ))
            }))
            .build()
            .expect("schema");
        let mut candidates = [2, 2, 99, 1, 3].into_iter();
        let selected = select_eligible_columns_by_field_ids(&schema, &mut candidates, 2);
        assert_eq!(
            selected.iter().map(|s| s.field_id).collect::<Vec<_>>(),
            [2, 1]
        );
        assert_eq!(candidates.next(), Some(3));
        assert_eq!(
            select_eligible_columns_by_field_ids(&schema, 1..=3, 0).len(),
            3
        );
    }

    #[test]
    fn write_accumulator_disqualifies_oversized_column_across_partitions() -> Result<()> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("bio", DataType::Utf8, true),
        ]));
        let plan = WriteStatisticsPlan {
            columns: vec![
                TableStatsColumnSpec {
                    root_column: "id".into(),
                    nested_path: vec![],
                    field_id: 1,
                    primitive: PrimitiveType::Int,
                },
                TableStatsColumnSpec {
                    root_column: "bio".into(),
                    nested_path: vec![],
                    field_id: 2,
                    primitive: PrimitiveType::String,
                },
            ],
            min_rows: 0,
            max_value_bytes: 8,
        };

        let mut part0 = WriteTableStatsAccumulator::try_new(&arrow_schema, &plan)?;
        let batch0 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        )?;
        part0.update_batch(None, &batch0);

        let mut part1 = WriteTableStatsAccumulator::try_new(&arrow_schema, &plan)?;
        let batch1 = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int32Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("ok"),
                    Some("exceeds-eight-bytes"),
                ])),
            ],
        )?;
        part1.update_batch(None, &batch1);

        let entries = part0.finish();
        let mut merger = WriteTableStatsMerger::default();
        merger.update(entries.clone());
        merger.update(part1.finish());
        // Later batches cannot restore a disqualified column.
        merger.update(entries);
        let merged = merger.finish();
        assert_eq!(merged.keys().copied().collect::<Vec<_>>(), vec![1]);
        assert_eq!(
            compact_sketch_estimate(merged.get(&1).expect("id sketch")).expect("ndv"),
            4
        );
        Ok(())
    }

    #[tokio::test]
    async fn prepare_write_statistics_handles_schema_evolution_and_foreign_blobs() -> Result<()> {
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStore;
        use object_store::path::Path as ObjectPath;

        use crate::spec::{NestedField, SnapshotBuilder, Summary};

        let schema_v0 = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "cat",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "amt",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                )),
            ])
            .build()
            .expect("schema v0");
        // Schema v1: promotes `id` Int -> Long (incompatible hash bytes!), widens `amt`
        // Decimal(10, 2) -> Decimal(18, 2) (compatible minimal BE bytes!), and adds `tag` with
        // V3 initial_default = "legacy".
        let mut tag_field = NestedField::optional(4, "tag", Type::Primitive(PrimitiveType::String));
        tag_field.initial_default = Some(Literal::Primitive(
            crate::spec::PrimitiveLiteral::String("legacy".into()),
        ));
        let schema_v1 = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "cat",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "amt",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 18,
                        scale: 2,
                    }),
                )),
                Arc::new(tag_field),
            ])
            .build()
            .expect("schema v1");

        let mut s1_id = AlphaSketch::default();
        s1_id.update_u32_le(1);
        s1_id.update_u32_le(2);
        let mut s1_cat = AlphaSketch::default();
        s1_cat.update_bytes(b"a");
        s1_cat.update_bytes(b"b");
        let mut s1_amt = AlphaSketch::default();
        let (d1, st1) = decimal_i128_minimal_be_bytes(1050);
        s1_amt.update_bytes(&d1[st1..]);

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let url = Url::parse("memory:///cow_evo/").expect("url");
        let store_ctx = StoreContext::new(Arc::clone(&store), &url)?;
        let session = SessionContext::new();
        session
            .runtime_env()
            .register_object_store(&Url::parse("memory:///").expect("mem"), Arc::clone(&store));

        // Build S1 Puffin with Theta blobs (1, 2, 3) plus an opaque custom lz4 foreign blob.
        let foreign_payload = b"opaque-lz4-bytes".to_vec();
        let foreign_blob = BlobMetadata {
            r#type: "custom-lz4-v1".into(),
            snapshot_id: 1,
            sequence_number: 1,
            fields: vec![],
            properties: HashMap::from([("tag".into(), "keep".into())]),
        };
        let mut foreign_desc = serde_json::to_value(&foreign_blob).expect("json");
        foreign_desc["compression-codec"] = "lz4".into();
        foreign_desc["length"] = foreign_payload.len().into();
        let (s1_stats, s1_bytes) = build_puffin_from_sketches_and_foreign(
            &schema_v0,
            1,
            1,
            &[
                (1, s1_id.compact()),
                (2, s1_cat.compact()),
                (3, s1_amt.compact()),
            ],
            vec![(foreign_desc, foreign_payload.clone(), Some(foreign_blob))],
            None,
            "memory:///cow_evo/metadata/1-s1.stats".into(),
        )?
        .expect("s1 puffin");
        store
            .put(
                &ObjectPath::from("cow_evo/metadata/1-s1.stats"),
                s1_bytes.into(),
            )
            .await?;

        let snap1 = SnapshotBuilder::new()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory:///cow_evo/metadata/snap-1.avro")
            .with_summary(
                Summary::new(Operation::Append)
                    .with_property("total-records", "2")
                    .with_property("total-delete-files", "0"),
            )
            .build()
            .expect("snap1");
        let snap2 = SnapshotBuilder::new()
            .with_snapshot_id(2)
            .with_parent_snapshot_id(1)
            .with_sequence_number(2)
            .with_schema_id(1)
            .with_manifest_list("memory:///cow_evo/metadata/snap-2.avro")
            .with_summary(Summary::new(Operation::Append).with_property("total-records", "4"))
            .build()
            .expect("snap2");
        let metadata = TableMetadata {
            format_version: crate::spec::FormatVersion::V3,
            table_uuid: None,
            location: url.to_string(),
            last_sequence_number: 2,
            last_updated_ms: 0,
            last_column_id: 4,
            schemas: vec![schema_v0, schema_v1],
            current_schema_id: 1,
            partition_specs: vec![],
            default_spec_id: 0,
            last_partition_id: 999,
            properties: HashMap::new(),
            current_snapshot_id: Some(1),
            next_row_id: Some(2),
            encryption_keys: vec![],
            snapshots: vec![snap1],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![s1_stats],
            partition_statistics: vec![],
        };

        // Writer delta sketches under schema_v1: id(Long)=1,3; cat="b","c"; amt=10.50,20.00; tag="new".
        let mut d_id = AlphaSketch::default();
        d_id.update_u64_le(1);
        d_id.update_u64_le(3);
        let mut d_cat = AlphaSketch::default();
        d_cat.update_bytes(b"b");
        d_cat.update_bytes(b"c");
        let mut d_amt = AlphaSketch::default();
        d_amt.update_bytes(&d1[st1..]);
        let (d2, st2) = decimal_i128_minimal_be_bytes(2000);
        d_amt.update_bytes(&d2[st2..]);
        let mut d_tag = AlphaSketch::default();
        d_tag.update_bytes(b"new");

        let delta = BTreeMap::from([
            (1, d_id.compact().0),
            (2, d_cat.compact().0),
            (3, d_amt.compact().0),
            (4, d_tag.compact().0),
        ]);

        let (merged_file, merged_bytes) = prepare_write_statistics(
            Some(&session.task_ctx()),
            &store_ctx,
            &url,
            &metadata,
            &snap2,
            WriteStatisticsCommitMode::IncrementalAppend,
            &delta,
            2,
            1,
        )
        .await?
        .expect("merged puffin");

        let ndvs: HashMap<i32, i64> = merged_file
            .blob_metadata
            .iter()
            .filter(|b| b.r#type == THETA_BLOB_TYPE)
            .map(|b| (b.fields[0], b.properties["ndv"].parse().expect("ndv")))
            .collect();
        // Field 1 (Int -> Long) must be omitted; fields 2, 3, 4 (with V3 initial_default) exact!
        assert!(!ndvs.contains_key(&1));
        assert_eq!(ndvs.get(&2), Some(&3)); // "a", "b", "c"
        assert_eq!(ndvs.get(&3), Some(&2)); // 10.50, 20.00
        assert_eq!(ndvs.get(&4), Some(&2)); // "legacy" (initial_default) + "new"
        // Foreign custom-lz4-v1 blob preserved raw bytes verbatim!
        let parsed = read_puffin_file(&merged_bytes)?;
        let foreign = parsed
            .blobs
            .iter()
            .find(|(desc, _)| desc["type"] == "custom-lz4-v1")
            .expect("foreign blob preserved");
        assert_eq!(foreign.1, foreign_payload);
        assert_eq!(foreign.0["compression-codec"], "lz4");
        Ok(())
    }

    #[tokio::test]
    async fn prepare_write_statistics_handles_unordered_and_corrupt_v3_theta_blobs() -> Result<()> {
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStore;
        use object_store::path::Path as ObjectPath;

        use crate::spec::{NestedField, Operation, Schema, SnapshotBuilder, Summary};

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let url = Url::parse("memory:///cow_unordered/").expect("url");
        let store_ctx = StoreContext::new(Arc::clone(&store), &url)?;
        let session = SessionContext::new();
        session
            .runtime_env()
            .register_object_store(&Url::parse("memory:///").expect("mem"), Arc::clone(&store));

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(NestedField::optional(
                1,
                "k",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");

        // Build 4-value sketch and serialize as an unordered v3 compact blob (flags = 0x0a).
        let mut s = AlphaSketch::default();
        for v in 0..4i64 {
            s.update_u64_le(v as u64);
        }
        let (ordered_compact, _) = s.compact();
        let (_, mut hashes) =
            crate::procedure::stats::alpha::decode_compact_sketch(&ordered_compact)
                .expect("decode ordered");
        hashes.reverse();
        let mut unordered_compact = Vec::with_capacity(16 + hashes.len() * 8);
        unordered_compact.extend_from_slice(&[2, 3, 3, 0, 0, 0x0a, 0xcc, 0x93]);
        unordered_compact.extend((hashes.len() as u32).to_le_bytes());
        unordered_compact.extend(1_f32.to_le_bytes());
        for h in &hashes {
            unordered_compact.extend(h.to_le_bytes());
        }

        let build_meta = |s1_stats: StatisticsFile| {
            let snap1 = SnapshotBuilder::new()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_schema_id(0)
                .with_manifest_list("memory:///cow_unordered/metadata/snap-1.avro")
                .with_summary(Summary::new(Operation::Append).with_property("total-records", "4"))
                .build()
                .expect("snap1");
            let snap2 = SnapshotBuilder::new()
                .with_snapshot_id(2)
                .with_parent_snapshot_id(1)
                .with_sequence_number(2)
                .with_schema_id(0)
                .with_manifest_list("memory:///cow_unordered/metadata/snap-2.avro")
                .with_summary(Summary::new(Operation::Append).with_property("total-records", "8"))
                .build()
                .expect("snap2");
            let meta = TableMetadata {
                format_version: crate::spec::FormatVersion::V2,
                table_uuid: None,
                location: url.to_string(),
                last_sequence_number: 2,
                last_updated_ms: 0,
                last_column_id: 1,
                schemas: vec![schema.clone()],
                current_schema_id: 0,
                partition_specs: vec![],
                default_spec_id: 0,
                last_partition_id: 999,
                properties: HashMap::new(),
                current_snapshot_id: Some(1),
                next_row_id: None,
                encryption_keys: vec![],
                snapshots: vec![snap1],
                snapshot_log: vec![],
                metadata_log: vec![],
                sort_orders: vec![],
                default_sort_order_id: None,
                refs: HashMap::new(),
                statistics: vec![s1_stats],
                partition_statistics: vec![],
            };
            (meta, snap2)
        };

        let delta = BTreeMap::from([(1, ordered_compact.clone())]);

        // 1. Valid unordered v3 parent blob + identical 4-value delta -> NDV stays 4 (not 8).
        let (s1_stats, s1_bytes) = build_puffin_from_sketches_and_foreign(
            &schema,
            1,
            1,
            &[(1, (unordered_compact.clone(), 4))],
            vec![],
            None,
            "memory:///cow_unordered/metadata/1-unordered.stats".into(),
        )?
        .expect("unordered puffin");
        store
            .put(
                &ObjectPath::from("cow_unordered/metadata/1-unordered.stats"),
                s1_bytes.into(),
            )
            .await?;
        let (meta1, snap2_1) = build_meta(s1_stats);
        let (merged_file, _) = prepare_write_statistics(
            Some(&session.task_ctx()),
            &store_ctx,
            &url,
            &meta1,
            &snap2_1,
            WriteStatisticsCommitMode::IncrementalAppend,
            &delta,
            4,
            1,
        )
        .await?
        .expect("valid unordered v3 sketch should merge cleanly");
        assert_eq!(merged_file.blob_metadata[0].properties["ndv"], "4");

        // 2. Corrupt parent blob claiming ORDERED_FLAG while unsorted -> skips incremental union.
        let mut corrupt_ordered = unordered_compact.clone();
        corrupt_ordered[5] = 0x1a;
        let (s2_stats, s2_bytes) = build_puffin_from_sketches_and_foreign(
            &schema,
            1,
            1,
            &[(1, (corrupt_ordered, 4))],
            vec![],
            None,
            "memory:///cow_unordered/metadata/1-corrupt.stats".into(),
        )?
        .expect("corrupt puffin");
        store
            .put(
                &ObjectPath::from("cow_unordered/metadata/1-corrupt.stats"),
                s2_bytes.into(),
            )
            .await?;
        let (meta2, snap2_2) = build_meta(s2_stats);
        let skipped = prepare_write_statistics(
            Some(&session.task_ctx()),
            &store_ctx,
            &url,
            &meta2,
            &snap2_2,
            WriteStatisticsCommitMode::IncrementalAppend,
            &delta,
            4,
            1,
        )
        .await?;
        assert!(
            skipped.is_none(),
            "corrupt parent sketch must skip incremental union"
        );
        Ok(())
    }
}
