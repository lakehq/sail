// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, Date32Array, Date64Array,
    Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, PrimitiveArray, RecordBatch, StringArray, StringViewArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit,
};
use datafusion::common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use url::Url;

use super::alpha::{AlphaSketch, merge_compact_sketches};
use crate::datasource::IcebergScan;
use crate::io::StoreContext;
use crate::io::puffin::{PUFFIN_MAGIC, append_puffin_footer, read_puffin_blobs};
use crate::spec::{
    BlobMetadata, Datum, Literal, NestedFieldRef, PrimitiveType, Schema, Snapshot, StatisticsFile,
    TableMetadata, Type,
};
use crate::utils::conversions::array_value_to_literal;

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
        path: String,
    ) -> Result<(StatisticsFile, Vec<u8>)> {
        build_puffin_file(
            ctx,
            store,
            metadata,
            self.snapshot_id,
            self.sequence_number,
            &self.per_column_sketches,
            path,
        )
        .await
    }
}

pub(crate) fn table_stats_sketch_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("field_id", DataType::Int32, false),
        Field::new("sketch_bytes", DataType::Binary, false),
        Field::new("ndv", DataType::Int64, false),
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
        let mut ndvs = Vec::with_capacity(count);
        for col in self.columns {
            let field_id = col.target.field_id;
            let (compact, ndv) = col.sketch.compact();
            field_ids.push(field_id);
            sketches.append_value(&compact);
            ndvs.push(ndv);
        }
        Ok(RecordBatch::try_new(
            table_stats_sketch_schema(),
            vec![
                Arc::new(Int32Array::from(field_ids)),
                Arc::new(sketches.finish()),
                Arc::new(Int64Array::from(ndvs)),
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
) -> Result<()> {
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
    Ok(())
}

fn update_sketch_from_array(
    sketch: &mut AlphaSketch,
    primitive: &PrimitiveType,
    array: &ArrayRef,
    enclosing_nulls: Option<&NullBuffer>,
) -> Result<()> {
    if array.is_empty() {
        return Ok(());
    }
    let combined_nulls = NullBuffer::union(enclosing_nulls, array.nulls());
    let nulls = combined_nulls.as_ref();
    if nulls.is_some_and(|n| n.null_count() == array.len()) {
        return Ok(());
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
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_u8(u8::from(arr.value(row)));
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_u8(u8::from(arr.value(row)));
                        }
                    }
                }
            }
            return Ok(());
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
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row).as_bytes());
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row).as_bytes());
                        }
                    }
                }
            }
            return Ok(());
        }
        (PrimitiveType::String, DataType::LargeUtf8) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected LargeStringArray".to_string())
                })?;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row).as_bytes());
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row).as_bytes());
                        }
                    }
                }
            }
            return Ok(());
        }
        (PrimitiveType::String, DataType::Utf8View) => {
            let arr = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("Expected StringViewArray".to_string()))?;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row).as_bytes());
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row).as_bytes());
                        }
                    }
                }
            }
            return Ok(());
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
            return Ok(());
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
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Expected FixedSizeBinaryArray".to_string())
                })?;
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row));
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row));
                        }
                    }
                }
            }
            return Ok(());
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
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row));
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row));
                        }
                    }
                }
            }
            return Ok(());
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
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row));
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row));
                        }
                    }
                }
            }
            return Ok(());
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
            match nulls {
                None => {
                    for row in 0..arr.len() {
                        sketch.update_bytes(arr.value(row));
                    }
                }
                Some(n) => {
                    for row in 0..arr.len() {
                        if n.is_valid(row) {
                            sketch.update_bytes(arr.value(row));
                        }
                    }
                }
            }
            return Ok(());
        }
        _ => {}
    }

    // Fallback for uncommon Arrow array encodings (e.g. variable binary for UUID/Fixed).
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
            sketch.update_bytes(&bytes);
        }
    }
    Ok(())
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

pub(crate) struct SelectedColumn {
    pub(crate) path: Vec<NestedFieldRef>,
    pub(crate) field_id: i32,
    pub(crate) primitive: PrimitiveType,
}

pub(crate) fn select_columns(
    schema: &Schema,
    names: Option<&[String]>,
) -> Result<Vec<SelectedColumn>> {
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
            Ok(SelectedColumn {
                field_id: f.id,
                primitive: primitive.clone(),
                path: schema.field_path_by_id(f.id).ok_or_else(|| {
                    plan_datafusion_err!("Expected a row-level field: {}", f.name)
                })?,
            })
        })
        .collect()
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
            .is_some();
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

async fn execute_partition_sketches(
    plan: Arc<dyn ExecutionPlan>,
    partition: usize,
    task_ctx: Arc<TaskContext>,
    targets: Arc<Vec<ColumnTarget>>,
) -> Result<Vec<AlphaSketch>> {
    let mut columns: Vec<ColumnSketch> = targets
        .iter()
        .cloned()
        .map(|target| ColumnSketch {
            target,
            sketch: AlphaSketch::default(),
        })
        .collect();
    let mut stream = plan.execute(partition, task_ctx)?;
    while let Some(batch) = stream.try_next().await? {
        for col in &mut columns {
            col.update(&batch)?;
        }
    }
    Ok(columns.into_iter().map(|col| col.sketch).collect())
}

// [CREDIT]: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/NDVSketchUtil.java
pub(super) async fn compute(
    ctx: &TaskContext,
    store: &StoreContext,
    url: &Url,
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    names: Option<&[String]>,
    path: String,
) -> Result<(StatisticsFile, Vec<u8>)> {
    let schema = match snapshot.schema_id() {
        Some(id) => metadata
            .schemas
            .iter()
            .find(|schema| schema.schema_id() == id),
        None => metadata.current_schema(),
    }
    .ok_or_else(|| {
        plan_datafusion_err!("Missing schema for snapshot {}", snapshot.snapshot_id())
    })?;
    let selected = select_columns(schema, names)?;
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
        .map(|col| scan.schema().index_of(&col.path[0].name))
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
    let plan_schema = plan.schema();
    let targets: Vec<ColumnTarget> = selected
        .into_iter()
        .map(|col| {
            let root_index = plan_schema.index_of(&col.path[0].name)?;
            Ok(ColumnTarget {
                root_index,
                nested_path: col.path[1..].iter().map(|f| f.name.clone()).collect(),
                field_id: col.field_id,
                primitive: col.primitive,
            })
        })
        .collect::<Result<_>>()?;

    let partition_count = plan.output_partitioning().partition_count();
    let task_ctx = session.task_ctx();
    let per_column_sketches: Vec<(i32, (Vec<u8>, i64))> = if partition_count == 0 {
        targets
            .iter()
            .map(|target| (target.field_id, AlphaSketch::default().compact()))
            .collect()
    } else if partition_count == 1 {
        let targets_arc = Arc::new(targets);
        let sketches =
            execute_partition_sketches(plan, 0, task_ctx, Arc::clone(&targets_arc)).await?;
        targets_arc
            .iter()
            .zip(sketches)
            .map(|(target, sketch)| (target.field_id, sketch.compact()))
            .collect()
    } else {
        let targets_arc = Arc::new(targets);
        let mut join_set = JoinSet::new();
        for partition in 0..partition_count {
            let plan = Arc::clone(&plan);
            let task_ctx = Arc::clone(&task_ctx);
            let targets = Arc::clone(&targets_arc);
            join_set.spawn(async move {
                execute_partition_sketches(plan, partition, task_ctx, targets).await
            });
        }
        let mut per_column: Vec<Vec<AlphaSketch>> = (0..targets_arc.len())
            .map(|_| Vec::with_capacity(partition_count))
            .collect();
        while let Some(joined) = join_set.join_next().await {
            let partition_sketches =
                joined.map_err(|error| DataFusionError::External(Box::new(error)))??;
            for (column_sketches, sketch) in per_column.iter_mut().zip(partition_sketches) {
                column_sketches.push(sketch);
            }
        }
        targets_arc
            .iter()
            .zip(per_column)
            .map(|(target, sketches)| (target.field_id, AlphaSketch::merge_all(sketches)))
            .collect()
    };

    build_puffin_file(
        ctx,
        store,
        metadata,
        snapshot.snapshot_id(),
        snapshot.sequence_number(),
        &per_column_sketches,
        path,
    )
    .await
}

async fn build_puffin_file(
    ctx: &TaskContext,
    store: &StoreContext,
    metadata: &TableMetadata,
    snapshot_id: i64,
    sequence_number: i64,
    per_column_sketches: &[(i32, (Vec<u8>, i64))],
    path: String,
) -> Result<(StatisticsFile, Vec<u8>)> {
    let mut bytes = PUFFIN_MAGIC.to_vec();
    let mut blob_metadata = Vec::with_capacity(per_column_sketches.len());
    let mut descriptors = Vec::with_capacity(per_column_sketches.len());
    for (field_id, (compact, estimate)) in per_column_sketches {
        let payload = zstd::bulk::compress(compact, 0)?;
        let blob = BlobMetadata {
            r#type: "apache-datasketches-theta-v1".into(),
            snapshot_id,
            sequence_number,
            fields: vec![*field_id],
            properties: HashMap::from([("ndv".into(), estimate.to_string())]),
        };
        let mut descriptor =
            serde_json::to_value(&blob).map_err(|e| DataFusionError::External(Box::new(e)))?;
        descriptor["compression-codec"] = "zstd".into();
        descriptor["offset"] = bytes.len().into();
        descriptor["length"] = payload.len().into();
        bytes.extend_from_slice(&payload);
        descriptors.push(descriptor);
        blob_metadata.push(blob);
    }
    // A snapshot has one statistics file, so blobs that are not recomputed must be copied.
    if let Some(existing) = metadata
        .statistics
        .iter()
        .find(|file| file.snapshot_id == snapshot_id)
    {
        let computed = blob_metadata.len();
        let (storage, object) = store.statistics_object(ctx, &existing.statistics_path)?;
        let content = storage.get(&object).await?.bytes().await?;
        for (mut descriptor, payload) in read_puffin_blobs(&content)? {
            let blob: BlobMetadata = serde_json::from_value(descriptor.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if blob_metadata[..computed]
                .iter()
                .any(|new| new.r#type == blob.r#type && new.fields == blob.fields)
            {
                continue;
            }
            descriptor["offset"] = bytes.len().into();
            bytes.extend_from_slice(&payload);
            descriptors.push(descriptor);
            // Some readers reject blob types they do not know, so a blob that its writer left out
            // of the table metadata stays out.
            if existing.blob_metadata.contains(&blob) {
                blob_metadata.push(blob);
            }
        }
    }
    let footer = append_puffin_footer(&mut bytes, descriptors)?;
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
    let mut by_field: HashMap<i32, Vec<(Vec<u8>, i64)>> = plan
        .field_ids
        .iter()
        .map(|&field_id| (field_id, Vec::new()))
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
        let ndvs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("Table stats stream column 2 must be Int64".into())
            })?;
        for row in 0..batch.num_rows() {
            let field_id = field_ids.value(row);
            let entry = by_field.get_mut(&field_id).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Unexpected field_id {field_id} in table stats sketch stream"
                ))
            })?;
            entry.push((sketches.value(row).to_vec(), ndvs.value(row)));
        }
    }
    let mut merged = Vec::with_capacity(plan.field_ids.len());
    for &field_id in &plan.field_ids {
        let parts = by_field.remove(&field_id).unwrap_or_default();
        let sketch = merge_compact_sketches(parts).map_err(DataFusionError::Execution)?;
        merged.push((field_id, sketch));
    }
    Ok(PrecomputedTableStats {
        snapshot_id: plan.snapshot_id,
        sequence_number: plan.sequence_number,
        per_column_sketches: merged,
    })
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::arrow::array::{BinaryArray, BinaryViewArray};
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;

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
}
