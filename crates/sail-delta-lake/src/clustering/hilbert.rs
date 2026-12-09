// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Date64Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryBuilder, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::{Result, exec_err, plan_err};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;

/// Byte width of the 256-bit big-endian Hilbert curve index (`4 * 64` bits).
pub const HILBERT_KEY_BYTES: i32 = 32;

/// Physical expression that computes a 256-bit N-dimensional Hilbert curve sort key
/// (`FixedSizeBinary(32)`) from 1..=4 clustering columns (supporting nested struct paths).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HilbertKeyExpr {
    column_paths: Vec<Vec<String>>,
}

impl HilbertKeyExpr {
    pub fn try_new(column_paths: Vec<Vec<String>>) -> Result<Self> {
        if column_paths.is_empty() || column_paths.len() > super::MAX_CLUSTERING_COLUMNS {
            return plan_err!(
                "HilbertKeyExpr requires 1..={} clustering columns, got {}",
                super::MAX_CLUSTERING_COLUMNS,
                column_paths.len()
            );
        }
        Ok(Self { column_paths })
    }

    pub fn column_paths(&self) -> &[Vec<String>] {
        &self.column_paths
    }
}

impl fmt::Display for HilbertKeyExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "hilbert_key(")?;
        for (i, path) in self.column_paths.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", path.join("."))?;
        }
        write!(f, ")")
    }
}

impl Hash for HilbertKeyExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column_paths.hash(state);
    }
}

impl PhysicalExpr for HilbertKeyExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::FixedSizeBinary(HILBERT_KEY_BYTES))
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        let mut coord_columns = Vec::with_capacity(self.column_paths.len());
        for path in &self.column_paths {
            let array = extract_column_by_path(batch, path)?;
            coord_columns.push(array_to_sortable_u64(array.as_ref())?);
        }

        let dims = coord_columns.len();
        let mut builder = FixedSizeBinaryBuilder::with_capacity(num_rows, HILBERT_KEY_BYTES);
        let mut coords = [0u64; 4];
        for row in 0..num_rows {
            for (d, col) in coord_columns.iter().enumerate() {
                coords[d] = col[row];
            }
            let key = coords_to_hilbert_bytes(&coords[..dims]);
            builder.append_value(key)?;
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Extracts a top-level or nested struct column from a `RecordBatch`.
fn extract_column_by_path(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef> {
    let Some((first, rest)) = path.split_first() else {
        return exec_err!("Empty clustering column path");
    };
    let idx = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(first))
        .ok_or_else(|| {
            datafusion::common::DataFusionError::Execution(format!(
                "Clustering column '{}' not found in batch schema",
                path.join(".")
            ))
        })?;
    let mut array = batch.column(idx).clone();
    for segment in rest {
        let Some(struct_array) = array.as_any().downcast_ref::<StructArray>() else {
            return exec_err!(
                "Clustering column '{}' traverses non-struct column",
                path.join(".")
            );
        };
        let child_idx = struct_array
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(segment))
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Execution(format!(
                    "Nested clustering column '{}' not found",
                    path.join(".")
                ))
            })?;
        let child = struct_array.column(child_idx);
        let nulls = NullBuffer::union(struct_array.nulls(), child.nulls());
        array = if nulls.is_some() {
            let data = child.to_data().into_builder().nulls(nulls).build()?;
            make_array(data)
        } else {
            child.clone()
        };
    }
    Ok(array)
}

/// Maps each element of an Arrow array to a deterministic, order-preserving `u64` coordinate.
/// Null values are mapped to `0`.
pub fn array_to_sortable_u64(array: &dyn Array) -> Result<Vec<u64>> {
    fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> {
        array.as_any().downcast_ref::<T>().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(format!(
                "Failed to downcast array of type {}",
                array.data_type()
            ))
        })
    }

    let len = array.len();
    let mut out = vec![0u64; len];

    match array.data_type() {
        DataType::Int8 => {
            let arr = downcast::<Int8Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (((arr.value(i) as u8) ^ 0x80) as u64) << 56;
                }
            }
        }
        DataType::Int16 => {
            let arr = downcast::<Int16Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (((arr.value(i) as u16) ^ 0x8000) as u64) << 48;
                }
            }
        }
        DataType::Int32 => {
            let arr = downcast::<Int32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (((arr.value(i) as u32) ^ 0x8000_0000) as u64) << 32;
                }
            }
        }
        DataType::Int64 => {
            let arr = downcast::<Int64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                }
            }
        }
        DataType::Float32 => {
            let arr = downcast::<Float32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (f32_to_sortable_u32(arr.value(i)) as u64) << 32;
                }
            }
        }
        DataType::Float64 => {
            let arr = downcast::<Float64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = f64_to_sortable_u64(arr.value(i));
                }
            }
        }
        DataType::Decimal128(_, _) => {
            let arr = downcast::<Decimal128Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = f64_to_sortable_u64(arr.value(i) as f64);
                }
            }
        }
        DataType::Decimal256(_, _) => {
            let arr = downcast::<Decimal256Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    let bytes = arr.value(i).to_be_bytes();
                    let top = i64::from_be_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6],
                        bytes[7],
                    ]);
                    *slot = (top as u64) ^ 0x8000_0000_0000_0000;
                }
            }
        }
        DataType::Date32 => {
            let arr = downcast::<Date32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (((arr.value(i) as u32) ^ 0x8000_0000) as u64) << 32;
                }
            }
        }
        DataType::Date64 => {
            let arr = downcast::<Date64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                }
            }
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                let arr = downcast::<TimestampSecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                    }
                }
            }
            TimeUnit::Millisecond => {
                let arr = downcast::<TimestampMillisecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                    }
                }
            }
            TimeUnit::Microsecond => {
                let arr = downcast::<TimestampMicrosecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                    }
                }
            }
            TimeUnit::Nanosecond => {
                let arr = downcast::<TimestampNanosecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = (arr.value(i) as u64) ^ 0x8000_0000_0000_0000;
                    }
                }
            }
        },
        DataType::Utf8 => {
            let arr = downcast::<StringArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64(arr.value(i));
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = downcast::<LargeStringArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64(arr.value(i));
                }
            }
        }
        DataType::Utf8View => {
            let arr = downcast::<StringViewArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64(arr.value(i));
                }
            }
        }
        other => {
            return exec_err!("Unsupported data type for Liquid Clustering: {other}");
        }
    }

    Ok(out)
}

#[inline]
fn f32_to_sortable_u32(v: f32) -> u32 {
    if v.is_nan() {
        return u32::MAX;
    }
    let bits = v.to_bits();
    if (bits & 0x8000_0000) != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000
    }
}

#[inline]
fn f64_to_sortable_u64(v: f64) -> u64 {
    if v.is_nan() {
        return u64::MAX;
    }
    let bits = v.to_bits();
    if (bits & 0x8000_0000_0000_0000) != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000_0000_0000
    }
}

#[inline]
fn str_to_sortable_u64(s: &str) -> u64 {
    let bytes = s.as_bytes();
    let mut buf = [0u8; 8];
    let n = bytes.len().min(8);
    buf[..n].copy_from_slice(&bytes[..n]);
    u64::from_be_bytes(buf)
}

/// Converts `1..=4` 64-bit unsigned coordinates to a 256-bit big-endian Hilbert curve index
/// using Skilling's algorithm (2004).
pub fn coords_to_hilbert_bytes(coords: &[u64]) -> [u8; 32] {
    let n = coords.len();
    debug_assert!((1..=4).contains(&n));

    if n == 1 {
        let mut out = [0u8; 32];
        out[..8].copy_from_slice(&coords[0].to_be_bytes());
        return out;
    }

    let mut x = [0u64; 4];
    x[..n].copy_from_slice(coords);

    // Step 1: Inverse undo excess work (Skilling 2004).
    let mut q: u64 = 1u64 << 63;
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if (x[i] & q) != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }

    // Step 2: Gray encode.
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let mut t: u64 = 0;
    let mut q: u64 = 1u64 << 63;
    while q > 1 {
        if (x[n - 1] & q) != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    for xi in &mut x[..n] {
        *xi ^= t;
    }

    // Step 3: Interleave transposed bits MSB-first into a 256-bit big-endian byte array.
    let mut out = [0u8; 32];
    let mut out_bit = 0usize;
    for bit in (0..64).rev() {
        for &xi in &x[..n] {
            if ((xi >> bit) & 1) != 0 {
                out[out_bit / 8] |= 1u8 << (7 - (out_bit % 8));
            }
            out_bit += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, clippy::panic)]

    use datafusion::arrow::array::FixedSizeBinaryArray;
    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;

    #[test]
    fn hilbert_1d_is_monotonic() {
        let a = coords_to_hilbert_bytes(&[10]);
        let b = coords_to_hilbert_bytes(&[20]);
        let c = coords_to_hilbert_bytes(&[u64::MAX]);
        assert!(a < b);
        assert!(b < c);
    }

    #[test]
    fn hilbert_2d_preserves_locality_and_uniqueness() {
        let mut keys = Vec::new();
        for x in 0..4u64 {
            for y in 0..4u64 {
                keys.push((coords_to_hilbert_bytes(&[x, y]), (x, y)));
            }
        }
        keys.sort_by_key(|(k, _)| *k);
        // Every point in the 4x4 grid must have a unique Hilbert index.
        keys.dedup_by_key(|(k, _)| *k);
        assert_eq!(keys.len(), 16);
        // Consecutive points along the 2D Hilbert curve have Manhattan distance == 1.
        for window in keys.windows(2) {
            let (x1, y1) = window[0].1;
            let (x2, y2) = window[1].1;
            let dist = x1.abs_diff(x2) + y1.abs_diff(y2);
            assert_eq!(
                dist, 1,
                "expected adjacent points, got ({x1},{y1}) -> ({x2},{y2})"
            );
        }
    }

    #[test]
    fn hilbert_3d_and_4d_adjacent_steps() {
        for dims in [3usize, 4usize] {
            let count = 1usize << dims;
            let mut keys = Vec::with_capacity(count);
            for mask in 0..count {
                let coords: Vec<u64> = (0..dims).map(|d| ((mask >> d) & 1) as u64).collect();
                keys.push((coords_to_hilbert_bytes(&coords), coords));
            }
            keys.sort_by_key(|(k, _)| *k);
            keys.dedup_by_key(|(k, _)| *k);
            assert_eq!(keys.len(), count);
            for window in keys.windows(2) {
                let dist: u64 = window[0]
                    .1
                    .iter()
                    .zip(&window[1].1)
                    .map(|(a, b)| a.abs_diff(*b))
                    .sum();
                assert_eq!(dist, 1);
            }
        }
    }

    #[test]
    fn sortable_u64_preserves_order_across_types() {
        let ints = Int64Array::from(vec![
            Some(i64::MIN),
            Some(-1),
            Some(0),
            Some(1),
            Some(i64::MAX),
        ]);
        let mapped = array_to_sortable_u64(&ints).unwrap();
        assert!(mapped.windows(2).all(|w| w[0] < w[1]));

        let floats = Float64Array::from(vec![
            Some(-100.5),
            Some(-0.0),
            Some(0.0),
            Some(1.5),
            Some(1e30),
        ]);
        let mapped = array_to_sortable_u64(&floats).unwrap();
        assert!(mapped.windows(2).all(|w| w[0] <= w[1]));

        let strings =
            StringArray::from(vec![Some(""), Some("a"), Some("ab"), Some("b"), Some("z")]);
        let mapped = array_to_sortable_u64(&strings).unwrap();
        assert!(mapped.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn hilbert_expr_evaluates_nested_struct_columns() {
        let inner_fields = Fields::from(vec![Field::new("x", DataType::Int32, true)]);
        let struct_arr = StructArray::new(
            inner_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![Some(10), Some(20)]))],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Struct(inner_fields), true),
            Field::new("y", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(struct_arr),
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            ],
        )
        .unwrap();

        let expr = HilbertKeyExpr::try_new(vec![
            vec!["s".to_string(), "x".to_string()],
            vec!["y".to_string()],
        ])
        .unwrap();
        let result = expr.evaluate(&batch).unwrap();
        let ColumnarValue::Array(arr) = result else {
            panic!("expected array");
        };
        let keys = arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        assert_eq!(keys.len(), 2);
        assert_ne!(keys.value(0), keys.value(1));
    }

    #[test]
    fn hilbert_expr_preserves_null_parent_struct_mask() {
        // Parent struct is NULL at row 1, even though child storage holds non-null value 999.
        let child_field = Arc::new(Field::new("x", DataType::Int32, true));
        let child_arr: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), Some(999), None]));
        let parent_nulls = NullBuffer::from(vec![true, false, true]);
        let struct_arr = StructArray::try_new(
            Fields::from(vec![child_field.clone()]),
            vec![child_arr],
            Some(parent_nulls),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![child_field])),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(struct_arr)]).unwrap();
        let extracted =
            extract_column_by_path(&batch, &["s".to_string(), "x".to_string()]).unwrap();
        let coords = array_to_sortable_u64(extracted.as_ref()).unwrap();
        // Row 1 (null parent) must map to the same null coordinate (0) as row 2 (null child).
        assert_eq!(coords[1], 0);
        assert_eq!(coords[2], 0);
        assert_ne!(coords[0], 0);
    }
}
