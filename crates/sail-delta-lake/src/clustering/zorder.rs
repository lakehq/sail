// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, FixedSizeBinaryBuilder, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit, i256};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use sail_common::datetime::calendar::civil_to_micros_i128;
use sail_common::datetime::parse::{parse_date_string, parse_timestamp_string_nanos};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::string::spark_case_insensitive_name_eq;

use crate::clustering::hilbert::str_to_sortable_u64_with_boundaries;
use crate::conversion::ScalarConverter;
use crate::spec::{
    Add, ColumnMappingMode, DataType as DeltaDataType, DeltaError, DeltaResult, StatValue,
    StructField, StructType,
};

/// Returns whether an Arrow `DataType` is supported for `OPTIMIZE ... ZORDER BY`.
pub fn is_supported_zorder_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}

/// Parses a SQL `ZORDER BY` clause (e.g. `"ZORDER BY (a, b.c)"` or `"ZORDER BY a, b"`)
/// into a list of logical column paths.
pub fn parse_zorder_clause(clause: &str) -> Result<Vec<Vec<String>>> {
    let mut s = clause.trim();
    // Strip optional leading `ZORDER` + whitespace + `BY` (case-insensitive).
    if s.get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("zorder"))
    {
        let after_zorder = &s[6..];
        if after_zorder.starts_with(|c: char| c.is_ascii_whitespace()) {
            let after_ws = after_zorder.trim_start();
            if after_ws
                .get(..2)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("by"))
            {
                let after_by = &after_ws[2..];
                if after_by.is_empty()
                    || after_by.starts_with(|c: char| c.is_ascii_whitespace() || c == '(')
                {
                    s = after_by.trim();
                }
            }
        }
    }

    // Strip optional matching outer parentheses.
    if let Some(inner) = s.strip_prefix('(') {
        let Some(inner) = inner.strip_suffix(')') else {
            return plan_err!("Unclosed parenthesis in ZORDER BY clause: '{clause}'");
        };
        s = inner.trim();
    }

    if s.is_empty() {
        return plan_err!("ZORDER BY requires at least one column");
    }

    let mut columns = Vec::new();
    let bytes = s.as_bytes();
    let mut pos = 0;

    while pos < bytes.len() {
        skip_ws(bytes, &mut pos);
        if pos >= bytes.len() {
            return plan_err!("Trailing comma in ZORDER BY clause: '{clause}'");
        }
        let mut path = Vec::new();
        loop {
            skip_ws(bytes, &mut pos);
            if pos >= bytes.len() {
                return plan_err!("Expected column identifier in ZORDER BY clause: '{clause}'");
            }
            let ident = if bytes[pos] == b'`' {
                parse_backtick_ident(s, &mut pos)?
            } else {
                parse_bare_ident(s, &mut pos)?
            };
            if ident.is_empty() {
                return plan_err!("Empty column identifier in ZORDER BY clause: '{clause}'");
            }
            path.push(ident);
            skip_ws(bytes, &mut pos);
            if pos < bytes.len() && bytes[pos] == b'.' {
                pos += 1;
                continue;
            }
            break;
        }
        columns.push(path);
        skip_ws(bytes, &mut pos);
        if pos < bytes.len() {
            if bytes[pos] == b',' {
                pos += 1;
                skip_ws(bytes, &mut pos);
                if pos >= bytes.len() {
                    return plan_err!("Trailing comma in ZORDER BY clause: '{clause}'");
                }
            } else {
                return plan_err!(
                    "Unexpected token '{}' in ZORDER BY clause: '{clause}'",
                    &s[pos..]
                );
            }
        }
    }

    if columns.is_empty() {
        return plan_err!("ZORDER BY requires at least one column");
    }
    Ok(columns)
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
        *pos += 1;
    }
}

fn parse_backtick_ident(s: &str, pos: &mut usize) -> Result<String> {
    let bytes = s.as_bytes();
    debug_assert_eq!(bytes[*pos], b'`');
    *pos += 1;
    let mut out = String::new();
    while *pos < bytes.len() {
        if bytes[*pos] == b'`' {
            if *pos + 1 < bytes.len() && bytes[*pos + 1] == b'`' {
                out.push('`');
                *pos += 2;
            } else {
                *pos += 1;
                return Ok(out);
            }
        } else {
            let ch = s[*pos..].chars().next().ok_or_else(|| {
                datafusion::common::DataFusionError::Plan(
                    "Invalid UTF-8 in ZORDER BY identifier".to_string(),
                )
            })?;
            out.push(ch);
            *pos += ch.len_utf8();
        }
    }
    plan_err!("Unclosed backtick identifier in ZORDER BY clause: '{s}'")
}

fn parse_bare_ident(s: &str, pos: &mut usize) -> Result<String> {
    let start = *pos;
    let bytes = s.as_bytes();
    while *pos < bytes.len()
        && !bytes[*pos].is_ascii_whitespace()
        && bytes[*pos] != b','
        && bytes[*pos] != b'.'
        && bytes[*pos] != b'('
        && bytes[*pos] != b')'
        && bytes[*pos] != b'`'
    {
        *pos += 1;
    }
    Ok(s[start..*pos].to_string())
}

/// Resolved Z-order column metadata (canonical logical path + physical path + Arrow data type).
#[derive(Debug, Clone)]
pub struct ResolvedZOrderColumn {
    pub logical_path: Vec<String>,
    pub physical_path: Vec<String>,
    pub data_type: DataType,
}

/// Resolves and validates requested `ZORDER BY` columns against a Delta `StructType` schema.
///
/// Validation rules (matching Delta Lake):
/// - Must contain at least one column.
/// - Every column must exist in the table schema (supports nested struct paths).
/// - Partition columns cannot be used for Z-ordering.
/// - Repeated columns contribute one dimension per occurrence.
/// - Leaf data types must be supported for order-preserving Z-order encoding.
pub fn resolve_and_validate_zorder_columns(
    schema: &StructType,
    column_mapping_mode: ColumnMappingMode,
    partition_columns: &[String],
    requested: &[Vec<String>],
    case_sensitive: bool,
) -> DeltaResult<Vec<ResolvedZOrderColumn>> {
    if requested.is_empty() {
        return Err(DeltaError::generic(
            "ZORDER BY requires at least one column",
        ));
    }

    let mut resolved = Vec::with_capacity(requested.len());
    for req_path in requested {
        if req_path.is_empty() {
            return Err(DeltaError::generic("ZORDER BY column path cannot be empty"));
        }
        let (canonical_logical, physical_path, leaf_field) =
            resolve_field_path(schema, req_path, column_mapping_mode, case_sensitive)?;

        if let Some(top_level) = canonical_logical.first()
            && partition_columns.iter().any(|part| {
                if case_sensitive {
                    part == top_level
                } else {
                    spark_case_insensitive_name_eq(part, top_level)
                }
            })
        {
            return Err(DeltaError::generic(format!(
                "Cannot Z-order by partition column '{}'",
                canonical_logical.join(".")
            )));
        }

        let arrow_field = datafusion::arrow::datatypes::Field::try_from(leaf_field)?;
        if !is_supported_zorder_type(arrow_field.data_type()) {
            return Err(DeltaError::generic(format!(
                "ZORDER BY column '{}' has unsupported data type '{}'",
                canonical_logical.join("."),
                arrow_field.data_type()
            )));
        }

        resolved.push(ResolvedZOrderColumn {
            logical_path: canonical_logical,
            physical_path,
            data_type: arrow_field.data_type().clone(),
        });
    }

    Ok(resolved)
}

fn resolve_field_path<'a>(
    schema: &'a StructType,
    logical_path: &[String],
    column_mapping_mode: ColumnMappingMode,
    case_sensitive: bool,
) -> DeltaResult<(Vec<String>, Vec<String>, &'a StructField)> {
    let mut current_struct = schema;
    let mut canonical_logical = Vec::with_capacity(logical_path.len());
    let mut physical_path = Vec::with_capacity(logical_path.len());

    for (idx, part) in logical_path.iter().enumerate() {
        let field = current_struct
            .fields()
            .find(|f| {
                if case_sensitive {
                    f.name() == part
                } else {
                    spark_case_insensitive_name_eq(f.name(), part)
                }
            })
            .ok_or_else(|| {
                DeltaError::generic(format!(
                    "ZORDER BY column '{}' not found in table schema",
                    logical_path.join(".")
                ))
            })?;
        canonical_logical.push(field.name().to_string());
        physical_path.push(field.physical_name(column_mapping_mode).to_string());
        if idx + 1 == logical_path.len() {
            return Ok((canonical_logical, physical_path, field));
        }
        match field.data_type() {
            DeltaDataType::Struct(nested) => {
                current_struct = nested;
            }
            _ => {
                return Err(DeltaError::generic(format!(
                    "ZORDER BY column '{}' traverses non-struct field '{}'",
                    logical_path.join("."),
                    field.name()
                )));
            }
        }
    }

    Err(DeltaError::generic("ZORDER BY column path cannot be empty"))
}

/// Physical expression that computes an N-dimensional Z-order (Morton) bit-interleaved sort key
/// (`FixedSizeBinary(8 * N)`) from 1 or more Z-order columns (supporting nested struct paths).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZOrderKeyExpr {
    column_paths: Vec<Vec<String>>,
    /// Optional sorted distinct string boundary values per column (derived from file min/max stats).
    string_boundaries: Vec<Vec<String>>,
    /// Unscaled bounds for decimals and sortable u64 bounds for other columns.
    /// Each dimension is stretched across `[1, u64::MAX]` before interleaving.
    coord_bounds: Vec<Option<(i128, i128)>>,
}

impl ZOrderKeyExpr {
    pub fn try_new(column_paths: Vec<Vec<String>>) -> Result<Self> {
        let count = column_paths.len();
        Self::try_new_with_stats(column_paths, vec![Vec::new(); count], vec![None; count])
    }

    pub fn try_new_with_stats(
        column_paths: Vec<Vec<String>>,
        string_boundaries: Vec<Vec<String>>,
        coord_bounds: Vec<Option<(i128, i128)>>,
    ) -> Result<Self> {
        if column_paths.is_empty() {
            return plan_err!("ZOrderKeyExpr requires at least 1 column");
        }
        if string_boundaries.len() != column_paths.len() {
            return plan_err!(
                "ZOrderKeyExpr string_boundaries length ({}) must match column_paths length ({})",
                string_boundaries.len(),
                column_paths.len()
            );
        }
        if coord_bounds.len() != column_paths.len() {
            return plan_err!(
                "ZOrderKeyExpr coord_bounds length ({}) must match column_paths length ({})",
                coord_bounds.len(),
                column_paths.len()
            );
        }
        Ok(Self {
            column_paths,
            string_boundaries,
            coord_bounds,
        })
    }

    pub fn column_paths(&self) -> &[Vec<String>] {
        &self.column_paths
    }

    pub fn string_boundaries(&self) -> &[Vec<String>] {
        &self.string_boundaries
    }

    pub fn coord_bounds(&self) -> &[Option<(i128, i128)>] {
        &self.coord_bounds
    }

    fn key_byte_width(&self) -> Result<i32> {
        i32::try_from(self.column_paths.len().saturating_mul(8)).map_err(|_| {
            datafusion::common::DataFusionError::Plan(
                "Too many ZORDER BY columns for FixedSizeBinary key".to_string(),
            )
        })
    }
}

impl fmt::Display for ZOrderKeyExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "zorder_key(")?;
        for (i, path) in self.column_paths.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{}", path.join("."))?;
        }
        write!(f, ")")
    }
}

impl Hash for ZOrderKeyExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column_paths.hash(state);
        self.string_boundaries.hash(state);
        self.coord_bounds.hash(state);
    }
}

impl PhysicalExpr for ZOrderKeyExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::FixedSizeBinary(self.key_byte_width()?))
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        let dims = self.column_paths.len();
        let byte_width = self.key_byte_width()?;
        let mut coord_columns = Vec::with_capacity(dims);
        for ((path, boundaries), bounds) in self
            .column_paths
            .iter()
            .zip(self.string_boundaries.iter())
            .zip(self.coord_bounds.iter())
        {
            let array = extract_column_by_path(batch, path)?;
            coord_columns.push(zorder_array_to_sortable_u64(
                array.as_ref(),
                boundaries,
                *bounds,
            )?);
        }

        let mut builder = FixedSizeBinaryBuilder::with_capacity(num_rows, byte_width);
        let mut row_coords = vec![0u64; dims];
        let mut key_buf = vec![0u8; byte_width as usize];
        for row in 0..num_rows {
            for (d, col) in coord_columns.iter().enumerate() {
                row_coords[d] = col[row];
            }
            coords_to_morton_bytes(&row_coords, &mut key_buf);
            builder.append_value(&key_buf)?;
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

#[inline]
fn normalize_coord(v: i128, min_v: i128, max_v: i128) -> u64 {
    if v <= min_v {
        1
    } else if v >= max_v {
        u64::MAX
    } else {
        let offset = v.abs_diff(min_v);
        let range = max_v.abs_diff(min_v);
        let span = u128::from(u64::MAX - 1);
        let scaled = match offset.checked_mul(span) {
            Some(product) => product / range,
            // The full range of DECIMAL(38, s) needs up to 192 bits for this product.
            None => (i256::from_parts(offset, 0) * i256::from_parts(span, 0)
                / i256::from_parts(range, 0))
            .as_i128() as u128,
        };
        scaled as u64 + 1
    }
}

/// Extracts a top-level or nested struct column from a `RecordBatch`.
fn extract_column_by_path(batch: &RecordBatch, path: &[String]) -> Result<ArrayRef> {
    let Some((first, rest)) = path.split_first() else {
        return exec_err!("Empty ZORDER BY column path");
    };
    let idx = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(first))
        .ok_or_else(|| {
            datafusion::common::DataFusionError::Execution(format!(
                "ZORDER BY column '{}' not found in batch schema",
                path.join(".")
            ))
        })?;
    let mut array = batch.column(idx).clone();
    for segment in rest {
        let Some(struct_array) = array.as_any().downcast_ref::<StructArray>() else {
            return exec_err!(
                "ZORDER BY column '{}' traverses non-struct column",
                path.join(".")
            );
        };
        let child_idx = struct_array
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(segment))
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Execution(format!(
                    "Nested ZORDER BY column '{}' not found",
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

/// Maps each element of an Arrow array to a deterministic, order-preserving `u64` coordinate
/// for Z-order (Morton) interleaving. Null values map to `0`; non-null values map to `>= 1`.
fn zorder_array_to_sortable_u64(
    array: &dyn Array,
    string_boundaries: &[String],
    bounds: Option<(i128, i128)>,
) -> Result<Vec<u64>> {
    fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> {
        array.as_any().downcast_ref::<T>().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(format!(
                "Failed to downcast array of type {}",
                array.data_type()
            ))
        })
    }

    let bounds = bounds.filter(|(lo, hi)| lo < hi);
    let len = array.len();
    let mut out = vec![0u64; len];

    match array.data_type() {
        DataType::Boolean => {
            let arr = downcast::<BooleanArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = if arr.value(i) { u64::MAX } else { 1 };
                }
            }
        }
        DataType::Int8 => {
            let arr = downcast::<Int8Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((((arr.value(i) as u8) ^ 0x80) as u64) << 56).max(1);
                }
            }
        }
        DataType::Int16 => {
            let arr = downcast::<Int16Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((((arr.value(i) as u16) ^ 0x8000) as u64) << 48).max(1);
                }
            }
        }
        DataType::Int32 => {
            let arr = downcast::<Int32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((((arr.value(i) as u32) ^ 0x8000_0000) as u64) << 32).max(1);
                }
            }
        }
        DataType::Int64 => {
            let arr = downcast::<Int64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                }
            }
        }
        DataType::UInt8 => {
            let arr = downcast::<UInt8Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((arr.value(i) as u64) << 56).max(1);
                }
            }
        }
        DataType::UInt16 => {
            let arr = downcast::<UInt16Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((arr.value(i) as u64) << 48).max(1);
                }
            }
        }
        DataType::UInt32 => {
            let arr = downcast::<UInt32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((arr.value(i) as u64) << 32).max(1);
                }
            }
        }
        DataType::UInt64 => {
            let arr = downcast::<UInt64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = arr.value(i).max(1);
                }
            }
        }
        DataType::Float32 => {
            let arr = downcast::<Float32Array>(array)?;
            let bounds = float_bounds(bounds);
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = float_coord(f64::from(arr.value(i)), bounds);
                }
            }
            return Ok(out);
        }
        DataType::Float64 => {
            let arr = downcast::<Float64Array>(array)?;
            let bounds = float_bounds(bounds);
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = float_coord(arr.value(i), bounds);
                }
            }
            return Ok(out);
        }
        DataType::Decimal128(_, _) => {
            let arr = downcast::<Decimal128Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    let value = arr.value(i);
                    *slot = match bounds {
                        Some((lo, hi)) => normalize_coord(value, lo, hi),
                        None => f64_to_sortable_u64(value as f64).max(1),
                    };
                }
            }
            return Ok(out);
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
                    *slot = ((top as u64) ^ 0x8000_0000_0000_0000).max(1);
                }
            }
        }
        DataType::Date32 => {
            let arr = downcast::<Date32Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((((arr.value(i) as u32) ^ 0x8000_0000) as u64) << 32).max(1);
                }
            }
        }
        DataType::Date64 => {
            let arr = downcast::<Date64Array>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                }
            }
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                let arr = downcast::<TimestampSecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                    }
                }
            }
            TimeUnit::Millisecond => {
                let arr = downcast::<TimestampMillisecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                    }
                }
            }
            TimeUnit::Microsecond => {
                let arr = downcast::<TimestampMicrosecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                    }
                }
            }
            TimeUnit::Nanosecond => {
                let arr = downcast::<TimestampNanosecondArray>(array)?;
                for (i, slot) in out.iter_mut().enumerate() {
                    if !arr.is_null(i) {
                        *slot = ((arr.value(i) as u64) ^ 0x8000_0000_0000_0000).max(1);
                    }
                }
            }
        },
        DataType::Utf8 => {
            let arr = downcast::<StringArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64_with_boundaries(arr.value(i), string_boundaries);
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = downcast::<LargeStringArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64_with_boundaries(arr.value(i), string_boundaries);
                }
            }
        }
        DataType::Utf8View => {
            let arr = downcast::<StringViewArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = str_to_sortable_u64_with_boundaries(arr.value(i), string_boundaries);
                }
            }
        }
        DataType::Binary => {
            let arr = downcast::<BinaryArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = bytes_to_sortable_u64(arr.value(i)).max(1);
                }
            }
        }
        DataType::LargeBinary => {
            let arr = downcast::<LargeBinaryArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = bytes_to_sortable_u64(arr.value(i)).max(1);
                }
            }
        }
        DataType::FixedSizeBinary(_) => {
            let arr = downcast::<FixedSizeBinaryArray>(array)?;
            for (i, slot) in out.iter_mut().enumerate() {
                if !arr.is_null(i) {
                    *slot = bytes_to_sortable_u64(arr.value(i)).max(1);
                }
            }
        }
        other => {
            return exec_err!("Unsupported data type for ZORDER BY: {other}");
        }
    }

    if let Some((lo, hi)) = bounds {
        for coord in &mut out {
            if *coord != 0 {
                *coord = normalize_coord(i128::from(*coord), lo, hi);
            }
        }
    }
    Ok(out)
}

// Sortable IEEE keys preserve order for collecting and transporting bounds, but their
// distances depend on the exponent. Normalize in the numeric domain for interleaving.
fn float_bounds(bounds: Option<(i128, i128)>) -> Option<(f64, f64)> {
    let decode = |key: i128| {
        let bits = key as u64;
        let sign = 1_u64 << 63;
        f64::from_bits(if bits & sign != 0 { bits ^ sign } else { !bits })
    };
    let (lo, hi) = bounds?;
    let (lo, hi) = (decode(lo), decode(hi));
    (lo.is_finite() && hi.is_finite() && lo < hi).then_some((lo, hi))
}

#[inline]
fn float_coord(value: f64, bounds: Option<(f64, f64)>) -> u64 {
    let Some((lo, hi)) = bounds else {
        return f64_to_sortable_u64(value).max(1);
    };
    // Reserve distinct coordinates for nulls, infinities and NaN.
    if value.is_nan() {
        return u64::MAX;
    }
    if value <= lo {
        return if value.is_infinite() { 1 } else { 2 };
    }
    if value >= hi {
        return if value.is_infinite() {
            u64::MAX - 1
        } else {
            u64::MAX - 2
        };
    }
    let span = hi - lo;
    let ratio = if span.is_infinite() {
        // Opposite-sign finite endpoints may overflow on subtraction.
        (value * 0.5 - lo * 0.5) / (hi * 0.5 - lo * 0.5)
    } else {
        (value - lo) / span
    };
    ((ratio * u64::MAX as f64) as u64).clamp(2, u64::MAX - 2)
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
fn bytes_to_sortable_u64(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = bytes.len().min(8);
    buf[..n].copy_from_slice(&bytes[..n]);
    u64::from_be_bytes(buf)
}

/// Interleaves the 64-bit unsigned coordinates MSB-first into a big-endian Morton (Z-order) byte
/// slice of length `coords.len() * 8`.
pub fn coords_to_morton_bytes(coords: &[u64], out: &mut [u8]) {
    let n = coords.len();
    debug_assert!(n >= 1);
    debug_assert_eq!(out.len(), n * 8);

    if n == 1 {
        out.copy_from_slice(&coords[0].to_be_bytes());
        return;
    }

    out.fill(0);
    let mut out_bit = 0usize;
    for bit in (0..64).rev() {
        for &coord in coords {
            if ((coord >> bit) & 1) != 0 {
                out[out_bit / 8] |= 1u8 << (7 - (out_bit % 8));
            }
            out_bit += 1;
        }
    }
}

/// Collects the range of available file bounds per Z-order dimension.
pub fn extract_zorder_coord_bounds(
    files: &[Add],
    columns: &[ResolvedZOrderColumn],
    string_boundaries: &[Vec<String>],
) -> Vec<Option<(i128, i128)>> {
    if columns.is_empty() || files.is_empty() {
        return vec![None; columns.len()];
    }

    let mut bounds: Vec<Option<(i128, i128)>> = vec![None; columns.len()];
    for file in files {
        let Ok(Some(stats)) = file.get_stats() else {
            continue;
        };
        for (col_idx, col) in columns.iter().enumerate() {
            let Some((first, rest)) = col.physical_path.split_first() else {
                continue;
            };
            let rest_refs: Vec<&str> = rest.iter().map(String::as_str).collect();
            for values in [&stats.min_values, &stats.max_values] {
                let Some(stat_val) = values
                    .get(first)
                    .and_then(|v| v.get_path(&rest_refs))
                    .and_then(|v| v.as_value())
                else {
                    continue;
                };
                if let Some(coord) =
                    stat_value_to_coord(stat_val, &col.data_type, &string_boundaries[col_idx])
                {
                    bounds[col_idx] = match bounds[col_idx] {
                        None => Some((coord, coord)),
                        Some((lo, hi)) => Some((lo.min(coord), hi.max(coord))),
                    };
                }
            }
        }
    }

    for bound in &mut bounds {
        if let Some((lo, hi)) = *bound
            && lo >= hi
        {
            *bound = None;
        }
    }
    bounds
}

fn stat_value_to_coord(
    stat: &StatValue,
    data_type: &DataType,
    string_boundaries: &[String],
) -> Option<i128> {
    if matches!(
        data_type,
        DataType::Decimal128(_, _) | DataType::Float32 | DataType::Float64
    ) {
        return match ScalarConverter::stat_value_to_arrow_scalar_value(stat, data_type).ok()?? {
            ScalarValue::Decimal128(value, _, _) => value,
            ScalarValue::Float32(Some(v)) if v.is_finite() => {
                Some(i128::from(f64_to_sortable_u64(f64::from(v))))
            }
            ScalarValue::Float64(Some(v)) if v.is_finite() => {
                Some(i128::from(f64_to_sortable_u64(v)))
            }
            _ => None,
        };
    }
    match (stat, data_type) {
        (StatValue::Boolean(b), DataType::Boolean) => Some(if *b { u64::MAX } else { 1 }),
        (StatValue::Number(n), DataType::Int8) => {
            let v = i8::try_from(n.as_i64()?).ok()?;
            Some(((((v as u8) ^ 0x80) as u64) << 56).max(1))
        }
        (StatValue::Number(n), DataType::Int16) => {
            let v = i16::try_from(n.as_i64()?).ok()?;
            Some(((((v as u16) ^ 0x8000) as u64) << 48).max(1))
        }
        (StatValue::Number(n), DataType::Int32) => {
            let v = i32::try_from(n.as_i64()?).ok()?;
            Some(((((v as u32) ^ 0x8000_0000) as u64) << 32).max(1))
        }
        (StatValue::Number(n), DataType::Int64) => {
            let v = n.as_i64()?;
            Some(((v as u64) ^ 0x8000_0000_0000_0000).max(1))
        }
        (StatValue::Number(n), DataType::UInt8) => {
            let v = u8::try_from(n.as_u64()?).ok()?;
            Some(((v as u64) << 56).max(1))
        }
        (StatValue::Number(n), DataType::UInt16) => {
            let v = u16::try_from(n.as_u64()?).ok()?;
            Some(((v as u64) << 48).max(1))
        }
        (StatValue::Number(n), DataType::UInt32) => {
            let v = u32::try_from(n.as_u64()?).ok()?;
            Some(((v as u64) << 32).max(1))
        }
        (StatValue::Number(n), DataType::UInt64) => Some(n.as_u64()?.max(1)),
        (StatValue::String(s), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            Some(str_to_sortable_u64_with_boundaries(s, string_boundaries))
        }
        (StatValue::String(s), DataType::Date32) => {
            if s.trim().contains(['T', ' ']) {
                return None;
            }
            let days = parse_date_string(s)?;
            Some(((((days as u32) ^ 0x8000_0000) as u64) << 32).max(1))
        }
        (StatValue::String(s), DataType::Timestamp(unit, _)) => {
            let (parsed, sub_micro_nanos) = parse_timestamp_string_nanos(s)?;
            if parsed.just_time || sub_micro_nanos >= 1_000 {
                return None;
            }
            let [
                year,
                raw_month,
                raw_day,
                raw_hour,
                raw_minute,
                raw_second,
                raw_micros,
                _,
                _,
            ] = parsed.segments;
            let month = u8::try_from(raw_month).ok()?;
            let day = u8::try_from(raw_day).ok()?;
            let hour = u8::try_from(raw_hour).ok()?;
            let minute = u8::try_from(raw_minute).ok()?;
            let second = u8::try_from(raw_second).ok()?;
            let micros = u32::try_from(raw_micros).ok()?;
            let wall_micros = civil_to_micros_i128(year, month, day, hour, minute, second, micros)?;
            let tz = match parsed.timezone.as_deref() {
                Some(embedded) => SparkTimeZone::parse_embedded(embedded).ok()?,
                None => SparkTimeZone::FixedOffset(0),
            };
            let val = match unit {
                TimeUnit::Second => {
                    let lm_s = i64::try_from(wall_micros.div_euclid(1_000_000)).ok()?;
                    tz.local_to_utc_ticks(lm_s, TimeUnit::Second)?
                }
                TimeUnit::Millisecond => {
                    let lm_ms = i64::try_from(wall_micros.div_euclid(1_000)).ok()?;
                    tz.local_to_utc_ticks(lm_ms, TimeUnit::Millisecond)?
                }
                TimeUnit::Microsecond => tz.local_to_utc_micros_i128(wall_micros)?,
                TimeUnit::Nanosecond => {
                    let utc_us = tz.local_to_utc_micros_i128(wall_micros)?;
                    utc_us
                        .checked_mul(1_000)?
                        .checked_add(i64::from(sub_micro_nanos))?
                }
            };
            Some(((val as u64) ^ 0x8000_0000_0000_0000).max(1))
        }
        _ => None,
    }
    .map(i128::from)
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, clippy::panic)]

    use datafusion::arrow::datatypes::{Field, Fields};

    use super::*;
    use crate::spec::PrimitiveType;

    #[test]
    fn parse_zorder_clause_handles_variants() {
        assert_eq!(
            parse_zorder_clause("ZORDER BY (id)").unwrap(),
            vec![vec!["id"]]
        );
        assert_eq!(
            parse_zorder_clause("ZORDER BY id ").unwrap(),
            vec![vec!["id"]]
        );
        assert_eq!(
            parse_zorder_clause("zorder by (a, b, s.x)").unwrap(),
            vec![vec!["a"], vec!["b"], vec!["s", "x"]]
        );
        assert_eq!(
            parse_zorder_clause("ZORDER BY (`col space`, `a``b`.c)").unwrap(),
            vec![vec!["col space"], vec!["a`b", "c"]]
        );
        assert!(parse_zorder_clause("ZORDER BY ()").is_err());
        assert!(parse_zorder_clause("ZORDER BY (a,)").is_err());
        assert!(parse_zorder_clause("ZORDER BY (a").is_err());
    }

    #[test]
    fn morton_2d_exact_bit_interleaving() {
        // 2-bit coordinates in the low 2 bits of u64:
        // (0,0) < (0,1) < (1,0) < (1,1) < (0,2) < (0,3) < (1,2) < (1,3) < (2,0)
        let expected_order = [
            (0u64, 0u64),
            (0, 1),
            (1, 0),
            (1, 1),
            (0, 2),
            (0, 3),
            (1, 2),
            (1, 3),
            (2, 0),
            (2, 1),
            (3, 0),
            (3, 1),
            (2, 2),
            (2, 3),
            (3, 2),
            (3, 3),
        ];
        let mut keys = Vec::new();
        for &(x, y) in &expected_order {
            let mut buf = [0u8; 16];
            coords_to_morton_bytes(&[x, y], &mut buf);
            keys.push((buf, (x, y)));
        }
        assert!(keys.windows(2).all(|w| w[0].0 < w[1].0));
    }

    #[test]
    fn morton_supports_five_dimensions() {
        let mut a = [0u8; 40];
        let mut b = [0u8; 40];
        coords_to_morton_bytes(&[1, 2, 3, 4, 5], &mut a);
        coords_to_morton_bytes(&[1, 2, 3, 4, 6], &mut b);
        assert!(a < b);
    }

    #[test]
    fn zorder_expr_normalizes_mixed_types() {
        // Int32 in [0, 100] and Int64 in [0, 100]: with coord_bounds both span [1, u64::MAX],
        // so both dimensions interleave at the MSB.
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(0),
                    Some(100),
                    Some(0),
                    Some(100),
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(0),
                    Some(0),
                    Some(100),
                    Some(100),
                ])),
            ],
        )
        .unwrap();
        let a_lo = 0x8000_0000u64 << 32;
        let a_hi = ((100u32 ^ 0x8000_0000) as u64) << 32;
        let b_lo = 0x8000_0000_0000_0000u64;
        let b_hi = 100u64 ^ 0x8000_0000_0000_0000;
        let expr = ZOrderKeyExpr::try_new_with_stats(
            vec![vec!["a".to_string()], vec!["b".to_string()]],
            vec![vec![], vec![]],
            vec![
                Some((a_lo.into(), a_hi.into())),
                Some((b_lo.into(), b_hi.into())),
            ],
        )
        .unwrap();
        let ColumnarValue::Array(arr) = expr.evaluate(&batch).unwrap() else {
            panic!("expected array");
        };
        let keys = arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        // (0,0) < (0,100) < (100,0) < (100,100)
        assert!(keys.value(0) < keys.value(2));
        assert!(keys.value(2) < keys.value(1));
        assert!(keys.value(1) < keys.value(3));
    }

    #[test]
    fn float_bounds_use_numeric_distance_and_preserve_special_values() {
        let min = f64_to_sortable_u64(-f64::MAX);
        let max = f64_to_sortable_u64(f64::MAX);
        let values = Float64Array::from(vec![
            None,
            Some(f64::NEG_INFINITY),
            Some(-f64::MAX),
            Some(-0.0),
            Some(0.0),
            Some(f64::MAX),
            Some(f64::INFINITY),
            Some(f64::NAN),
        ]);
        let coords =
            zorder_array_to_sortable_u64(&values, &[], Some((min.into(), max.into()))).unwrap();
        assert_eq!(
            coords,
            [
                0,
                1,
                2,
                1 << 63,
                1 << 63,
                u64::MAX - 2,
                u64::MAX - 1,
                u64::MAX
            ]
        );
        assert_eq!(
            float_coord(f64::from_bits(1), Some((0.0, f64::from_bits(2)))),
            1 << 63
        );
        assert_eq!(float_bounds(Some((min.into(), u64::MAX.into()))), None);
        for ty in [DataType::Float32, DataType::Float64] {
            let stat = StatValue::String("NaN".to_string());
            assert_eq!(stat_value_to_coord(&stat, &ty, &[]), None);
        }
    }

    #[test]
    fn decimal_bounds_preserve_scale_and_full_precision() {
        let stats = crate::spec::Stats::from_json_str(
            r#"{"numRecords":3,"minValues":{"x":-999999999999999999999999999999999999.99},"maxValues":{"x":999999999999999999999999999999999999.99}}"#,
        )
        .unwrap();
        let data_type = DataType::Decimal128(38, 2);
        let min = stat_value_to_coord(stats.min_value("x").unwrap(), &data_type, &[]).unwrap();
        let max = stat_value_to_coord(stats.max_value("x").unwrap(), &data_type, &[]).unwrap();
        let limit = 10_i128.pow(38) - 1;
        assert_eq!((min, max), (-limit, limit));
        let values = Decimal128Array::from(vec![None, Some(min), Some(0), Some(max)])
            .with_precision_and_scale(38, 2)
            .unwrap();
        let coords = zorder_array_to_sortable_u64(&values, &[], Some((min, max))).unwrap();
        assert_eq!(coords, [0, 1, 1 << 63, u64::MAX]);
    }

    #[test]
    fn zorder_validation_preserves_dimensions_and_checks_schema() {
        let schema = StructType::try_new(vec![
            StructField::nullable("id", DeltaDataType::Primitive(PrimitiveType::Long)),
            StructField::nullable("part", DeltaDataType::Primitive(PrimitiveType::String)),
            StructField::nullable("flag", DeltaDataType::Primitive(PrimitiveType::Boolean)),
            StructField::nullable("bin", DeltaDataType::Primitive(PrimitiveType::Binary)),
            StructField::nullable(
                "nested",
                DeltaDataType::Struct(Box::new(
                    StructType::try_new(vec![StructField::nullable(
                        "x",
                        DeltaDataType::Primitive(PrimitiveType::Integer),
                    )])
                    .unwrap(),
                )),
            ),
            StructField::nullable(
                "arr",
                DeltaDataType::Array(Box::new(crate::spec::ArrayType::new(
                    DeltaDataType::Primitive(PrimitiveType::Integer),
                    true,
                ))),
            ),
        ])
        .unwrap();

        let ok = resolve_and_validate_zorder_columns(
            &schema,
            ColumnMappingMode::None,
            &["part".to_string()],
            &[
                vec!["ID".to_string()],
                vec!["flag".to_string()],
                vec!["bin".to_string()],
                vec!["nested".to_string(), "X".to_string()],
                vec!["id".to_string()],
            ],
            false,
        )
        .unwrap();
        assert_eq!(ok.len(), 5);
        assert_eq!(ok[0].physical_path, ok[4].physical_path);
        assert_eq!(ok[0].logical_path, vec!["id"]);
        assert_eq!(ok[3].logical_path, vec!["nested", "x"]);

        // Partition column rejected
        assert!(
            resolve_and_validate_zorder_columns(
                &schema,
                ColumnMappingMode::None,
                &["part".to_string()],
                &[vec!["part".to_string()]],
                false,
            )
            .is_err()
        );

        // Missing column rejected
        assert!(
            resolve_and_validate_zorder_columns(
                &schema,
                ColumnMappingMode::None,
                &["part".to_string()],
                &[vec!["missing".to_string()]],
                false,
            )
            .is_err()
        );

        // Unsupported type (Array) rejected
        assert!(
            resolve_and_validate_zorder_columns(
                &schema,
                ColumnMappingMode::None,
                &[],
                &[vec!["arr".to_string()]],
                false,
            )
            .is_err()
        );
    }

    #[test]
    fn zorder_expr_preserves_null_parent_struct_mask() {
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
        let coords = zorder_array_to_sortable_u64(extracted.as_ref(), &[], None).unwrap();
        assert_eq!(coords[1], 0);
        assert_eq!(coords[2], 0);
        assert_ne!(coords[0], 0);
    }
}
