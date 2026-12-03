// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeBinaryBuilder, downcast_integer_array,
};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DataType, Decimal256Type, Field, FieldRef, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion::arrow::ipc;
use datafusion_common::{Result, internal_err, plan_err};

use crate::data_type::{contains_dictionary, map_dictionaries};
use crate::schema_evolution::{StructFieldMatching, find_matching_struct_field};
use crate::uuid::is_uuid_field;

/// Planning records the physical integer type or fixed decimal byte width on the per-file
/// scan schema. Workers use this internal hint to validate and cast values. Query results
/// and file writers use the logical schema, which omits the hint.
pub const SAIL_PARQUET_STORAGE_METADATA_KEY: &str = "SAIL::parquet::storage";

/// Canonical Arrow representations for Spark SQL values. Parquet stores lists and
/// byte arrays independently of the offset widths in the embedded Arrow schema.
pub fn normalize_parquet_field(field: &Arc<Field>, merge_timezone: Option<&str>) -> Arc<Field> {
    let ty = match field.data_type() {
        DataType::Dictionary(_, values) => {
            let plain = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(values.as_ref().clone()),
            );
            return normalize_parquet_field(&plain, merge_timezone);
        }
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::FixedSizeBinary(_) if is_uuid_field(field) => return Arc::clone(field),
        DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            DataType::Binary
        }
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal256(precision, scale)
            if *precision <= DECIMAL128_MAX_PRECISION =>
        {
            DataType::Decimal128(*precision, *scale)
        }
        DataType::Date64 => DataType::Date32,
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            tz,
        ) => {
            let tz = tz.as_ref().map(|label| match merge_timezone {
                Some(timezone) => Arc::from(timezone),
                None => Arc::clone(label),
            });
            DataType::Timestamp(TimeUnit::Microsecond, tz)
        }
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) => {
            DataType::List(normalize_parquet_field(child, merge_timezone))
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| normalize_parquet_field(f, merge_timezone))
                .collect(),
        ),
        DataType::Map(entries, sorted) => {
            let Some([key, value]) = map_fields(entries) else {
                return Arc::clone(field);
            };
            // Legacy Parquet maps use arbitrary names for the two positional children.
            let children = [(key, "key"), (value, "value")].map(|(child, name)| {
                let child = normalize_parquet_field(child, merge_timezone);
                Arc::new(child.as_ref().clone().with_name(name))
            });
            let entries = entries
                .as_ref()
                .clone()
                .with_name("key_value")
                .with_data_type(DataType::Struct(children.into()));
            DataType::Map(Arc::new(entries), *sorted)
        }
        _ => return Arc::clone(field),
    };
    Arc::new(field.as_ref().clone().with_data_type(ty))
}

fn map_fields(entries: &Field) -> Option<&[Arc<Field>; 2]> {
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    fields.as_ref().try_into().ok()
}

pub fn validate_parquet_field(
    path: &str,
    requested: &Field,
    physical: &Arc<Field>,
    matching: StructFieldMatching,
) -> Result<()> {
    match (physical.data_type(), requested.data_type()) {
        (DataType::Dictionary(_, values), _) => {
            let plain = Arc::new(
                physical
                    .as_ref()
                    .clone()
                    .with_data_type(values.as_ref().clone()),
            );
            validate_parquet_field(path, requested, &plain, matching)?;
        }
        (DataType::Struct(actual), DataType::Struct(fields)) => {
            for field in fields {
                if let Some((_, source)) = find_matching_struct_field(actual, field, matching)? {
                    validate_parquet_field(
                        &format!("{path}.{}", field.name()),
                        field,
                        source,
                        matching,
                    )?;
                }
            }
        }
        (
            DataType::List(actual)
            | DataType::LargeList(actual)
            | DataType::FixedSizeList(actual, _),
            DataType::List(field) | DataType::LargeList(field),
        ) => {
            validate_parquet_field(&format!("{path}[]"), field, actual, matching)?;
        }
        (DataType::Map(actual, _), DataType::Map(field, _)) => {
            let (Some(physical), Some(requested)) = (map_fields(actual), map_fields(field)) else {
                return internal_err!("Expected two map entry fields in Parquet column {path}");
            };
            for (source, target) in physical.iter().zip(requested) {
                validate_parquet_field(path, target, source, matching)?;
            }
        }
        (actual, expected)
            if parquet_temporal_storage_cast(actual, expected).is_some()
                && (!matches!(actual, DataType::Timestamp(_, _))
                    || physical
                        .metadata()
                        .get(SAIL_PARQUET_STORAGE_METADATA_KEY)
                        .is_some_and(|ty| ty == "INT64")) => {}
        (actual, expected)
            if (actual.is_decimal() || actual.is_null())
                && match physical
                    .metadata()
                    .get(SAIL_PARQUET_STORAGE_METADATA_KEY)
                    .map(String::as_str)
                {
                    Some("INT32") => is_parquet_int32_target(expected),
                    Some("INT64") => is_parquet_int64_target(expected),
                    _ => false,
                } => {}
        (_, expected) if fixed_decimal_byte_width(physical, expected).is_some() => {}
        // BYTE_ARRAY supplies either the raw bytes or their UTF-8 interpretation.
        // FIXED_LEN_BYTE_ARRAY only supplies binary data. Check this before normalization.
        (actual, expected) if is_parquet_byte_array(actual) && is_parquet_byte_array(expected) => {}
        (_, expected) => {
            // Unsigned annotations determine which physical readers Spark can use.
            // Keep them for validation even though inference exposes wider signed types.
            let actual = if physical.data_type().is_unsigned_integer() {
                Arc::clone(physical)
            } else {
                normalize_parquet_field(physical, None)
            };
            if !parquet_primitive_type_compatible(&actual, expected) {
                return plan_err!(
                    "[FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH] Data type mismatches when reading \
                     Parquet column `{path}`. Expected {expected}, actual Parquet type {}.",
                    actual.data_type()
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn fixed_decimal_byte_width(source: &Field, requested: &DataType) -> Option<i32> {
    if !source.data_type().is_decimal() || !requested.is_binary() {
        return None;
    }
    source
        .metadata()
        .get(SAIL_PARQUET_STORAGE_METADATA_KEY)?
        .parse::<i32>()
        .ok()
        .filter(|width| *width > 0)
}

/// Restore the signed, big-endian bytes of a fixed-length Parquet decimal.
pub(crate) fn fixed_decimal_bytes(
    source: &ArrayRef,
    width: i32,
    requested: &DataType,
) -> Result<ArrayRef> {
    let (precision, scale) = match *source.data_type() {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => (p, s),
        ref ty => return internal_err!("Expected a decimal, got {ty}"),
    };
    let decimal = cast(source, &DataType::Decimal256(precision, scale))?;
    let mut bytes = vec![0; width as usize];
    let mut builder = FixedSizeBinaryBuilder::with_capacity(source.len(), width);
    for value in decimal.as_primitive::<Decimal256Type>() {
        if let Some(value) = value {
            let value = value.to_be_bytes();
            let keep = bytes.len().min(value.len());
            let (extension, digits) = bytes.split_at_mut(width as usize - keep);
            extension.fill(if value[0] & 0x80 == 0 { 0 } else { 0xff });
            digits.copy_from_slice(&value[value.len() - keep..]);
            builder.append_value(&bytes)?;
        } else {
            builder.append_null();
        }
    }
    Ok(cast(&builder.finish(), requested)?)
}

fn is_parquet_int32_target(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float64
            | DataType::Date32
            | DataType::Interval(IntervalUnit::YearMonth)
    )
}

fn is_parquet_int64_target(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int64 | DataType::Duration(TimeUnit::Microsecond)
    )
}

pub fn is_parquet_integer_target(ty: &DataType) -> bool {
    is_parquet_int32_target(ty) || is_parquet_int64_target(ty)
}

/// Read an integer-backed decimal without applying its logical scale. The footer
/// validator checks that the physical integer width supports the requested reader.
pub(crate) fn parquet_unscaled_integer(
    source: &ArrayRef,
    requested: &DataType,
) -> Result<ArrayRef> {
    let unscaled = match source.data_type() {
        DataType::Decimal32(p, _) => DataType::Decimal32(*p, 0),
        DataType::Decimal64(p, _) => DataType::Decimal64(*p, 0),
        DataType::Decimal128(p, _) => DataType::Decimal128(*p, 0),
        DataType::Decimal256(p, _) => DataType::Decimal256(*p, 0),
        ty => return internal_err!("Expected a decimal, got {ty}"),
    };
    let data = source
        .to_data()
        .into_builder()
        .data_type(unscaled)
        .build()?;
    let values = datafusion::arrow::array::make_array(data);
    let storage = if is_parquet_int64_target(requested) {
        DataType::Int64
    } else {
        DataType::Int32
    };
    Ok(datafusion::arrow::compute::cast(&values, &storage)?)
}

/// Spark reads temporal annotations through their signed Parquet storage when the
/// requested type uses an integer reader. A requested DATE likewise uses INT32 days.
pub fn parquet_temporal_storage_cast(source: &DataType, requested: &DataType) -> Option<DataType> {
    use DataType::*;
    match (source, requested) {
        (Dictionary(_, values), _) => parquet_temporal_storage_cast(values, requested),
        (Int8 | Int16 | Int32 | UInt8 | UInt16 | UInt32 | Time32(_), Date32)
        | (
            Int8 | Int16 | Int32 | UInt8 | UInt16 | UInt32 | Date32 | Time32(_),
            Interval(IntervalUnit::YearMonth),
        )
        | (Date32 | Time32(_), Int8 | Int16 | Int32 | Int64 | Float64) => Some(Int32),
        (Timestamp(_, _) | Time64(_), Int64)
        | (Int64 | UInt64 | Timestamp(_, _) | Time64(_), Duration(TimeUnit::Microsecond)) => {
            Some(Int64)
        }
        _ => None,
    }
}

/// Spark retains the low bits when reading a byte or short. Reading UINT32 or
/// UINT64 as its signed storage type likewise reinterprets the sign bit.
pub fn parquet_integer_cast_wraps(physical: &DataType, requested: &DataType) -> bool {
    match (physical, requested) {
        (DataType::Dictionary(_, values), _) => parquet_integer_cast_wraps(values, requested),
        (DataType::Int16 | DataType::UInt8, DataType::Int8)
        | (
            DataType::Int32 | DataType::UInt16 | DataType::UInt32,
            DataType::Int8 | DataType::Int16,
        )
        | (DataType::UInt32, DataType::Int32 | DataType::Float64)
        | (DataType::UInt64, DataType::Int64) => true,
        _ => false,
    }
}

#[expect(
    clippy::unnecessary_cast,
    reason = "the integer dispatch macro also expands identity casts"
)]
pub(crate) fn cast_parquet_integer(array: &dyn Array, requested: &DataType) -> Result<ArrayRef> {
    downcast_integer_array!(
        array => {
            match requested {
                DataType::Int8 => Ok(Arc::new(array.unary::<_, Int8Type>(|v| v as i8))),
                DataType::Int16 => Ok(Arc::new(array.unary::<_, Int16Type>(|v| v as i16))),
                DataType::Int32 => Ok(Arc::new(array.unary::<_, Int32Type>(|v| v as i32))),
                DataType::Int64 => Ok(Arc::new(array.unary::<_, Int64Type>(|v| v as i64))),
                // The INT32-to-double reader widens the signed physical value.
                DataType::Float64 => Ok(Arc::new(array.unary::<_, Float64Type>(|v| f64::from(v as i32)))),
                _ => internal_err!("Unexpected target for wrapping Parquet integer cast: {requested}"),
            }
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let values = cast_parquet_integer(dictionary.values().as_ref(), requested)?;
            Ok(take(values.as_ref(), dictionary.keys(), None)?)
        }
        other => internal_err!("Expected an integer Parquet array, got {other}"),
    )
}

fn parquet_primitive_type_compatible(field: &Field, requested: &DataType) -> bool {
    let physical = field.data_type();
    if physical == requested || parquet_integer_cast_wraps(physical, requested) {
        return true;
    }

    match (physical, requested) {
        // Spark's Parquet readers support these lossless numeric widenings.
        (DataType::Int8, DataType::Int16 | DataType::Int32)
        | (DataType::Int16, DataType::Int32)
        | (
            DataType::Int8 | DataType::Int16 | DataType::Int32,
            DataType::Int64 | DataType::Float64,
        )
        | (DataType::Float32, DataType::Float64)
        | (
            DataType::UInt8,
            DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Float64,
        )
        | (DataType::UInt16, DataType::Int32 | DataType::Int64 | DataType::Float64)
        | (DataType::UInt32, DataType::Int64)
        | (DataType::UInt64, DataType::Decimal128(20, 0)) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32,
            DataType::Decimal128(precision, scale),
        ) => decimal_integer_digits(*precision, *scale) >= 10,
        (DataType::Int64, DataType::Decimal128(precision, scale)) => {
            decimal_integer_digits(*precision, *scale) >= 20
        }
        (DataType::Decimal128(p, s), DataType::Decimal128(q, t) | DataType::Decimal256(q, t))
        | (DataType::Decimal256(p, s), DataType::Decimal256(q, t)) => {
            t >= s && decimal_integer_digits(*q, *t) >= decimal_integer_digits(*p, *s)
        }
        // Spark reads INT96 into a microsecond timestamp but rejects INT64 TIMESTAMP(NANOS).
        (
            DataType::Timestamp(TimeUnit::Nanosecond, _),
            DataType::Timestamp(TimeUnit::Microsecond, _),
        ) => field
            .metadata()
            .get(SAIL_PARQUET_STORAGE_METADATA_KEY)
            .is_none_or(|ty| ty != "INT64"),
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => true,
        (DataType::Date32, DataType::Timestamp(_, None)) => true,
        (physical, requested) if physical.is_string() && requested.is_string() => true,
        (physical, requested) if physical.is_binary() && requested.is_binary() => true,
        _ => false,
    }
}

fn decimal_integer_digits(precision: u8, scale: i8) -> i16 {
    i16::from(precision) - i16::from(scale)
}

fn is_parquet_byte_array(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => is_parquet_byte_array(values),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        _ => data_type.is_string(),
    }
}

/// Rewrites a dictionary type recorded in a Parquet `ARROW:schema` hint so
/// `parquet`'s Arrow reader only receives dictionary hints for string/binary
/// columns with `>= 32`-bit keys, unwrapping all other dictionary hints to
/// their value type.
pub fn recorded_dictionary(keys: &DataType, values: DataType) -> DataType {
    match values {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => {
            let keys = match keys {
                DataType::Int8 | DataType::Int16 => DataType::Int32,
                DataType::UInt8 | DataType::UInt16 => DataType::UInt32,
                other => other.clone(),
            };
            DataType::Dictionary(Box::new(keys), Box::new(values))
        }
        other => other,
    }
}

const MAX_FB_DEPTH: u8 = 64;
const MAX_FB_TABLES: usize = 1_000_000;
const MAX_RETAINED_DECODE_BUF: usize = 256 * 1024;

#[derive(Clone, Copy)]
struct FbReader<'a>(&'a [u8]);

#[derive(Clone, Copy)]
struct FbTable<'a> {
    fb: FbReader<'a>,
    table_pos: usize,
    vtable_pos: usize,
    vtable_len: usize,
}

impl<'a> FbReader<'a> {
    #[inline]
    fn u8_at(&self, pos: usize) -> Option<u8> {
        self.0.get(pos).copied()
    }

    #[inline]
    fn u16_at(&self, pos: usize) -> Option<u16> {
        let bytes: [u8; 2] = self.0.get(pos..pos.checked_add(2)?)?.try_into().ok()?;
        Some(u16::from_le_bytes(bytes))
    }

    #[inline]
    fn u32_at(&self, pos: usize) -> Option<u32> {
        let bytes: [u8; 4] = self.0.get(pos..pos.checked_add(4)?)?.try_into().ok()?;
        Some(u32::from_le_bytes(bytes))
    }

    #[inline]
    fn i32_at(&self, pos: usize) -> Option<i32> {
        let bytes: [u8; 4] = self.0.get(pos..pos.checked_add(4)?)?.try_into().ok()?;
        Some(i32::from_le_bytes(bytes))
    }

    #[inline]
    fn follow_uoffset(&self, pos: usize) -> Option<usize> {
        let offset = self.u32_at(pos)? as usize;
        let target = pos.checked_add(offset)?;
        (target <= self.0.len()).then_some(target)
    }

    #[inline]
    fn table(&self, table_pos: usize) -> Option<FbTable<'a>> {
        let soffset = self.i32_at(table_pos)?;
        let vtable_pos = if soffset >= 0 {
            table_pos.checked_sub(soffset as usize)?
        } else {
            table_pos.checked_add(soffset.unsigned_abs() as usize)?
        };
        let vtable_len = self.u16_at(vtable_pos)? as usize;
        if vtable_len < 4
            || !vtable_len.is_multiple_of(2)
            || vtable_pos
                .checked_add(vtable_len)
                .is_none_or(|end| end > self.0.len())
        {
            return None;
        }
        Some(FbTable {
            fb: *self,
            table_pos,
            vtable_pos,
            vtable_len,
        })
    }
}

impl<'a> FbTable<'a> {
    /// Returns `Ok(Some(pos))` when present, `Ok(None)` when absent/default, or `Err(())` if out of bounds.
    #[inline]
    fn slot(&self, voffset: u16) -> std::result::Result<Option<usize>, ()> {
        let voffset = voffset as usize;
        if voffset >= self.vtable_len {
            return Ok(None);
        }
        let field_offset = self.fb.u16_at(self.vtable_pos + voffset).ok_or(())? as usize;
        if field_offset == 0 {
            return Ok(None);
        }
        let field_pos = self.table_pos.checked_add(field_offset).ok_or(())?;
        if field_pos > self.fb.0.len() {
            return Err(());
        }
        Ok(Some(field_pos))
    }
}

fn fb_slice_needs_sanitization(slice: &[u8]) -> bool {
    let mut budget = MAX_FB_TABLES;
    fb_message_needs_sanitization(FbReader(slice), &mut budget).unwrap_or(true)
}

fn fb_message_needs_sanitization(
    fb: FbReader<'_>,
    budget: &mut usize,
) -> std::result::Result<bool, ()> {
    let root_pos = fb.follow_uoffset(0).ok_or(())?;
    let message = fb.table(root_pos).ok_or(())?;
    let header_type = match message.slot(ipc::Message::VT_HEADER_TYPE)? {
        Some(pos) => fb.u8_at(pos).ok_or(())?,
        None => ipc::MessageHeader::NONE.0,
    };
    if header_type != ipc::MessageHeader::Schema.0 {
        return Err(());
    }
    let header_slot = message.slot(ipc::Message::VT_HEADER)?.ok_or(())?;
    let schema_pos = fb.follow_uoffset(header_slot).ok_or(())?;
    let schema = fb.table(schema_pos).ok_or(())?;
    let Some(fields_slot) = schema.slot(ipc::Schema::VT_FIELDS)? else {
        return Ok(false);
    };
    let vec_pos = fb.follow_uoffset(fields_slot).ok_or(())?;
    fb_field_vector_needs_sanitization(fb, vec_pos, 0, budget)
}

fn fb_field_vector_needs_sanitization(
    fb: FbReader<'_>,
    vec_pos: usize,
    depth: u8,
    budget: &mut usize,
) -> std::result::Result<bool, ()> {
    if depth > MAX_FB_DEPTH {
        return Err(());
    }
    let len = fb.u32_at(vec_pos).ok_or(())? as usize;
    let elems_start = vec_pos.checked_add(4).ok_or(())?;
    let elems_bytes = len.checked_mul(4).ok_or(())?;
    let elems_end = elems_start.checked_add(elems_bytes).ok_or(())?;
    if elems_end > fb.0.len() {
        return Err(());
    }
    for i in 0..len {
        if *budget == 0 {
            return Err(());
        }
        *budget -= 1;
        let elem_pos = elems_start + i * 4;
        let field_pos = fb.follow_uoffset(elem_pos).ok_or(())?;
        if fb_field_needs_sanitization(fb, field_pos, depth, budget)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn fb_field_needs_sanitization(
    fb: FbReader<'_>,
    field_pos: usize,
    depth: u8,
    budget: &mut usize,
) -> std::result::Result<bool, ()> {
    let field = fb.table(field_pos).ok_or(())?;
    if let Some(dict_slot) = field.slot(ipc::Field::VT_DICTIONARY)? {
        let dict_pos = fb.follow_uoffset(dict_slot).ok_or(())?;
        let dict = fb.table(dict_pos).ok_or(())?;
        let valid_key = match dict.slot(ipc::DictionaryEncoding::VT_INDEXTYPE)? {
            Some(index_slot) => {
                let index_pos = fb.follow_uoffset(index_slot).ok_or(())?;
                let int_table = fb.table(index_pos).ok_or(())?;
                let bit_width = match int_table.slot(ipc::Int::VT_BITWIDTH)? {
                    Some(bw_pos) => fb.i32_at(bw_pos).ok_or(())?,
                    None => 0,
                };
                matches!(bit_width, 32 | 64)
            }
            None => false,
        };
        let type_type = match field.slot(ipc::Field::VT_TYPE_TYPE)? {
            Some(tt_pos) => fb.u8_at(tt_pos).ok_or(())?,
            None => ipc::Type::NONE.0,
        };
        let valid_value = matches!(
            ipc::Type(type_type),
            ipc::Type::Utf8
                | ipc::Type::LargeUtf8
                | ipc::Type::Utf8View
                | ipc::Type::Binary
                | ipc::Type::LargeBinary
                | ipc::Type::BinaryView
        );
        if !valid_key || !valid_value {
            return Ok(true);
        }
    }
    if let Some(children_slot) = field.slot(ipc::Field::VT_CHILDREN)? {
        let children_pos = fb.follow_uoffset(children_slot).ok_or(())?;
        if fb_field_vector_needs_sanitization(fb, children_pos, depth + 1, budget)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Returns `true` if a base64-encoded `ARROW:schema` IPC payload contains any
/// dictionary field requiring sanitization (or cannot be inspected in place,
/// deferring parse errors to `parquet_to_arrow_schema`).
///
/// Decodes into a thread-local scratch buffer and walks only the `Field`
/// dictionary and child vtable slots without verifying unrelated names or
/// metadata strings or constructing Arrow objects on ordinary files.
pub(crate) fn arrow_schema_ipc_needs_sanitization(encoded: &str) -> bool {
    thread_local! {
        static DECODE_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }
    DECODE_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        let needs = if BASE64_STANDARD.decode_vec(encoded, &mut buf).is_ok() {
            let slice = if buf.len() > 8 && buf[..4] == [255u8; 4] {
                &buf[8..]
            } else {
                buf.as_slice()
            };
            fb_slice_needs_sanitization(slice)
        } else {
            true
        };
        if buf.capacity() > MAX_RETAINED_DECODE_BUF {
            *buf = Vec::new();
        }
        needs
    })
}

/// Returns `Some(sanitized_schema)` if `schema` contains any `Dictionary` type
/// whose `recorded_dictionary` form differs from `schema`, or `None` with zero
/// field clones when `schema` has no dictionary columns (or all dictionaries
/// already satisfy `recorded_dictionary`).
pub fn sanitize_parquet_arrow_schema(schema: &Schema) -> Option<SchemaRef> {
    let mut updated: Option<Vec<FieldRef>> = None;
    for (i, field) in schema.fields().iter().enumerate() {
        let sanitized = contains_dictionary(field.data_type())
            .then(|| map_dictionaries(field.data_type(), &recorded_dictionary))
            .filter(|dt| dt != field.data_type());
        match (&mut updated, sanitized) {
            (Some(fields), Some(dt)) => {
                fields.push(Arc::new(field.as_ref().clone().with_data_type(dt)));
            }
            (Some(fields), None) => fields.push(Arc::clone(field)),
            (None, Some(dt)) => {
                let mut fields = Vec::with_capacity(schema.fields().len());
                fields.extend(schema.fields()[..i].iter().cloned());
                fields.push(Arc::new(field.as_ref().clone().with_data_type(dt)));
                updated = Some(fields);
            }
            (None, None) => {}
        }
    }
    updated.map(|fields| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::datatypes::{UnionFields, UnionMode};
    use datafusion::arrow::error::ArrowError;
    use datafusion::parquet::arrow::encode_arrow_schema;

    use super::*;

    #[test]
    fn test_recorded_dictionary_all_key_and_value_families() {
        let byte_array_values = [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ];
        let key_expectations = [
            (DataType::Int8, DataType::Int32),
            (DataType::Int16, DataType::Int32),
            (DataType::Int32, DataType::Int32),
            (DataType::Int64, DataType::Int64),
            (DataType::UInt8, DataType::UInt32),
            (DataType::UInt16, DataType::UInt32),
            (DataType::UInt32, DataType::UInt32),
            (DataType::UInt64, DataType::UInt64),
        ];
        for (k, expected_k) in &key_expectations {
            for v in &byte_array_values {
                let dt = DataType::Dictionary(Box::new(k.clone()), Box::new(v.clone()));
                assert_eq!(
                    map_dictionaries(&dt, &recorded_dictionary),
                    DataType::Dictionary(Box::new(expected_k.clone()), Box::new(v.clone()))
                );
            }
        }

        let non_byte_array_values = [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal32(6, 2),
            DataType::Decimal64(12, 2),
            DataType::Decimal128(18, 4),
            DataType::Decimal256(45, 5),
            DataType::Date32,
            DataType::Date64,
            DataType::Time32(TimeUnit::Second),
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::Duration(TimeUnit::Microsecond),
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::DayTime),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::FixedSizeBinary(8),
        ];
        for (k, _) in &key_expectations {
            for v in &non_byte_array_values {
                let dt = DataType::Dictionary(Box::new(k.clone()), Box::new(v.clone()));
                assert_eq!(map_dictionaries(&dt, &recorded_dictionary), *v);
            }
        }

        let stacked_utf8 = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Utf8),
            )),
        );
        assert_eq!(
            map_dictionaries(&stacked_utf8, &recorded_dictionary),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        let stacked_u8_binary = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::UInt8),
                Box::new(DataType::BinaryView),
            )),
        );
        assert_eq!(
            map_dictionaries(&stacked_u8_binary, &recorded_dictionary),
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::BinaryView))
        );
        let stacked_int = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::UInt16),
                Box::new(DataType::Int64),
            )),
        );
        assert_eq!(
            map_dictionaries(&stacked_int, &recorded_dictionary),
            DataType::Int64
        );
    }

    #[test]
    fn test_sanitize_parquet_arrow_schema_zero_alloc_and_nested() -> Result<(), ArrowError> {
        let plain_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        assert!(sanitize_parquet_arrow_schema(&plain_schema).is_none());

        let valid_dict_schema = Schema::new(vec![
            Field::new(
                "s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::BinaryView)),
                true,
            ),
            Field::new(
                "nested",
                DataType::Struct(
                    vec![Field::new(
                        "x",
                        DataType::Dictionary(
                            Box::new(DataType::Int64),
                            Box::new(DataType::LargeUtf8),
                        ),
                        true,
                    )]
                    .into(),
                ),
                true,
            ),
        ]);
        assert!(sanitize_parquet_arrow_schema(&valid_dict_schema).is_none());

        let mut schema_meta = HashMap::new();
        schema_meta.insert("table".to_string(), "t1".to_string());
        let mut field_meta = HashMap::new();
        field_meta.insert("PARQUET:field_id".to_string(), "42".to_string());

        let untouched_field = Arc::new(Field::new("keep", DataType::Int64, false));
        let valid_dict_field = Arc::new(Field::new(
            "keep_dict",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ));
        let narrow_dict =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8View));
        let widened_dict =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View));
        let bool_dict =
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Boolean));

        let union_in = DataType::Union(
            UnionFields::try_new(
                vec![0, 3],
                vec![
                    Field::new("u_s", narrow_dict.clone(), true),
                    Field::new("u_b", bool_dict.clone(), true),
                ],
            )?,
            UnionMode::Dense,
        );
        let union_out = DataType::Union(
            UnionFields::try_new(
                vec![0, 3],
                vec![
                    Field::new("u_s", widened_dict.clone(), true),
                    Field::new("u_b", DataType::Boolean, true),
                ],
            )?,
            UnionMode::Dense,
        );

        let schema = Schema::new_with_metadata(
            vec![
                Arc::clone(&untouched_field),
                Arc::clone(&valid_dict_field),
                Arc::new(
                    Field::new("narrow", narrow_dict.clone(), true)
                        .with_metadata(field_meta.clone()),
                ),
                Arc::new(Field::new(
                    "ree",
                    DataType::RunEndEncoded(
                        Arc::new(Field::new("run_ends", DataType::Int16, false)),
                        Arc::new(Field::new("values", bool_dict, true)),
                    ),
                    true,
                )),
                Arc::new(Field::new("union", union_in, false)),
            ],
            schema_meta.clone(),
        );

        let sanitized = sanitize_parquet_arrow_schema(&schema);
        assert!(sanitized.is_some());
        if let Some(sanitized) = sanitized {
            assert_eq!(sanitized.metadata(), &schema_meta);
            assert!(Arc::ptr_eq(&sanitized.fields()[0], &untouched_field));
            assert!(Arc::ptr_eq(&sanitized.fields()[1], &valid_dict_field));
            assert_eq!(sanitized.field(2).data_type(), &widened_dict);
            assert_eq!(sanitized.field(2).metadata(), &field_meta);
            assert_eq!(
                sanitized.field(3).data_type(),
                &DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int16, false)),
                    Arc::new(Field::new("values", DataType::Boolean, true)),
                )
            );
            assert_eq!(sanitized.field(4).data_type(), &union_out);
        }

        // Verify FlatBuffer pre-check agrees with sanitize_parquet_arrow_schema.
        assert!(!arrow_schema_ipc_needs_sanitization(&encode_arrow_schema(
            &plain_schema
        )));
        assert!(!arrow_schema_ipc_needs_sanitization(&encode_arrow_schema(
            &valid_dict_schema
        )));
        assert!(arrow_schema_ipc_needs_sanitization(&encode_arrow_schema(
            &schema
        )));
        assert!(arrow_schema_ipc_needs_sanitization("not-valid-base64!!!"));
        assert!(arrow_schema_ipc_needs_sanitization(
            &BASE64_STANDARD.encode(b"bad-flatbuffer")
        ));
        Ok(())
    }

    fn reference_fb_needs_sanitization(encoded: &str) -> bool {
        let Ok(bytes) = BASE64_STANDARD.decode(encoded) else {
            return true;
        };
        let slice = if bytes.len() > 8 && bytes[..4] == [255u8; 4] {
            &bytes[8..]
        } else {
            bytes.as_slice()
        };
        let Ok(message) = ipc::root_as_message(slice) else {
            return true;
        };
        let Some(fb_schema) = message.header_as_schema() else {
            return true;
        };
        fn check_field(field: ipc::Field<'_>) -> bool {
            if let Some(dict) = field.dictionary() {
                let valid_key = dict
                    .indexType()
                    .is_some_and(|int| matches!(int.bitWidth(), 32 | 64));
                let valid_value = matches!(
                    field.type_type(),
                    ipc::Type::Utf8
                        | ipc::Type::LargeUtf8
                        | ipc::Type::Utf8View
                        | ipc::Type::Binary
                        | ipc::Type::LargeBinary
                        | ipc::Type::BinaryView
                );
                if !valid_key || !valid_value {
                    return true;
                }
            }
            field
                .children()
                .is_some_and(|children| children.iter().any(check_field))
        }
        fb_schema
            .fields()
            .is_some_and(|fields| fields.iter().any(check_field))
    }

    #[test]
    fn test_targeted_fb_scanner_parity_and_malformed_inputs() -> Result<(), ArrowError> {
        let byte_array_values = [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ];
        let valid_keys = [
            DataType::Int32,
            DataType::Int64,
            DataType::UInt32,
            DataType::UInt64,
        ];
        let narrow_keys = [
            DataType::Int8,
            DataType::UInt8,
            DataType::Int16,
            DataType::UInt16,
        ];

        // Empty schema + all valid 32/64-bit byte-array dictionary combinations.
        let mut valid_fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("plain_s", DataType::Utf8, true),
        ];
        for (ki, k) in valid_keys.iter().enumerate() {
            for (vi, v) in byte_array_values.iter().enumerate() {
                valid_fields.push(Field::new(
                    format!("v_{ki}_{vi}"),
                    DataType::Dictionary(Box::new(k.clone()), Box::new(v.clone())),
                    true,
                ));
            }
        }
        let valid_schema = Schema::new(valid_fields);
        for candidate in [Schema::empty(), valid_schema] {
            let encoded = encode_arrow_schema(&candidate);
            assert_eq!(
                arrow_schema_ipc_needs_sanitization(&encoded),
                reference_fb_needs_sanitization(&encoded)
            );
            assert!(!arrow_schema_ipc_needs_sanitization(&encoded));

            // Also verify raw FlatBuffer without the 8-byte IPC continuation prefix.
            let bytes = BASE64_STANDARD
                .decode(&encoded)
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            assert!(bytes.len() > 8 && bytes[..4] == [255u8; 4]);
            let raw_encoded = BASE64_STANDARD.encode(&bytes[8..]);
            assert_eq!(
                arrow_schema_ipc_needs_sanitization(&raw_encoded),
                reference_fb_needs_sanitization(&raw_encoded)
            );
            assert!(!arrow_schema_ipc_needs_sanitization(&raw_encoded));
        }

        // Narrow keys and non-byte-array values across scalar and nested containers.
        for k in &narrow_keys {
            let narrow = DataType::Dictionary(Box::new(k.clone()), Box::new(DataType::Utf8));
            let non_ba = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64));
            let cases = [
                Schema::new(vec![Field::new("c", narrow.clone(), true)]),
                Schema::new(vec![Field::new("c", non_ba.clone(), true)]),
                Schema::new(vec![Field::new(
                    "st",
                    DataType::Struct(vec![Field::new("x", narrow.clone(), true)].into()),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "lst",
                    DataType::List(Arc::new(Field::new("item", narrow.clone(), true))),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "llst",
                    DataType::LargeList(Arc::new(Field::new("item", narrow.clone(), true))),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "fsl",
                    DataType::FixedSizeList(Arc::new(Field::new("item", narrow.clone(), true)), 2),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "lv",
                    DataType::ListView(Arc::new(Field::new("item", narrow.clone(), true))),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "llv",
                    DataType::LargeListView(Arc::new(Field::new("item", narrow.clone(), true))),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "mp",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", narrow.clone(), false),
                                    Field::new("value", DataType::Int64, true),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "ree",
                    DataType::RunEndEncoded(
                        Arc::new(Field::new("run_ends", DataType::Int32, false)),
                        Arc::new(Field::new("values", non_ba.clone(), true)),
                    ),
                    true,
                )]),
                Schema::new(vec![Field::new(
                    "u",
                    DataType::Union(
                        UnionFields::try_new(
                            vec![0, 1],
                            vec![
                                Field::new("a", DataType::Int32, true),
                                Field::new("b", narrow, true),
                            ],
                        )?,
                        UnionMode::Sparse,
                    ),
                    true,
                )]),
            ];
            for schema in &cases {
                let encoded = encode_arrow_schema(schema);
                assert_eq!(
                    arrow_schema_ipc_needs_sanitization(&encoded),
                    reference_fb_needs_sanitization(&encoded)
                );
                assert!(arrow_schema_ipc_needs_sanitization(&encoded));
            }
        }

        // Truncated valid schema prefixes must never panic and must defer (return true).
        let sample_encoded = encode_arrow_schema(&Schema::new(vec![Field::new(
            "s",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        )]));
        let full_bytes = BASE64_STANDARD
            .decode(&sample_encoded)
            .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
        for trunc_len in [0usize, 1, 4, 8, 12, 16, full_bytes.len() / 2] {
            let truncated = BASE64_STANDARD.encode(&full_bytes[..trunc_len]);
            assert!(arrow_schema_ipc_needs_sanitization(&truncated));
        }

        // Negative soffset underflow/overflow and uoffset overflow must return true without panicking.
        let mut bad_soffset = Vec::new();
        bad_soffset.extend_from_slice(&4u32.to_le_bytes());
        bad_soffset.extend_from_slice(&i32::MIN.to_le_bytes());
        assert!(fb_slice_needs_sanitization(&bad_soffset));

        let mut overflow_uoffset = Vec::new();
        overflow_uoffset.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(fb_slice_needs_sanitization(&overflow_uoffset));

        // Omitted Int::VT_BITWIDTH slot defaults to 0 (not 32 or 64).
        let mut default_bw_buf = Vec::new();
        default_bw_buf.extend_from_slice(&6u16.to_le_bytes());
        default_bw_buf.extend_from_slice(&8u16.to_le_bytes());
        default_bw_buf.extend_from_slice(&0u16.to_le_bytes());
        default_bw_buf.extend_from_slice(&0u16.to_le_bytes());
        default_bw_buf.extend_from_slice(&8i32.to_le_bytes());
        let fb = FbReader(&default_bw_buf);
        let tab = fb.table(8);
        assert!(tab.is_some());
        if let Some(tab) = tab {
            assert_eq!(tab.slot(ipc::Int::VT_BITWIDTH), Ok(None));
        }

        // Nesting beyond MAX_FB_DEPTH returns true (defers safely) without stack overflow.
        let mut deep_type = DataType::Int32;
        for _ in 0..70 {
            deep_type = DataType::Struct(vec![Field::new("n", deep_type, true)].into());
        }
        let deep_schema = Schema::new(vec![Field::new("root", deep_type, true)]);
        assert!(arrow_schema_ipc_needs_sanitization(&encode_arrow_schema(
            &deep_schema
        )));

        Ok(())
    }
}
