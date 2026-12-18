// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, FixedSizeListArray, Float16Array,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, MapArray, NullArray, RecordBatch,
    RecordBatchOptions, StringArray, StringBuilder, StringViewArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, FieldRef, Fields, Float16Type, SchemaRef, TimeUnit, i256,
};
use datafusion::arrow::error::ArrowError;
use datafusion_datasource::decoder::Decoder;
use serde_json::Value;

use crate::formats::corrupt::{
    BomState, ParsedDecimal, corrupt_record_column_index, micros_to_time_unit,
    parse_decimal_unscaled, parse_spark_date32, parse_spark_time, parse_spark_timestamp,
    repair_lossy_utf8,
};
use crate::options::ParseMode;

#[derive(Clone)]
pub struct PermissiveJsonOptions {
    pub schema: SchemaRef,
    pub projection: Vec<usize>,
    pub mode: ParseMode,
    pub column_name_of_corrupt_record: String,
    pub skip_bom: bool,
    pub batch_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CellOutcome {
    Clean,
    PartialStructCorrupt,
    ElementFailed,
}

#[derive(Debug)]
enum JsonOutputSlot {
    Corrupt,
    Data(usize),
}

#[derive(Debug)]
enum JsonColumnBuilder {
    Null {
        len: usize,
        nullable: bool,
        name: String,
    },
    Boolean {
        values: Vec<Option<bool>>,
        nullable: bool,
        name: String,
    },
    Int8 {
        values: Vec<Option<i8>>,
        nullable: bool,
        name: String,
    },
    Int16 {
        values: Vec<Option<i16>>,
        nullable: bool,
        name: String,
    },
    Int32 {
        values: Vec<Option<i32>>,
        nullable: bool,
        name: String,
    },
    Int64 {
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    UInt8 {
        values: Vec<Option<u8>>,
        nullable: bool,
        name: String,
    },
    UInt16 {
        values: Vec<Option<u16>>,
        nullable: bool,
        name: String,
    },
    UInt32 {
        values: Vec<Option<u32>>,
        nullable: bool,
        name: String,
    },
    UInt64 {
        values: Vec<Option<u64>>,
        nullable: bool,
        name: String,
    },
    Float16 {
        values: Vec<Option<<Float16Type as ArrowPrimitiveType>::Native>>,
        nullable: bool,
        name: String,
    },
    Float32 {
        values: Vec<Option<f32>>,
        nullable: bool,
        name: String,
    },
    Float64 {
        values: Vec<Option<f64>>,
        nullable: bool,
        name: String,
    },
    Decimal32 {
        precision: u8,
        scale: i8,
        values: Vec<Option<i32>>,
        nullable: bool,
        name: String,
    },
    Decimal64 {
        precision: u8,
        scale: i8,
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    Decimal128 {
        precision: u8,
        scale: i8,
        values: Vec<Option<i128>>,
        nullable: bool,
        name: String,
    },
    Decimal256 {
        precision: u8,
        scale: i8,
        values: Vec<Option<i256>>,
        nullable: bool,
        name: String,
    },
    Date32 {
        values: Vec<Option<i32>>,
        nullable: bool,
        name: String,
    },
    Date64 {
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    Timestamp {
        unit: TimeUnit,
        tz: Option<Arc<str>>,
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    Time32Second {
        values: Vec<Option<i32>>,
        nullable: bool,
        name: String,
    },
    Time32Millisecond {
        values: Vec<Option<i32>>,
        nullable: bool,
        name: String,
    },
    Time64Microsecond {
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    Time64Nanosecond {
        values: Vec<Option<i64>>,
        nullable: bool,
        name: String,
    },
    Utf8 {
        values: Vec<Option<String>>,
        nullable: bool,
        name: String,
    },
    LargeUtf8 {
        values: Vec<Option<String>>,
        nullable: bool,
        name: String,
    },
    Utf8View {
        values: Vec<Option<String>>,
        nullable: bool,
        name: String,
    },
    Binary {
        values: Vec<Option<Vec<u8>>>,
        nullable: bool,
        name: String,
    },
    LargeBinary {
        values: Vec<Option<Vec<u8>>>,
        nullable: bool,
        name: String,
    },
    BinaryView {
        values: Vec<Option<Vec<u8>>>,
        nullable: bool,
        name: String,
    },
    List {
        item_field: FieldRef,
        values: Box<JsonColumnBuilder>,
        offsets: Vec<i32>,
        nulls: Vec<bool>,
        nullable: bool,
        name: String,
    },
    LargeList {
        item_field: FieldRef,
        values: Box<JsonColumnBuilder>,
        offsets: Vec<i64>,
        nulls: Vec<bool>,
        nullable: bool,
        name: String,
    },
    FixedSizeList {
        item_field: FieldRef,
        size: i32,
        values: Box<JsonColumnBuilder>,
        nulls: Vec<bool>,
        nullable: bool,
        name: String,
    },
    Struct {
        fields: Fields,
        children: Vec<JsonColumnBuilder>,
        nulls: Vec<bool>,
        nullable: bool,
        name: String,
    },
    Map {
        entries_field: FieldRef,
        keys_sorted: bool,
        keys: Box<JsonColumnBuilder>,
        values: Box<JsonColumnBuilder>,
        offsets: Vec<i32>,
        nulls: Vec<bool>,
        nullable: bool,
        name: String,
    },
}

impl JsonColumnBuilder {
    fn from_field(field: &Field) -> Result<Self, ArrowError> {
        let name = field.name().clone();
        let nullable = field.is_nullable();
        let builder = match field.data_type() {
            DataType::Null => Self::Null {
                len: 0,
                nullable,
                name,
            },
            DataType::Boolean => Self::Boolean {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Int8 => Self::Int8 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Int16 => Self::Int16 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Int32 => Self::Int32 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Int64 => Self::Int64 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::UInt8 => Self::UInt8 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::UInt16 => Self::UInt16 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::UInt32 => Self::UInt32 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::UInt64 => Self::UInt64 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Float16 => Self::Float16 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Float32 => Self::Float32 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Float64 => Self::Float64 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Decimal32(p, s) => Self::Decimal32 {
                precision: *p,
                scale: *s,
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Decimal64(p, s) => Self::Decimal64 {
                precision: *p,
                scale: *s,
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Decimal128(p, s) => Self::Decimal128 {
                precision: *p,
                scale: *s,
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Decimal256(p, s) => Self::Decimal256 {
                precision: *p,
                scale: *s,
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Date32 => Self::Date32 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Date64 => Self::Date64 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Timestamp(unit, tz) => Self::Timestamp {
                unit: *unit,
                tz: tz.clone(),
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Time32(TimeUnit::Second) => Self::Time32Second {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Time32(TimeUnit::Millisecond) => Self::Time32Millisecond {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Microsecond {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Time64(TimeUnit::Nanosecond) => Self::Time64Nanosecond {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Utf8 => Self::Utf8 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::LargeUtf8 => Self::LargeUtf8 {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Utf8View => Self::Utf8View {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::Binary => Self::Binary {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::LargeBinary => Self::LargeBinary {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::BinaryView => Self::BinaryView {
                values: Vec::new(),
                nullable,
                name,
            },
            DataType::List(item_field) => Self::List {
                values: Box::new(Self::from_field(item_field)?),
                item_field: Arc::clone(item_field),
                offsets: vec![0],
                nulls: Vec::new(),
                nullable,
                name,
            },
            DataType::LargeList(item_field) => Self::LargeList {
                values: Box::new(Self::from_field(item_field)?),
                item_field: Arc::clone(item_field),
                offsets: vec![0],
                nulls: Vec::new(),
                nullable,
                name,
            },
            DataType::FixedSizeList(item_field, size) => Self::FixedSizeList {
                values: Box::new(Self::from_field(item_field)?),
                item_field: Arc::clone(item_field),
                size: *size,
                nulls: Vec::new(),
                nullable,
                name,
            },
            DataType::Struct(fields) => {
                let children = fields
                    .iter()
                    .map(|f| Self::from_field(f))
                    .collect::<Result<Vec<_>, ArrowError>>()?;
                Self::Struct {
                    fields: fields.clone(),
                    children,
                    nulls: Vec::new(),
                    nullable,
                    name,
                }
            }
            DataType::Map(entries_field, keys_sorted) => {
                let DataType::Struct(kv_fields) = entries_field.data_type() else {
                    return Err(ArrowError::JsonError(format!(
                        "Invalid map entries type: {:?}",
                        entries_field.data_type()
                    )));
                };
                let [key_field, value_field] = kv_fields.as_ref() else {
                    return Err(ArrowError::JsonError(format!(
                        "Invalid map entries field count: {}",
                        kv_fields.len()
                    )));
                };
                Self::Map {
                    entries_field: Arc::clone(entries_field),
                    keys_sorted: *keys_sorted,
                    keys: Box::new(Self::from_field(key_field)?),
                    values: Box::new(Self::from_field(value_field)?),
                    offsets: vec![0],
                    nulls: Vec::new(),
                    nullable,
                    name,
                }
            }
            other => {
                return Err(ArrowError::JsonError(format!(
                    "Unsupported data type in JSON reader: {other:?}"
                )));
            }
        };
        Ok(builder)
    }

    fn len(&self) -> usize {
        match self {
            Self::Null { len, .. } => *len,
            Self::Boolean { values, .. } => values.len(),
            Self::Int8 { values, .. } => values.len(),
            Self::Int16 { values, .. } => values.len(),
            Self::Int32 { values, .. } => values.len(),
            Self::Int64 { values, .. } => values.len(),
            Self::UInt8 { values, .. } => values.len(),
            Self::UInt16 { values, .. } => values.len(),
            Self::UInt32 { values, .. } => values.len(),
            Self::UInt64 { values, .. } => values.len(),
            Self::Float16 { values, .. } => values.len(),
            Self::Float32 { values, .. } => values.len(),
            Self::Float64 { values, .. } => values.len(),
            Self::Decimal32 { values, .. } => values.len(),
            Self::Decimal64 { values, .. } => values.len(),
            Self::Decimal128 { values, .. } => values.len(),
            Self::Decimal256 { values, .. } => values.len(),
            Self::Date32 { values, .. } => values.len(),
            Self::Date64 { values, .. } => values.len(),
            Self::Timestamp { values, .. } => values.len(),
            Self::Time32Second { values, .. } => values.len(),
            Self::Time32Millisecond { values, .. } => values.len(),
            Self::Time64Microsecond { values, .. } => values.len(),
            Self::Time64Nanosecond { values, .. } => values.len(),
            Self::Utf8 { values, .. }
            | Self::LargeUtf8 { values, .. }
            | Self::Utf8View { values, .. } => values.len(),
            Self::Binary { values, .. }
            | Self::LargeBinary { values, .. }
            | Self::BinaryView { values, .. } => values.len(),
            Self::List { nulls, .. }
            | Self::LargeList { nulls, .. }
            | Self::FixedSizeList { nulls, .. }
            | Self::Struct { nulls, .. }
            | Self::Map { nulls, .. } => nulls.len(),
        }
    }

    fn is_nullable(&self) -> bool {
        match self {
            Self::Null { nullable, .. }
            | Self::Boolean { nullable, .. }
            | Self::Int8 { nullable, .. }
            | Self::Int16 { nullable, .. }
            | Self::Int32 { nullable, .. }
            | Self::Int64 { nullable, .. }
            | Self::UInt8 { nullable, .. }
            | Self::UInt16 { nullable, .. }
            | Self::UInt32 { nullable, .. }
            | Self::UInt64 { nullable, .. }
            | Self::Float16 { nullable, .. }
            | Self::Float32 { nullable, .. }
            | Self::Float64 { nullable, .. }
            | Self::Decimal32 { nullable, .. }
            | Self::Decimal64 { nullable, .. }
            | Self::Decimal128 { nullable, .. }
            | Self::Decimal256 { nullable, .. }
            | Self::Date32 { nullable, .. }
            | Self::Date64 { nullable, .. }
            | Self::Timestamp { nullable, .. }
            | Self::Time32Second { nullable, .. }
            | Self::Time32Millisecond { nullable, .. }
            | Self::Time64Microsecond { nullable, .. }
            | Self::Time64Nanosecond { nullable, .. }
            | Self::Utf8 { nullable, .. }
            | Self::LargeUtf8 { nullable, .. }
            | Self::Utf8View { nullable, .. }
            | Self::Binary { nullable, .. }
            | Self::LargeBinary { nullable, .. }
            | Self::BinaryView { nullable, .. }
            | Self::List { nullable, .. }
            | Self::LargeList { nullable, .. }
            | Self::FixedSizeList { nullable, .. }
            | Self::Struct { nullable, .. }
            | Self::Map { nullable, .. } => *nullable,
        }
    }

    fn name(&self) -> &str {
        match self {
            Self::Null { name, .. }
            | Self::Boolean { name, .. }
            | Self::Int8 { name, .. }
            | Self::Int16 { name, .. }
            | Self::Int32 { name, .. }
            | Self::Int64 { name, .. }
            | Self::UInt8 { name, .. }
            | Self::UInt16 { name, .. }
            | Self::UInt32 { name, .. }
            | Self::UInt64 { name, .. }
            | Self::Float16 { name, .. }
            | Self::Float32 { name, .. }
            | Self::Float64 { name, .. }
            | Self::Decimal32 { name, .. }
            | Self::Decimal64 { name, .. }
            | Self::Decimal128 { name, .. }
            | Self::Decimal256 { name, .. }
            | Self::Date32 { name, .. }
            | Self::Date64 { name, .. }
            | Self::Timestamp { name, .. }
            | Self::Time32Second { name, .. }
            | Self::Time32Millisecond { name, .. }
            | Self::Time64Microsecond { name, .. }
            | Self::Time64Nanosecond { name, .. }
            | Self::Utf8 { name, .. }
            | Self::LargeUtf8 { name, .. }
            | Self::Utf8View { name, .. }
            | Self::Binary { name, .. }
            | Self::LargeBinary { name, .. }
            | Self::BinaryView { name, .. }
            | Self::List { name, .. }
            | Self::LargeList { name, .. }
            | Self::FixedSizeList { name, .. }
            | Self::Struct { name, .. }
            | Self::Map { name, .. } => name,
        }
    }

    fn check_nullable(&self) -> Result<(), ArrowError> {
        if !self.is_nullable() {
            return Err(ArrowError::JsonError(format!(
                "Column '{}' cannot contain null",
                self.name()
            )));
        }
        Ok(())
    }

    /// Appends a masked slot without failing non-nullability constraints, preserving Arrow
    /// child length invariants inside null parent structs or fixed-size lists.
    fn push_masked_placeholder(&mut self) {
        match self {
            Self::Null { len, .. } => *len += 1,
            Self::Boolean {
                values, nullable, ..
            } => values.push((!*nullable).then_some(false)),
            Self::Int8 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Int16 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Int32 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Int64 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::UInt8 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::UInt16 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::UInt32 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::UInt64 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Float16 {
                values, nullable, ..
            } => values.push(
                (!*nullable).then_some(<Float16Type as ArrowPrimitiveType>::Native::from_f32(0.0)),
            ),
            Self::Float32 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0.0)),
            Self::Float64 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0.0)),
            Self::Decimal32 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Decimal64 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Decimal128 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Decimal256 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(i256::ZERO)),
            Self::Date32 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Date64 {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Timestamp {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Time32Second {
                values, nullable, ..
            }
            | Self::Time32Millisecond {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Time64Microsecond {
                values, nullable, ..
            }
            | Self::Time64Nanosecond {
                values, nullable, ..
            } => values.push((!*nullable).then_some(0)),
            Self::Utf8 {
                values, nullable, ..
            }
            | Self::LargeUtf8 {
                values, nullable, ..
            }
            | Self::Utf8View {
                values, nullable, ..
            } => values.push((!*nullable).then(String::new)),
            Self::Binary {
                values, nullable, ..
            }
            | Self::LargeBinary {
                values, nullable, ..
            }
            | Self::BinaryView {
                values, nullable, ..
            } => values.push((!*nullable).then(Vec::new)),
            Self::List {
                offsets,
                nulls,
                nullable,
                ..
            } => {
                let end = *offsets.last().unwrap_or(&0);
                offsets.push(end);
                nulls.push(!*nullable);
            }
            Self::LargeList {
                offsets,
                nulls,
                nullable,
                ..
            } => {
                let end = *offsets.last().unwrap_or(&0);
                offsets.push(end);
                nulls.push(!*nullable);
            }
            Self::FixedSizeList {
                size,
                values,
                nulls,
                nullable,
                ..
            } => {
                for _ in 0..(*size).max(0) {
                    values.push_masked_placeholder();
                }
                nulls.push(!*nullable);
            }
            Self::Struct {
                children,
                nulls,
                nullable,
                ..
            } => {
                for child in children {
                    child.push_masked_placeholder();
                }
                nulls.push(!*nullable);
            }
            Self::Map {
                offsets,
                nulls,
                nullable,
                ..
            } => {
                let end = *offsets.last().unwrap_or(&0);
                offsets.push(end);
                nulls.push(!*nullable);
            }
        }
    }

    fn append_null(&mut self) -> Result<(), ArrowError> {
        self.check_nullable()?;
        self.push_masked_placeholder();
        Ok(())
    }

    fn truncate(&mut self, new_len: usize) {
        match self {
            Self::Null { len, .. } => *len = (*len).min(new_len),
            Self::Boolean { values, .. } => values.truncate(new_len),
            Self::Int8 { values, .. } => values.truncate(new_len),
            Self::Int16 { values, .. } => values.truncate(new_len),
            Self::Int32 { values, .. } => values.truncate(new_len),
            Self::Int64 { values, .. } => values.truncate(new_len),
            Self::UInt8 { values, .. } => values.truncate(new_len),
            Self::UInt16 { values, .. } => values.truncate(new_len),
            Self::UInt32 { values, .. } => values.truncate(new_len),
            Self::UInt64 { values, .. } => values.truncate(new_len),
            Self::Float16 { values, .. } => values.truncate(new_len),
            Self::Float32 { values, .. } => values.truncate(new_len),
            Self::Float64 { values, .. } => values.truncate(new_len),
            Self::Decimal32 { values, .. } => values.truncate(new_len),
            Self::Decimal64 { values, .. } => values.truncate(new_len),
            Self::Decimal128 { values, .. } => values.truncate(new_len),
            Self::Decimal256 { values, .. } => values.truncate(new_len),
            Self::Date32 { values, .. } => values.truncate(new_len),
            Self::Date64 { values, .. } => values.truncate(new_len),
            Self::Timestamp { values, .. } => values.truncate(new_len),
            Self::Time32Second { values, .. } => values.truncate(new_len),
            Self::Time32Millisecond { values, .. } => values.truncate(new_len),
            Self::Time64Microsecond { values, .. } => values.truncate(new_len),
            Self::Time64Nanosecond { values, .. } => values.truncate(new_len),
            Self::Utf8 { values, .. }
            | Self::LargeUtf8 { values, .. }
            | Self::Utf8View { values, .. } => values.truncate(new_len),
            Self::Binary { values, .. }
            | Self::LargeBinary { values, .. }
            | Self::BinaryView { values, .. } => values.truncate(new_len),
            Self::List {
                values,
                offsets,
                nulls,
                ..
            } => {
                if new_len < nulls.len() {
                    let target = offsets[new_len] as usize;
                    offsets.truncate(new_len + 1);
                    nulls.truncate(new_len);
                    values.truncate(target);
                }
            }
            Self::LargeList {
                values,
                offsets,
                nulls,
                ..
            } => {
                if new_len < nulls.len() {
                    let target = offsets[new_len] as usize;
                    offsets.truncate(new_len + 1);
                    nulls.truncate(new_len);
                    values.truncate(target);
                }
            }
            Self::FixedSizeList {
                size,
                values,
                nulls,
                ..
            } => {
                nulls.truncate(new_len);
                values.truncate(new_len * usize::try_from(*size).unwrap_or(0));
            }
            Self::Struct {
                children, nulls, ..
            } => {
                nulls.truncate(new_len);
                for child in children {
                    child.truncate(new_len);
                }
            }
            Self::Map {
                keys,
                values,
                offsets,
                nulls,
                ..
            } => {
                if new_len < nulls.len() {
                    let target = offsets[new_len] as usize;
                    offsets.truncate(new_len + 1);
                    nulls.truncate(new_len);
                    keys.truncate(target);
                    values.truncate(target);
                }
            }
        }
    }

    fn append_value(&mut self, value: &Value) -> Result<CellOutcome, ArrowError> {
        if matches!(value, Value::Null) {
            self.append_null()?;
            return Ok(CellOutcome::Clean);
        }

        match self {
            Self::Null { len, .. } => {
                *len += 1;
                Ok(CellOutcome::Clean)
            }
            Self::Boolean { values, .. } => {
                if let Value::Bool(b) = value {
                    values.push(Some(*b));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Int8 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_i64().and_then(|v| i8::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Int16 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_i64().and_then(|v| i16::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Int32 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_i64().and_then(|v| i32::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Int64 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_i64()
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::UInt8 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_u64().and_then(|v| u8::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::UInt16 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_u64().and_then(|v| u16::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::UInt32 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_u64().and_then(|v| u32::try_from(v).ok())
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::UInt64 { values, .. } => {
                if let Value::Number(n) = value
                    && let Some(i) = n.as_u64()
                {
                    values.push(Some(i));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Float16 { values, .. } => {
                if let Some(f) = parse_spark_json_f64(value) {
                    values.push(Some(<Float16Type as ArrowPrimitiveType>::Native::from_f64(
                        f,
                    )));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Float32 { values, .. } => {
                if let Some(f) = parse_spark_json_f64(value) {
                    let f = f as f32;
                    if f.is_infinite() && matches!(value, Value::Number(_)) {
                        self.append_null()?;
                        Ok(CellOutcome::ElementFailed)
                    } else {
                        values.push(Some(f));
                        Ok(CellOutcome::Clean)
                    }
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Float64 { values, .. } => {
                if let Some(f) = parse_spark_json_f64(value) {
                    values.push(Some(f));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Decimal32 {
                precision,
                scale,
                values,
                ..
            } => {
                let target = DataType::Decimal32(*precision, *scale);
                if let Some(ParsedDecimal::D32(d)) = parse_json_decimal(value, &target) {
                    values.push(Some(d));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Decimal64 {
                precision,
                scale,
                values,
                ..
            } => {
                let target = DataType::Decimal64(*precision, *scale);
                if let Some(ParsedDecimal::D64(d)) = parse_json_decimal(value, &target) {
                    values.push(Some(d));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Decimal128 {
                precision,
                scale,
                values,
                ..
            } => {
                let target = DataType::Decimal128(*precision, *scale);
                if let Some(ParsedDecimal::D128(d)) = parse_json_decimal(value, &target) {
                    values.push(Some(d));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Decimal256 {
                precision,
                scale,
                values,
                ..
            } => {
                let target = DataType::Decimal256(*precision, *scale);
                if let Some(ParsedDecimal::D256(d)) = parse_json_decimal(value, &target) {
                    values.push(Some(d));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Date32 { values, .. } => {
                if let Value::String(s) = value
                    && let Some(days) = parse_spark_date32(s)
                {
                    values.push(Some(days));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Date64 { values, .. } => {
                if let Value::String(s) = value
                    && let Some(ms) =
                        parse_spark_date32(s).and_then(|d| i64::from(d).checked_mul(86_400_000))
                {
                    values.push(Some(ms));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Timestamp {
                unit, tz, values, ..
            } => {
                let parsed = match value {
                    Value::Number(n) => n
                        .as_i64()
                        .and_then(|secs| secs.checked_mul(1_000_000))
                        .and_then(|micros| micros_to_time_unit(micros, *unit)),
                    Value::String(s) => parse_spark_timestamp(s, *unit, tz.as_deref(), true),
                    _ => None,
                };
                if let Some(ts) = parsed {
                    values.push(Some(ts));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Time32Second { values, .. } => {
                if let Value::String(s) = value
                    && let Some(v) =
                        parse_spark_time(s, TimeUnit::Second).and_then(|x| i32::try_from(x).ok())
                {
                    values.push(Some(v));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Time32Millisecond { values, .. } => {
                if let Value::String(s) = value
                    && let Some(v) = parse_spark_time(s, TimeUnit::Millisecond)
                        .and_then(|x| i32::try_from(x).ok())
                {
                    values.push(Some(v));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Time64Microsecond { values, .. } => {
                if let Value::String(s) = value
                    && let Some(v) = parse_spark_time(s, TimeUnit::Microsecond)
                {
                    values.push(Some(v));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Time64Nanosecond { values, .. } => {
                if let Value::String(s) = value
                    && let Some(v) = parse_spark_time(s, TimeUnit::Nanosecond)
                {
                    values.push(Some(v));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::Utf8 { values, .. }
            | Self::LargeUtf8 { values, .. }
            | Self::Utf8View { values, .. } => {
                let s = match value {
                    Value::String(s) => s.clone(),
                    Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
                    Value::Number(n) => n.to_string(),
                    other => other.to_string(),
                };
                values.push(Some(s));
                Ok(CellOutcome::Clean)
            }
            Self::Binary { values, .. }
            | Self::LargeBinary { values, .. }
            | Self::BinaryView { values, .. } => {
                if let Value::String(s) = value
                    && let Ok(bytes) = BASE64_STANDARD.decode(s.as_bytes())
                {
                    values.push(Some(bytes));
                    Ok(CellOutcome::Clean)
                } else {
                    self.append_null()?;
                    Ok(CellOutcome::ElementFailed)
                }
            }
            Self::List {
                values,
                offsets,
                nulls,
                ..
            } => {
                let Value::Array(items) = value else {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                };
                let checkpoint = values.len();
                let mut any_partial = false;
                for item in items {
                    match values.append_value(item)? {
                        CellOutcome::Clean => {}
                        CellOutcome::PartialStructCorrupt => any_partial = true,
                        CellOutcome::ElementFailed => {
                            values.truncate(checkpoint);
                            self.append_null()?;
                            return Ok(CellOutcome::ElementFailed);
                        }
                    }
                }
                let end = i32::try_from(values.len())
                    .map_err(|_| ArrowError::OffsetOverflowError(values.len()))?;
                offsets.push(end);
                nulls.push(true);
                Ok(if any_partial {
                    CellOutcome::PartialStructCorrupt
                } else {
                    CellOutcome::Clean
                })
            }
            Self::LargeList {
                values,
                offsets,
                nulls,
                ..
            } => {
                let Value::Array(items) = value else {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                };
                let checkpoint = values.len();
                let mut any_partial = false;
                for item in items {
                    match values.append_value(item)? {
                        CellOutcome::Clean => {}
                        CellOutcome::PartialStructCorrupt => any_partial = true,
                        CellOutcome::ElementFailed => {
                            values.truncate(checkpoint);
                            self.append_null()?;
                            return Ok(CellOutcome::ElementFailed);
                        }
                    }
                }
                let end = i64::try_from(values.len())
                    .map_err(|_| ArrowError::OffsetOverflowError(values.len()))?;
                offsets.push(end);
                nulls.push(true);
                Ok(if any_partial {
                    CellOutcome::PartialStructCorrupt
                } else {
                    CellOutcome::Clean
                })
            }
            Self::FixedSizeList {
                size,
                values,
                nulls,
                ..
            } => {
                let Value::Array(items) = value else {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                };
                if items.len() != usize::try_from(*size).unwrap_or(0) {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                }
                let checkpoint = values.len();
                let mut any_partial = false;
                for item in items {
                    match values.append_value(item)? {
                        CellOutcome::Clean => {}
                        CellOutcome::PartialStructCorrupt => any_partial = true,
                        CellOutcome::ElementFailed => {
                            values.truncate(checkpoint);
                            self.append_null()?;
                            return Ok(CellOutcome::ElementFailed);
                        }
                    }
                }
                nulls.push(true);
                Ok(if any_partial {
                    CellOutcome::PartialStructCorrupt
                } else {
                    CellOutcome::Clean
                })
            }
            Self::Struct {
                fields,
                children,
                nulls,
                ..
            } => {
                let Value::Object(map) = value else {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                };
                let mut any_corrupt = false;
                for (field, child) in fields.iter().zip(children.iter_mut()) {
                    let child_val = map.get(field.name()).unwrap_or(&Value::Null);
                    match child.append_value(child_val)? {
                        CellOutcome::Clean => {}
                        CellOutcome::PartialStructCorrupt | CellOutcome::ElementFailed => {
                            any_corrupt = true;
                        }
                    }
                }
                nulls.push(true);
                Ok(if any_corrupt {
                    CellOutcome::PartialStructCorrupt
                } else {
                    CellOutcome::Clean
                })
            }
            Self::Map {
                keys,
                values,
                offsets,
                nulls,
                ..
            } => {
                let Value::Object(map) = value else {
                    self.append_null()?;
                    return Ok(CellOutcome::ElementFailed);
                };
                let checkpoint = keys.len();
                let mut any_partial = false;
                for (k, v) in map {
                    let key_val = Value::String(k.clone());
                    let key_outcome = keys.append_value(&key_val)?;
                    if key_outcome == CellOutcome::ElementFailed {
                        keys.truncate(checkpoint);
                        values.truncate(checkpoint);
                        self.append_null()?;
                        return Ok(CellOutcome::ElementFailed);
                    }
                    match values.append_value(v)? {
                        CellOutcome::Clean => {}
                        CellOutcome::PartialStructCorrupt => any_partial = true,
                        CellOutcome::ElementFailed => {
                            keys.truncate(checkpoint);
                            values.truncate(checkpoint);
                            self.append_null()?;
                            return Ok(CellOutcome::ElementFailed);
                        }
                    }
                }
                let end = i32::try_from(keys.len())
                    .map_err(|_| ArrowError::OffsetOverflowError(keys.len()))?;
                offsets.push(end);
                nulls.push(true);
                Ok(if any_partial {
                    CellOutcome::PartialStructCorrupt
                } else {
                    CellOutcome::Clean
                })
            }
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        let array: ArrayRef = match self {
            Self::Null { len, .. } => Arc::new(NullArray::new(std::mem::take(len))),
            Self::Boolean { values, .. } => Arc::new(BooleanArray::from(std::mem::take(values))),
            Self::Int8 { values, .. } => Arc::new(Int8Array::from(std::mem::take(values))),
            Self::Int16 { values, .. } => Arc::new(Int16Array::from(std::mem::take(values))),
            Self::Int32 { values, .. } => Arc::new(Int32Array::from(std::mem::take(values))),
            Self::Int64 { values, .. } => Arc::new(Int64Array::from(std::mem::take(values))),
            Self::UInt8 { values, .. } => Arc::new(UInt8Array::from(std::mem::take(values))),
            Self::UInt16 { values, .. } => Arc::new(UInt16Array::from(std::mem::take(values))),
            Self::UInt32 { values, .. } => Arc::new(UInt32Array::from(std::mem::take(values))),
            Self::UInt64 { values, .. } => Arc::new(UInt64Array::from(std::mem::take(values))),
            Self::Float16 { values, .. } => Arc::new(Float16Array::from(std::mem::take(values))),
            Self::Float32 { values, .. } => Arc::new(Float32Array::from(std::mem::take(values))),
            Self::Float64 { values, .. } => Arc::new(Float64Array::from(std::mem::take(values))),
            Self::Decimal32 {
                precision,
                scale,
                values,
                ..
            } => Arc::new(
                Decimal32Array::from(std::mem::take(values))
                    .with_precision_and_scale(*precision, *scale)?,
            ),
            Self::Decimal64 {
                precision,
                scale,
                values,
                ..
            } => Arc::new(
                Decimal64Array::from(std::mem::take(values))
                    .with_precision_and_scale(*precision, *scale)?,
            ),
            Self::Decimal128 {
                precision,
                scale,
                values,
                ..
            } => Arc::new(
                Decimal128Array::from(std::mem::take(values))
                    .with_precision_and_scale(*precision, *scale)?,
            ),
            Self::Decimal256 {
                precision,
                scale,
                values,
                ..
            } => Arc::new(
                Decimal256Array::from(std::mem::take(values))
                    .with_precision_and_scale(*precision, *scale)?,
            ),
            Self::Date32 { values, .. } => Arc::new(Date32Array::from(std::mem::take(values))),
            Self::Date64 { values, .. } => Arc::new(Date64Array::from(std::mem::take(values))),
            Self::Timestamp {
                unit, tz, values, ..
            } => {
                let values = std::mem::take(values);
                match unit {
                    TimeUnit::Second => {
                        Arc::new(TimestampSecondArray::from(values).with_timezone_opt(tz.clone()))
                    }
                    TimeUnit::Millisecond => Arc::new(
                        TimestampMillisecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                    TimeUnit::Microsecond => Arc::new(
                        TimestampMicrosecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                    TimeUnit::Nanosecond => Arc::new(
                        TimestampNanosecondArray::from(values).with_timezone_opt(tz.clone()),
                    ),
                }
            }
            Self::Time32Second { values, .. } => {
                Arc::new(Time32SecondArray::from(std::mem::take(values)))
            }
            Self::Time32Millisecond { values, .. } => {
                Arc::new(Time32MillisecondArray::from(std::mem::take(values)))
            }
            Self::Time64Microsecond { values, .. } => {
                Arc::new(Time64MicrosecondArray::from(std::mem::take(values)))
            }
            Self::Time64Nanosecond { values, .. } => {
                Arc::new(Time64NanosecondArray::from(std::mem::take(values)))
            }
            Self::Utf8 { values, .. } => Arc::new(StringArray::from(std::mem::take(values))),
            Self::LargeUtf8 { values, .. } => {
                Arc::new(LargeStringArray::from(std::mem::take(values)))
            }
            Self::Utf8View { values, .. } => {
                Arc::new(StringViewArray::from(std::mem::take(values)))
            }
            Self::Binary { values, .. } => {
                let items = std::mem::take(values);
                Arc::new(BinaryArray::from_iter(items.iter().map(|v| v.as_deref())))
            }
            Self::LargeBinary { values, .. } => {
                let items = std::mem::take(values);
                Arc::new(LargeBinaryArray::from_iter(
                    items.iter().map(|v| v.as_deref()),
                ))
            }
            Self::BinaryView { values, .. } => {
                let items = std::mem::take(values);
                Arc::new(BinaryViewArray::from_iter(
                    items.iter().map(|v| v.as_deref()),
                ))
            }
            Self::List {
                item_field,
                values,
                offsets,
                nulls,
                ..
            } => {
                let offsets =
                    OffsetBuffer::new(ScalarBuffer::from(std::mem::replace(offsets, vec![0])));
                let nulls = NullBuffer::from(std::mem::take(nulls));
                let child = values.finish()?;
                Arc::new(ListArray::try_new(
                    Arc::clone(item_field),
                    offsets,
                    child,
                    Some(nulls),
                )?)
            }
            Self::LargeList {
                item_field,
                values,
                offsets,
                nulls,
                ..
            } => {
                let offsets =
                    OffsetBuffer::new(ScalarBuffer::from(std::mem::replace(offsets, vec![0])));
                let nulls = NullBuffer::from(std::mem::take(nulls));
                let child = values.finish()?;
                Arc::new(LargeListArray::try_new(
                    Arc::clone(item_field),
                    offsets,
                    child,
                    Some(nulls),
                )?)
            }
            Self::FixedSizeList {
                item_field,
                size,
                values,
                nulls,
                ..
            } => {
                let nulls = NullBuffer::from(std::mem::take(nulls));
                let child = values.finish()?;
                Arc::new(FixedSizeListArray::try_new(
                    Arc::clone(item_field),
                    *size,
                    child,
                    Some(nulls),
                )?)
            }
            Self::Struct {
                fields,
                children,
                nulls,
                ..
            } => {
                let child_arrays = children
                    .iter_mut()
                    .map(JsonColumnBuilder::finish)
                    .collect::<Result<Vec<_>, ArrowError>>()?;
                let nulls = NullBuffer::from(std::mem::take(nulls));
                Arc::new(StructArray::try_new(
                    fields.clone(),
                    child_arrays,
                    Some(nulls),
                )?)
            }
            Self::Map {
                entries_field,
                keys_sorted,
                keys,
                values,
                offsets,
                nulls,
                ..
            } => {
                let DataType::Struct(kv_fields) = entries_field.data_type() else {
                    return Err(ArrowError::JsonError(
                        "invalid map entries type".to_string(),
                    ));
                };
                let keys_arr = keys.finish()?;
                let values_arr = values.finish()?;
                let entries =
                    StructArray::try_new(kv_fields.clone(), vec![keys_arr, values_arr], None)?;
                let offsets =
                    OffsetBuffer::new(ScalarBuffer::from(std::mem::replace(offsets, vec![0])));
                let nulls = NullBuffer::from(std::mem::take(nulls));
                Arc::new(MapArray::try_new(
                    Arc::clone(entries_field),
                    offsets,
                    entries,
                    Some(nulls),
                    *keys_sorted,
                )?)
            }
        };
        Ok(array)
    }
}

fn parse_spark_json_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => match s.as_str() {
            "NaN" => Some(f64::NAN),
            "Infinity" | "+Infinity" | "INF" | "+INF" => Some(f64::INFINITY),
            "-Infinity" | "-INF" => Some(f64::NEG_INFINITY),
            _ => None,
        },
        _ => None,
    }
}

fn parse_json_decimal(value: &Value, target: &DataType) -> Option<ParsedDecimal> {
    match value {
        Value::Number(n) => parse_decimal_unscaled(&n.to_string(), target),
        Value::String(s) => parse_decimal_unscaled(s, target),
        _ => None,
    }
}

pub struct PermissiveJsonDecoder {
    output_schema: SchemaRef,
    mode: ParseMode,
    batch_size: usize,
    output_slots: Vec<JsonOutputSlot>,
    data_fields: Vec<(String, usize)>,
    data_builders: Vec<JsonColumnBuilder>,
    corrupt_builder: Option<StringBuilder>,
    rows: usize,
    bom: BomState,
    pending_line: Vec<u8>,
}

impl std::fmt::Debug for PermissiveJsonDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermissiveJsonDecoder")
            .field("output_schema", &self.output_schema)
            .field("mode", &self.mode)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl PermissiveJsonDecoder {
    pub fn try_new(options: PermissiveJsonOptions) -> Result<Self, ArrowError> {
        let PermissiveJsonOptions {
            schema,
            projection,
            mode,
            column_name_of_corrupt_record,
            skip_bom,
            batch_size,
        } = options;
        let output_schema = Arc::new(schema.project(&projection)?);
        let corrupt_idx = corrupt_record_column_index(&schema, &column_name_of_corrupt_record);

        let mut output_slots = Vec::with_capacity(projection.len());
        let mut data_fields = Vec::new();
        let mut data_builders = Vec::new();
        let mut has_corrupt_output = false;

        for &file_idx in &projection {
            if Some(file_idx) == corrupt_idx {
                output_slots.push(JsonOutputSlot::Corrupt);
                has_corrupt_output = true;
            } else {
                let field = schema.field(file_idx);
                let slot = data_builders.len();
                data_fields.push((field.name().clone(), slot));
                data_builders.push(JsonColumnBuilder::from_field(field)?);
                output_slots.push(JsonOutputSlot::Data(slot));
            }
        }

        Ok(Self {
            output_schema,
            mode,
            batch_size,
            output_slots,
            data_fields,
            data_builders,
            corrupt_builder: has_corrupt_output.then(StringBuilder::new),
            rows: 0,
            bom: if skip_bom {
                BomState::Pending { matched: 0 }
            } else {
                BomState::Done
            },
            pending_line: Vec::new(),
        })
    }

    fn process_raw_line(&mut self, raw: &[u8]) -> Result<(), ArrowError> {
        let line = repair_lossy_utf8(raw);
        if line.trim_matches(|c: char| c <= ' ').is_empty() {
            return Ok(());
        }

        let prev_rows = self.rows;
        match serde_json::from_str::<Value>(line.as_ref()) {
            Ok(Value::Object(map)) => {
                let mut row_corrupt = false;
                for (name, slot) in &self.data_fields {
                    let value = map.get(name).unwrap_or(&Value::Null);
                    match self.data_builders[*slot].append_value(value) {
                        Ok(CellOutcome::Clean) => {}
                        Ok(CellOutcome::PartialStructCorrupt | CellOutcome::ElementFailed) => {
                            if self.mode == ParseMode::FailFast {
                                rollback_builders(&mut self.data_builders, prev_rows);
                                return Err(ArrowError::JsonError(format!(
                                    "Malformed JSON field `{name}` in record: {}",
                                    line.as_ref()
                                )));
                            }
                            row_corrupt = true;
                        }
                        Err(e) => {
                            rollback_builders(&mut self.data_builders, prev_rows);
                            return Err(e);
                        }
                    }
                }

                if self.mode == ParseMode::DropMalformed && row_corrupt {
                    rollback_builders(&mut self.data_builders, prev_rows);
                    return Ok(());
                }

                if let Some(corrupt_builder) = &mut self.corrupt_builder {
                    if row_corrupt {
                        corrupt_builder.append_value(line.as_ref());
                    } else {
                        corrupt_builder.append_null();
                    }
                }
                self.rows += 1;
                Ok(())
            }
            non_object => {
                let reason = match non_object {
                    Ok(other) => format!("expected JSON object, got {other}"),
                    Err(err) => err.to_string(),
                };
                match self.mode {
                    ParseMode::FailFast => Err(ArrowError::JsonError(format!(
                        "Malformed JSON record ({reason}): {}",
                        line.as_ref()
                    ))),
                    ParseMode::DropMalformed => Ok(()),
                    ParseMode::Permissive => {
                        for (_, slot) in &self.data_fields {
                            if let Err(e) = self.data_builders[*slot].append_null() {
                                rollback_builders(&mut self.data_builders, prev_rows);
                                return Err(e);
                            }
                        }
                        if let Some(corrupt_builder) = &mut self.corrupt_builder {
                            corrupt_builder.append_value(line.as_ref());
                        }
                        self.rows += 1;
                        Ok(())
                    }
                }
            }
        }
    }
}

fn rollback_builders(builders: &mut [JsonColumnBuilder], prev_rows: usize) {
    for builder in builders {
        builder.truncate(prev_rows);
    }
}

impl Decoder for PermissiveJsonDecoder {
    fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        if buf.is_empty() {
            if let Some(leftover) = self.bom.finish() {
                self.pending_line.extend_from_slice(leftover);
            }
            if !self.pending_line.is_empty() {
                let line = std::mem::take(&mut self.pending_line);
                self.process_raw_line(&line)?;
            }
            return Ok(0);
        }

        let Some((replayed, mut pos)) = self.bom.consume(buf) else {
            return Ok(buf.len());
        };
        if let Some(bytes) = replayed {
            self.pending_line.extend_from_slice(bytes);
        }

        while pos < buf.len() {
            if self.rows == self.batch_size {
                break;
            }
            match memchr::memchr2(b'\n', b'\r', &buf[pos..]) {
                Some(end) => {
                    if self.pending_line.is_empty() {
                        self.process_raw_line(&buf[pos..pos + end])?;
                    } else {
                        self.pending_line.extend_from_slice(&buf[pos..pos + end]);
                        let line = std::mem::take(&mut self.pending_line);
                        self.process_raw_line(&line)?;
                        self.pending_line = line;
                        self.pending_line.clear();
                    }
                    pos += end + 1;
                }
                None => {
                    self.pending_line.extend_from_slice(&buf[pos..]);
                    pos = buf.len();
                }
            }
        }
        Ok(pos)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        if self.rows == 0 {
            return Ok(None);
        }
        let rows = std::mem::take(&mut self.rows);
        let mut data_arrays = self
            .data_builders
            .iter_mut()
            .map(JsonColumnBuilder::finish)
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let mut corrupt_array: Option<ArrayRef> = self
            .corrupt_builder
            .as_mut()
            .map(|b| Arc::new(b.finish()) as ArrayRef);

        let placeholder = Arc::new(NullArray::new(0)) as ArrayRef;
        let mut columns = Vec::with_capacity(self.output_slots.len());
        for slot in &self.output_slots {
            match slot {
                JsonOutputSlot::Corrupt => {
                    if let Some(arr) = corrupt_array.take() {
                        columns.push(arr);
                    }
                }
                JsonOutputSlot::Data(idx) => {
                    columns.push(std::mem::replace(
                        &mut data_arrays[*idx],
                        placeholder.clone(),
                    ));
                }
            }
        }

        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            columns,
            &RecordBatchOptions::new()
                .with_match_field_names(true)
                .with_row_count(Some(rows)),
        )?;
        Ok(Some(batch))
    }

    fn can_flush_early(&self) -> bool {
        self.rows == self.batch_size
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, Int32Array, ListArray, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};

    use super::*;

    fn run_json_decoder(
        options: PermissiveJsonOptions,
        input: &[u8],
        chunk: usize,
    ) -> Result<Vec<RecordBatch>, ArrowError> {
        let mut decoder = PermissiveJsonDecoder::try_new(options)?;
        let mut batches = Vec::new();
        for piece in input.chunks(chunk) {
            let mut slice = piece;
            while !slice.is_empty() {
                let consumed = decoder.decode(slice)?;
                slice = &slice[consumed..];
                if consumed == 0 || decoder.can_flush_early() {
                    batches.extend(decoder.flush()?);
                }
                assert!(consumed != 0 || slice.is_empty(), "decoder stalled");
            }
        }
        assert_eq!(decoder.decode(&[])?, 0);
        batches.extend(decoder.flush()?);
        Ok(batches)
    }

    #[test]
    fn test_permissive_json_decoder_nested_and_chunking() -> Result<(), ArrowError> {
        let input = concat!(
            "\u{feff}{\"id\": 1, \"s\": {\"a\": 10, \"b\": \"ok\"}, \"arr\": [1, 2]}\n",
            "   \n",
            "{\"id\": 2, \"s\": {\"a\": \"bad\", \"b\": \"kept\"}, \"arr\": [1, \"bad\"]}\r\n",
            "not json  \n",
            "null\n",
            "123",
        )
        .as_bytes()
        .to_vec();

        let s_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("_corrupt_record", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
            Field::new("s", DataType::Struct(s_fields), true),
            Field::new(
                "arr",
                DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
                true,
            ),
        ]));

        for chunk in [1, 2, 3, 7, 64] {
            for batch_size in [1, 2, 16] {
                let batches = run_json_decoder(
                    PermissiveJsonOptions {
                        schema: Arc::clone(&schema),
                        projection: vec![0, 1, 2, 3],
                        mode: ParseMode::Permissive,
                        column_name_of_corrupt_record: "_corrupt_record".to_string(),
                        skip_bom: true,
                        batch_size,
                    },
                    &input,
                    chunk,
                )?;
                let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
                let corrupt = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::JsonError("expected string".to_string()))?;
                let id = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| ArrowError::JsonError("expected i32".to_string()))?;
                let s = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| ArrowError::JsonError("expected struct".to_string()))?;
                let arr = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| ArrowError::JsonError("expected list".to_string()))?;

                assert_eq!(
                    corrupt.iter().collect::<Vec<_>>(),
                    vec![
                        None,
                        Some(
                            "{\"id\": 2, \"s\": {\"a\": \"bad\", \"b\": \"kept\"}, \"arr\": [1, \"bad\"]}"
                        ),
                        Some("not json  "),
                        Some("null"),
                        Some("123"),
                    ]
                );
                assert_eq!(
                    id.iter().collect::<Vec<_>>(),
                    vec![Some(1), Some(2), None, None, None,]
                );
                // Struct preserves `b="kept"` while nulling `a`.
                assert!(!s.is_null(1));
                let s_b = s
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ArrowError::JsonError("expected string".to_string()))?;
                assert_eq!(s_b.value(1), "kept");
                // Whole List is rolled back to NULL when one item fails.
                assert!(!arr.is_null(0));
                assert!(arr.is_null(1));
            }
        }
        Ok(())
    }

    #[test]
    fn test_permissive_json_decoder_non_nullable_inner_rejects_null() -> Result<(), ArrowError> {
        let item_field = Arc::new(Field::new("item", DataType::Float64, false));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(item_field),
            true,
        )]));
        let result = run_json_decoder(
            PermissiveJsonOptions {
                schema,
                projection: vec![0],
                mode: ParseMode::Permissive,
                column_name_of_corrupt_record: "_corrupt_record".to_string(),
                skip_bom: true,
                batch_size: 16,
            },
            b"{\"values\": [1.0, null]}\n",
            8,
        );
        assert!(result.is_err());
        Ok(())
    }
}
