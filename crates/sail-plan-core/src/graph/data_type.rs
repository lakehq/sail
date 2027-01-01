// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{AttributeId, DataTypeId, SymbolId};
use crate::graph::metadata::Metadata;

/// Temporal unit for timestamp, time, and duration data types.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum TimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Time zone policy for timestamp types.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum TimestampZone {
    None,
    Local,
    Named(SymbolId),
}

/// Interval unit matching Arrow and Spark interval semantics.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum IntervalUnit {
    YearMonth,
    DayTime,
    MonthDayNanosecond,
}

/// Union storage layout.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum UnionMode {
    Sparse,
    Dense,
}

/// Field entry inside a `Union` type.
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct UnionField {
    pub tag: i8,
    pub field: Field,
}

/// Logical data type paired with its Arrow storage layout.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum DataType {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    Decimal128 {
        precision: u8,
        scale: i8,
    },
    Decimal256 {
        precision: u8,
        scale: i8,
    },
    Utf8,
    LargeUtf8,
    Utf8View,
    Binary,
    LargeBinary,
    BinaryView,
    FixedSizeBinary {
        size: i32,
    },
    Date32,
    Date64,
    Time32 {
        unit: TimeUnit,
    },
    Time64 {
        unit: TimeUnit,
    },
    Timestamp {
        unit: TimeUnit,
        zone: TimestampZone,
    },
    Duration {
        unit: TimeUnit,
    },
    Interval {
        unit: IntervalUnit,
    },
    List {
        item: Field,
    },
    LargeList {
        item: Field,
    },
    FixedSizeList {
        item: Field,
        length: i32,
    },
    Struct {
        fields: Vec<Field>,
    },
    Map {
        entry_name: SymbolId,
        key: Field,
        value: Field,
        keys_sorted: bool,
    },
    Union {
        fields: Vec<UnionField>,
        mode: UnionMode,
    },
    Dictionary {
        key: DataTypeId,
        value: DataTypeId,
    },
    RunEndEncoded {
        run_ends: Field,
        values: Field,
    },
}

impl DataType {
    #[cfg(not(lean))]
    pub fn as_decimal128(&self) -> Option<(u8, i8)> {
        match self {
            Self::Decimal128 { precision, scale } => Some((*precision, *scale)),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn as_decimal256(&self) -> Option<(u8, i8)> {
        match self {
            Self::Decimal256 { precision, scale } => Some((*precision, *scale)),
            _ => None,
        }
    }

    pub fn as_timestamp(&self) -> Option<(TimeUnit, TimestampZone)> {
        match self {
            Self::Timestamp { unit, zone } => Some((*unit, *zone)),
            _ => None,
        }
    }

    pub fn as_list_item(&self) -> Option<&Field> {
        match self {
            Self::List { item } => Some(item),
            _ => None,
        }
    }

    pub fn as_large_list_item(&self) -> Option<&Field> {
        match self {
            Self::LargeList { item } => Some(item),
            _ => None,
        }
    }

    pub fn as_fixed_size_list(&self) -> Option<(&Field, i32)> {
        match self {
            Self::FixedSizeList { item, length } => Some((item, *length)),
            _ => None,
        }
    }

    pub fn as_struct_fields(&self) -> Option<&[Field]> {
        match self {
            Self::Struct { fields } => Some(fields.as_slice()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<(SymbolId, &Field, &Field, bool)> {
        match self {
            Self::Map {
                entry_name,
                key,
                value,
                keys_sorted,
            } => Some((*entry_name, key, value, *keys_sorted)),
            _ => None,
        }
    }

    #[cfg(not(lean))]
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn is_string(&self) -> bool {
        matches!(self, Self::Utf8 | Self::LargeUtf8 | Self::Utf8View)
    }

    #[cfg(not(lean))]
    pub fn is_binary(&self) -> bool {
        matches!(self, Self::Binary | Self::LargeBinary | Self::BinaryView)
    }

    pub fn is_date(&self) -> bool {
        matches!(self, Self::Date32 | Self::Date64)
    }
}

/// Named field describing one column or nested struct member.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct Field {
    pub name: SymbolId,
    pub data_type: DataTypeId,
    pub nullable: bool,
    pub metadata: Metadata,
}

impl Field {
    pub fn new(name: SymbolId, data_type: DataTypeId, nullable: bool) -> Self {
        Self {
            name,
            data_type,
            nullable,
            metadata: Metadata::empty(),
        }
    }

    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

/// Ordered list of fields and schema-level metadata without column bindings.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct Schema {
    pub fields: Vec<Field>,
    pub metadata: Metadata,
}

impl Schema {
    pub fn new(fields: Vec<Field>) -> Self {
        Self {
            fields,
            metadata: Metadata::empty(),
        }
    }

    #[cfg(not(lean))]
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

/// Single bound column in a relation schema.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct Attribute {
    pub id: AttributeId,
    pub field: Field,
}

/// Ordered list of bound attributes for a relation along with relation-level metadata.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct RelationSchema {
    pub attributes: Vec<Attribute>,
    pub metadata: Metadata,
}

impl RelationSchema {
    pub fn new(attributes: Vec<Attribute>) -> Self {
        Self {
            attributes,
            metadata: Metadata::empty(),
        }
    }

    #[cfg(not(lean))]
    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Removes binding identities to yield a plain `Schema` with the same field order and metadata.
    pub fn to_schema(&self) -> Schema {
        let mut fields = Vec::with_capacity(self.attributes.len());
        for attribute in &self.attributes {
            fields.push(attribute.field.clone());
        }
        Schema {
            fields,
            metadata: self.metadata.clone(),
        }
    }

    pub fn find_position(&self, id: AttributeId) -> Option<u32> {
        for (i, attribute) in self.attributes.iter().enumerate() {
            if attribute.id == id {
                return Some(i as u32);
            }
        }
        None
    }

    pub fn find_attribute(&self, id: AttributeId) -> Option<&Attribute> {
        let position = self.find_position(id)?;
        self.attributes.get(position as usize)
    }
}
