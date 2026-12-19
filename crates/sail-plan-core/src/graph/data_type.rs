// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{AttributeId, DataTypeId, SymbolId};
use crate::graph::metadata::Metadata;

/// Temporal unit for timestamp, time, and duration data types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Time zone policy for timestamp types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampZone {
    None,
    Local,
    Named(SymbolId),
}

/// Interval unit matching Arrow and Spark interval semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalUnit {
    YearMonth,
    DayTime,
    MonthDayNano,
}

/// Union storage layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnionMode {
    Sparse,
    Dense,
}

/// Field entry inside a `Union` type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionField {
    pub tag: i8,
    pub field: Field,
}

/// Logical data type paired with its Arrow storage layout.
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// Named field describing one column or nested struct member.
#[derive(Debug, Clone, PartialEq, Eq)]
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
#[derive(Debug, Clone, PartialEq, Eq)]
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

    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }
}

/// Single bound column in a relation schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribute {
    pub id: AttributeId,
    pub field: Field,
}

/// Ordered list of bound attributes for a relation along with relation-level metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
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

    pub fn with_metadata(mut self, metadata: Metadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Removes binding identities to yield a plain `Schema` with the same field order and metadata.
    pub fn to_schema(&self) -> Schema {
        let mut fields = Vec::with_capacity(self.attributes.len());
        let mut idx: usize = 0;
        while idx < self.attributes.len() {
            fields.push(self.attributes[idx].field.clone());
            idx += 1;
        }
        Schema {
            fields,
            metadata: self.metadata.clone(),
        }
    }

    pub fn position_of(&self, id: AttributeId) -> Option<u32> {
        let mut idx: usize = 0;
        let mut found: Option<u32> = None;
        while idx < self.attributes.len() && found.is_none() {
            if self.attributes[idx].id == id {
                found = Some(idx as u32);
            }
            idx += 1;
        }
        found
    }

    pub fn attribute(&self, id: AttributeId) -> Option<&Attribute> {
        let pos = self.position_of(id)?;
        let idx = pos as usize;
        if idx < self.attributes.len() {
            Some(&self.attributes[idx])
        } else {
            None
        }
    }
}
