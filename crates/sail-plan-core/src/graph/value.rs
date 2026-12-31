// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::id::{DataTypeId, SymbolId, ValueId};
use crate::graph::origin::Origin;

/// Value stored in `ValueStore`. Floating-point values keep their exact IEEE bit pattern.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Value {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float16Bits(u16),
    Float32Bits(u32),
    Float64Bits(u64),
    Decimal128(i128),
    Decimal256(Vec<u8>),
    Utf8(SymbolId),
    Binary(Vec<u8>),
    Date32(i32),
    Date64(i64),
    Time32(i32),
    Time64(i64),
    Timestamp {
        value: i64,
        display: Option<SymbolId>,
    },
    Duration(i64),
    IntervalYearMonth(i32),
    IntervalDayTime {
        days: i32,
        milliseconds: i32,
    },
    IntervalMonthDayNano {
        months: i32,
        days: i32,
        nanoseconds: i64,
    },
    List(Vec<Option<ValueId>>),
    Struct(Vec<Option<ValueId>>),
    Map {
        keys: Vec<Option<ValueId>>,
        values: Vec<Option<ValueId>>,
    },
}

/// Typed literal value distinguishing a typed null (`value: None`) from an omitted argument.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TypedValue {
    pub data_type: DataTypeId,
    pub value: Option<ValueId>,
}

/// Arena storing literal values with child values placed before parents.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ValueStore {
    values: Vec<Value>,
}

impl ValueStore {
    pub fn new() -> Self {
        Self { values: Vec::new() }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn add(&mut self, value: Value) -> PlanResult<ValueId> {
        let next = self.values.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.values.push(value);
        Ok(ValueId(next as u32))
    }

    pub fn get(&self, id: ValueId) -> Option<&Value> {
        self.values.get(id.0 as usize)
    }

    pub fn contains(&self, id: ValueId) -> bool {
        (id.0 as usize) < self.values.len()
    }
}

impl Default for ValueStore {
    fn default() -> Self {
        Self::new()
    }
}
