// SPDX-License-Identifier: Apache-2.0

mod command;
mod expression;
mod relation;

use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, Schema, TimestampZone, UnionField,
};
use crate::graph::id::{AttributeId, SymbolId, ValueId};
use crate::graph::metadata::Metadata;
use crate::graph::resources::{FunctionDefinition, SnapshotDefinition, SourceDefinition};
use crate::graph::value::{TypedValue, Value};
use crate::graph::{PlanGraph, PlanRoot};

impl PlanGraph {
    /// Checks storage invariants: root, representation bounds, checked indices, and strict topological rank.
    pub fn is_valid_storage(&self) -> bool {
        let limit = u32::MAX as usize;
        if self.data_types.len() > limit
            || self.values.len() > limit
            || self.expressions.len() > limit
            || self.relations.len() > limit
            || self.commands.len() > limit
        {
            return false;
        }
        if !self.is_valid_root() {
            return false;
        }
        self.are_all_data_types_valid()
            && self.are_all_values_valid()
            && self.are_all_sources_valid()
            && self.are_all_snapshots_valid()
            && self.are_all_functions_valid()
            && self.are_all_expressions_valid()
            && self.are_all_relations_valid()
            && self.are_all_commands_valid()
    }

    pub fn is_valid_metadata(&self, metadata: &Metadata) -> bool {
        for entry in &metadata.entries {
            if !self.symbols.contains(entry.key) || !self.symbols.contains(entry.value) {
                return false;
            }
        }
        true
    }

    pub fn is_valid_field(&self, field: &Field, max_type_rank: usize) -> bool {
        self.symbols.contains(field.name)
            && (field.data_type.0 as usize) < max_type_rank
            && self.is_valid_metadata(&field.metadata)
    }

    pub fn is_valid_schema(&self, schema: &Schema) -> bool {
        self.is_valid_metadata(&schema.metadata)
            && self.are_fields_valid(schema.fields.as_slice(), self.data_types.len())
    }

    pub fn is_valid_relation_schema(&self, schema: &RelationSchema) -> bool {
        if !self.is_valid_metadata(&schema.metadata) {
            return false;
        }
        let attributes = schema.attributes.as_slice();
        for (i, attribute) in attributes.iter().enumerate() {
            if !self.is_valid_field(&attribute.field, self.data_types.len())
                || !Self::is_attribute_id_unique_after(attributes, i + 1, attribute.id)
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_data_type_edges_valid(&self, data_type: &DataType, max_rank: usize) -> bool {
        match data_type {
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
            | DataType::Decimal256 { .. }
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary { .. }
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32 { .. }
            | DataType::Time64 { .. }
            | DataType::Duration { .. }
            | DataType::Interval { .. } => true,
            DataType::Timestamp { zone, .. } => match zone {
                TimestampZone::None | TimestampZone::Local => true,
                TimestampZone::Named(symbol) => self.symbols.contains(*symbol),
            },
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => self.is_valid_field(item, max_rank),
            DataType::Struct { fields } => self.are_fields_valid(fields.as_slice(), max_rank),
            DataType::Map {
                entry_name,
                key,
                value,
                ..
            } => {
                self.symbols.contains(*entry_name)
                    && self.is_valid_field(key, max_rank)
                    && self.is_valid_field(value, max_rank)
            }
            DataType::Union { fields, .. } => {
                self.are_union_fields_valid(fields.as_slice(), max_rank)
            }
            DataType::Dictionary { key, value } => {
                (key.0 as usize) < max_rank && (value.0 as usize) < max_rank
            }
            DataType::RunEndEncoded { run_ends, values } => {
                self.is_valid_field(run_ends, max_rank) && self.is_valid_field(values, max_rank)
            }
        }
    }

    pub(crate) fn are_value_edges_valid(&self, value: &Value, max_rank: usize) -> bool {
        match value {
            Value::Boolean(_)
            | Value::Int8(_)
            | Value::Int16(_)
            | Value::Int32(_)
            | Value::Int64(_)
            | Value::UInt8(_)
            | Value::UInt16(_)
            | Value::UInt32(_)
            | Value::UInt64(_)
            | Value::Float16Bits(_)
            | Value::Float32Bits(_)
            | Value::Float64Bits(_)
            | Value::Decimal128(_)
            | Value::Decimal256(_)
            | Value::Binary(_)
            | Value::Date32(_)
            | Value::Date64(_)
            | Value::Time32(_)
            | Value::Time64(_)
            | Value::Duration(_)
            | Value::IntervalYearMonth(_)
            | Value::IntervalDayTime { .. }
            | Value::IntervalMonthDayNano { .. } => true,
            Value::Timestamp { display, .. } => match display {
                Some(symbol) => self.symbols.contains(*symbol),
                None => true,
            },
            Value::Utf8(symbol) => self.symbols.contains(*symbol),
            Value::List(items) | Value::Struct(items) => {
                self.are_value_children_valid(items.as_slice(), max_rank)
            }
            Value::Map { keys, values } => {
                keys.len() == values.len()
                    && self.are_value_children_valid(keys.as_slice(), max_rank)
                    && self.are_value_children_valid(values.as_slice(), max_rank)
            }
        }
    }

    pub(crate) fn is_valid_typed_value(&self, typed_value: &TypedValue) -> bool {
        let type_valid = (typed_value.data_type.0 as usize) < self.data_types.len();
        let value_valid = match typed_value.value {
            Some(value_id) => self.values.contains(value_id),
            None => true,
        };
        type_valid && value_valid
    }

    pub(crate) fn are_symbols_valid(&self, symbols: &[SymbolId]) -> bool {
        for &symbol in symbols {
            if !self.symbols.contains(symbol) {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_optional_symbols_valid(&self, symbols: &[Option<SymbolId>]) -> bool {
        for &symbol in symbols {
            if let Some(symbol) = symbol
                && !self.symbols.contains(symbol)
            {
                return false;
            }
        }
        true
    }

    fn are_fields_valid(&self, fields: &[Field], max_type_rank: usize) -> bool {
        for field in fields {
            if !self.is_valid_field(field, max_type_rank) {
                return false;
            }
        }
        true
    }

    fn are_union_fields_valid(&self, fields: &[UnionField], max_type_rank: usize) -> bool {
        for union_field in fields {
            if !self.is_valid_field(&union_field.field, max_type_rank) {
                return false;
            }
        }
        true
    }

    fn is_attribute_id_unique_after(
        attributes: &[Attribute],
        start: usize,
        target: AttributeId,
    ) -> bool {
        for attribute in &attributes[start..] {
            if attribute.id == target {
                return false;
            }
        }
        true
    }

    fn are_value_children_valid(&self, items: &[Option<ValueId>], max_rank: usize) -> bool {
        for &item in items {
            if let Some(child) = item
                && (child.0 as usize) >= max_rank
            {
                return false;
            }
        }
        true
    }

    fn are_all_data_types_valid(&self) -> bool {
        for (i, data_type) in self.data_types.iter().enumerate() {
            if !self.are_data_type_edges_valid(data_type, i) {
                return false;
            }
        }
        true
    }

    fn are_all_values_valid(&self) -> bool {
        for i in 0..self.values.len() {
            let Some(value) = self.values.get(ValueId(i as u32)) else {
                return false;
            };
            if !self.are_value_edges_valid(value, i) {
                return false;
            }
        }
        true
    }

    fn is_valid_source_definition(&self, source: &SourceDefinition) -> bool {
        self.symbols.contains(source.key.format)
            && self.symbols.contains(source.key.identifier)
            && self.is_valid_schema(&source.schema)
    }

    fn are_all_sources_valid(&self) -> bool {
        for source in &self.resources.sources {
            if !self.is_valid_source_definition(source) {
                return false;
            }
        }
        true
    }

    fn is_valid_snapshot_definition(&self, snapshot: &SnapshotDefinition) -> bool {
        self.resources.source(snapshot.source).is_some()
            && self.symbols.contains(snapshot.key.version)
    }

    fn are_all_snapshots_valid(&self) -> bool {
        for snapshot in &self.resources.snapshots {
            if !self.is_valid_snapshot_definition(snapshot) {
                return false;
            }
        }
        true
    }

    fn is_valid_function_definition(&self, function: &FunctionDefinition) -> bool {
        self.symbols.contains(function.key.name) && self.symbols.contains(function.primitive.name)
    }

    fn are_all_functions_valid(&self) -> bool {
        for function in &self.resources.functions {
            if !self.is_valid_function_definition(function) {
                return false;
            }
        }
        true
    }

    fn is_valid_root(&self) -> bool {
        match self.root {
            PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < self.relations.len(),
            PlanRoot::Command(command_id) => (command_id.0 as usize) < self.commands.len(),
        }
    }
}
