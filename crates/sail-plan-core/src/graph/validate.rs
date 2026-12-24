// SPDX-License-Identifier: Apache-2.0

use crate::graph::command::{Command, CommandKind};
use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, Schema, TimestampZone, UnionField,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, ColumnReference, Expression, ExpressionKind, SelectItem,
};
use crate::graph::id::{AttributeId, ExpressionId, SymbolId, ValueId};
use crate::graph::metadata::Metadata;
use crate::graph::relation::{
    ExchangeDistribution, PushedFilter, Relation, RelationKind, SnapshotSelector, SourceOption,
    SourceSyntax,
};
use crate::graph::resources::{FunctionDefinition, SnapshotDefinition, SourceDefinition};
use crate::graph::value::Value;
use crate::graph::{PlanGraph, PlanRoot};

impl PlanGraph {
    /// Checks storage invariants: root, arena sizes, checked indices, and strict topological rank.
    pub fn is_valid_storage(&self) -> bool {
        let limit = self.context.planning.max_graph_nodes as usize;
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
            | Value::Binary(_)
            | Value::Date32(_)
            | Value::Date64(_)
            | Value::Timestamp(_)
            | Value::Duration(_) => true,
            Value::Utf8(symbol) => self.symbols.contains(*symbol),
            Value::List(items) | Value::Struct(items) => {
                self.are_value_children_valid(items.as_slice(), max_rank)
            }
        }
    }

    pub(crate) fn are_expression_edges_valid(
        &self,
        expression: &Expression,
        max_expression_rank: usize,
    ) -> bool {
        if let Deferred::Ready(field) = &expression.field
            && !self.is_valid_field(field, self.data_types.len())
        {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let type_valid = (typed_value.data_type.0 as usize) < self.data_types.len();
                let value_valid = match typed_value.value {
                    Some(value_id) => self.values.contains(value_id),
                    None => true,
                };
                type_valid && value_valid
            }
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    self.symbols.contains(unresolved.name)
                        && self.are_symbols_valid(unresolved.qualifier.as_slice())
                }
                ColumnReference::Resolved(_) | ColumnReference::Bound { .. } => true,
            },
            ExpressionKind::Unary {
                expression: child, ..
            } => (child.0 as usize) < max_expression_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expression_rank && (right.0 as usize) < max_expression_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expression.0 as usize) < max_expression_rank
                    && (cast.target_type.0 as usize) < self.data_types.len()
            }
            ExpressionKind::FunctionCall(call) => {
                let function_valid = match &call.function {
                    Deferred::Ready(function_id) => self.resources.function(*function_id).is_some(),
                    Deferred::Pending(syntax) => self.are_symbols_valid(syntax.name.as_slice()),
                };
                function_valid
                    && self.are_call_arguments_valid(call.arguments.as_slice(), max_expression_rank)
            }
            ExpressionKind::Alias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                (alias.expression.0 as usize) < max_expression_rank
                    && self.symbols.contains(alias.name)
                    && metadata_valid
            }
            ExpressionKind::Between(between) => {
                (between.expression.0 as usize) < max_expression_rank
                    && (between.low.0 as usize) < max_expression_rank
                    && (between.high.0 as usize) < max_expression_rank
            }
        }
    }

    pub(crate) fn are_relation_edges_valid(
        &self,
        relation: &Relation,
        max_relation_rank: usize,
    ) -> bool {
        if let Deferred::Ready(schema) = &relation.schema
            && !self.is_valid_relation_schema(schema)
        {
            return false;
        }
        match &relation.kind {
            RelationKind::Scan(scan) => {
                let source_id = match &scan.source {
                    Deferred::Ready(source_id) => {
                        if self.resources.source(*source_id).is_none() {
                            return false;
                        }
                        Some(*source_id)
                    }
                    Deferred::Pending(syntax) => {
                        if !self.is_valid_source_syntax(syntax) {
                            return false;
                        }
                        None
                    }
                };
                let snapshot_valid = match &scan.snapshot {
                    Deferred::Ready(Some(snapshot_id)) => match source_id {
                        Some(source_id) => {
                            self.resources.snapshot(source_id, *snapshot_id).is_some()
                        }
                        None => false,
                    },
                    Deferred::Ready(None) => true,
                    Deferred::Pending(SnapshotSelector::BranchOrTag(symbol)) => {
                        self.symbols.contains(*symbol)
                    }
                    Deferred::Pending(_) => true,
                };
                let read_valid = match &scan.read {
                    Deferred::Ready(read) => {
                        self.are_pushed_filters_in_bounds(read.pushed_filters.as_slice())
                    }
                    Deferred::Pending(_) => true,
                };
                snapshot_valid && read_valid
            }
            RelationKind::Project(project) => {
                (project.input.0 as usize) < max_relation_rank
                    && self.are_select_items_valid(project.items.as_slice())
            }
            RelationKind::Filter(filter) => {
                (filter.input.0 as usize) < max_relation_rank
                    && (filter.predicate.0 as usize) < self.expressions.len()
            }
            RelationKind::SubqueryAlias(alias) => {
                (alias.input.0 as usize) < max_relation_rank && self.symbols.contains(alias.alias)
            }
            RelationKind::Empty(_) | RelationKind::FragmentInput(_) => true,
            RelationKind::ExchangeWrite(write) => {
                let input_valid = (write.input.0 as usize) < max_relation_rank;
                let distribution_valid = match &write.distribution {
                    ExchangeDistribution::Hash { keys, .. } => {
                        self.are_expression_ids_in_bounds(keys.as_slice())
                    }
                    _ => true,
                };
                input_valid && distribution_valid
            }
            RelationKind::ExchangeRead(read) => (read.producer.0 as usize) < max_relation_rank,
        }
    }

    pub(crate) fn are_command_edges_valid(
        &self,
        command: &Command,
        max_command_rank: usize,
    ) -> bool {
        if let Deferred::Ready(schema) = &command.schema
            && !self.is_valid_schema(schema)
        {
            return false;
        }
        match command.kind {
            CommandKind::Noop => true,
            CommandKind::Explain { target } => match target {
                PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < self.relations.len(),
                PlanRoot::Command(command_id) => (command_id.0 as usize) < max_command_rank,
            },
        }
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

    fn are_symbols_valid(&self, symbols: &[SymbolId]) -> bool {
        for &symbol in symbols {
            if !self.symbols.contains(symbol) {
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

    fn are_call_arguments_valid(
        &self,
        arguments: &[CallArgument],
        max_expression_rank: usize,
    ) -> bool {
        for argument in arguments {
            let name_valid = match argument.name {
                Some(name) => self.symbols.contains(name),
                None => true,
            };
            if !name_valid || (argument.expression.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn are_pushed_filters_in_bounds(&self, filters: &[PushedFilter]) -> bool {
        for filter in filters {
            if (filter.expression.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_select_item(&self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let expression_valid = (expression.0 as usize) < self.expressions.len();
                let alias_valid = match alias {
                    Some(alias) => self.symbols.contains(*alias),
                    None => true,
                };
                let metadata_valid = match metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                expression_valid && alias_valid && metadata_valid
            }
            SelectItem::Wildcard { qualifier } => self.are_symbols_valid(qualifier.as_slice()),
        }
    }

    fn are_select_items_valid(&self, items: &[SelectItem]) -> bool {
        for item in items {
            if !self.is_valid_select_item(item) {
                return false;
            }
        }
        true
    }

    fn are_expression_ids_in_bounds(&self, expressions: &[ExpressionId]) -> bool {
        for &expression_id in expressions {
            if (expression_id.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_source_syntax(&self, syntax: &SourceSyntax) -> bool {
        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                !name.is_empty()
                    && self.are_symbols_valid(name.as_slice())
                    && self.are_source_options_valid(options.as_slice())
            }
            SourceSyntax::DataSource {
                format,
                paths,
                options,
            } => {
                let format_valid = match format {
                    Some(format) => self.symbols.contains(*format),
                    None => true,
                };
                format_valid
                    && self.are_symbols_valid(paths.as_slice())
                    && self.are_source_options_valid(options.as_slice())
            }
        }
    }

    fn are_source_options_valid(&self, options: &[SourceOption]) -> bool {
        for option in options {
            if !self.symbols.contains(option.key) || !self.symbols.contains(option.value) {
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

    fn are_all_expressions_valid(&self) -> bool {
        for (i, expression) in self.expressions.iter().enumerate() {
            if !self.are_expression_edges_valid(expression, i) {
                return false;
            }
        }
        true
    }

    fn are_all_relations_valid(&self) -> bool {
        for (i, relation) in self.relations.iter().enumerate() {
            if !self.are_relation_edges_valid(relation, i) {
                return false;
            }
        }
        true
    }

    fn are_all_commands_valid(&self) -> bool {
        for (i, command) in self.commands.iter().enumerate() {
            if !self.are_command_edges_valid(command, i) {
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
