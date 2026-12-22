// SPDX-License-Identifier: Apache-2.0

pub mod command;
pub mod context;
pub mod data_type;
pub mod deferred;
pub mod expression;
pub mod fragment;
pub mod id;
pub mod metadata;
pub mod origin;
pub mod relation;
pub mod resources;
pub mod symbol;
pub mod value;

use alloc::borrow::ToOwned;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::{Command, CommandKind};
use crate::graph::context::PlanContext;
use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, Schema, TimestampZone, UnionField,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CallArgument, CastExpression, ColumnReference, Expression,
    ExpressionKind, ExpressionProperties, FunctionCall, SelectItem,
};
use crate::graph::id::{
    AttributeId, CommandId, DataTypeId, ExpressionId, FunctionId, RelationId, SiteId, SnapshotId,
    SourceId, SymbolId, ValueId,
};
use crate::graph::metadata::Metadata;
use crate::graph::origin::Origin;
use crate::graph::relation::{
    Empty, ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Project, PushedFilter,
    Relation, RelationKind, Scan, ScanRead, SnapshotSelector, SourceOption, SourceSyntax,
    SubqueryAlias,
};
use crate::graph::resources::{
    FunctionDefinition, PlanResources, SnapshotDefinition, SourceDefinition,
};
use crate::graph::symbol::{SymbolTable, format_generated_column_name};
use crate::graph::value::{Value, ValueStore};
use crate::rewrite::{lookup_mapped_expression, lookup_mapped_relation, remap_call_arguments};

/// Root entry of a `PlanGraph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanRoot {
    Relation(RelationId),
    Command(CommandId),
}

/// Unified arena-backed query plan graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanGraph {
    root: PlanRoot,
    context: PlanContext,
    symbols: SymbolTable,
    types: Vec<DataType>,
    values: ValueStore,
    expressions: Vec<Expression>,
    relations: Vec<Relation>,
    commands: Vec<Command>,
    resources: PlanResources,
    next_attribute_id: u32,
    next_site_id: u32,
}

impl PlanGraph {
    /// Starts a new graph with an unresolved `Scan` leaf as root.
    pub fn from_scan(
        context: PlanContext,
        source: Deferred<SourceId, SourceSyntax>,
        snapshot: Deferred<Option<SnapshotId>, SnapshotSelector>,
        origin: Origin,
    ) -> Self {
        let scan = Scan {
            site: SiteId(0),
            source,
            snapshot,
            read: Deferred::pending(),
        };
        let relation = Relation::new(RelationKind::Scan(scan), origin);
        Self {
            root: PlanRoot::Relation(RelationId(0)),
            context,
            symbols: SymbolTable::new(),
            types: Vec::new(),
            values: ValueStore::new(),
            expressions: Vec::new(),
            relations: vec![relation],
            commands: Vec::new(),
            resources: PlanResources::new(),
            next_attribute_id: 1,
            next_site_id: 1,
        }
    }

    /// Starts a new graph with an `Empty` leaf relation as root.
    pub fn from_empty(context: PlanContext, produce_one_row: bool, origin: Origin) -> Self {
        let relation = Relation::new(RelationKind::Empty(Empty { produce_one_row }), origin);
        Self {
            root: PlanRoot::Relation(RelationId(0)),
            context,
            symbols: SymbolTable::new(),
            types: Vec::new(),
            values: ValueStore::new(),
            expressions: Vec::new(),
            relations: vec![relation],
            commands: Vec::new(),
            resources: PlanResources::new(),
            next_attribute_id: 1,
            next_site_id: 1,
        }
    }

    /// Starts a new graph with a leaf command as root.
    pub fn from_command(context: PlanContext, command: Command) -> Self {
        Self {
            root: PlanRoot::Command(CommandId(0)),
            context,
            symbols: SymbolTable::new(),
            types: Vec::new(),
            values: ValueStore::new(),
            expressions: Vec::new(),
            relations: Vec::new(),
            commands: vec![command],
            resources: PlanResources::new(),
            next_attribute_id: 1,
            next_site_id: 1,
        }
    }

    pub fn root(&self) -> PlanRoot {
        self.root
    }

    pub fn context(&self) -> &PlanContext {
        &self.context
    }

    pub fn symbols(&self) -> &SymbolTable {
        &self.symbols
    }

    pub fn symbols_mut(&mut self) -> &mut SymbolTable {
        &mut self.symbols
    }

    pub fn types(&self) -> &[DataType] {
        self.types.as_slice()
    }

    pub fn values(&self) -> &ValueStore {
        &self.values
    }

    pub fn expressions(&self) -> &[Expression] {
        self.expressions.as_slice()
    }

    pub fn relations(&self) -> &[Relation] {
        self.relations.as_slice()
    }

    pub fn commands(&self) -> &[Command] {
        self.commands.as_slice()
    }

    pub fn resources(&self) -> &PlanResources {
        &self.resources
    }

    pub fn resources_mut(&mut self) -> &mut PlanResources {
        &mut self.resources
    }

    pub fn next_attribute_id(&self) -> u32 {
        self.next_attribute_id
    }

    pub fn next_site_id(&self) -> u32 {
        self.next_site_id
    }

    pub fn allocate_attribute_id(&mut self) -> PlanResult<AttributeId> {
        let id = self.next_attribute_id;
        let Some(next) = id.checked_add(1) else {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        };
        self.next_attribute_id = next;
        Ok(AttributeId(id))
    }

    pub fn allocate_attributes(&mut self, fields: &[Field]) -> PlanResult<Vec<Attribute>> {
        let mut attributes = Vec::with_capacity(fields.len());
        for field in fields {
            let id = self.allocate_attribute_id()?;
            attributes.push(Attribute {
                id,
                field: field.clone(),
            });
        }
        Ok(attributes)
    }

    pub fn allocate_site_id(&mut self) -> PlanResult<SiteId> {
        let id = self.next_site_id;
        let Some(next) = id.checked_add(1) else {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        };
        self.next_site_id = next;
        Ok(SiteId(id))
    }

    pub fn intern_symbol(&mut self, value: &str) -> PlanResult<SymbolId> {
        self.symbols.intern(value)
    }

    pub fn intern_owned_symbol(&mut self, value: String) -> PlanResult<SymbolId> {
        self.symbols.intern_owned(value)
    }

    pub fn intern_generated_column_name(&mut self, position: usize) -> PlanResult<SymbolId> {
        let name = format_generated_column_name(position);
        self.intern_owned_symbol(name)
    }

    pub fn require_symbol(&self, id: SymbolId, origin: Origin) -> PlanResult<&str> {
        let Some(text) = self.symbols.get(id) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        Ok(text)
    }

    pub fn require_symbol_owned(&self, id: SymbolId, origin: Origin) -> PlanResult<String> {
        let text = self.require_symbol(id, origin)?;
        Ok(text.to_owned())
    }

    fn find_data_type(&self, data_type: &DataType) -> Option<DataTypeId> {
        for (i, existing) in self.types.iter().enumerate() {
            if *existing == *data_type {
                return Some(DataTypeId(i as u32));
            }
        }
        None
    }

    pub fn add_data_type(&mut self, data_type: DataType) -> PlanResult<DataTypeId> {
        let current_length = self.types.len();
        if !self.data_type_edges_valid(&data_type, current_length) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(existing) = self.find_data_type(&data_type) {
            return Ok(existing);
        }
        if current_length >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.types.push(data_type);
        Ok(DataTypeId(current_length as u32))
    }

    pub fn data_type(&self, id: DataTypeId) -> Option<&DataType> {
        self.types.get(id.0 as usize)
    }

    pub fn add_value(&mut self, value: Value) -> PlanResult<ValueId> {
        let current_length = self.values.len();
        if !self.value_edges_valid(&value, current_length) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if current_length >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.values.push(value)
    }

    pub fn value(&self, id: ValueId) -> Option<&Value> {
        self.values.get(id)
    }

    pub fn expression(&self, id: ExpressionId) -> Option<&Expression> {
        self.expressions.get(id.0 as usize)
    }

    pub fn expression_mut(&mut self, id: ExpressionId) -> Option<&mut Expression> {
        self.expressions.get_mut(id.0 as usize)
    }

    pub fn expression_field(&self, id: ExpressionId) -> Option<&Field> {
        let expression = self.expression(id)?;
        expression.field.as_ready()
    }

    pub fn require_expression(&self, id: ExpressionId, origin: Origin) -> PlanResult<&Expression> {
        let Some(expression) = self.expression(id) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        Ok(expression)
    }

    pub fn require_expression_field_and_properties(
        &self,
        id: ExpressionId,
        origin: Origin,
    ) -> PlanResult<(&Field, ExpressionProperties)> {
        let expression = self.require_expression(id, origin)?;
        let Some(field) = expression.field.as_ready() else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let Some(properties) = expression.properties.as_ready() else {
            return Err(PlanError::InvalidStorage { origin });
        };
        Ok((field, *properties))
    }

    pub fn relation(&self, id: RelationId) -> Option<&Relation> {
        self.relations.get(id.0 as usize)
    }

    pub fn relation_mut(&mut self, id: RelationId) -> Option<&mut Relation> {
        self.relations.get_mut(id.0 as usize)
    }

    pub fn relation_schema(&self, id: RelationId) -> Option<&RelationSchema> {
        let relation = self.relation(id)?;
        relation.schema.as_ready()
    }

    pub fn require_relation(&self, id: RelationId, origin: Origin) -> PlanResult<&Relation> {
        let Some(relation) = self.relation(id) else {
            return Err(PlanError::InvalidStorage { origin });
        };
        Ok(relation)
    }

    pub fn require_relation_schema(
        &self,
        id: RelationId,
        origin: Origin,
    ) -> PlanResult<&RelationSchema> {
        let Some(relation) = self.relation(id) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let Some(schema) = relation.schema.as_ready() else {
            return Err(PlanError::InvalidStorage { origin });
        };
        Ok(schema)
    }

    pub fn require_source(&self, id: SourceId, origin: Origin) -> PlanResult<&SourceDefinition> {
        let Some(definition) = self.resources.source(id) else {
            return Err(PlanError::UnresolvedSource { origin });
        };
        Ok(definition)
    }

    pub fn command(&self, id: CommandId) -> Option<&Command> {
        self.commands.get(id.0 as usize)
    }

    pub fn command_mut(&mut self, id: CommandId) -> Option<&mut Command> {
        self.commands.get_mut(id.0 as usize)
    }

    /// Appends an expression without changing the graph root.
    pub fn append_expression(&mut self, expression: Expression) -> PlanResult<ExpressionId> {
        let next = self.expressions.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: expression.origin,
            });
        }
        if !self.expression_edges_valid(&expression, next) {
            return Err(PlanError::InvalidIndex {
                origin: expression.origin,
            });
        }
        self.expressions.push(expression);
        Ok(ExpressionId(next as u32))
    }

    /// Checks edges and limits before reserving space for a new relation.
    fn prepare_relation(&self, relation: &Relation) -> PlanResult<usize> {
        let next = self.relations.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: relation.origin,
            });
        }
        if !self.relation_edges_valid(relation, next) {
            return Err(PlanError::InvalidIndex {
                origin: relation.origin,
            });
        }
        Ok(next)
    }

    /// Appends a relation atomically and updates the root to the new relation.
    pub fn append_relation(&mut self, relation: Relation) -> PlanResult<RelationId> {
        let next = self.prepare_relation(&relation)?;
        self.relations.push(relation);
        let id = RelationId(next as u32);
        self.root = PlanRoot::Relation(id);
        Ok(id)
    }

    /// Appends a relation without changing the current root.
    pub fn append_relation_detached(&mut self, relation: Relation) -> PlanResult<RelationId> {
        let next = self.prepare_relation(&relation)?;
        self.relations.push(relation);
        Ok(RelationId(next as u32))
    }

    /// Appends a command atomically and updates the root to the new command.
    pub fn append_command(&mut self, command: Command) -> PlanResult<CommandId> {
        let next = self.commands.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: command.origin,
            });
        }
        if !self.command_edges_valid(&command, next) {
            return Err(PlanError::InvalidIndex {
                origin: command.origin,
            });
        }
        self.commands.push(command);
        let id = CommandId(next as u32);
        self.root = PlanRoot::Command(id);
        Ok(id)
    }

    /// Selects an existing relation as root after constructing an auxiliary branch.
    pub fn select_relation_root(&mut self, id: RelationId) -> PlanResult<()> {
        if (id.0 as usize) >= self.relations.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.root = PlanRoot::Relation(id);
        Ok(())
    }

    /// Selects an existing command as root.
    pub fn select_command_root(&mut self, id: CommandId) -> PlanResult<()> {
        if (id.0 as usize) >= self.commands.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.root = PlanRoot::Command(id);
        Ok(())
    }

    pub fn add_source(&mut self, definition: SourceDefinition) -> PlanResult<SourceId> {
        if !self.schema_valid(&definition.schema)
            || !self.symbols.contains(definition.key.format)
            || !self.symbols.contains(definition.key.identifier)
        {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.resources.add_source(definition)
    }

    pub fn add_snapshot(&mut self, definition: SnapshotDefinition) -> PlanResult<SnapshotId> {
        if !self.symbols.contains(definition.key.version) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.resources.add_snapshot(definition)
    }

    pub fn metadata_valid(&self, metadata: &Metadata) -> bool {
        for entry in &metadata.entries {
            if !self.symbols.contains(entry.key) || !self.symbols.contains(entry.value) {
                return false;
            }
        }
        true
    }

    pub fn field_valid(&self, field: &Field, max_type_rank: usize) -> bool {
        self.symbols.contains(field.name)
            && (field.data_type.0 as usize) < max_type_rank
            && self.metadata_valid(&field.metadata)
    }

    fn fields_valid(&self, fields: &[Field], max_type_rank: usize) -> bool {
        for field in fields {
            if !self.field_valid(field, max_type_rank) {
                return false;
            }
        }
        true
    }

    fn union_fields_valid(&self, fields: &[UnionField], max_type_rank: usize) -> bool {
        for union_field in fields {
            if !self.field_valid(&union_field.field, max_type_rank) {
                return false;
            }
        }
        true
    }

    pub fn schema_valid(&self, schema: &Schema) -> bool {
        self.metadata_valid(&schema.metadata)
            && self.fields_valid(schema.fields.as_slice(), self.types.len())
    }

    fn attribute_id_unique_after(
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

    pub fn relation_schema_valid(&self, schema: &RelationSchema) -> bool {
        if !self.metadata_valid(&schema.metadata) {
            return false;
        }
        let attributes = schema.attributes.as_slice();
        for (i, attribute) in attributes.iter().enumerate() {
            if !self.field_valid(&attribute.field, self.types.len())
                || !Self::attribute_id_unique_after(attributes, i + 1, attribute.id)
            {
                return false;
            }
        }
        true
    }

    fn symbols_valid(&self, symbols: &[SymbolId]) -> bool {
        for &symbol in symbols {
            if !self.symbols.contains(symbol) {
                return false;
            }
        }
        true
    }

    fn value_children_valid(&self, items: &[Option<ValueId>], max_rank: usize) -> bool {
        for &item in items {
            if let Some(child) = item
                && (child.0 as usize) >= max_rank
            {
                return false;
            }
        }
        true
    }

    fn data_type_edges_valid(&self, data_type: &DataType, max_rank: usize) -> bool {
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
            | DataType::FixedSizeList { item, .. } => self.field_valid(item, max_rank),
            DataType::Struct { fields } => self.fields_valid(fields.as_slice(), max_rank),
            DataType::Map {
                entry_name,
                key,
                value,
                ..
            } => {
                self.symbols.contains(*entry_name)
                    && self.field_valid(key, max_rank)
                    && self.field_valid(value, max_rank)
            }
            DataType::Union { fields, .. } => self.union_fields_valid(fields.as_slice(), max_rank),
            DataType::Dictionary { key, value } => {
                (key.0 as usize) < max_rank && (value.0 as usize) < max_rank
            }
        }
    }

    fn value_edges_valid(&self, value: &Value, max_rank: usize) -> bool {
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
                self.value_children_valid(items.as_slice(), max_rank)
            }
        }
    }

    fn call_arguments_valid(&self, arguments: &[CallArgument], max_expression_rank: usize) -> bool {
        for argument in arguments {
            let name_valid = match argument.name {
                Some(name) => self.symbols.contains(name),
                None => true,
            };
            if !name_valid || (argument.expr.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn expression_edges_valid(&self, expression: &Expression, max_expression_rank: usize) -> bool {
        if let Deferred::Ready(field) = &expression.field
            && !self.field_valid(field, self.types.len())
        {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let type_valid = (typed_value.data_type.0 as usize) < self.types.len();
                let value_valid = match typed_value.value {
                    Some(value_id) => self.values.contains(value_id),
                    None => true,
                };
                type_valid && value_valid
            }
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    self.symbols.contains(unresolved.name)
                        && self.symbols_valid(unresolved.qualifier.as_slice())
                }
                ColumnReference::Resolved(_) | ColumnReference::Bound { .. } => true,
            },
            ExpressionKind::Unary { expr: child, .. } => (child.0 as usize) < max_expression_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expression_rank && (right.0 as usize) < max_expression_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expr.0 as usize) < max_expression_rank
                    && (cast.target_type.0 as usize) < self.types.len()
            }
            ExpressionKind::FunctionCall(call) => {
                let function_valid = match &call.function {
                    Deferred::Ready(function_id) => self.resources.function(*function_id).is_some(),
                    Deferred::Pending(syntax) => self.symbols_valid(syntax.name.as_slice()),
                };
                function_valid
                    && self.call_arguments_valid(call.arguments.as_slice(), max_expression_rank)
            }
            ExpressionKind::Alias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.metadata_valid(metadata),
                    None => true,
                };
                (alias.expr.0 as usize) < max_expression_rank
                    && self.symbols.contains(alias.name)
                    && metadata_valid
            }
            ExpressionKind::Between(between) => {
                (between.expr.0 as usize) < max_expression_rank
                    && (between.low.0 as usize) < max_expression_rank
                    && (between.high.0 as usize) < max_expression_rank
            }
        }
    }

    fn pushed_filters_in_bounds(&self, filters: &[PushedFilter]) -> bool {
        for filter in filters {
            if (filter.expr.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn select_item_valid(&self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expression {
                expr,
                alias,
                metadata,
            } => {
                let expression_valid = (expr.0 as usize) < self.expressions.len();
                let alias_valid = match alias {
                    Some(alias) => self.symbols.contains(*alias),
                    None => true,
                };
                let metadata_valid = match metadata {
                    Some(metadata) => self.metadata_valid(metadata),
                    None => true,
                };
                expression_valid && alias_valid && metadata_valid
            }
            SelectItem::Wildcard { qualifier } => self.symbols_valid(qualifier.as_slice()),
        }
    }

    fn select_items_valid(&self, items: &[SelectItem]) -> bool {
        for item in items {
            if !self.select_item_valid(item) {
                return false;
            }
        }
        true
    }

    fn expression_ids_in_bounds(&self, expressions: &[ExpressionId]) -> bool {
        for &expression_id in expressions {
            if (expression_id.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn relation_edges_valid(&self, relation: &Relation, max_relation_rank: usize) -> bool {
        if let Deferred::Ready(schema) = &relation.schema
            && !self.relation_schema_valid(schema)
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
                        if !self.source_syntax_valid(syntax) {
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
                        self.pushed_filters_in_bounds(read.pushed_filters.as_slice())
                    }
                    Deferred::Pending(_) => true,
                };
                snapshot_valid && read_valid
            }
            RelationKind::Project(project) => {
                (project.input.0 as usize) < max_relation_rank
                    && self.select_items_valid(project.items.as_slice())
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
                        self.expression_ids_in_bounds(keys.as_slice())
                    }
                    _ => true,
                };
                input_valid && distribution_valid
            }
            RelationKind::ExchangeRead(read) => (read.producer.0 as usize) < max_relation_rank,
        }
    }

    fn source_syntax_valid(&self, syntax: &SourceSyntax) -> bool {
        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                !name.is_empty()
                    && self.symbols_valid(name.as_slice())
                    && self.source_options_valid(options.as_slice())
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
                    && self.symbols_valid(paths.as_slice())
                    && self.source_options_valid(options.as_slice())
            }
        }
    }

    fn source_options_valid(&self, options: &[SourceOption]) -> bool {
        for option in options {
            if !self.symbols.contains(option.key) || !self.symbols.contains(option.value) {
                return false;
            }
        }
        true
    }

    fn command_edges_valid(&self, command: &Command, max_command_rank: usize) -> bool {
        if let Deferred::Ready(schema) = &command.schema
            && !self.schema_valid(schema)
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

    fn validate_all_types(&self) -> bool {
        for (i, data_type) in self.types.iter().enumerate() {
            if !self.data_type_edges_valid(data_type, i) {
                return false;
            }
        }
        true
    }

    fn validate_all_values(&self) -> bool {
        for i in 0..self.values.len() {
            let Some(value) = self.values.get(ValueId(i as u32)) else {
                return false;
            };
            if !self.value_edges_valid(value, i) {
                return false;
            }
        }
        true
    }

    fn source_definition_valid(&self, source: &SourceDefinition) -> bool {
        self.symbols.contains(source.key.format)
            && self.symbols.contains(source.key.identifier)
            && self.schema_valid(&source.schema)
    }

    fn validate_all_sources(&self) -> bool {
        for source in &self.resources.sources {
            if !self.source_definition_valid(source) {
                return false;
            }
        }
        true
    }

    fn snapshot_definition_valid(&self, snapshot: &SnapshotDefinition) -> bool {
        self.resources.source(snapshot.source).is_some()
            && self.symbols.contains(snapshot.key.version)
    }

    fn validate_all_snapshots(&self) -> bool {
        for snapshot in &self.resources.snapshots {
            if !self.snapshot_definition_valid(snapshot) {
                return false;
            }
        }
        true
    }

    fn function_definition_valid(&self, function: &FunctionDefinition) -> bool {
        self.symbols.contains(function.key.name) && self.symbols.contains(function.primitive.name)
    }

    fn validate_all_functions(&self) -> bool {
        for function in &self.resources.functions {
            if !self.function_definition_valid(function) {
                return false;
            }
        }
        true
    }

    fn validate_all_expressions(&self) -> bool {
        for (i, expression) in self.expressions.iter().enumerate() {
            if !self.expression_edges_valid(expression, i) {
                return false;
            }
        }
        true
    }

    fn validate_all_relations(&self) -> bool {
        for (i, relation) in self.relations.iter().enumerate() {
            if !self.relation_edges_valid(relation, i) {
                return false;
            }
        }
        true
    }

    fn validate_all_commands(&self) -> bool {
        for (i, command) in self.commands.iter().enumerate() {
            if !self.command_edges_valid(command, i) {
                return false;
            }
        }
        true
    }

    fn root_valid(&self) -> bool {
        match self.root {
            PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < self.relations.len(),
            PlanRoot::Command(command_id) => (command_id.0 as usize) < self.commands.len(),
        }
    }

    /// Validates storage invariants: root, arena sizes, checked indices, and strict topological rank.
    pub fn validate_storage(&self) -> bool {
        let limit = self.context.planning.max_graph_nodes as usize;
        if self.types.len() > limit
            || self.values.len() > limit
            || self.expressions.len() > limit
            || self.relations.len() > limit
            || self.commands.len() > limit
        {
            return false;
        }
        if !self.root_valid() {
            return false;
        }
        self.validate_all_types()
            && self.validate_all_values()
            && self.validate_all_sources()
            && self.validate_all_snapshots()
            && self.validate_all_functions()
            && self.validate_all_expressions()
            && self.validate_all_relations()
            && self.validate_all_commands()
    }

    /// Marks relations reachable from the graph root.
    pub fn reachable_relations(&self) -> Vec<bool> {
        let mut reachable = vec![false; self.relations.len()];
        let mut stack: Vec<RelationId> = Vec::new();
        match self.root {
            PlanRoot::Relation(relation_id) => stack.push(relation_id),
            PlanRoot::Command(command_id) => {
                if let Some(command) = self.command(command_id)
                    && let CommandKind::Explain {
                        target: PlanRoot::Relation(relation_id),
                    } = command.kind
                {
                    stack.push(relation_id);
                }
            }
        }
        while let Some(relation_id) = stack.pop() {
            let index = relation_id.0 as usize;
            if index < reachable.len() && !reachable[index] {
                reachable[index] = true;
                if let Some(relation) = self.relation(relation_id)
                    && let Some(input) = relation.kind.single_input()
                {
                    stack.push(input);
                }
            }
        }
        reachable
    }

    fn collect_relation_root_expressions(relation: &Relation, stack: &mut Vec<ExpressionId>) {
        match &relation.kind {
            RelationKind::Scan(scan) => {
                if let Deferred::Ready(read) = &scan.read {
                    for filter in &read.pushed_filters {
                        stack.push(filter.expr);
                    }
                }
            }
            RelationKind::Project(project) => {
                for item in &project.items {
                    if let SelectItem::Expression { expr, .. } = item {
                        stack.push(*expr);
                    }
                }
            }
            RelationKind::Filter(filter) => stack.push(filter.predicate),
            RelationKind::ExchangeWrite(write) => {
                if let ExchangeDistribution::Hash { keys, .. } = &write.distribution {
                    stack.extend_from_slice(keys.as_slice());
                }
            }
            RelationKind::SubqueryAlias(_)
            | RelationKind::Empty(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_) => {}
        }
    }

    /// Marks expressions reachable from the reachable relations (including pushed filters and routing keys).
    pub fn reachable_expressions(&self) -> Vec<bool> {
        let reachable_relations = self.reachable_relations();
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut stack: Vec<ExpressionId> = Vec::new();
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable_relations.len() && reachable_relations[i] {
                Self::collect_relation_root_expressions(relation, &mut stack);
            }
        }
        while let Some(expression_id) = stack.pop() {
            let index = expression_id.0 as usize;
            if index < reachable_expressions.len() && !reachable_expressions[index] {
                reachable_expressions[index] = true;
                if let Some(expression) = self.expression(expression_id) {
                    expression.push_children(&mut stack);
                }
            }
        }
        reachable_expressions
    }

    fn compact_expressions(
        &self,
        reachable: &[bool],
    ) -> PlanResult<(Vec<Expression>, Vec<Option<ExpressionId>>)> {
        let mut expression_map: Vec<Option<ExpressionId>> = vec![None; self.expressions.len()];
        let mut compacted: Vec<Expression> = Vec::new();
        for (i, expression) in self.expressions.iter().enumerate() {
            if i < reachable.len() && reachable[i] {
                let remapped = remap_expression(expression, expression_map.as_slice())?;
                let id = ExpressionId(compacted.len() as u32);
                compacted.push(remapped);
                expression_map[i] = Some(id);
            }
        }
        Ok((compacted, expression_map))
    }

    fn compact_relations(
        &self,
        reachable: &[bool],
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<(Vec<Relation>, Vec<Option<RelationId>>)> {
        let mut relation_map: Vec<Option<RelationId>> = vec![None; self.relations.len()];
        let mut compacted: Vec<Relation> = Vec::new();
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable.len() && reachable[i] {
                let remapped = remap_relation(relation, relation_map.as_slice(), expression_map)?;
                let id = RelationId(compacted.len() as u32);
                compacted.push(remapped);
                relation_map[i] = Some(id);
            }
        }
        Ok((compacted, relation_map))
    }

    /// Compacts the graph from its root, dropping unreachable relations and expressions while
    /// preserving all reachable indices, schemas, resources, and contracts.
    pub fn compact(&self) -> PlanResult<PlanGraph> {
        if !self.validate_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let reachable_relations = self.reachable_relations();
        let reachable_expressions = self.reachable_expressions();
        let (expressions, expression_map) =
            self.compact_expressions(reachable_expressions.as_slice())?;
        let (relations, relation_map) =
            self.compact_relations(reachable_relations.as_slice(), expression_map.as_slice())?;

        let mut commands: Vec<Command> = Vec::new();
        let root = match self.root {
            PlanRoot::Relation(relation_id) => {
                let mapped =
                    lookup_mapped_relation(relation_map.as_slice(), relation_id, Origin::none())?;
                PlanRoot::Relation(mapped)
            }
            PlanRoot::Command(command_id) => {
                let Some(command) = self.command(command_id) else {
                    return Err(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    });
                };
                let kind = match command.kind {
                    CommandKind::Noop => CommandKind::Noop,
                    CommandKind::Explain {
                        target: PlanRoot::Relation(relation_id),
                    } => {
                        let mapped = lookup_mapped_relation(
                            relation_map.as_slice(),
                            relation_id,
                            Origin::none(),
                        )?;
                        CommandKind::Explain {
                            target: PlanRoot::Relation(mapped),
                        }
                    }
                    CommandKind::Explain {
                        target: PlanRoot::Command(_),
                    } => {
                        return Err(PlanError::NotImplemented {
                            origin: command.origin,
                        });
                    }
                };
                commands.push(Command {
                    kind,
                    schema: command.schema.clone(),
                    effect: command.effect,
                    origin: command.origin,
                });
                PlanRoot::Command(CommandId(0))
            }
        };

        Ok(PlanGraph {
            root,
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            types: self.types.clone(),
            values: self.values.clone(),
            expressions,
            relations,
            commands,
            resources: self.resources.clone(),
            next_attribute_id: self.next_attribute_id,
            next_site_id: self.next_site_id,
        })
    }

    /// Helper to lookup a function definition by ID.
    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        self.resources.function(id)
    }
}

fn remap_expression(
    expression: &Expression,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let origin = Origin::none();
    let kind = match &expression.kind {
        ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(*typed_value),
        ExpressionKind::Column(column) => ExpressionKind::Column(column.clone()),
        ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
            op: *op,
            expr: lookup_mapped_expression(expression_map, *child, origin)?,
        },
        ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
            op: *op,
            left: lookup_mapped_expression(expression_map, *left, origin)?,
            right: lookup_mapped_expression(expression_map, *right, origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expr: lookup_mapped_expression(expression_map, cast.expr, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::FunctionCall(call) => {
            let arguments =
                remap_call_arguments(call.arguments.as_slice(), expression_map, origin)?;
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function: call.function.clone(),
                arguments,
            })
        }
        ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
            expr: lookup_mapped_expression(expression_map, alias.expr, origin)?,
            name: alias.name,
            metadata: alias.metadata.clone(),
        }),
        ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
            expr: lookup_mapped_expression(expression_map, between.expr, origin)?,
            low: lookup_mapped_expression(expression_map, between.low, origin)?,
            high: lookup_mapped_expression(expression_map, between.high, origin)?,
            negated: between.negated,
        }),
    };
    Ok(Expression {
        kind,
        field: expression.field.clone(),
        properties: expression.properties,
        origin: expression.origin,
    })
}

fn remap_pushed_filters(
    filters: &[PushedFilter],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<PushedFilter>> {
    let mut pushed = Vec::with_capacity(filters.len());
    for filter in filters {
        let mapped = lookup_mapped_expression(expression_map, filter.expr, Origin::none())?;
        pushed.push(PushedFilter {
            expr: mapped,
            exact: filter.exact,
        });
    }
    Ok(pushed)
}

fn remap_select_item(
    item: &SelectItem,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            let mapped = lookup_mapped_expression(expression_map, *expr, Origin::none())?;
            Ok(SelectItem::Expression {
                expr: mapped,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        SelectItem::Wildcard { qualifier } => Ok(SelectItem::Wildcard {
            qualifier: qualifier.clone(),
        }),
    }
}

fn remap_select_items(
    items: &[SelectItem],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<SelectItem>> {
    let mut remapped = Vec::with_capacity(items.len());
    for item in items {
        remapped.push(remap_select_item(item, expression_map)?);
    }
    Ok(remapped)
}

fn remap_expression_list(
    keys: &[ExpressionId],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<ExpressionId>> {
    let mut remapped = Vec::with_capacity(keys.len());
    for &key in keys {
        remapped.push(lookup_mapped_expression(
            expression_map,
            key,
            Origin::none(),
        )?);
    }
    Ok(remapped)
}

fn remap_relation(
    relation: &Relation,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let origin = Origin::none();
    let kind = match &relation.kind {
        RelationKind::Scan(scan) => {
            let read = match &scan.read {
                Deferred::Pending(_) => Deferred::pending(),
                Deferred::Ready(read) => {
                    let pushed_filters =
                        remap_pushed_filters(read.pushed_filters.as_slice(), expression_map)?;
                    Deferred::Ready(ScanRead {
                        projection: read.projection.clone(),
                        pushed_filters,
                        partition_count: read.partition_count,
                    })
                }
            };
            RelationKind::Scan(Scan {
                site: scan.site,
                source: scan.source.clone(),
                snapshot: scan.snapshot.clone(),
                read,
            })
        }
        RelationKind::Project(project) => {
            let items = remap_select_items(project.items.as_slice(), expression_map)?;
            RelationKind::Project(Project {
                input: lookup_mapped_relation(relation_map, project.input, origin)?,
                items,
            })
        }
        RelationKind::Filter(filter) => RelationKind::Filter(Filter {
            input: lookup_mapped_relation(relation_map, filter.input, origin)?,
            predicate: lookup_mapped_expression(expression_map, filter.predicate, origin)?,
        }),
        RelationKind::SubqueryAlias(alias) => RelationKind::SubqueryAlias(SubqueryAlias {
            input: lookup_mapped_relation(relation_map, alias.input, origin)?,
            alias: alias.alias,
        }),
        RelationKind::Empty(empty) => RelationKind::Empty(*empty),
        RelationKind::ExchangeWrite(write) => {
            let distribution = match &write.distribution {
                ExchangeDistribution::Single => ExchangeDistribution::Single,
                ExchangeDistribution::RoundRobin { partitions } => {
                    ExchangeDistribution::RoundRobin {
                        partitions: *partitions,
                    }
                }
                ExchangeDistribution::Hash { keys, partitions } => {
                    let keys = remap_expression_list(keys.as_slice(), expression_map)?;
                    ExchangeDistribution::Hash {
                        keys,
                        partitions: *partitions,
                    }
                }
            };
            RelationKind::ExchangeWrite(ExchangeWrite {
                input: lookup_mapped_relation(relation_map, write.input, origin)?,
                distribution,
                mode: write.mode,
                placement: write.placement,
            })
        }
        RelationKind::ExchangeRead(read) => RelationKind::ExchangeRead(ExchangeRead {
            producer: lookup_mapped_relation(relation_map, read.producer, origin)?,
            mode: read.mode,
        }),
        RelationKind::FragmentInput(input_id) => RelationKind::FragmentInput(*input_id),
    };
    Ok(Relation {
        kind,
        schema: relation.schema.clone(),
        origin: relation.origin,
    })
}
