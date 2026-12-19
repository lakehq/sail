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

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::{Command, CommandKind};
use crate::graph::context::PlanContext;
use crate::graph::data_type::{Attribute, DataType, Field, RelationSchema, Schema, UnionField};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, ColumnReference, Expression, ExpressionKind, SelectItem,
};
use crate::graph::id::{
    AttributeId, CommandId, DataTypeId, ExpressionId, FunctionId, RelationId, SiteId, SnapshotId,
    SourceId, SymbolId, ValueId,
};
use crate::graph::metadata::Metadata;
use crate::graph::origin::Origin;
use crate::graph::relation::{
    Empty, ExchangeDistribution, PushedFilter, Relation, RelationKind, Scan, SnapshotSelector,
    SourceOption, SourceSyntax,
};
use crate::graph::resources::{PlanResources, SnapshotDefinition, SourceDefinition};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{Value, ValueStore};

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

    pub fn intern_symbol(&mut self, bytes: Vec<u8>) -> PlanResult<SymbolId> {
        self.symbols.intern_bytes(bytes)
    }

    pub fn intern_str(&mut self, text: &str) -> PlanResult<SymbolId> {
        self.symbols.intern_str(text)
    }

    fn find_data_type(&self, data_type: &DataType) -> Option<DataTypeId> {
        let mut idx: usize = 0;
        let mut found: Option<DataTypeId> = None;
        while idx < self.types.len() && found.is_none() {
            if self.types[idx] == *data_type {
                found = Some(DataTypeId(idx as u32));
            }
            idx += 1;
        }
        found
    }

    pub fn add_data_type(&mut self, data_type: DataType) -> PlanResult<DataTypeId> {
        let current_len = self.types.len();
        if !self.data_type_edges_valid(&data_type, current_len) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(existing) = self.find_data_type(&data_type) {
            return Ok(existing);
        }
        if current_len >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.types.push(data_type);
        Ok(DataTypeId(current_len as u32))
    }

    pub fn data_type(&self, id: DataTypeId) -> Option<&DataType> {
        let idx = id.0 as usize;
        if idx < self.types.len() {
            Some(&self.types[idx])
        } else {
            None
        }
    }

    pub fn add_value(&mut self, value: Value) -> PlanResult<ValueId> {
        let current_len = self.values.len();
        if !self.value_edges_valid(&value, current_len) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if current_len >= self.context.planning.max_graph_nodes as usize {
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
        let idx = id.0 as usize;
        if idx < self.expressions.len() {
            Some(&self.expressions[idx])
        } else {
            None
        }
    }

    pub fn expression_mut(&mut self, id: ExpressionId) -> Option<&mut Expression> {
        let idx = id.0 as usize;
        if idx < self.expressions.len() {
            Some(&mut self.expressions[idx])
        } else {
            None
        }
    }

    pub fn relation(&self, id: RelationId) -> Option<&Relation> {
        let idx = id.0 as usize;
        if idx < self.relations.len() {
            Some(&self.relations[idx])
        } else {
            None
        }
    }

    pub fn relation_mut(&mut self, id: RelationId) -> Option<&mut Relation> {
        let idx = id.0 as usize;
        if idx < self.relations.len() {
            Some(&mut self.relations[idx])
        } else {
            None
        }
    }

    pub fn command(&self, id: CommandId) -> Option<&Command> {
        let idx = id.0 as usize;
        if idx < self.commands.len() {
            Some(&self.commands[idx])
        } else {
            None
        }
    }

    pub fn command_mut(&mut self, id: CommandId) -> Option<&mut Command> {
        let idx = id.0 as usize;
        if idx < self.commands.len() {
            Some(&mut self.commands[idx])
        } else {
            None
        }
    }

    /// Appends an expression without changing the graph root.
    pub fn append_expression(&mut self, expr: Expression) -> PlanResult<ExpressionId> {
        let next = self.expressions.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: expr.origin,
            });
        }
        if !self.expression_edges_valid(&expr, next) {
            return Err(PlanError::InvalidIndex {
                origin: expr.origin,
            });
        }
        self.expressions.push(expr);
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

    pub fn add_source(&mut self, def: SourceDefinition) -> PlanResult<SourceId> {
        if !self.schema_valid(&def.schema)
            || !self.symbols.contains(def.key.format)
            || !self.symbols.contains(def.key.identifier)
        {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.resources.add_source(def)
    }

    pub fn add_snapshot(&mut self, def: SnapshotDefinition) -> PlanResult<SnapshotId> {
        if !self.symbols.contains(def.key.version) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.resources.add_snapshot(def)
    }

    pub fn metadata_valid(&self, metadata: &Metadata) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < metadata.entries.len() && ok {
            let entry = metadata.entries[idx];
            if !self.symbols.contains(entry.key) || !self.symbols.contains(entry.value) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    pub fn field_valid(&self, field: &Field, max_type_rank: usize) -> bool {
        self.symbols.contains(field.name)
            && (field.data_type.0 as usize) < max_type_rank
            && self.metadata_valid(&field.metadata)
    }

    fn fields_valid(&self, fields: &[Field], max_type_rank: usize) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < fields.len() && ok {
            if !self.field_valid(&fields[idx], max_type_rank) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn union_field_valid(&self, uf: &UnionField, max_type_rank: usize) -> bool {
        self.field_valid(&uf.field, max_type_rank)
    }

    fn union_fields_valid(&self, fields: &[UnionField], max_type_rank: usize) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < fields.len() && ok {
            if !self.union_field_valid(&fields[idx], max_type_rank) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    pub fn schema_valid(&self, schema: &Schema) -> bool {
        self.metadata_valid(&schema.metadata)
            && self.fields_valid(schema.fields.as_slice(), self.types.len())
    }

    fn attribute_differs(attr: &Attribute, target: AttributeId) -> bool {
        attr.id != target
    }

    fn attribute_id_unique_after(
        &self,
        attrs: &[Attribute],
        start: usize,
        target: AttributeId,
    ) -> bool {
        let mut j = start;
        let mut ok = true;
        while j < attrs.len() && ok {
            if !Self::attribute_differs(&attrs[j], target) {
                ok = false;
            }
            j += 1;
        }
        ok
    }

    fn relation_attribute_valid(&self, attrs: &[Attribute], index: usize) -> bool {
        let attr = &attrs[index];
        self.field_valid(&attr.field, self.types.len())
            && self.attribute_id_unique_after(attrs, index + 1, attr.id)
    }

    pub fn relation_schema_valid(&self, schema: &RelationSchema) -> bool {
        if !self.metadata_valid(&schema.metadata) {
            return false;
        }
        let mut i: usize = 0;
        let mut ok = true;
        while i < schema.attributes.len() && ok {
            if !self.relation_attribute_valid(schema.attributes.as_slice(), i) {
                ok = false;
            }
            i += 1;
        }
        ok
    }

    fn symbols_all_valid(&self, syms: &[SymbolId]) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < syms.len() && ok {
            if !self.symbols.contains(syms[idx]) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn value_children_valid(&self, items: &[Option<ValueId>], max_rank: usize) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < items.len() && ok {
            let item = items[idx];
            if let Some(child) = item
                && (child.0 as usize) >= max_rank
            {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn data_type_edges_valid(&self, dt: &DataType, max_rank: usize) -> bool {
        match dt {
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
                crate::graph::data_type::TimestampZone::None
                | crate::graph::data_type::TimestampZone::Local => true,
                crate::graph::data_type::TimestampZone::Named(sym) => self.symbols.contains(*sym),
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
            Value::Utf8(sym) => self.symbols.contains(*sym),
            Value::List(items) | Value::Struct(items) => {
                self.value_children_valid(items.as_slice(), max_rank)
            }
        }
    }

    fn call_args_valid(&self, args: &[CallArgument], max_expr_rank: usize) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < args.len() && ok {
            let arg = &args[idx];
            let name_ok = match arg.name {
                Some(n) => self.symbols.contains(n),
                None => true,
            };
            if !name_ok || (arg.expr.0 as usize) >= max_expr_rank {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn expression_edges_valid(&self, expr: &Expression, max_expr_rank: usize) -> bool {
        if let Deferred::Ready(field) = &expr.field
            && !self.field_valid(field, self.types.len())
        {
            return false;
        }
        match &expr.kind {
            ExpressionKind::Literal(tv) => {
                let type_ok = (tv.data_type.0 as usize) < self.types.len();
                let val_ok = match tv.value {
                    Some(val_id) => self.values.contains(val_id),
                    None => true,
                };
                type_ok && val_ok
            }
            ExpressionKind::Column(col) => match col {
                ColumnReference::Unresolved(u) => {
                    self.symbols.contains(u.name) && self.symbols_all_valid(u.qualifier.as_slice())
                }
                ColumnReference::Resolved(_) | ColumnReference::Bound { .. } => true,
            },
            ExpressionKind::Unary { expr: child, .. } => (child.0 as usize) < max_expr_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expr_rank && (right.0 as usize) < max_expr_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expr.0 as usize) < max_expr_rank
                    && (cast.target_type.0 as usize) < self.types.len()
            }
            ExpressionKind::FunctionCall(call) => {
                let fn_ok = match &call.function {
                    Deferred::Ready(fid) => self.resources.function(*fid).is_some(),
                    Deferred::Pending(syn) => self.symbols_all_valid(syn.name.as_slice()),
                };
                fn_ok && self.call_args_valid(call.arguments.as_slice(), max_expr_rank)
            }
            ExpressionKind::Alias(alias) => {
                let meta_ok = match &alias.metadata {
                    Some(meta) => self.metadata_valid(meta),
                    None => true,
                };
                (alias.expr.0 as usize) < max_expr_rank
                    && self.symbols.contains(alias.name)
                    && meta_ok
            }
            ExpressionKind::Between(between) => {
                (between.expr.0 as usize) < max_expr_rank
                    && (between.low.0 as usize) < max_expr_rank
                    && (between.high.0 as usize) < max_expr_rank
            }
        }
    }

    fn pushed_filters_in_bounds(&self, filters: &[PushedFilter]) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < filters.len() && ok {
            if (filters[idx].expr.0 as usize) >= self.expressions.len() {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn select_item_valid(&self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expression {
                expr,
                alias,
                metadata,
            } => {
                let expr_ok = (expr.0 as usize) < self.expressions.len();
                let alias_ok = match alias {
                    Some(a) => self.symbols.contains(*a),
                    None => true,
                };
                let meta_ok = match metadata {
                    Some(m) => self.metadata_valid(m),
                    None => true,
                };
                expr_ok && alias_ok && meta_ok
            }
            SelectItem::Wildcard { qualifier } => self.symbols_all_valid(qualifier.as_slice()),
        }
    }

    fn select_items_valid(&self, items: &[SelectItem]) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < items.len() && ok {
            if !self.select_item_valid(&items[idx]) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn expr_ids_in_bounds(&self, exprs: &[ExpressionId]) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < exprs.len() && ok {
            if (exprs[idx].0 as usize) >= self.expressions.len() {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn relation_edges_valid(&self, rel: &Relation, max_rel_rank: usize) -> bool {
        if let Deferred::Ready(schema) = &rel.schema
            && !self.relation_schema_valid(schema)
        {
            return false;
        }
        match &rel.kind {
            RelationKind::Scan(scan) => {
                let source_id = match &scan.source {
                    Deferred::Ready(sid) => {
                        if self.resources.source(*sid).is_none() {
                            return false;
                        }
                        Some(*sid)
                    }
                    Deferred::Pending(syn) => {
                        if !self.source_syntax_valid(syn) {
                            return false;
                        }
                        None
                    }
                };
                let snap_ok = match &scan.snapshot {
                    Deferred::Ready(Some(snap_id)) => match source_id {
                        Some(sid) => self.resources.snapshot(sid, *snap_id).is_some(),
                        None => false,
                    },
                    Deferred::Ready(None) => true,
                    Deferred::Pending(SnapshotSelector::BranchOrTag(sym)) => {
                        self.symbols.contains(*sym)
                    }
                    Deferred::Pending(_) => true,
                };
                let read_ok = match &scan.read {
                    Deferred::Ready(read) => {
                        self.pushed_filters_in_bounds(read.pushed_filters.as_slice())
                    }
                    Deferred::Pending(_) => true,
                };
                snap_ok && read_ok
            }
            RelationKind::Project(project) => {
                (project.input.0 as usize) < max_rel_rank
                    && self.select_items_valid(project.items.as_slice())
            }
            RelationKind::Filter(filter) => {
                (filter.input.0 as usize) < max_rel_rank
                    && (filter.predicate.0 as usize) < self.expressions.len()
            }
            RelationKind::SubqueryAlias(alias) => {
                (alias.input.0 as usize) < max_rel_rank && self.symbols.contains(alias.alias)
            }
            RelationKind::Empty(_) | RelationKind::FragmentInput(_) => true,
            RelationKind::ExchangeWrite(write) => {
                let input_ok = (write.input.0 as usize) < max_rel_rank;
                let dist_ok = match &write.distribution {
                    ExchangeDistribution::Hash { keys, .. } => {
                        self.expr_ids_in_bounds(keys.as_slice())
                    }
                    _ => true,
                };
                input_ok && dist_ok
            }
            RelationKind::ExchangeRead(read) => (read.producer.0 as usize) < max_rel_rank,
        }
    }

    fn source_syntax_valid(&self, syntax: &SourceSyntax) -> bool {
        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                !name.is_empty()
                    && self.symbols_all_valid(name.as_slice())
                    && self.source_options_valid(options.as_slice())
            }
            SourceSyntax::DataSource {
                format,
                paths,
                options,
            } => {
                let fmt_ok = match format {
                    Some(fmt) => self.symbols.contains(*fmt),
                    None => true,
                };
                fmt_ok
                    && self.symbols_all_valid(paths.as_slice())
                    && self.source_options_valid(options.as_slice())
            }
        }
    }

    fn source_options_valid(&self, options: &[SourceOption]) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < options.len() && ok {
            let opt = options[idx];
            if !self.symbols.contains(opt.key) || !self.symbols.contains(opt.value) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn command_edges_valid(&self, command: &Command, max_cmd_rank: usize) -> bool {
        if let Deferred::Ready(schema) = &command.schema
            && !self.schema_valid(schema)
        {
            return false;
        }
        match command.kind {
            CommandKind::Noop => true,
            CommandKind::Explain { target } => match target {
                PlanRoot::Relation(rid) => (rid.0 as usize) < self.relations.len(),
                PlanRoot::Command(cid) => (cid.0 as usize) < max_cmd_rank,
            },
        }
    }

    fn validate_all_types(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.types.len() && ok {
            if !self.data_type_edges_valid(&self.types[idx], idx) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn validate_all_values(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.values.len() && ok {
            match self.values.get(ValueId(idx as u32)) {
                Some(val) => {
                    if !self.value_edges_valid(val, idx) {
                        ok = false;
                    }
                }
                None => ok = false,
            }
            idx += 1;
        }
        ok
    }

    fn source_def_valid(&self, src: &SourceDefinition) -> bool {
        self.symbols.contains(src.key.format)
            && self.symbols.contains(src.key.identifier)
            && self.schema_valid(&src.schema)
    }

    fn validate_all_sources(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.resources.sources.len() && ok {
            if !self.source_def_valid(&self.resources.sources[idx]) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn snapshot_def_valid(&self, snap: &SnapshotDefinition) -> bool {
        self.resources.source(snap.source).is_some() && self.symbols.contains(snap.key.version)
    }

    fn validate_all_snapshots(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.resources.snapshots.len() && ok {
            if !self.snapshot_def_valid(&self.resources.snapshots[idx]) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn function_def_valid(&self, func: &crate::graph::resources::FunctionDefinition) -> bool {
        self.symbols.contains(func.key.name) && self.symbols.contains(func.primitive.name)
    }

    fn validate_all_functions(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.resources.functions.len() && ok {
            if !self.function_def_valid(&self.resources.functions[idx]) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn validate_all_expressions(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.expressions.len() && ok {
            if !self.expression_edges_valid(&self.expressions[idx], idx) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn validate_all_relations(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.relations.len() && ok {
            if !self.relation_edges_valid(&self.relations[idx], idx) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn validate_all_commands(&self) -> bool {
        let mut idx: usize = 0;
        let mut ok = true;
        while idx < self.commands.len() && ok {
            if !self.command_edges_valid(&self.commands[idx], idx) {
                ok = false;
            }
            idx += 1;
        }
        ok
    }

    fn root_valid(&self) -> bool {
        match self.root {
            PlanRoot::Relation(rid) => (rid.0 as usize) < self.relations.len(),
            PlanRoot::Command(cid) => (cid.0 as usize) < self.commands.len(),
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
            PlanRoot::Relation(rid) => stack.push(rid),
            PlanRoot::Command(cid) => {
                if let Some(cmd) = self.command(cid)
                    && let CommandKind::Explain {
                        target: PlanRoot::Relation(rid),
                    } = cmd.kind
                {
                    stack.push(rid);
                }
            }
        }
        while let Some(rid) = stack.pop() {
            let idx = rid.0 as usize;
            if idx < reachable.len() && !reachable[idx] {
                reachable[idx] = true;
                if let Some(rel) = self.relation(rid) {
                    match &rel.kind {
                        RelationKind::Scan(_)
                        | RelationKind::Empty(_)
                        | RelationKind::FragmentInput(_) => {}
                        RelationKind::Project(p) => stack.push(p.input),
                        RelationKind::Filter(f) => stack.push(f.input),
                        RelationKind::SubqueryAlias(a) => stack.push(a.input),
                        RelationKind::ExchangeWrite(w) => stack.push(w.input),
                        RelationKind::ExchangeRead(r) => stack.push(r.producer),
                    }
                }
            }
        }
        reachable
    }

    fn push_select_item_expr(item: &SelectItem, stack: &mut Vec<ExpressionId>) {
        if let SelectItem::Expression { expr, .. } = item {
            stack.push(*expr);
        }
    }

    fn collect_relation_root_exprs(rel: &Relation, stack: &mut Vec<ExpressionId>) {
        match &rel.kind {
            RelationKind::Scan(scan) => {
                if let Deferred::Ready(read) = &scan.read {
                    let mut i: usize = 0;
                    while i < read.pushed_filters.len() {
                        stack.push(read.pushed_filters[i].expr);
                        i += 1;
                    }
                }
            }
            RelationKind::Project(p) => {
                let mut i: usize = 0;
                while i < p.items.len() {
                    Self::push_select_item_expr(&p.items[i], stack);
                    i += 1;
                }
            }
            RelationKind::Filter(f) => stack.push(f.predicate),
            RelationKind::ExchangeWrite(w) => {
                if let ExchangeDistribution::Hash { keys, .. } = &w.distribution {
                    let mut i: usize = 0;
                    while i < keys.len() {
                        stack.push(keys[i]);
                        i += 1;
                    }
                }
            }
            RelationKind::SubqueryAlias(_)
            | RelationKind::Empty(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_) => {}
        }
    }

    fn push_expr_children(expr: &Expression, stack: &mut Vec<ExpressionId>) {
        match &expr.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
            ExpressionKind::Unary { expr: child, .. } => stack.push(*child),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Cast(cast) => stack.push(cast.expr),
            ExpressionKind::FunctionCall(call) => {
                let mut i: usize = 0;
                while i < call.arguments.len() {
                    stack.push(call.arguments[i].expr);
                    i += 1;
                }
            }
            ExpressionKind::Alias(alias) => stack.push(alias.expr),
            ExpressionKind::Between(between) => {
                stack.push(between.expr);
                stack.push(between.low);
                stack.push(between.high);
            }
        }
    }

    /// Marks expressions reachable from the reachable relations (including pushed filters and routing keys).
    pub fn reachable_expressions(&self) -> Vec<bool> {
        let rel_reach = self.reachable_relations();
        let mut expr_reach = vec![false; self.expressions.len()];
        let mut stack: Vec<ExpressionId> = Vec::new();
        let mut ridx: usize = 0;
        while ridx < self.relations.len() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                Self::collect_relation_root_exprs(&self.relations[ridx], &mut stack);
            }
            ridx += 1;
        }
        while let Some(eid) = stack.pop() {
            let idx = eid.0 as usize;
            if idx < expr_reach.len() && !expr_reach[idx] {
                expr_reach[idx] = true;
                if let Some(expr) = self.expression(eid) {
                    Self::push_expr_children(expr, &mut stack);
                }
            }
        }
        expr_reach
    }

    fn compact_expressions(
        &self,
        expr_reach: &[bool],
    ) -> PlanResult<(Vec<Expression>, Vec<Option<ExpressionId>>)> {
        let mut expr_remap: Vec<Option<ExpressionId>> = vec![None; self.expressions.len()];
        let mut new_expressions: Vec<Expression> = Vec::new();
        let mut idx: usize = 0;
        let mut err: Option<PlanError> = None;
        while idx < self.expressions.len() && err.is_none() {
            if idx < expr_reach.len() && expr_reach[idx] {
                match remap_expression(&self.expressions[idx], expr_remap.as_slice()) {
                    Ok(remapped) => {
                        let new_id = ExpressionId(new_expressions.len() as u32);
                        new_expressions.push(remapped);
                        expr_remap[idx] = Some(new_id);
                    }
                    Err(e) => err = Some(e),
                }
            }
            idx += 1;
        }
        match err {
            Some(e) => Err(e),
            None => Ok((new_expressions, expr_remap)),
        }
    }

    fn compact_relations(
        &self,
        rel_reach: &[bool],
        expr_remap: &[Option<ExpressionId>],
    ) -> PlanResult<(Vec<Relation>, Vec<Option<RelationId>>)> {
        let mut rel_remap: Vec<Option<RelationId>> = vec![None; self.relations.len()];
        let mut new_relations: Vec<Relation> = Vec::new();
        let mut idx: usize = 0;
        let mut err: Option<PlanError> = None;
        while idx < self.relations.len() && err.is_none() {
            if idx < rel_reach.len() && rel_reach[idx] {
                match remap_relation(&self.relations[idx], rel_remap.as_slice(), expr_remap) {
                    Ok(remapped) => {
                        let new_id = RelationId(new_relations.len() as u32);
                        new_relations.push(remapped);
                        rel_remap[idx] = Some(new_id);
                    }
                    Err(e) => err = Some(e),
                }
            }
            idx += 1;
        }
        match err {
            Some(e) => Err(e),
            None => Ok((new_relations, rel_remap)),
        }
    }

    /// Compacts the graph from its root, dropping unreachable relations and expressions while
    /// preserving all reachable indices, schemas, resources, and contracts.
    pub fn compact(&self) -> PlanResult<PlanGraph> {
        if !self.validate_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let rel_reach = self.reachable_relations();
        let expr_reach = self.reachable_expressions();
        let (new_expressions, expr_remap) = self.compact_expressions(expr_reach.as_slice())?;
        let (new_relations, rel_remap) =
            self.compact_relations(rel_reach.as_slice(), expr_remap.as_slice())?;

        let mut new_commands: Vec<Command> = Vec::new();
        let new_root = match self.root {
            PlanRoot::Relation(rid) => {
                let mapped = remap_rel_id(rid, rel_remap.as_slice())?;
                PlanRoot::Relation(mapped)
            }
            PlanRoot::Command(cid) => {
                let Some(cmd) = self.command(cid) else {
                    return Err(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    });
                };
                let new_kind = match cmd.kind {
                    CommandKind::Noop => CommandKind::Noop,
                    CommandKind::Explain {
                        target: PlanRoot::Relation(rid),
                    } => {
                        let mapped = remap_rel_id(rid, rel_remap.as_slice())?;
                        CommandKind::Explain {
                            target: PlanRoot::Relation(mapped),
                        }
                    }
                    CommandKind::Explain {
                        target: PlanRoot::Command(_),
                    } => {
                        return Err(PlanError::NotImplemented { origin: cmd.origin });
                    }
                };
                new_commands.push(Command {
                    kind: new_kind,
                    schema: cmd.schema.clone(),
                    effect: cmd.effect,
                    origin: cmd.origin,
                });
                PlanRoot::Command(CommandId(0))
            }
        };

        Ok(PlanGraph {
            root: new_root,
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            types: self.types.clone(),
            values: self.values.clone(),
            expressions: new_expressions,
            relations: new_relations,
            commands: new_commands,
            resources: self.resources.clone(),
            next_attribute_id: self.next_attribute_id,
            next_site_id: self.next_site_id,
        })
    }

    /// Helper to lookup a function definition by ID.
    pub fn function(&self, id: FunctionId) -> Option<&crate::graph::resources::FunctionDefinition> {
        self.resources.function(id)
    }
}

fn remap_expr_id(id: ExpressionId, map: &[Option<ExpressionId>]) -> PlanResult<ExpressionId> {
    let idx = id.0 as usize;
    if idx < map.len() {
        let entry = map[idx];
        match entry {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        }
    } else {
        Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        })
    }
}

fn remap_rel_id(id: RelationId, map: &[Option<RelationId>]) -> PlanResult<RelationId> {
    let idx = id.0 as usize;
    if idx < map.len() {
        let entry = map[idx];
        match entry {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        }
    } else {
        Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        })
    }
}

fn remap_call_args(
    arguments: &[CallArgument],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<CallArgument>> {
    let mut args = Vec::with_capacity(arguments.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < arguments.len() && err.is_none() {
        let arg = &arguments[idx];
        match remap_expr_id(arg.expr, expr_map) {
            Ok(mapped) => args.push(CallArgument {
                name: arg.name,
                expr: mapped,
            }),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(args),
    }
}

fn remap_expression(
    expr: &Expression,
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let kind = match &expr.kind {
        ExpressionKind::Literal(tv) => ExpressionKind::Literal(*tv),
        ExpressionKind::Column(c) => ExpressionKind::Column(c.clone()),
        ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
            op: *op,
            expr: remap_expr_id(*child, expr_map)?,
        },
        ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
            op: *op,
            left: remap_expr_id(*left, expr_map)?,
            right: remap_expr_id(*right, expr_map)?,
        },
        ExpressionKind::Cast(cast) => {
            ExpressionKind::Cast(crate::graph::expression::CastExpression {
                expr: remap_expr_id(cast.expr, expr_map)?,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            })
        }
        ExpressionKind::FunctionCall(call) => {
            let args = remap_call_args(call.arguments.as_slice(), expr_map)?;
            ExpressionKind::FunctionCall(crate::graph::expression::FunctionCall {
                site: call.site,
                function: call.function.clone(),
                arguments: args,
            })
        }
        ExpressionKind::Alias(alias) => {
            ExpressionKind::Alias(crate::graph::expression::AliasSyntax {
                expr: remap_expr_id(alias.expr, expr_map)?,
                name: alias.name,
                metadata: alias.metadata.clone(),
            })
        }
        ExpressionKind::Between(between) => {
            ExpressionKind::Between(crate::graph::expression::BetweenSyntax {
                expr: remap_expr_id(between.expr, expr_map)?,
                low: remap_expr_id(between.low, expr_map)?,
                high: remap_expr_id(between.high, expr_map)?,
                negated: between.negated,
            })
        }
    };
    Ok(Expression {
        kind,
        field: expr.field.clone(),
        properties: expr.properties,
        origin: expr.origin,
    })
}

fn remap_pushed_filters(
    filters: &[PushedFilter],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<PushedFilter>> {
    let mut pushed = Vec::with_capacity(filters.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < filters.len() && err.is_none() {
        let pf = filters[idx];
        match remap_expr_id(pf.expr, expr_map) {
            Ok(mapped) => pushed.push(PushedFilter {
                expr: mapped,
                exact: pf.exact,
            }),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(pushed),
    }
}

fn remap_select_item(
    item: &SelectItem,
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            let mapped = remap_expr_id(*expr, expr_map)?;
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
    items_in: &[SelectItem],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(items_in.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < items_in.len() && err.is_none() {
        match remap_select_item(&items_in[idx], expr_map) {
            Ok(mapped) => items.push(mapped),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(items),
    }
}

fn remap_expr_list(
    keys: &[ExpressionId],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<ExpressionId>> {
    let mut mapped_keys = Vec::with_capacity(keys.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < keys.len() && err.is_none() {
        match remap_expr_id(keys[idx], expr_map) {
            Ok(mapped) => mapped_keys.push(mapped),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(mapped_keys),
    }
}

fn remap_relation(
    rel: &Relation,
    rel_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let kind = match &rel.kind {
        RelationKind::Scan(scan) => {
            let read = match &scan.read {
                Deferred::Pending(_) => Deferred::pending(),
                Deferred::Ready(r) => {
                    let pushed = remap_pushed_filters(r.pushed_filters.as_slice(), expr_map)?;
                    Deferred::Ready(crate::graph::relation::ScanRead {
                        projection: r.projection.clone(),
                        pushed_filters: pushed,
                        partition_count: r.partition_count,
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
            let items = remap_select_items(project.items.as_slice(), expr_map)?;
            RelationKind::Project(crate::graph::relation::Project {
                input: remap_rel_id(project.input, rel_map)?,
                items,
            })
        }
        RelationKind::Filter(filter) => RelationKind::Filter(crate::graph::relation::Filter {
            input: remap_rel_id(filter.input, rel_map)?,
            predicate: remap_expr_id(filter.predicate, expr_map)?,
        }),
        RelationKind::SubqueryAlias(alias) => {
            RelationKind::SubqueryAlias(crate::graph::relation::SubqueryAlias {
                input: remap_rel_id(alias.input, rel_map)?,
                alias: alias.alias,
            })
        }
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
                    let mapped_keys = remap_expr_list(keys.as_slice(), expr_map)?;
                    ExchangeDistribution::Hash {
                        keys: mapped_keys,
                        partitions: *partitions,
                    }
                }
            };
            RelationKind::ExchangeWrite(crate::graph::relation::ExchangeWrite {
                input: remap_rel_id(write.input, rel_map)?,
                distribution,
                mode: write.mode,
                placement: write.placement,
            })
        }
        RelationKind::ExchangeRead(read) => {
            RelationKind::ExchangeRead(crate::graph::relation::ExchangeRead {
                producer: remap_rel_id(read.producer, rel_map)?,
                mode: read.mode,
            })
        }
        RelationKind::FragmentInput(fid) => RelationKind::FragmentInput(*fid),
    };
    Ok(Relation {
        kind,
        schema: rel.schema.clone(),
        origin: rel.origin,
    })
}
