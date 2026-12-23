// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::Command;
use crate::graph::data_type::{Attribute, DataType, Field};
use crate::graph::expression::Expression;
use crate::graph::id::{
    AttributeId, CommandId, DataTypeId, ExpressionId, RelationId, SiteId, SnapshotId, SourceId,
    SymbolId, ValueId,
};
use crate::graph::origin::Origin;
use crate::graph::relation::Relation;
use crate::graph::resources::{SnapshotDefinition, SourceDefinition};
use crate::graph::symbol::format_generated_column_name;
use crate::graph::value::Value;
use crate::graph::{PlanGraph, PlanRoot};

impl PlanGraph {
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

    pub fn intern_symbol_owned(&mut self, value: String) -> PlanResult<SymbolId> {
        self.symbols.intern_owned(value)
    }

    pub fn intern_generated_column_name(&mut self, position: usize) -> PlanResult<SymbolId> {
        let name = format_generated_column_name(position);
        self.intern_symbol_owned(name)
    }

    pub fn add_data_type(&mut self, data_type: DataType) -> PlanResult<DataTypeId> {
        let current_length = self.data_types.len();
        if !self.are_data_type_edges_valid(&data_type, current_length) {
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
        self.data_types.push(data_type);
        Ok(DataTypeId(current_length as u32))
    }

    pub fn add_value(&mut self, value: Value) -> PlanResult<ValueId> {
        let current_length = self.values.len();
        if !self.are_value_edges_valid(&value, current_length) {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if current_length >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.values.add(value)
    }

    /// Adds an expression without changing the graph root.
    pub fn add_expression(&mut self, expression: Expression) -> PlanResult<ExpressionId> {
        let next = self.expressions.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: expression.origin,
            });
        }
        if !self.are_expression_edges_valid(&expression, next) {
            return Err(PlanError::InvalidIndex {
                origin: expression.origin,
            });
        }
        self.expressions.push(expression);
        Ok(ExpressionId(next as u32))
    }

    /// Adds a relation atomically and updates the root to the new relation.
    pub fn add_relation(&mut self, relation: Relation) -> PlanResult<RelationId> {
        let next = self.prepare_relation(&relation)?;
        self.relations.push(relation);
        let id = RelationId(next as u32);
        self.root = PlanRoot::Relation(id);
        Ok(id)
    }

    /// Adds a relation without changing the current root.
    pub fn add_relation_detached(&mut self, relation: Relation) -> PlanResult<RelationId> {
        let next = self.prepare_relation(&relation)?;
        self.relations.push(relation);
        Ok(RelationId(next as u32))
    }

    /// Adds a command atomically and updates the root to the new command.
    pub fn add_command(&mut self, command: Command) -> PlanResult<CommandId> {
        let next = self.commands.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: command.origin,
            });
        }
        if !self.are_command_edges_valid(&command, next) {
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
        if !self.is_valid_schema(&definition.schema)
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

    fn find_data_type(&self, data_type: &DataType) -> Option<DataTypeId> {
        for (i, existing) in self.data_types.iter().enumerate() {
            if *existing == *data_type {
                return Some(DataTypeId(i as u32));
            }
        }
        None
    }

    fn prepare_relation(&self, relation: &Relation) -> PlanResult<usize> {
        let next = self.relations.len();
        if next >= self.context.planning.max_graph_nodes as usize {
            return Err(PlanError::ResourceLimit {
                origin: relation.origin,
            });
        }
        if !self.are_relation_edges_valid(relation, next) {
            return Err(PlanError::InvalidIndex {
                origin: relation.origin,
            });
        }
        Ok(next)
    }
}
