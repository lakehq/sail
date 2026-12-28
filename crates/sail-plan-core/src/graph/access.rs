// SPDX-License-Identifier: Apache-2.0

use alloc::borrow::ToOwned;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::Command;
use crate::graph::context::PlanContext;
use crate::graph::data_type::{DataType, Field, RelationSchema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{Expression, ExpressionProperties};
use crate::graph::id::{
    CommandId, DataTypeId, ExpressionId, FunctionId, RelationId, SiteId, SnapshotId, SourceId,
    SymbolId, ValueId,
};
use crate::graph::origin::Origin;
use crate::graph::relation::{Empty, Relation, RelationKind, Scan, SnapshotSelector, SourceSyntax};
use crate::graph::resources::{FunctionDefinition, PlanResources, SourceDefinition};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{Value, ValueStore};
use crate::graph::{PlanGraph, PlanRoot};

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
            data_types: Vec::new(),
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
            data_types: Vec::new(),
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
            data_types: Vec::new(),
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

    /// Updates the planning operation identifier associated with this graph.
    pub fn set_operation_id(&mut self, operation_id: u64) {
        self.context.operation_id = operation_id;
    }

    pub fn symbols(&self) -> &SymbolTable {
        &self.symbols
    }

    pub fn symbols_mut(&mut self) -> &mut SymbolTable {
        &mut self.symbols
    }

    pub fn data_types(&self) -> &[DataType] {
        self.data_types.as_slice()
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

    pub fn data_type(&self, id: DataTypeId) -> Option<&DataType> {
        self.data_types.get(id.0 as usize)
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

    pub fn command_expression_target_schema(&self, id: CommandId) -> Option<RelationSchema> {
        let cmd = self.command(id)?;
        cmd.expression_target_schema.clone()
    }

    pub fn command_mut(&mut self, id: CommandId) -> Option<&mut Command> {
        self.commands.get_mut(id.0 as usize)
    }

    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        self.resources.function(id)
    }

    /// Returns the resolved root execution placement for this graph.
    /// Relations default to `TaskPlacement::Worker`; commands use their planned placement.
    pub fn root_placement(&self) -> crate::graph::TaskPlacement {
        match self.root {
            PlanRoot::Relation(_) => crate::graph::TaskPlacement::Worker,
            PlanRoot::Command(command_id) => match self.command(command_id) {
                Some(command) => match command.placement {
                    crate::graph::Deferred::Ready(placement) => placement,
                    crate::graph::Deferred::Pending(_) => match &command.kind {
                        crate::graph::CommandKind::Explain { .. }
                        | crate::graph::CommandKind::Noop => crate::graph::TaskPlacement::Driver,
                        crate::graph::CommandKind::ShowString { .. }
                        | crate::graph::CommandKind::HtmlString { .. } => {
                            crate::graph::TaskPlacement::Worker
                        }
                        crate::graph::CommandKind::Dml(
                            crate::graph::DmlCommand::ScopedExpressions { .. },
                        ) => crate::graph::TaskPlacement::Driver,
                        crate::graph::CommandKind::Dml(_)
                        | crate::graph::CommandKind::Session(_)
                        | crate::graph::CommandKind::Catalog(_)
                        | crate::graph::CommandKind::Write(_)
                        | crate::graph::CommandKind::Procedure(_)
                        | crate::graph::CommandKind::Maintenance(_) => {
                            if command.requires_driver_handle {
                                crate::graph::TaskPlacement::Driver
                            } else {
                                crate::graph::TaskPlacement::Worker
                            }
                        }
                    },
                },
                None => crate::graph::TaskPlacement::Worker,
            },
        }
    }
}
