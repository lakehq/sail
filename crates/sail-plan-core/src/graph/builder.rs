// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
#[cfg(not(lean))]
use crate::graph::command::Command;
use crate::graph::data_type::{Attribute, DataType, Field};
use crate::graph::deferred::Deferred;
#[cfg(not(lean))]
use crate::graph::expression::{
    BinaryOperator, CaseExpression, CastExpression, CastNaming, ColumnReference,
    ExpressionProperties, InListExpression, LikeExpression, UnaryOperator, UnresolvedColumn,
};
use crate::graph::expression::{
    CallArgument, Expression, ExpressionKind, FunctionCall, FunctionSyntax, SortOrderExpression,
};
use crate::graph::id::{
    AttributeId, CommandId, DataTypeId, ExpressionId, RelationId, SiteId, SnapshotId, SourceId,
    SymbolId, ValueId,
};
#[cfg(not(lean))]
use crate::graph::id::{FunctionId, OriginId};
use crate::graph::origin::Origin;
use crate::graph::relation::Relation;
use crate::graph::resources::{SnapshotDefinition, SourceDefinition};
use crate::graph::symbol::format_generated_column_name;
#[cfg(not(lean))]
use crate::graph::value::TypedValue;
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
        if current_length >= u32::MAX as usize {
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
        if current_length >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.values.add(value)
    }

    /// Adds an expression without changing the graph root.
    pub fn add_expression(&mut self, expression: Expression) -> PlanResult<ExpressionId> {
        let next = self.expressions.len();
        if next >= u32::MAX as usize {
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
    #[cfg(not(lean))]
    pub fn add_command(&mut self, command: Command) -> PlanResult<CommandId> {
        let next = self.commands.len();
        if next >= u32::MAX as usize {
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

    /// Sets an existing relation as root after constructing an auxiliary branch.
    pub fn set_relation_root(&mut self, id: RelationId) -> PlanResult<()> {
        if (id.0 as usize) >= self.relations.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.root = PlanRoot::Relation(id);
        Ok(())
    }

    /// Sets an existing command as root.
    #[cfg(not(lean))]
    pub fn set_command_root(&mut self, id: CommandId) -> PlanResult<()> {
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
        if next >= u32::MAX as usize {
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

    /// Extracts a closed, compacted subgraph rooted at `root` without cloning the full graph.
    pub fn extract_relation_subgraph(&self, root: RelationId) -> PlanResult<Self> {
        if (root.0 as usize) >= self.relations.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.compact_from_root(PlanRoot::Relation(root))
    }

    /// Extracts a closed, compacted subgraph rooted at command `root` without cloning the full
    /// graph.
    pub fn extract_command_subgraph(&self, root: CommandId) -> PlanResult<Self> {
        if (root.0 as usize) >= self.commands.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        self.compact_from_root(PlanRoot::Command(root))
    }

    /// Extracts a closed, compacted one-row `Project([expr]) -> Empty(produce_one_row=true)`
    /// evaluation graph for an expression that may contain subqueries.
    pub fn extract_expression_eval_graph(
        &self,
        expr: ExpressionId,
        origin: Origin,
    ) -> PlanResult<Self> {
        if (expr.0 as usize) >= self.expressions.len() {
            return Err(PlanError::InvalidIndex { origin });
        }
        let mut cloned = self.clone();
        let empty_id = cloned.add_relation(Relation::new(
            crate::graph::RelationKind::Empty(crate::graph::Empty {
                produce_one_row: true,
            }),
            origin,
        ))?;
        let proj_id = cloned.add_relation(Relation::new(
            crate::graph::RelationKind::Project(crate::graph::Project {
                input: empty_id,
                items: alloc::vec![crate::graph::SelectItem::Expression {
                    expression: expr,
                    alias: None,
                    metadata: None,
                }],
            }),
            origin,
        ))?;
        cloned.compact_from_root(PlanRoot::Relation(proj_id))
    }

    // --- Shared Graph Builder Helpers ---

    /// Builds a typed literal expression with constant, non-fallible properties.
    #[cfg(not(lean))]
    pub fn add_literal(
        &mut self,
        typed_value: TypedValue,
        name: SymbolId,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let nullable = typed_value.value.is_none();
        self.add_expression(Expression {
            kind: ExpressionKind::Literal(typed_value),
            field: Deferred::Ready(Field::new(name, typed_value.data_type, nullable)),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })
    }

    /// Builds an unresolved column reference expression.
    #[cfg(not(lean))]
    pub fn add_unresolved_column(
        &mut self,
        qualifier: Vec<SymbolId>,
        name: SymbolId,
        plan_id: Option<i64>,
        is_metadata_column: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier,
                name,
                plan_id,
                is_metadata_column,
                resolved_index: None,
            })),
            origin,
        ))
    }

    /// Builds a column reference expression from a `ColumnReference`.
    #[cfg(not(lean))]
    pub fn add_column(
        &mut self,
        reference: ColumnReference,
        field: Deferred<Field>,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression {
            kind: ExpressionKind::Column(reference),
            field,
            properties,
            origin,
        })
    }

    /// Builds an unresolved unary operator expression.
    #[cfg(not(lean))]
    pub fn add_unary(
        &mut self,
        operator: UnaryOperator,
        expression: ExpressionId,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Unary {
                operator,
                expression,
            },
            origin,
        ))
    }

    /// Builds an unresolved binary operator expression.
    #[cfg(not(lean))]
    pub fn add_binary(
        &mut self,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            origin,
        ))
    }

    /// Builds an unresolved cast expression.
    #[cfg(not(lean))]
    pub fn add_cast(
        &mut self,
        expression: ExpressionId,
        target_type: DataTypeId,
        naming: CastNaming,
        is_try: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression,
                target_type,
                naming,
                is_try,
            }),
            origin,
        ))
    }

    /// Builds a typed cast expression with explicit result field and semantic properties.
    #[cfg(not(lean))]
    pub fn add_typed_cast(
        &mut self,
        expression: ExpressionId,
        target_type: DataTypeId,
        naming: CastNaming,
        is_try: bool,
        field: Field,
        properties: ExpressionProperties,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression,
                target_type,
                naming,
                is_try,
            }),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    /// Builds an unresolved CASE expression.
    #[cfg(not(lean))]
    pub fn add_case(
        &mut self,
        operand: Option<ExpressionId>,
        when_then: Vec<(ExpressionId, ExpressionId)>,
        else_expression: Option<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Case(CaseExpression {
                operand,
                when_then,
                else_expression,
            }),
            origin,
        ))
    }

    /// Builds an unresolved IN-list expression.
    #[cfg(not(lean))]
    pub fn add_in_list(
        &mut self,
        expression: ExpressionId,
        list: Vec<ExpressionId>,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::InList(InListExpression {
                expression,
                list,
                negated,
            }),
            origin,
        ))
    }

    /// Builds an unresolved LIKE expression.
    #[cfg(not(lean))]
    pub fn add_like(
        &mut self,
        expression: ExpressionId,
        pattern: ExpressionId,
        negated: bool,
        escape_char: Option<u32>,
        case_insensitive: bool,
        is_similar_to: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression::new(
            ExpressionKind::Like(LikeExpression {
                expression,
                pattern,
                negated,
                escape_char,
                case_insensitive,
                is_similar_to,
            }),
            origin,
        ))
    }

    /// Builds an unresolved named function call with a freshly allocated site ID.
    #[expect(clippy::too_many_arguments)]
    pub fn add_named_call(
        &mut self,
        name: Vec<SymbolId>,
        arguments: Vec<CallArgument>,
        is_distinct: bool,
        is_user_defined: bool,
        is_internal: Option<bool>,
        ignore_nulls: Option<bool>,
        filter: Option<ExpressionId>,
        order_by: Vec<SortOrderExpression>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let site = self.allocate_site_id()?;
        self.add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Pending(FunctionSyntax {
                    name,
                    inline_id: None,
                    inline_is_aggregate: false,
                    is_distinct,
                    is_user_defined,
                    is_internal,
                    ignore_nulls,
                    filter,
                    order_by: order_by.clone(),
                    capabilities: Deferred::pending(),
                    output_field_names: Vec::new(),
                }),
                arguments,
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct,
                ignore_nulls,
                filter,
                order_by,
            }),
            origin,
        ))
    }

    /// Builds an unresolved internal system-generated built-in call that bypasses user shadowing.
    pub fn add_system_call(
        &mut self,
        name: SymbolId,
        arguments: Vec<CallArgument>,
        is_distinct: bool,
        ignore_nulls: Option<bool>,
        filter: Option<ExpressionId>,
        order_by: Vec<SortOrderExpression>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_named_call(
            vec![name],
            arguments,
            is_distinct,
            false,
            Some(true),
            ignore_nulls,
            filter,
            order_by,
            origin,
        )
    }

    /// Builds an unresolved inline user-defined function call referencing an operation-wide
    /// `inline_id` without fabricating synthetic function names.
    #[cfg(not(lean))]
    pub fn add_inline_call(
        &mut self,
        display_name: SymbolId,
        inline_id: u32,
        inline_is_aggregate: bool,
        arguments: Vec<CallArgument>,
        is_distinct: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let site = self.allocate_site_id()?;
        self.add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Pending(FunctionSyntax {
                    name: vec![display_name],
                    inline_id: Some(inline_id),
                    inline_is_aggregate,
                    is_distinct,
                    is_user_defined: true,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: Vec::new(),
                    capabilities: Deferred::pending(),
                    output_field_names: Vec::new(),
                }),
                arguments,
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            origin,
        ))
    }

    /// Builds a bound function call with an existing `FunctionId`, result field, and properties.
    #[cfg(not(lean))]
    #[expect(clippy::too_many_arguments)]
    pub fn add_bound_call(
        &mut self,
        function_id: FunctionId,
        arguments: Vec<CallArgument>,
        is_distinct: bool,
        ignore_nulls: Option<bool>,
        filter: Option<ExpressionId>,
        order_by: Vec<SortOrderExpression>,
        field: Field,
        properties: ExpressionProperties,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let site = self.allocate_site_id()?;
        self.add_expression(Expression {
            kind: ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Ready(function_id),
                arguments,
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct,
                ignore_nulls,
                filter,
                order_by,
            }),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    /// Builds an expression fragment parameter placeholder slot.
    #[cfg(not(lean))]
    pub fn add_argument_slot(
        &mut self,
        index: u32,
        field: Field,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        self.add_expression(Expression {
            kind: ExpressionKind::ArgumentSlot(index),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    }

    /// Remaps every `Origin` handle across relations, expressions, and commands: non-empty
    /// origins are shifted by `offset`, while `Origin::none()` nodes receive `fallback` so an
    /// imported view or fragment retains both specific source spans and nested scope context.
    #[cfg(not(lean))]
    pub fn remap_origins(&mut self, offset: u32, fallback: Origin) {
        let map_origin = |orig: Origin| match orig.id {
            Some(id) => Origin::new(OriginId(id.0.saturating_add(offset))),
            None => fallback,
        };
        let mut r = 0usize;
        while r < self.relations.len() {
            self.relations[r].origin = map_origin(self.relations[r].origin);
            r += 1;
        }
        let mut e = 0usize;
        while e < self.expressions.len() {
            self.expressions[e].origin = map_origin(self.expressions[e].origin);
            e += 1;
        }
        let mut c = 0usize;
        while c < self.commands.len() {
            self.commands[c].origin = map_origin(self.commands[c].origin);
            c += 1;
        }
    }

    /// Replaces every `Origin` handle across relations, expressions, and commands with
    /// `fallback`. Used when importing a stored fragment whose own origin table is empty.
    #[cfg(not(lean))]
    pub fn reset_origins(&mut self, fallback: Origin) {
        let mut r = 0usize;
        while r < self.relations.len() {
            self.relations[r].origin = fallback;
            r += 1;
        }
        let mut e = 0usize;
        while e < self.expressions.len() {
            self.expressions[e].origin = fallback;
            e += 1;
        }
        let mut c = 0usize;
        while c < self.commands.len() {
            self.commands[c].origin = fallback;
            c += 1;
        }
    }
}
