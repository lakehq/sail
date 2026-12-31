// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::helpers::{
    are_dynamic_expressions_valid, are_physical_requirements_valid, are_relations_valid,
    are_schema_bindings_valid, has_relation_id, push_scope_relation_inputs,
    remap_deferred_relations, remap_dynamic_expressions,
};
use crate::graph::command::{
    AlterTableOperation, CatalogCommand, Command, CommandEffects, CommandKind,
    CommandPhysicalRequirements, DynamicExpression, DynamicExpressionStatus, InsertMode,
    ScopedExpression, TableContents, WriteCommand,
};
use crate::graph::deferred::Deferred;
use crate::graph::id::{CommandId, ExpressionId, RelationId, SiteId};
use crate::graph::origin::Origin;

impl Command {
    pub fn new(kind: CommandKind, origin: Origin) -> Self {
        Self {
            kind,
            site: None,
            schema: Deferred::pending(),
            result: Deferred::pending(),
            effects: Deferred::pending(),
            placement: Deferred::pending(),
            executable_inputs: Deferred::pending(),
            schema_bindings: Vec::new(),
            dynamic_expressions: Vec::new(),
            skipped: false,
            defer_command_expressions: false,
            analysis_round: 0,
            analysis_complete: false,
            requires_driver_handle: false,
            physical_requirements: CommandPhysicalRequirements::default(),
            origin,
        }
    }

    /// Returns whether this command requires scheduled post-input semantic analysis before
    /// optimization and physical planning.
    pub fn needs_command_analysis(&self) -> bool {
        if self.skipped || self.analysis_complete || self.site.is_none() {
            return false;
        }
        match &self.kind {
            CommandKind::Write(write) => match write {
                WriteCommand::Insert(_)
                | WriteCommand::Delete(_)
                | WriteCommand::Update(_)
                | WriteCommand::Merge(_)
                | WriteCommand::Truncate(_) => true,
                WriteCommand::Load(_) => false,
            },
            CommandKind::Catalog(catalog) => match catalog {
                CatalogCommand::CreateTable(command) => {
                    matches!(command.contents, TableContents::Query(_))
                        || !self.dynamic_expressions.is_empty()
                }
                CatalogCommand::ShowPartitions(_) => true,
                CatalogCommand::AlterTable(command) => {
                    matches!(
                        command.operation,
                        AlterTableOperation::AddCheckConstraint { .. }
                    )
                }
                CatalogCommand::CloneTable(command) => command.temporal.is_some(),
                CatalogCommand::CreateView(command) => command.columns.is_some(),
                CatalogCommand::CreateTemporaryView(command) => command.columns.is_some(),
                CatalogCommand::ListCatalogs(_)
                | CatalogCommand::CreateCatalog(_)
                | CatalogCommand::DescribeCatalog(_)
                | CatalogCommand::CommentOnCatalog(_)
                | CatalogCommand::ListDatabases(_)
                | CatalogCommand::GetDatabase(_)
                | CatalogCommand::DatabaseExists(_)
                | CatalogCommand::DescribeDatabase(_)
                | CatalogCommand::CreateDatabase(_)
                | CatalogCommand::AlterDatabase(_)
                | CatalogCommand::DropDatabase(_)
                | CatalogCommand::CommentOnDatabase(_)
                | CatalogCommand::ShowTables(_)
                | CatalogCommand::ShowTableExtended(_)
                | CatalogCommand::ListTables(_)
                | CatalogCommand::GetTable(_)
                | CatalogCommand::TableExists(_)
                | CatalogCommand::ListColumns(_)
                | CatalogCommand::ShowTableProperties(_)
                | CatalogCommand::ShowCreateTable(_)
                | CatalogCommand::DescribeTable(_)
                | CatalogCommand::DescribeQuery(_)
                | CatalogCommand::ConvertTable(_)
                | CatalogCommand::DropTable(_)
                | CatalogCommand::CommentOnTable(_)
                | CatalogCommand::CommentOnColumn(_)
                | CatalogCommand::ListViews(_)
                | CatalogCommand::DropView(_)
                | CatalogCommand::AlterView(_)
                | CatalogCommand::DropTemporaryView(_)
                | CatalogCommand::ShowFunctions(_)
                | CatalogCommand::ListFunctions(_)
                | CatalogCommand::GetFunction(_)
                | CatalogCommand::FunctionExists(_)
                | CatalogCommand::DescribeFunction(_)
                | CatalogCommand::RegisterFunction(_)
                | CatalogCommand::RegisterTableFunction(_)
                | CatalogCommand::RefreshFunction(_)
                | CatalogCommand::DropFunction(_) => false,
            },
            CommandKind::Procedure(_) => true,
            CommandKind::Maintenance(_)
            | CommandKind::Cache(_)
            | CommandKind::Session(_)
            | CommandKind::Streaming(_)
            | CommandKind::Display(_)
            | CommandKind::Explain(_)
            | CommandKind::Noop => false,
        }
    }

    pub fn with_site(mut self, site: SiteId) -> Self {
        self.site = Some(site);
        self
    }

    /// Returns the host-resolution site ID for commands resolved against host services.
    pub fn site(&self) -> Option<SiteId> {
        self.site
    }

    /// Returns the unconditional declared effects when known purely from the command kind,
    /// or `None` when effects depend on resolved host/provider metadata (for example procedures
    /// or table-kind-dependent drops).
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        if self.skipped {
            return Some(CommandEffects::read_only());
        }
        self.kind.declared_effects()
    }

    /// Computes the default ordered executable relational inputs selected by this command kind.
    pub fn default_executable_inputs(&self) -> Vec<RelationId> {
        if self.skipped {
            return Vec::new();
        }
        self.kind.default_executable_inputs()
    }

    /// Pushes all direct structural child relation IDs referenced by this command onto `out`.
    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        self.kind.push_input_relations(out);
        if let Deferred::Ready(inputs) = &self.executable_inputs {
            let mut j = 0usize;
            while j < inputs.len() {
                if !has_relation_id(out.as_slice(), inputs[j]) {
                    out.push(inputs[j]);
                }
                j += 1;
            }
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            push_scope_relation_inputs(self.dynamic_expressions[i].scope.inputs.as_slice(), out);
            i += 1;
        }
    }

    /// Pushes the ordered executable relational input slots selected for backend construction
    /// and execution lease collection.
    pub fn push_executable_relations(&self, out: &mut Vec<RelationId>) {
        match &self.executable_inputs {
            Deferred::Ready(inputs) => {
                let mut i = 0usize;
                while i < inputs.len() {
                    out.push(inputs[i]);
                    i += 1;
                }
            }
            Deferred::Pending(_) => {
                let defaults = self.default_executable_inputs();
                let mut i = 0usize;
                while i < defaults.len() {
                    out.push(defaults[i]);
                    i += 1;
                }
            }
        }
    }

    /// Pushes all direct nested command IDs referenced by this command onto `out`.
    pub fn push_nested_commands(&self, out: &mut Vec<CommandId>) {
        self.kind.push_nested_commands(out);
    }

    /// Pushes all structural root expression IDs owned by this command (including dynamic and
    /// skipped/deferred expressions) for graph integrity, remapping, and compaction.
    pub fn push_expressions(&self, out: &mut Vec<ExpressionId>) {
        self.kind.push_all_expressions(out);
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            out.push(self.dynamic_expressions[i].expression);
            i += 1;
        }
    }

    /// Pushes active root expression uses owned by this command paired with their derived
    /// visibility scope, semantic context, and slot index.
    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if self.skipped {
            return;
        }
        if !self.defer_command_expressions {
            self.kind.push_scoped_expressions(out);
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            let item = &self.dynamic_expressions[i];
            if !matches!(item.status, DynamicExpressionStatus::Failed) {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: item.expression,
                    scope: item.scope.clone(),
                    context: item.context,
                    slot,
                });
            }
            i += 1;
        }
    }

    /// Remaps every `RelationId`, `ExpressionId`, and nested `CommandId` inside this command.
    pub fn remap_ids(
        &self,
        relation_map: &[Option<RelationId>],
        expression_map: &[Option<ExpressionId>],
        command_map: &[Option<CommandId>],
    ) -> PlanResult<Command> {
        let kind = self
            .kind
            .remap_ids(relation_map, expression_map, command_map, self.origin)?;
        let executable_inputs =
            remap_deferred_relations(&self.executable_inputs, Some(relation_map), self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            Some(relation_map),
            Some(expression_map),
            self.origin,
        )?;
        Ok(Command {
            kind,
            site: self.site,
            schema: self.schema.clone(),
            result: self.result,
            effects: self.effects,
            placement: self.placement,
            executable_inputs,
            schema_bindings: self.schema_bindings.clone(),
            dynamic_expressions,
            skipped: self.skipped,
            defer_command_expressions: self.defer_command_expressions,
            analysis_round: self.analysis_round,
            analysis_complete: self.analysis_complete,
            requires_driver_handle: self.requires_driver_handle,
            physical_requirements: self.physical_requirements.clone(),
            origin: self.origin,
        })
    }

    /// Remaps only `RelationId` references inside this command.
    pub fn remap_relations(&self, relation_map: &[Option<RelationId>]) -> PlanResult<Command> {
        let kind = self.kind.remap_relations(relation_map, self.origin)?;
        let executable_inputs =
            remap_deferred_relations(&self.executable_inputs, Some(relation_map), self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            Some(relation_map),
            None,
            self.origin,
        )?;
        Ok(Command {
            kind,
            site: self.site,
            schema: self.schema.clone(),
            result: self.result,
            effects: self.effects,
            placement: self.placement,
            executable_inputs,
            schema_bindings: self.schema_bindings.clone(),
            dynamic_expressions,
            skipped: self.skipped,
            defer_command_expressions: self.defer_command_expressions,
            analysis_round: self.analysis_round,
            analysis_complete: self.analysis_complete,
            requires_driver_handle: self.requires_driver_handle,
            physical_requirements: self.physical_requirements.clone(),
            origin: self.origin,
        })
    }

    /// Replaces active scoped root expression IDs by slot index in the exact order produced by
    /// `push_scoped_expressions`, preserving occurrence isolation when two uses initially share
    /// the same `ExpressionId` under different scopes or contexts.
    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId]) {
        if self.skipped {
            return;
        }
        let mut cursor = 0usize;
        if !self.defer_command_expressions {
            self.kind
                .apply_scoped_expressions(replacements, &mut cursor);
        }
        let mut i = 0usize;
        while i < self.dynamic_expressions.len() {
            if !matches!(
                self.dynamic_expressions[i].status,
                DynamicExpressionStatus::Failed
            ) {
                if cursor < replacements.len() {
                    self.dynamic_expressions[i].expression = replacements[cursor];
                }
                cursor += 1;
            }
            i += 1;
        }
    }

    /// Remaps only `ExpressionId` references inside this command.
    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<(CommandKind, Vec<DynamicExpression>)> {
        let kind = self.kind.remap_expressions(expression_map, self.origin)?;
        let dynamic_expressions = remap_dynamic_expressions(
            self.dynamic_expressions.as_slice(),
            None,
            Some(expression_map),
            self.origin,
        )?;
        Ok((kind, dynamic_expressions))
    }

    /// Returns true when this command is an `ALTER TABLE IF EXISTS ... ADD CONSTRAINT` whose
    /// target table does not exist (no-op command), so its CHECK expression must not be analyzed
    /// against an empty schema.
    pub fn is_skipped_if_exists_check_constraint(&self) -> bool {
        if self.skipped {
            return true;
        }
        matches!(
            &self.kind,
            CommandKind::Catalog(CatalogCommand::AlterTable(alter))
                if alter.if_exists
                    && matches!(
                        alter.operation,
                        AlterTableOperation::AddCheckConstraint { .. }
                    )
        ) && self.schema_bindings.is_empty()
    }

    /// Validates every symbol, data type, metadata, relation, expression, schema binding,
    /// and nested command reference inside this command against `graph`.
    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        let schema_ok = match &self.schema {
            Deferred::Ready(schema) => graph.is_valid_schema(schema),
            Deferred::Pending(()) => true,
        };
        let executable_ok = match &self.executable_inputs {
            Deferred::Ready(inputs) => are_relations_valid(graph, inputs.as_slice()),
            Deferred::Pending(()) => true,
        };
        let bindings_ok = are_schema_bindings_valid(graph, self.schema_bindings.as_slice());
        let dynamic_ok = are_dynamic_expressions_valid(
            graph,
            self.dynamic_expressions.as_slice(),
            self.schema_bindings.len(),
        );
        let merge_binding_ok = match &self.kind {
            CommandKind::Write(WriteCommand::Merge(merge)) => match merge.target_schema_binding {
                Some(index) => (index as usize) < self.schema_bindings.len(),
                None => true,
            },
            _ => true,
        };
        let insert_binding_ok = if !self.skipped
            && !self.defer_command_expressions
            && matches!(self.schema, Deferred::Ready(_))
        {
            match &self.kind {
                CommandKind::Write(WriteCommand::Insert(insert)) => {
                    if matches!(
                        insert.mode,
                        InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
                    ) {
                        !self.schema_bindings.is_empty()
                    } else {
                        true
                    }
                }
                _ => true,
            }
        } else {
            true
        };
        let requirements_ok = are_physical_requirements_valid(graph, &self.physical_requirements);
        schema_ok
            && executable_ok
            && bindings_ok
            && dynamic_ok
            && merge_binding_ok
            && insert_binding_ok
            && requirements_ok
            && self.kind.is_valid(graph, max_command_rank)
    }
}

impl CommandKind {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        match self {
            CommandKind::Noop => Some(CommandEffects::read_only()),
            CommandKind::Explain(command) => Some(command.declared_effects()),
            CommandKind::Display(command) => Some(command.declared_effects()),
            CommandKind::Session(command) => Some(command.declared_effects()),
            CommandKind::Cache(command) => Some(command.declared_effects()),
            CommandKind::Maintenance(command) => Some(command.declared_effects()),
            CommandKind::Streaming(command) => Some(command.declared_effects()),
            CommandKind::Catalog(command) => command.declared_effects(),
            CommandKind::Write(command) => command.declared_effects(),
            CommandKind::Procedure(_) => None,
        }
    }

    pub fn default_executable_inputs(&self) -> Vec<RelationId> {
        match self {
            CommandKind::Noop | CommandKind::Explain(_) | CommandKind::Procedure(_) => Vec::new(),
            CommandKind::Display(command) => {
                let mut out = Vec::new();
                command.push_input_relations(&mut out);
                out
            }
            CommandKind::Session(command) => {
                let mut out = Vec::new();
                command.push_input_relations(&mut out);
                out
            }
            CommandKind::Streaming(command) => {
                let mut out = Vec::new();
                command.push_input_relations(&mut out);
                out
            }
            CommandKind::Cache(command) => {
                let mut out = Vec::new();
                command.push_input_relations(&mut out);
                out
            }
            CommandKind::Maintenance(_) => Vec::new(),
            CommandKind::Write(write) => match write {
                WriteCommand::Insert(command) => vec![command.input.relation],
                WriteCommand::Delete(_) | WriteCommand::Update(_) => Vec::new(),
                WriteCommand::Merge(command) => vec![command.source],
                WriteCommand::Truncate(_) | WriteCommand::Load(_) => Vec::new(),
            },
            CommandKind::Catalog(catalog) => catalog.default_executable_inputs(),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            CommandKind::Noop | CommandKind::Procedure(_) | CommandKind::Maintenance(_) => {}
            CommandKind::Explain(command) => command.push_input_relations(out),
            CommandKind::Display(command) => command.push_input_relations(out),
            CommandKind::Session(command) => command.push_input_relations(out),
            CommandKind::Cache(command) => command.push_input_relations(out),
            CommandKind::Streaming(command) => command.push_input_relations(out),
            CommandKind::Catalog(command) => command.push_input_relations(out),
            CommandKind::Write(command) => command.push_input_relations(out),
        }
    }

    pub fn push_nested_commands(&self, out: &mut Vec<CommandId>) {
        if let CommandKind::Explain(command) = self {
            command.push_nested_commands(out);
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(command) => command.push_scoped_expressions(out),
            CommandKind::Write(command) => command.push_scoped_expressions(out),
            CommandKind::Procedure(command) => command.push_scoped_expressions(out),
            CommandKind::Maintenance(command) => command.push_scoped_expressions(out),
        }
    }

    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId], cursor: &mut usize) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(command) => command.apply_scoped_expressions(replacements, cursor),
            CommandKind::Write(command) => command.apply_scoped_expressions(replacements, cursor),
            CommandKind::Procedure(command) => {
                command.apply_scoped_expressions(replacements, cursor);
            }
            CommandKind::Maintenance(command) => {
                command.apply_scoped_expressions(replacements, cursor);
            }
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => {}
            CommandKind::Catalog(command) => command.push_all_expressions(out),
            CommandKind::Write(command) => command.push_all_expressions(out),
            CommandKind::Procedure(command) => command.push_all_expressions(out),
            CommandKind::Maintenance(command) => command.push_all_expressions(out),
        }
    }

    pub fn remap_ids(
        &self,
        relation_map: &[Option<RelationId>],
        expression_map: &[Option<ExpressionId>],
        command_map: &[Option<CommandId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain(command) => Ok(CommandKind::Explain(command.remap_ids(
                Some(relation_map),
                Some(command_map),
                origin,
            )?)),
            CommandKind::Display(command) => Ok(CommandKind::Display(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Session(command) => Ok(CommandKind::Session(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Cache(command) => Ok(CommandKind::Cache(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Streaming(command) => Ok(CommandKind::Streaming(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Catalog(command) => Ok(CommandKind::Catalog(command.remap_ids(
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(command) => Ok(CommandKind::Write(command.remap_ids(
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(command) => Ok(CommandKind::Procedure(
                command.remap_expressions(Some(expression_map), origin)?,
            )),
            CommandKind::Maintenance(command) => Ok(CommandKind::Maintenance(
                command.remap_expressions(Some(expression_map), origin)?,
            )),
        }
    }

    pub fn remap_relations(
        &self,
        relation_map: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain(command) => Ok(CommandKind::Explain(command.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Display(command) => Ok(CommandKind::Display(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Session(command) => Ok(CommandKind::Session(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Cache(command) => Ok(CommandKind::Cache(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Streaming(command) => Ok(CommandKind::Streaming(
                command.remap_relations(Some(relation_map), origin)?,
            )),
            CommandKind::Catalog(command) => Ok(CommandKind::Catalog(command.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Write(command) => Ok(CommandKind::Write(command.remap_ids(
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Procedure(command) => Ok(CommandKind::Procedure(command.clone())),
            CommandKind::Maintenance(command) => Ok(CommandKind::Maintenance(command.clone())),
        }
    }

    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop
            | CommandKind::Explain(_)
            | CommandKind::Display(_)
            | CommandKind::Session(_)
            | CommandKind::Cache(_)
            | CommandKind::Streaming(_) => Ok(self.clone()),
            CommandKind::Catalog(command) => Ok(CommandKind::Catalog(command.remap_ids(
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(command) => Ok(CommandKind::Write(command.remap_ids(
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(command) => Ok(CommandKind::Procedure(
                command.remap_expressions(Some(expression_map), origin)?,
            )),
            CommandKind::Maintenance(command) => Ok(CommandKind::Maintenance(
                command.remap_expressions(Some(expression_map), origin)?,
            )),
        }
    }

    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        match self {
            CommandKind::Noop => true,
            CommandKind::Explain(command) => command.is_valid(graph, max_command_rank),
            CommandKind::Display(command) => command.is_valid(graph),
            CommandKind::Session(command) => command.is_valid(graph),
            CommandKind::Cache(command) => command.is_valid(graph),
            CommandKind::Streaming(command) => command.is_valid(graph),
            CommandKind::Catalog(command) => command.is_valid(graph),
            CommandKind::Write(command) => command.is_valid(graph),
            CommandKind::Procedure(command) => command.is_valid(graph),
            CommandKind::Maintenance(command) => command.is_valid(graph),
        }
    }
}
