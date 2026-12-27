// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::{
    AlterTableOpCmd, BucketByCmd, CatalogCommand, ColumnChangeCmd, ColumnPositionCmd, Command,
    CommandEffect, CommandExprItem, CommandExprScope, CommandKind, CommandOption,
    CommandPartitionItem, CommandSortOrder, CommandTemporal, DmlAssignment, DmlCommand,
    DmlExprScope, InsertModeCmd, LakehouseTargetCmd, MaintenanceCommand, MergeActionKind,
    MergeClause, MergeClauseKind, PartitionColumnCmd, PartitionTransformCmd, ProcedureCommand,
    SaveTypeCmd, ScopedDmlExpr, SessionCommand, SnapshotReferenceOpCmd, TableColumnDefCmd,
    TableConstraintCmd, TableDefinitionCmd, TableFileFormatCmd, TableRowFormatCmd,
    ViewColumnDefCmd, WriteCommand, WriteSortColumn, WriteStreamSinkCmd, WriteToModeCmd,
};
use crate::graph::id::{CommandId, ExpressionId, RelationId, SiteId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::{PlanGraph, PlanRoot};
use crate::rewrite::{require_mapped_expression, require_mapped_relation};

impl Command {
    /// Returns the host-resolution site ID for commands resolved against host services.
    pub fn site(&self) -> Option<SiteId> {
        self.kind.site()
    }

    /// Returns the deterministic default `CommandEffect` implied by the native command kind.
    pub fn declared_effect(&self) -> CommandEffect {
        self.kind.declared_effect()
    }

    /// Pushes all direct child relation IDs referenced by this command onto `stack`.
    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        self.kind.push_input_relations(stack);
    }

    /// Pushes all direct nested command IDs referenced by this command onto `stack`.
    pub fn push_nested_commands(&self, stack: &mut Vec<CommandId>) {
        self.kind.push_nested_commands(stack);
    }

    /// Pushes all root expression IDs owned directly by this command onto `stack`.
    pub fn push_expressions(&self, stack: &mut Vec<ExpressionId>) {
        self.kind.push_expressions(stack);
    }

    /// Pushes all root expression IDs owned directly by this command paired with their explicit
    /// column visibility scope.
    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        self.kind.push_scoped_expressions(out);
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
        Ok(Command {
            kind,
            schema: self.schema.clone(),
            expression_target_schema: self.expression_target_schema.clone(),
            effect: self.effect,
            placement: self.placement,
            requires_driver_handle: self.requires_driver_handle,
            origin: self.origin,
        })
    }

    /// Remaps only `RelationId` references inside this command (leaving `ExpressionId` and
    /// `CommandId` untouched).
    pub fn remap_relations(&self, relation_map: &[Option<RelationId>]) -> PlanResult<CommandKind> {
        self.kind.remap_relations(relation_map, self.origin)
    }

    /// Remaps only `ExpressionId` references inside this command using `(from, to)` pairs or a
    /// partial `Option<ExpressionId>` map.
    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<CommandKind> {
        self.kind.remap_expressions(expression_map, self.origin)
    }

    /// Validates every symbol, data type, metadata, relation, expression, and nested command
    /// reference inside this command against `graph`.
    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        if let crate::graph::Deferred::Ready(schema) = &self.schema
            && !graph.is_valid_schema(schema)
        {
            return false;
        }
        if let Some(target_schema) = &self.expression_target_schema
            && !graph.is_valid_relation_schema(target_schema)
        {
            return false;
        }
        self.kind.is_valid(graph, max_command_rank)
    }
}

impl CommandKind {
    /// Returns the host-resolution site ID when this command requires host planning.
    pub fn site(&self) -> Option<SiteId> {
        match self {
            CommandKind::Noop
            | CommandKind::Explain { .. }
            | CommandKind::ShowString { .. }
            | CommandKind::HtmlString { .. } => None,
            CommandKind::Dml(dml) => match dml {
                DmlCommand::Delete { site, .. }
                | DmlCommand::Update { site, .. }
                | DmlCommand::Merge { site, .. } => Some(*site),
                DmlCommand::ScopedExpressions { .. } => None,
            },
            CommandKind::Session(cmd) => Some(cmd.site()),
            CommandKind::Catalog(cmd) => Some(cmd.site()),
            CommandKind::Write(cmd) => Some(cmd.site()),
            CommandKind::Procedure(cmd) => Some(cmd.site()),
            CommandKind::Maintenance(cmd) => Some(cmd.site()),
        }
    }

    /// Returns the portable default `CommandEffect` for this native command.
    pub fn declared_effect(&self) -> CommandEffect {
        match self {
            CommandKind::Noop
            | CommandKind::Explain { .. }
            | CommandKind::ShowString { .. }
            | CommandKind::HtmlString { .. } => CommandEffect::ReadOnly,
            CommandKind::Dml(dml) => match dml {
                DmlCommand::Delete { .. }
                | DmlCommand::Update { .. }
                | DmlCommand::Merge { .. } => CommandEffect::DataPublication,
                DmlCommand::ScopedExpressions { .. } => CommandEffect::ReadOnly,
            },
            CommandKind::Session(cmd) => cmd.declared_effect(),
            CommandKind::Catalog(cmd) => cmd.declared_effect(),
            CommandKind::Write(cmd) => cmd.declared_effect(),
            CommandKind::Procedure(_) => CommandEffect::CatalogMetadata,
            CommandKind::Maintenance(cmd) => cmd.declared_effect(),
        }
    }

    /// Pushes all direct input relation IDs referenced by this command onto `stack`.
    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match self {
            CommandKind::Noop => {}
            CommandKind::Explain { target, .. } => {
                if let PlanRoot::Relation(relation_id) = target {
                    stack.push(*relation_id);
                }
            }
            CommandKind::ShowString { input, .. } | CommandKind::HtmlString { input, .. } => {
                stack.push(*input);
            }
            CommandKind::Dml(dml) => dml.push_input_relations(stack),
            CommandKind::Session(_) | CommandKind::Procedure(_) => {}
            CommandKind::Catalog(cmd) => cmd.push_input_relations(stack),
            CommandKind::Write(cmd) => cmd.push_input_relations(stack),
            CommandKind::Maintenance(cmd) => cmd.push_input_relations(stack),
        }
    }

    /// Pushes all direct nested command IDs referenced by this command onto `stack`.
    pub fn push_nested_commands(&self, stack: &mut Vec<CommandId>) {
        if let CommandKind::Explain {
            target: PlanRoot::Command(command_id),
            ..
        } = self
        {
            stack.push(*command_id);
        }
    }

    /// Pushes all root expression IDs owned directly by this command onto `stack`.
    pub fn push_expressions(&self, stack: &mut Vec<ExpressionId>) {
        let mut scoped = Vec::new();
        self.push_scoped_expressions(&mut scoped);
        let mut i = 0usize;
        while i < scoped.len() {
            stack.push(scoped[i].expression);
            i += 1;
        }
        if let CommandKind::Write(WriteCommand::InsertInto {
            mode, partition, ..
        }) = self
        {
            for item in partition {
                if let Some(expr) = item.value {
                    stack.push(expr);
                }
            }
            if let InsertModeCmd::ReplaceOn { condition, .. } = mode {
                stack.push(*condition);
            }
        }
    }

    /// Pushes all root expression IDs owned directly by this command with their visibility scope.
    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            CommandKind::Noop
            | CommandKind::Explain { .. }
            | CommandKind::ShowString { .. }
            | CommandKind::HtmlString { .. }
            | CommandKind::Session(_) => {}
            CommandKind::Dml(dml) => dml.push_scoped_expressions(out),
            CommandKind::Catalog(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Write(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Procedure(cmd) => cmd.push_scoped_expressions(out),
            CommandKind::Maintenance(cmd) => cmd.push_scoped_expressions(out),
        }
    }

    /// Remaps every `RelationId`, `ExpressionId`, and nested `CommandId` inside this command.
    pub fn remap_ids(
        &self,
        relation_map: &[Option<RelationId>],
        expression_map: &[Option<ExpressionId>],
        command_map: &[Option<CommandId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain { mode, target } => {
                let mapped_target = match *target {
                    PlanRoot::Relation(rel_id) => {
                        PlanRoot::Relation(require_mapped_relation(relation_map, rel_id, origin)?)
                    }
                    PlanRoot::Command(cmd_id) => {
                        PlanRoot::Command(require_mapped_command(command_map, cmd_id, origin)?)
                    }
                };
                Ok(CommandKind::Explain {
                    mode: *mode,
                    target: mapped_target,
                })
            }
            CommandKind::ShowString {
                input,
                num_rows,
                truncate,
                vertical,
            } => Ok(CommandKind::ShowString {
                input: require_mapped_relation(relation_map, *input, origin)?,
                num_rows: *num_rows,
                truncate: *truncate,
                vertical: *vertical,
            }),
            CommandKind::HtmlString {
                input,
                num_rows,
                truncate,
            } => Ok(CommandKind::HtmlString {
                input: require_mapped_relation(relation_map, *input, origin)?,
                num_rows: *num_rows,
                truncate: *truncate,
            }),
            CommandKind::Dml(dml) => Ok(CommandKind::Dml(remap_dml_command(
                dml,
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Session(cmd) => Ok(CommandKind::Session(cmd.clone())),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(remap_catalog_command(
                cmd,
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(remap_write_command(
                cmd,
                Some(relation_map),
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(remap_procedure_command(
                cmd,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(
                remap_maintenance_command(cmd, Some(relation_map), Some(expression_map), origin)?,
            )),
        }
    }

    /// Remaps only `RelationId` references inside this command.
    pub fn remap_relations(
        &self,
        relation_map: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop => Ok(CommandKind::Noop),
            CommandKind::Explain { mode, target } => {
                let mapped_target = match *target {
                    PlanRoot::Relation(rel_id) => {
                        PlanRoot::Relation(require_mapped_relation(relation_map, rel_id, origin)?)
                    }
                    PlanRoot::Command(cmd_id) => PlanRoot::Command(cmd_id),
                };
                Ok(CommandKind::Explain {
                    mode: *mode,
                    target: mapped_target,
                })
            }
            CommandKind::ShowString {
                input,
                num_rows,
                truncate,
                vertical,
            } => Ok(CommandKind::ShowString {
                input: require_mapped_relation(relation_map, *input, origin)?,
                num_rows: *num_rows,
                truncate: *truncate,
                vertical: *vertical,
            }),
            CommandKind::HtmlString {
                input,
                num_rows,
                truncate,
            } => Ok(CommandKind::HtmlString {
                input: require_mapped_relation(relation_map, *input, origin)?,
                num_rows: *num_rows,
                truncate: *truncate,
            }),
            CommandKind::Dml(dml) => Ok(CommandKind::Dml(remap_dml_command(
                dml,
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Session(cmd) => Ok(CommandKind::Session(cmd.clone())),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(remap_catalog_command(
                cmd,
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(remap_write_command(
                cmd,
                Some(relation_map),
                None,
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(cmd.clone())),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(
                remap_maintenance_command(cmd, Some(relation_map), None, origin)?,
            )),
        }
    }

    /// Remaps only `ExpressionId` references inside this command.
    pub fn remap_expressions(
        &self,
        expression_map: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<CommandKind> {
        match self {
            CommandKind::Noop
            | CommandKind::Explain { .. }
            | CommandKind::ShowString { .. }
            | CommandKind::HtmlString { .. }
            | CommandKind::Session(_) => Ok(self.clone()),
            CommandKind::Dml(dml) => Ok(CommandKind::Dml(remap_dml_command(
                dml,
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Catalog(cmd) => Ok(CommandKind::Catalog(remap_catalog_command(
                cmd,
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Write(cmd) => Ok(CommandKind::Write(remap_write_command(
                cmd,
                None,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Procedure(cmd) => Ok(CommandKind::Procedure(remap_procedure_command(
                cmd,
                Some(expression_map),
                origin,
            )?)),
            CommandKind::Maintenance(cmd) => Ok(CommandKind::Maintenance(
                remap_maintenance_command(cmd, None, Some(expression_map), origin)?,
            )),
        }
    }

    /// Validates all arena references in this command against `graph`.
    pub fn is_valid(&self, graph: &PlanGraph, max_command_rank: usize) -> bool {
        match self {
            CommandKind::Noop => true,
            CommandKind::Explain { target, .. } => match *target {
                PlanRoot::Relation(rel_id) => (rel_id.0 as usize) < graph.relations().len(),
                PlanRoot::Command(cmd_id) => (cmd_id.0 as usize) < max_command_rank,
            },
            CommandKind::ShowString { input, .. } | CommandKind::HtmlString { input, .. } => {
                (input.0 as usize) < graph.relations().len()
            }
            CommandKind::Dml(dml) => is_valid_dml_command(graph, dml),
            CommandKind::Session(cmd) => is_valid_session_command(graph, cmd),
            CommandKind::Catalog(cmd) => is_valid_catalog_command(graph, cmd),
            CommandKind::Write(cmd) => is_valid_write_command(graph, cmd),
            CommandKind::Procedure(cmd) => is_valid_procedure_command(graph, cmd),
            CommandKind::Maintenance(cmd) => is_valid_maintenance_command(graph, cmd),
        }
    }
}

impl DmlCommand {
    /// Pushes all direct input relation IDs referenced by this DML command onto `stack`.
    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match self {
            DmlCommand::Delete { target, .. } | DmlCommand::Update { target, .. } => {
                stack.push(*target);
            }
            DmlCommand::Merge { target, source, .. } => {
                stack.push(*target);
                stack.push(*source);
            }
            DmlCommand::ScopedExpressions { target, source, .. } => {
                stack.push(*target);
                if let Some(src) = source {
                    stack.push(*src);
                }
            }
        }
    }

    /// Pushes all root expression IDs owned by this DML command onto `stack`.
    pub fn push_expressions(&self, stack: &mut Vec<ExpressionId>) {
        let mut scoped = Vec::new();
        self.push_scoped_expressions(&mut scoped);
        let mut i = 0usize;
        while i < scoped.len() {
            stack.push(scoped[i].expression);
            i += 1;
        }
    }

    /// Pushes all root expression IDs owned by this DML command with their explicit DML scopes.
    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            DmlCommand::Delete { condition, .. } => {
                if let Some(cond) = condition {
                    out.push(CommandExprItem {
                        expression: *cond,
                        scope: CommandExprScope::Dml(DmlExprScope::Target),
                    });
                }
            }
            DmlCommand::Update {
                condition,
                assignments,
                ..
            } => {
                if let Some(cond) = condition {
                    out.push(CommandExprItem {
                        expression: *cond,
                        scope: CommandExprScope::Dml(DmlExprScope::Target),
                    });
                }
                for assignment in assignments {
                    out.push(CommandExprItem {
                        expression: assignment.value,
                        scope: CommandExprScope::Dml(DmlExprScope::Target),
                    });
                }
            }
            DmlCommand::Merge {
                match_condition,
                clauses,
                ..
            } => {
                out.push(CommandExprItem {
                    expression: *match_condition,
                    scope: CommandExprScope::Dml(DmlExprScope::TargetAndSource),
                });
                for clause in clauses {
                    let scope = match clause.kind {
                        MergeClauseKind::Matched => DmlExprScope::TargetAndSource,
                        MergeClauseKind::NotMatchedByTarget => DmlExprScope::Source,
                        MergeClauseKind::NotMatchedBySource => DmlExprScope::Target,
                    };
                    if let Some(cond) = clause.condition {
                        out.push(CommandExprItem {
                            expression: cond,
                            scope: CommandExprScope::Dml(scope),
                        });
                    }
                    match &clause.action {
                        MergeActionKind::Delete
                        | MergeActionKind::UpdateAll
                        | MergeActionKind::InsertAll => {}
                        MergeActionKind::UpdateSet(assignments) => {
                            for assignment in assignments {
                                out.push(CommandExprItem {
                                    expression: assignment.value,
                                    scope: CommandExprScope::Dml(scope),
                                });
                            }
                        }
                        MergeActionKind::InsertColumns { values, .. } => {
                            for &val in values {
                                out.push(CommandExprItem {
                                    expression: val,
                                    scope: CommandExprScope::Dml(scope),
                                });
                            }
                        }
                    }
                }
            }
            DmlCommand::ScopedExpressions { items, .. } => {
                for item in items {
                    out.push(CommandExprItem {
                        expression: item.expression,
                        scope: CommandExprScope::Dml(item.scope),
                    });
                }
            }
        }
    }
}

impl SessionCommand {
    pub fn site(&self) -> SiteId {
        match self {
            SessionCommand::CurrentCatalog { site }
            | SessionCommand::SetCurrentCatalog { site, .. }
            | SessionCommand::CurrentDatabase { site }
            | SessionCommand::SetCurrentDatabase { site, .. }
            | SessionCommand::SetCurrentNamespace { site, .. }
            | SessionCommand::SetVariable { site, .. }
            | SessionCommand::ResetVariable { site, .. } => *site,
        }
    }

    pub fn declared_effect(&self) -> CommandEffect {
        match self {
            SessionCommand::CurrentCatalog { .. } | SessionCommand::CurrentDatabase { .. } => {
                CommandEffect::ReadOnly
            }
            SessionCommand::SetCurrentCatalog { .. }
            | SessionCommand::SetCurrentDatabase { .. }
            | SessionCommand::SetCurrentNamespace { .. }
            | SessionCommand::SetVariable { .. }
            | SessionCommand::ResetVariable { .. } => CommandEffect::SessionState,
        }
    }
}

impl CatalogCommand {
    pub fn site(&self) -> SiteId {
        match self {
            CatalogCommand::ListCatalogs { site, .. }
            | CatalogCommand::CreateCatalog { site, .. }
            | CatalogCommand::DescribeCatalog { site, .. }
            | CatalogCommand::CommentOnCatalog { site, .. }
            | CatalogCommand::ListDatabases { site, .. }
            | CatalogCommand::GetDatabase { site, .. }
            | CatalogCommand::DatabaseExists { site, .. }
            | CatalogCommand::CreateDatabase { site, .. }
            | CatalogCommand::DropDatabase { site, .. }
            | CatalogCommand::DescribeDatabase { site, .. }
            | CatalogCommand::CommentOnDatabase { site, .. }
            | CatalogCommand::ShowTables { site, .. }
            | CatalogCommand::ShowTableExtended { site, .. }
            | CatalogCommand::ListTables { site, .. }
            | CatalogCommand::GetTable { site, .. }
            | CatalogCommand::TableExists { site, .. }
            | CatalogCommand::ListColumns { site, .. }
            | CatalogCommand::ShowPartitions { site, .. }
            | CatalogCommand::ShowTableProperties { site, .. }
            | CatalogCommand::ShowCreateTable { site, .. }
            | CatalogCommand::DescribeTable { site, .. }
            | CatalogCommand::DescribeQuery { site, .. }
            | CatalogCommand::CreateTable { site, .. }
            | CatalogCommand::CreateTableAsSelect { site, .. }
            | CatalogCommand::CreateTableLike { site, .. }
            | CatalogCommand::CloneTable { site, .. }
            | CatalogCommand::ConvertToDelta { site, .. }
            | CatalogCommand::DropTable { site, .. }
            | CatalogCommand::TruncateTable { site, .. }
            | CatalogCommand::AlterTable { site, .. }
            | CatalogCommand::CommentOnTable { site, .. }
            | CatalogCommand::CommentOnColumn { site, .. }
            | CatalogCommand::ListViews { site, .. }
            | CatalogCommand::CreateView { site, .. }
            | CatalogCommand::DropView { site, .. }
            | CatalogCommand::AlterView { site, .. }
            | CatalogCommand::CreateTemporaryView { site, .. }
            | CatalogCommand::DropTemporaryView { site, .. }
            | CatalogCommand::ShowFunctions { site, .. }
            | CatalogCommand::ListFunctions { site, .. }
            | CatalogCommand::GetFunction { site, .. }
            | CatalogCommand::FunctionExists { site, .. }
            | CatalogCommand::DescribeFunction { site, .. }
            | CatalogCommand::RegisterFunction { site, .. }
            | CatalogCommand::RegisterTableFunction { site, .. }
            | CatalogCommand::RefreshFunction { site, .. }
            | CatalogCommand::DropFunction { site, .. } => *site,
        }
    }

    pub fn declared_effect(&self) -> CommandEffect {
        match self {
            CatalogCommand::ListCatalogs { .. }
            | CatalogCommand::DescribeCatalog { .. }
            | CatalogCommand::ListDatabases { .. }
            | CatalogCommand::GetDatabase { .. }
            | CatalogCommand::DatabaseExists { .. }
            | CatalogCommand::DescribeDatabase { .. }
            | CatalogCommand::ShowTables { .. }
            | CatalogCommand::ShowTableExtended { .. }
            | CatalogCommand::ListTables { .. }
            | CatalogCommand::GetTable { .. }
            | CatalogCommand::TableExists { .. }
            | CatalogCommand::ListColumns { .. }
            | CatalogCommand::ShowPartitions { .. }
            | CatalogCommand::ShowTableProperties { .. }
            | CatalogCommand::ShowCreateTable { .. }
            | CatalogCommand::DescribeTable { .. }
            | CatalogCommand::DescribeQuery { .. }
            | CatalogCommand::ListViews { .. }
            | CatalogCommand::ShowFunctions { .. }
            | CatalogCommand::ListFunctions { .. }
            | CatalogCommand::GetFunction { .. }
            | CatalogCommand::FunctionExists { .. }
            | CatalogCommand::DescribeFunction { .. } => CommandEffect::ReadOnly,
            CatalogCommand::CreateTemporaryView { .. }
            | CatalogCommand::DropTemporaryView { .. }
            | CatalogCommand::RegisterFunction { .. }
            | CatalogCommand::RegisterTableFunction { .. } => CommandEffect::SessionState,
            CatalogCommand::DropFunction {
                is_temporary: true, ..
            } => CommandEffect::SessionState,
            CatalogCommand::CreateTableAsSelect { .. }
            | CatalogCommand::CloneTable { .. }
            | CatalogCommand::TruncateTable { .. } => CommandEffect::DataPublication,
            CatalogCommand::CreateCatalog { .. }
            | CatalogCommand::CommentOnCatalog { .. }
            | CatalogCommand::CreateDatabase { .. }
            | CatalogCommand::DropDatabase { .. }
            | CatalogCommand::CommentOnDatabase { .. }
            | CatalogCommand::CreateTable { .. }
            | CatalogCommand::CreateTableLike { .. }
            | CatalogCommand::ConvertToDelta { .. }
            | CatalogCommand::DropTable { .. }
            | CatalogCommand::AlterTable { .. }
            | CatalogCommand::CommentOnTable { .. }
            | CatalogCommand::CommentOnColumn { .. }
            | CatalogCommand::CreateView { .. }
            | CatalogCommand::DropView { .. }
            | CatalogCommand::AlterView { .. }
            | CatalogCommand::RefreshFunction { .. }
            | CatalogCommand::DropFunction {
                is_temporary: false,
                ..
            } => CommandEffect::CatalogMetadata,
        }
    }

    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match self {
            CatalogCommand::DescribeQuery { query, .. }
            | CatalogCommand::CreateTableAsSelect { query, .. } => stack.push(*query),
            CatalogCommand::CreateView { input, .. }
            | CatalogCommand::CreateTemporaryView { input, .. } => stack.push(*input),
            CatalogCommand::ListCatalogs { .. }
            | CatalogCommand::CreateCatalog { .. }
            | CatalogCommand::DescribeCatalog { .. }
            | CatalogCommand::CommentOnCatalog { .. }
            | CatalogCommand::ListDatabases { .. }
            | CatalogCommand::GetDatabase { .. }
            | CatalogCommand::DatabaseExists { .. }
            | CatalogCommand::CreateDatabase { .. }
            | CatalogCommand::DropDatabase { .. }
            | CatalogCommand::DescribeDatabase { .. }
            | CatalogCommand::CommentOnDatabase { .. }
            | CatalogCommand::ShowTables { .. }
            | CatalogCommand::ShowTableExtended { .. }
            | CatalogCommand::ListTables { .. }
            | CatalogCommand::GetTable { .. }
            | CatalogCommand::TableExists { .. }
            | CatalogCommand::ListColumns { .. }
            | CatalogCommand::ShowPartitions { .. }
            | CatalogCommand::ShowTableProperties { .. }
            | CatalogCommand::ShowCreateTable { .. }
            | CatalogCommand::DescribeTable { .. }
            | CatalogCommand::CreateTable { .. }
            | CatalogCommand::CreateTableLike { .. }
            | CatalogCommand::CloneTable { .. }
            | CatalogCommand::ConvertToDelta { .. }
            | CatalogCommand::DropTable { .. }
            | CatalogCommand::TruncateTable { .. }
            | CatalogCommand::AlterTable { .. }
            | CatalogCommand::CommentOnTable { .. }
            | CatalogCommand::CommentOnColumn { .. }
            | CatalogCommand::ListViews { .. }
            | CatalogCommand::DropView { .. }
            | CatalogCommand::AlterView { .. }
            | CatalogCommand::DropTemporaryView { .. }
            | CatalogCommand::ShowFunctions { .. }
            | CatalogCommand::ListFunctions { .. }
            | CatalogCommand::GetFunction { .. }
            | CatalogCommand::FunctionExists { .. }
            | CatalogCommand::DescribeFunction { .. }
            | CatalogCommand::RegisterFunction { .. }
            | CatalogCommand::RegisterTableFunction { .. }
            | CatalogCommand::RefreshFunction { .. }
            | CatalogCommand::DropFunction { .. } => {}
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            CatalogCommand::ShowPartitions { partition, .. }
            | CatalogCommand::DescribeTable { partition, .. }
            | CatalogCommand::TruncateTable { partition, .. } => {
                push_partition_expressions(partition.as_slice(), out);
            }
            CatalogCommand::CloneTable { temporal, .. } => {
                if let Some(t) = temporal {
                    let expr = match *t {
                        CommandTemporal::Version { value }
                        | CommandTemporal::Timestamp { value } => value,
                    };
                    out.push(CommandExprItem {
                        expression: expr,
                        scope: CommandExprScope::Scalar,
                    });
                }
            }
            CatalogCommand::AlterTable { operation, .. } => {
                if let AlterTableOpCmd::AddCheckConstraint { expression, .. } = operation {
                    out.push(CommandExprItem {
                        expression: *expression,
                        scope: CommandExprScope::TargetTable,
                    });
                }
            }
            CatalogCommand::ListCatalogs { .. }
            | CatalogCommand::CreateCatalog { .. }
            | CatalogCommand::DescribeCatalog { .. }
            | CatalogCommand::CommentOnCatalog { .. }
            | CatalogCommand::ListDatabases { .. }
            | CatalogCommand::GetDatabase { .. }
            | CatalogCommand::DatabaseExists { .. }
            | CatalogCommand::CreateDatabase { .. }
            | CatalogCommand::DropDatabase { .. }
            | CatalogCommand::DescribeDatabase { .. }
            | CatalogCommand::CommentOnDatabase { .. }
            | CatalogCommand::ShowTables { .. }
            | CatalogCommand::ShowTableExtended { .. }
            | CatalogCommand::ListTables { .. }
            | CatalogCommand::GetTable { .. }
            | CatalogCommand::TableExists { .. }
            | CatalogCommand::ListColumns { .. }
            | CatalogCommand::ShowTableProperties { .. }
            | CatalogCommand::ShowCreateTable { .. }
            | CatalogCommand::DescribeQuery { .. }
            | CatalogCommand::CreateTable { .. }
            | CatalogCommand::CreateTableAsSelect { .. }
            | CatalogCommand::CreateTableLike { .. }
            | CatalogCommand::ConvertToDelta { .. }
            | CatalogCommand::DropTable { .. }
            | CatalogCommand::CommentOnTable { .. }
            | CatalogCommand::CommentOnColumn { .. }
            | CatalogCommand::ListViews { .. }
            | CatalogCommand::CreateView { .. }
            | CatalogCommand::DropView { .. }
            | CatalogCommand::AlterView { .. }
            | CatalogCommand::CreateTemporaryView { .. }
            | CatalogCommand::DropTemporaryView { .. }
            | CatalogCommand::ShowFunctions { .. }
            | CatalogCommand::ListFunctions { .. }
            | CatalogCommand::GetFunction { .. }
            | CatalogCommand::FunctionExists { .. }
            | CatalogCommand::DescribeFunction { .. }
            | CatalogCommand::RegisterFunction { .. }
            | CatalogCommand::RegisterTableFunction { .. }
            | CatalogCommand::RefreshFunction { .. }
            | CatalogCommand::DropFunction { .. } => {}
        }
    }
}

impl WriteCommand {
    pub fn site(&self) -> SiteId {
        match self {
            WriteCommand::Write { site, .. }
            | WriteCommand::WriteTo { site, .. }
            | WriteCommand::WriteStream { site, .. }
            | WriteCommand::InsertInto { site, .. }
            | WriteCommand::InsertOverwriteDirectory { site, .. }
            | WriteCommand::RemoteCheckpoint { site, .. } => *site,
        }
    }

    pub fn declared_effect(&self) -> CommandEffect {
        match self {
            WriteCommand::RemoteCheckpoint { .. } => CommandEffect::SessionState,
            WriteCommand::Write { .. }
            | WriteCommand::WriteTo { .. }
            | WriteCommand::WriteStream { .. }
            | WriteCommand::InsertInto { .. }
            | WriteCommand::InsertOverwriteDirectory { .. } => CommandEffect::DataPublication,
        }
    }

    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match self {
            WriteCommand::Write { input, .. }
            | WriteCommand::WriteTo { input, .. }
            | WriteCommand::WriteStream { input, .. }
            | WriteCommand::InsertInto { input, .. }
            | WriteCommand::InsertOverwriteDirectory { input, .. }
            | WriteCommand::RemoteCheckpoint { input, .. } => stack.push(*input),
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            WriteCommand::Write { .. }
            | WriteCommand::WriteStream { .. }
            | WriteCommand::InsertOverwriteDirectory { .. }
            | WriteCommand::RemoteCheckpoint { .. } => {}
            WriteCommand::WriteTo { mode, .. } => {
                if let WriteToModeCmd::Overwrite { condition } = mode {
                    out.push(CommandExprItem {
                        expression: *condition,
                        scope: CommandExprScope::TargetTable,
                    });
                }
            }
            WriteCommand::InsertInto { mode, .. } => match mode {
                InsertModeCmd::Replace { condition, .. } => {
                    out.push(CommandExprItem {
                        expression: *condition,
                        scope: CommandExprScope::TargetTable,
                    });
                }
                InsertModeCmd::ReplaceOn { .. }
                | InsertModeCmd::InsertByPosition { .. }
                | InsertModeCmd::InsertByName { .. }
                | InsertModeCmd::InsertByColumns { .. }
                | InsertModeCmd::ReplaceUsing { .. } => {}
            },
        }
    }
}

impl ProcedureCommand {
    pub fn site(&self) -> SiteId {
        match self {
            ProcedureCommand::CallProcedure { site, .. }
            | ProcedureCommand::CallTableProcedure { site, .. } => *site,
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            ProcedureCommand::CallProcedure {
                arguments,
                named_arguments,
                ..
            } => {
                for &expr in arguments {
                    out.push(CommandExprItem {
                        expression: expr,
                        scope: CommandExprScope::Scalar,
                    });
                }
                for &(_, expr) in named_arguments {
                    out.push(CommandExprItem {
                        expression: expr,
                        scope: CommandExprScope::Scalar,
                    });
                }
            }
            ProcedureCommand::CallTableProcedure { arguments, .. } => {
                for &(_, expr) in arguments {
                    out.push(CommandExprItem {
                        expression: expr,
                        scope: CommandExprScope::Scalar,
                    });
                }
            }
        }
    }
}

impl MaintenanceCommand {
    pub fn site(&self) -> SiteId {
        match self {
            MaintenanceCommand::RecoverPartitions { site, .. }
            | MaintenanceCommand::IsCached { site, .. }
            | MaintenanceCommand::CacheTable { site, .. }
            | MaintenanceCommand::UncacheTable { site, .. }
            | MaintenanceCommand::ClearCache { site }
            | MaintenanceCommand::RefreshTable { site, .. }
            | MaintenanceCommand::RefreshByPath { site, .. }
            | MaintenanceCommand::LoadData { site, .. }
            | MaintenanceCommand::AnalyzeTable { site, .. }
            | MaintenanceCommand::AnalyzeTables { site, .. } => *site,
        }
    }

    pub fn declared_effect(&self) -> CommandEffect {
        match self {
            MaintenanceCommand::IsCached { .. } => CommandEffect::ReadOnly,
            MaintenanceCommand::CacheTable { .. }
            | MaintenanceCommand::UncacheTable { .. }
            | MaintenanceCommand::ClearCache { .. }
            | MaintenanceCommand::RefreshTable { .. }
            | MaintenanceCommand::RefreshByPath { .. } => CommandEffect::SessionState,
            MaintenanceCommand::LoadData { .. } => CommandEffect::DataPublication,
            MaintenanceCommand::RecoverPartitions { .. }
            | MaintenanceCommand::AnalyzeTable { .. }
            | MaintenanceCommand::AnalyzeTables { .. } => CommandEffect::CatalogMetadata,
        }
    }

    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match self {
            MaintenanceCommand::CacheTable {
                query: Some(rel), ..
            } => stack.push(*rel),
            MaintenanceCommand::CacheTable { query: None, .. }
            | MaintenanceCommand::RecoverPartitions { .. }
            | MaintenanceCommand::IsCached { .. }
            | MaintenanceCommand::UncacheTable { .. }
            | MaintenanceCommand::ClearCache { .. }
            | MaintenanceCommand::RefreshTable { .. }
            | MaintenanceCommand::RefreshByPath { .. }
            | MaintenanceCommand::LoadData { .. }
            | MaintenanceCommand::AnalyzeTable { .. }
            | MaintenanceCommand::AnalyzeTables { .. } => {}
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<CommandExprItem>) {
        match self {
            MaintenanceCommand::LoadData { partition, .. }
            | MaintenanceCommand::AnalyzeTable { partition, .. } => {
                push_partition_expressions(partition.as_slice(), out);
            }
            MaintenanceCommand::RecoverPartitions { .. }
            | MaintenanceCommand::IsCached { .. }
            | MaintenanceCommand::CacheTable { .. }
            | MaintenanceCommand::UncacheTable { .. }
            | MaintenanceCommand::ClearCache { .. }
            | MaintenanceCommand::RefreshTable { .. }
            | MaintenanceCommand::RefreshByPath { .. }
            | MaintenanceCommand::AnalyzeTables { .. } => {}
        }
    }
}

fn push_partition_expressions(partition: &[CommandPartitionItem], out: &mut Vec<CommandExprItem>) {
    for item in partition {
        if let Some(expr) = item.value {
            out.push(CommandExprItem {
                expression: expr,
                scope: CommandExprScope::Scalar,
            });
        }
    }
}

// --- Centralized Remapping ---

fn require_mapped_command(
    command_map: &[Option<CommandId>],
    id: CommandId,
    origin: Origin,
) -> PlanResult<CommandId> {
    let Some(&Some(mapped)) = command_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(mapped)
}

fn map_rel(
    relation_map: Option<&[Option<RelationId>]>,
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    match relation_map {
        Some(map) => require_mapped_relation(map, id, origin),
        None => Ok(id),
    }
}

fn map_opt_rel(
    relation_map: Option<&[Option<RelationId>]>,
    id: Option<RelationId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    match id {
        Some(rel) => Ok(Some(map_rel(relation_map, rel, origin)?)),
        None => Ok(None),
    }
}

fn map_expr(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match expression_map {
        Some(map) => require_mapped_expression(map, id, origin),
        None => Ok(id),
    }
}

fn map_opt_expr(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(expr) => Ok(Some(map_expr(expression_map, expr, origin)?)),
        None => Ok(None),
    }
}

fn map_partition_items(
    items: &[CommandPartitionItem],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<CommandPartitionItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(CommandPartitionItem {
            column: item.column,
            value: map_opt_expr(expression_map, item.value, origin)?,
        });
    }
    Ok(out)
}

fn remap_dml_assignments(
    assignments: &[DmlAssignment],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<DmlAssignment>> {
    let mut out = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        out.push(DmlAssignment {
            target_column: assignment.target_column.clone(),
            value: map_expr(expression_map, assignment.value, origin)?,
        });
    }
    Ok(out)
}

fn remap_expr_list(
    exprs: &[ExpressionId],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        out.push(map_expr(expression_map, exprs[i], origin)?);
        i += 1;
    }
    Ok(out)
}

fn remap_named_expr_list(
    exprs: &[(SymbolId, ExpressionId)],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let (name, expr) = exprs[i];
        out.push((name, map_expr(expression_map, expr, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_merge_clause(
    clause: &MergeClause,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<MergeClause> {
    let condition = map_opt_expr(expression_map, clause.condition, origin)?;
    let action = match &clause.action {
        MergeActionKind::Delete => MergeActionKind::Delete,
        MergeActionKind::UpdateAll => MergeActionKind::UpdateAll,
        MergeActionKind::InsertAll => MergeActionKind::InsertAll,
        MergeActionKind::UpdateSet(assignments) => MergeActionKind::UpdateSet(
            remap_dml_assignments(assignments.as_slice(), expression_map, origin)?,
        ),
        MergeActionKind::InsertColumns { columns, values } => MergeActionKind::InsertColumns {
            columns: columns.clone(),
            values: remap_expr_list(values.as_slice(), expression_map, origin)?,
        },
    };
    Ok(MergeClause {
        kind: clause.kind,
        condition,
        condition_source: clause.condition_source,
        action,
    })
}

fn remap_merge_clauses(
    clauses: &[MergeClause],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<MergeClause>> {
    let mut out = Vec::with_capacity(clauses.len());
    let mut i = 0usize;
    while i < clauses.len() {
        out.push(remap_merge_clause(&clauses[i], expression_map, origin)?);
        i += 1;
    }
    Ok(out)
}

fn remap_dml_command(
    dml: &DmlCommand,
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<DmlCommand> {
    match dml {
        DmlCommand::Delete {
            site,
            table,
            table_alias,
            target,
            condition,
            condition_source,
        } => Ok(DmlCommand::Delete {
            site: *site,
            table: table.clone(),
            table_alias: *table_alias,
            target: map_rel(relation_map, *target, origin)?,
            condition: map_opt_expr(expression_map, *condition, origin)?,
            condition_source: *condition_source,
        }),
        DmlCommand::Update {
            site,
            table,
            table_alias,
            target,
            condition,
            condition_source,
            assignments,
        } => Ok(DmlCommand::Update {
            site: *site,
            table: table.clone(),
            table_alias: *table_alias,
            target: map_rel(relation_map, *target, origin)?,
            condition: map_opt_expr(expression_map, *condition, origin)?,
            condition_source: *condition_source,
            assignments: remap_dml_assignments(assignments.as_slice(), expression_map, origin)?,
        }),
        DmlCommand::Merge {
            site,
            target_table,
            target_alias,
            source_alias,
            target,
            source,
            match_condition,
            match_condition_source,
            clauses,
            with_schema_evolution,
        } => Ok(DmlCommand::Merge {
            site: *site,
            target_table: target_table.clone(),
            target_alias: *target_alias,
            source_alias: *source_alias,
            target: map_rel(relation_map, *target, origin)?,
            source: map_rel(relation_map, *source, origin)?,
            match_condition: map_expr(expression_map, *match_condition, origin)?,
            match_condition_source: *match_condition_source,
            clauses: remap_merge_clauses(clauses.as_slice(), expression_map, origin)?,
            with_schema_evolution: *with_schema_evolution,
        }),
        DmlCommand::ScopedExpressions {
            target,
            source,
            items,
        } => {
            let mut mapped_items = Vec::with_capacity(items.len());
            for item in items {
                mapped_items.push(ScopedDmlExpr {
                    expression: map_expr(expression_map, item.expression, origin)?,
                    scope: item.scope,
                });
            }
            Ok(DmlCommand::ScopedExpressions {
                target: map_rel(relation_map, *target, origin)?,
                source: map_opt_rel(relation_map, *source, origin)?,
                items: mapped_items,
            })
        }
    }
}

fn remap_catalog_command(
    cmd: &CatalogCommand,
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<CatalogCommand> {
    match cmd {
        CatalogCommand::ShowPartitions {
            site,
            table,
            partition,
        } => Ok(CatalogCommand::ShowPartitions {
            site: *site,
            table: table.clone(),
            partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
        }),
        CatalogCommand::DescribeTable {
            site,
            table,
            extended,
            partition,
            column,
        } => Ok(CatalogCommand::DescribeTable {
            site: *site,
            table: table.clone(),
            extended: *extended,
            partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
            column: column.clone(),
        }),
        CatalogCommand::DescribeQuery { site, query } => Ok(CatalogCommand::DescribeQuery {
            site: *site,
            query: map_rel(relation_map, *query, origin)?,
        }),
        CatalogCommand::CreateTableAsSelect {
            site,
            table,
            definition,
            query,
        } => Ok(CatalogCommand::CreateTableAsSelect {
            site: *site,
            table: table.clone(),
            definition: definition.clone(),
            query: map_rel(relation_map, *query, origin)?,
        }),
        CatalogCommand::CloneTable {
            site,
            table,
            source,
            temporal,
            definition,
        } => {
            let mapped_temporal = match temporal {
                Some(CommandTemporal::Version { value }) => Some(CommandTemporal::Version {
                    value: map_expr(expression_map, *value, origin)?,
                }),
                Some(CommandTemporal::Timestamp { value }) => Some(CommandTemporal::Timestamp {
                    value: map_expr(expression_map, *value, origin)?,
                }),
                None => None,
            };
            Ok(CatalogCommand::CloneTable {
                site: *site,
                table: table.clone(),
                source: source.clone(),
                temporal: mapped_temporal,
                definition: definition.clone(),
            })
        }
        CatalogCommand::TruncateTable {
            site,
            table,
            partition,
        } => Ok(CatalogCommand::TruncateTable {
            site: *site,
            table: table.clone(),
            partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
        }),
        CatalogCommand::AlterTable {
            site,
            table,
            if_exists,
            operation,
        } => {
            let mapped_op = match operation {
                AlterTableOpCmd::AddCheckConstraint {
                    name,
                    expression,
                    source,
                } => AlterTableOpCmd::AddCheckConstraint {
                    name: *name,
                    expression: map_expr(expression_map, *expression, origin)?,
                    source: *source,
                },
                other => other.clone(),
            };
            Ok(CatalogCommand::AlterTable {
                site: *site,
                table: table.clone(),
                if_exists: *if_exists,
                operation: mapped_op,
            })
        }
        CatalogCommand::CreateView {
            site,
            view,
            definition_sql,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } => Ok(CatalogCommand::CreateView {
            site: *site,
            view: view.clone(),
            definition_sql: *definition_sql,
            input: map_rel(relation_map, *input, origin)?,
            columns: columns.clone(),
            if_not_exists: *if_not_exists,
            replace: *replace,
            comment: *comment,
            properties: properties.clone(),
        }),
        CatalogCommand::CreateTemporaryView {
            site,
            view,
            is_global,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } => Ok(CatalogCommand::CreateTemporaryView {
            site: *site,
            view: *view,
            is_global: *is_global,
            input: map_rel(relation_map, *input, origin)?,
            columns: columns.clone(),
            if_not_exists: *if_not_exists,
            replace: *replace,
            comment: *comment,
            properties: properties.clone(),
        }),
        CatalogCommand::ListCatalogs { .. }
        | CatalogCommand::CreateCatalog { .. }
        | CatalogCommand::DescribeCatalog { .. }
        | CatalogCommand::CommentOnCatalog { .. }
        | CatalogCommand::ListDatabases { .. }
        | CatalogCommand::GetDatabase { .. }
        | CatalogCommand::DatabaseExists { .. }
        | CatalogCommand::CreateDatabase { .. }
        | CatalogCommand::DropDatabase { .. }
        | CatalogCommand::DescribeDatabase { .. }
        | CatalogCommand::CommentOnDatabase { .. }
        | CatalogCommand::ShowTables { .. }
        | CatalogCommand::ShowTableExtended { .. }
        | CatalogCommand::ListTables { .. }
        | CatalogCommand::GetTable { .. }
        | CatalogCommand::TableExists { .. }
        | CatalogCommand::ListColumns { .. }
        | CatalogCommand::ShowTableProperties { .. }
        | CatalogCommand::ShowCreateTable { .. }
        | CatalogCommand::CreateTable { .. }
        | CatalogCommand::CreateTableLike { .. }
        | CatalogCommand::ConvertToDelta { .. }
        | CatalogCommand::DropTable { .. }
        | CatalogCommand::CommentOnTable { .. }
        | CatalogCommand::CommentOnColumn { .. }
        | CatalogCommand::ListViews { .. }
        | CatalogCommand::DropView { .. }
        | CatalogCommand::AlterView { .. }
        | CatalogCommand::DropTemporaryView { .. }
        | CatalogCommand::ShowFunctions { .. }
        | CatalogCommand::ListFunctions { .. }
        | CatalogCommand::GetFunction { .. }
        | CatalogCommand::FunctionExists { .. }
        | CatalogCommand::DescribeFunction { .. }
        | CatalogCommand::RegisterFunction { .. }
        | CatalogCommand::RegisterTableFunction { .. }
        | CatalogCommand::RefreshFunction { .. }
        | CatalogCommand::DropFunction { .. } => Ok(cmd.clone()),
    }
}

fn remap_write_command(
    cmd: &WriteCommand,
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<WriteCommand> {
    match cmd {
        WriteCommand::Write {
            site,
            input,
            source,
            save_type,
            mode,
            sort_columns,
            partitioning_columns,
            clustering_columns,
            bucket_by,
            options,
        } => Ok(WriteCommand::Write {
            site: *site,
            input: map_rel(relation_map, *input, origin)?,
            source: *source,
            save_type: save_type.clone(),
            mode: *mode,
            sort_columns: sort_columns.clone(),
            partitioning_columns: partitioning_columns.clone(),
            clustering_columns: clustering_columns.clone(),
            bucket_by: bucket_by.clone(),
            options: options.clone(),
        }),
        WriteCommand::WriteTo {
            site,
            input,
            provider,
            table,
            mode,
            partitioning_columns,
            clustering_columns,
            options,
            table_properties,
        } => {
            let mapped_mode = match *mode {
                WriteToModeCmd::Overwrite { condition } => WriteToModeCmd::Overwrite {
                    condition: map_expr(expression_map, condition, origin)?,
                },
                other => other,
            };
            Ok(WriteCommand::WriteTo {
                site: *site,
                input: map_rel(relation_map, *input, origin)?,
                provider: *provider,
                table: table.clone(),
                mode: mapped_mode,
                partitioning_columns: partitioning_columns.clone(),
                clustering_columns: clustering_columns.clone(),
                options: options.clone(),
                table_properties: table_properties.clone(),
            })
        }
        WriteCommand::WriteStream {
            site,
            input,
            format,
            options,
            partitioning_column_names,
            query_name,
            has_foreach_writer,
            has_foreach_batch,
            clustering_column_names,
            sink_destination,
        } => Ok(WriteCommand::WriteStream {
            site: *site,
            input: map_rel(relation_map, *input, origin)?,
            format: *format,
            options: options.clone(),
            partitioning_column_names: partitioning_column_names.clone(),
            query_name: *query_name,
            has_foreach_writer: *has_foreach_writer,
            has_foreach_batch: *has_foreach_batch,
            clustering_column_names: clustering_column_names.clone(),
            sink_destination: sink_destination.clone(),
        }),
        WriteCommand::InsertInto {
            site,
            input,
            table,
            mode,
            partition,
            if_not_exists,
        } => {
            let mapped_mode = match mode {
                InsertModeCmd::Replace {
                    condition,
                    condition_source,
                } => InsertModeCmd::Replace {
                    condition: map_expr(expression_map, *condition, origin)?,
                    condition_source: *condition_source,
                },
                InsertModeCmd::ReplaceOn {
                    condition,
                    condition_source,
                    target_alias,
                    by_name,
                } => InsertModeCmd::ReplaceOn {
                    condition: map_expr(expression_map, *condition, origin)?,
                    condition_source: *condition_source,
                    target_alias: *target_alias,
                    by_name: *by_name,
                },
                other => other.clone(),
            };
            Ok(WriteCommand::InsertInto {
                site: *site,
                input: map_rel(relation_map, *input, origin)?,
                table: table.clone(),
                mode: mapped_mode,
                partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
                if_not_exists: *if_not_exists,
            })
        }
        WriteCommand::InsertOverwriteDirectory {
            site,
            input,
            local,
            location,
            file_format,
            row_format,
            options,
        } => Ok(WriteCommand::InsertOverwriteDirectory {
            site: *site,
            input: map_rel(relation_map, *input, origin)?,
            local: *local,
            location: *location,
            file_format: *file_format,
            row_format: row_format.clone(),
            options: options.clone(),
        }),
        WriteCommand::RemoteCheckpoint {
            site,
            relation_id,
            input,
        } => Ok(WriteCommand::RemoteCheckpoint {
            site: *site,
            relation_id: *relation_id,
            input: map_rel(relation_map, *input, origin)?,
        }),
    }
}

fn remap_procedure_command(
    cmd: &ProcedureCommand,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<ProcedureCommand> {
    match cmd {
        ProcedureCommand::CallProcedure {
            site,
            procedure,
            arguments,
            named_arguments,
        } => {
            let mapped_args = remap_expr_list(arguments.as_slice(), expression_map, origin)?;
            let mapped_named =
                remap_named_expr_list(named_arguments.as_slice(), expression_map, origin)?;
            Ok(ProcedureCommand::CallProcedure {
                site: *site,
                procedure: procedure.clone(),
                arguments: mapped_args,
                named_arguments: mapped_named,
            })
        }
        ProcedureCommand::CallTableProcedure {
            site,
            format,
            procedure,
            target,
            arguments,
        } => {
            let mapped_args = remap_named_expr_list(arguments.as_slice(), expression_map, origin)?;
            Ok(ProcedureCommand::CallTableProcedure {
                site: *site,
                format: *format,
                procedure: *procedure,
                target: target.clone(),
                arguments: mapped_args,
            })
        }
    }
}

fn remap_maintenance_command(
    cmd: &MaintenanceCommand,
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<MaintenanceCommand> {
    match cmd {
        MaintenanceCommand::CacheTable {
            site,
            table,
            lazy,
            storage_level,
            query,
        } => Ok(MaintenanceCommand::CacheTable {
            site: *site,
            table: table.clone(),
            lazy: *lazy,
            storage_level: *storage_level,
            query: map_opt_rel(relation_map, *query, origin)?,
        }),
        MaintenanceCommand::LoadData {
            site,
            local,
            location,
            table,
            overwrite,
            partition,
        } => Ok(MaintenanceCommand::LoadData {
            site: *site,
            local: *local,
            location: *location,
            table: table.clone(),
            overwrite: *overwrite,
            partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
        }),
        MaintenanceCommand::AnalyzeTable {
            site,
            table,
            partition,
            columns,
            no_scan,
        } => Ok(MaintenanceCommand::AnalyzeTable {
            site: *site,
            table: table.clone(),
            partition: map_partition_items(partition.as_slice(), expression_map, origin)?,
            columns: columns.clone(),
            no_scan: *no_scan,
        }),
        MaintenanceCommand::RecoverPartitions { .. }
        | MaintenanceCommand::IsCached { .. }
        | MaintenanceCommand::UncacheTable { .. }
        | MaintenanceCommand::ClearCache { .. }
        | MaintenanceCommand::RefreshTable { .. }
        | MaintenanceCommand::RefreshByPath { .. }
        | MaintenanceCommand::AnalyzeTables { .. } => Ok(cmd.clone()),
    }
}

// --- Centralized Validation ---

fn sym_ok(graph: &PlanGraph, id: SymbolId) -> bool {
    graph.symbols().contains(id)
}

fn opt_sym_ok(graph: &PlanGraph, id: Option<SymbolId>) -> bool {
    match id {
        Some(s) => sym_ok(graph, s),
        None => true,
    }
}

fn syms_ok(graph: &PlanGraph, ids: &[SymbolId]) -> bool {
    for &id in ids {
        if !sym_ok(graph, id) {
            return false;
        }
    }
    true
}

fn name_ok(graph: &PlanGraph, parts: &[SymbolId]) -> bool {
    !parts.is_empty() && syms_ok(graph, parts)
}

fn opt_name_ok(graph: &PlanGraph, parts: &Option<Vec<SymbolId>>) -> bool {
    match parts {
        Some(p) => name_ok(graph, p.as_slice()),
        None => true,
    }
}

fn rel_ok(graph: &PlanGraph, id: RelationId) -> bool {
    (id.0 as usize) < graph.relations().len()
}

fn opt_rel_ok(graph: &PlanGraph, id: Option<RelationId>) -> bool {
    match id {
        Some(r) => rel_ok(graph, r),
        None => true,
    }
}

fn expr_ok(graph: &PlanGraph, id: ExpressionId) -> bool {
    (id.0 as usize) < graph.expressions().len()
}

fn opt_expr_ok(graph: &PlanGraph, id: Option<ExpressionId>) -> bool {
    match id {
        Some(e) => expr_ok(graph, e),
        None => true,
    }
}

fn dt_ok(graph: &PlanGraph, id: crate::graph::DataTypeId) -> bool {
    (id.0 as usize) < graph.data_types().len()
}

fn options_ok(graph: &PlanGraph, options: &[CommandOption]) -> bool {
    for opt in options {
        if !sym_ok(graph, opt.key) || !sym_ok(graph, opt.value) {
            return false;
        }
    }
    true
}

fn partition_items_ok(graph: &PlanGraph, items: &[CommandPartitionItem]) -> bool {
    for item in items {
        if !sym_ok(graph, item.column) || !opt_expr_ok(graph, item.value) {
            return false;
        }
    }
    true
}

fn partition_transform_ok(graph: &PlanGraph, transform: &PartitionTransformCmd) -> bool {
    match transform {
        PartitionTransformCmd::Identity(cols)
        | PartitionTransformCmd::Year(cols)
        | PartitionTransformCmd::Month(cols)
        | PartitionTransformCmd::Day(cols)
        | PartitionTransformCmd::Hour(cols)
        | PartitionTransformCmd::Bucket { column: cols, .. }
        | PartitionTransformCmd::Truncate { column: cols, .. } => name_ok(graph, cols.as_slice()),
        PartitionTransformCmd::Unsupported { name } => sym_ok(graph, *name),
    }
}

fn table_col_def_ok(graph: &PlanGraph, col: &TableColumnDefCmd) -> bool {
    sym_ok(graph, col.name)
        && dt_ok(graph, col.data_type)
        && graph.is_valid_metadata(&col.metadata)
        && opt_sym_ok(graph, col.comment)
        && opt_sym_ok(graph, col.default_sql)
        && opt_sym_ok(graph, col.generated_always_as)
}

fn file_format_ok(graph: &PlanGraph, format: &Option<TableFileFormatCmd>) -> bool {
    match format {
        Some(TableFileFormatCmd::General { format }) => sym_ok(graph, *format),
        Some(TableFileFormatCmd::Table {
            input_format,
            output_format,
        }) => sym_ok(graph, *input_format) && sym_ok(graph, *output_format),
        None => true,
    }
}

fn row_format_ok(graph: &PlanGraph, format: &Option<TableRowFormatCmd>) -> bool {
    match format {
        Some(TableRowFormatCmd::Serde { name, properties }) => {
            sym_ok(graph, *name) && options_ok(graph, properties.as_slice())
        }
        Some(TableRowFormatCmd::Delimited {
            fields_terminated_by,
            fields_escaped_by,
            collection_items_terminated_by,
            map_keys_terminated_by,
            lines_terminated_by,
            null_defined_as,
        }) => {
            opt_sym_ok(graph, *fields_terminated_by)
                && opt_sym_ok(graph, *fields_escaped_by)
                && opt_sym_ok(graph, *collection_items_terminated_by)
                && opt_sym_ok(graph, *map_keys_terminated_by)
                && opt_sym_ok(graph, *lines_terminated_by)
                && opt_sym_ok(graph, *null_defined_as)
        }
        None => true,
    }
}

fn bucket_by_ok(graph: &PlanGraph, bucket_by: &Option<BucketByCmd>) -> bool {
    match bucket_by {
        Some(b) => syms_ok(graph, b.bucket_column_names.as_slice()),
        None => true,
    }
}

fn all_table_cols_ok(graph: &PlanGraph, cols: &[TableColumnDefCmd]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < cols.len() && valid {
        valid = table_col_def_ok(graph, &cols[i]);
        i += 1;
    }
    valid
}

fn all_table_constraints_ok(graph: &PlanGraph, constraints: &[TableConstraintCmd]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < constraints.len() && valid {
        valid = match &constraints[i] {
            TableConstraintCmd::Unique { name, columns }
            | TableConstraintCmd::PrimaryKey { name, columns } => {
                opt_sym_ok(graph, *name) && syms_ok(graph, columns.as_slice())
            }
        };
        i += 1;
    }
    valid
}

fn all_partition_cols_ok(graph: &PlanGraph, parts: &[PartitionColumnCmd]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = match &parts[i] {
            PartitionColumnCmd::Transform(t) => partition_transform_ok(graph, t),
            PartitionColumnCmd::Definition(c) => table_col_def_ok(graph, c),
        };
        i += 1;
    }
    valid
}

fn all_write_sorts_ok(graph: &PlanGraph, sorts: &[WriteSortColumn]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < sorts.len() && valid {
        valid = write_sort_ok(graph, &sorts[i]);
        i += 1;
    }
    valid
}

fn all_names_ok(graph: &PlanGraph, names: &[Vec<SymbolId>]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < names.len() && valid {
        valid = name_ok(graph, names[i].as_slice());
        i += 1;
    }
    valid
}

fn all_column_changes_ok(graph: &PlanGraph, changes: &[ColumnChangeCmd]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < changes.len() && valid {
        valid = column_change_ok(graph, &changes[i]);
        i += 1;
    }
    valid
}

fn all_command_sort_orders_ok(graph: &PlanGraph, order: &[CommandSortOrder]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < order.len() && valid {
        valid = partition_transform_ok(graph, &order[i].field);
        i += 1;
    }
    valid
}

fn all_partition_transforms_ok(graph: &PlanGraph, parts: &[PartitionTransformCmd]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = partition_transform_ok(graph, &parts[i]);
        i += 1;
    }
    valid
}

fn all_exprs_ok(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < exprs.len() && valid {
        valid = expr_ok(graph, exprs[i]);
        i += 1;
    }
    valid
}

fn all_named_exprs_ok(graph: &PlanGraph, exprs: &[(SymbolId, ExpressionId)]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < exprs.len() && valid {
        let (name, expr) = exprs[i];
        valid = sym_ok(graph, name) && expr_ok(graph, expr);
        i += 1;
    }
    valid
}

fn dml_assignment_ok(graph: &PlanGraph, assignment: &DmlAssignment) -> bool {
    if name_ok(graph, assignment.target_column.as_slice()) {
        expr_ok(graph, assignment.value)
    } else {
        false
    }
}

fn all_dml_assignments_ok(graph: &PlanGraph, assignments: &[DmlAssignment]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < assignments.len() && valid {
        valid = dml_assignment_ok(graph, &assignments[i]);
        i += 1;
    }
    valid
}

fn merge_clause_ok(graph: &PlanGraph, clause: &MergeClause) -> bool {
    if !opt_expr_ok(graph, clause.condition) || !opt_sym_ok(graph, clause.condition_source) {
        return false;
    }
    match &clause.action {
        MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => true,
        MergeActionKind::UpdateSet(assignments) => {
            all_dml_assignments_ok(graph, assignments.as_slice())
        }
        MergeActionKind::InsertColumns { columns, values } => {
            all_names_ok(graph, columns.as_slice()) && all_exprs_ok(graph, values.as_slice())
        }
    }
}

fn all_merge_clauses_ok(graph: &PlanGraph, clauses: &[MergeClause]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < clauses.len() && valid {
        valid = merge_clause_ok(graph, &clauses[i]);
        i += 1;
    }
    valid
}

fn all_scoped_dml_items_ok(graph: &PlanGraph, items: &[ScopedDmlExpr]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < items.len() && valid {
        valid = expr_ok(graph, items[i].expression);
        i += 1;
    }
    valid
}

fn table_def_ok(graph: &PlanGraph, def: &TableDefinitionCmd) -> bool {
    let cluster_ok = match &def.cluster_by {
        Some(cluster_by) => all_names_ok(graph, cluster_by.as_slice()),
        None => true,
    };
    all_table_cols_ok(graph, def.columns.as_slice())
        && opt_sym_ok(graph, def.comment)
        && opt_sym_ok(graph, def.location)
        && all_table_constraints_ok(graph, def.constraints.as_slice())
        && file_format_ok(graph, &def.file_format)
        && row_format_ok(graph, &def.row_format)
        && all_partition_cols_ok(graph, def.partition_by.as_slice())
        && all_write_sorts_ok(graph, def.sort_by.as_slice())
        && bucket_by_ok(graph, &def.bucket_by)
        && cluster_ok
        && options_ok(graph, def.options.as_slice())
        && options_ok(graph, def.properties.as_slice())
}

fn write_sort_ok(graph: &PlanGraph, sort: &WriteSortColumn) -> bool {
    name_ok(graph, sort.column.as_slice())
}

fn view_cols_ok(graph: &PlanGraph, cols: &Option<Vec<ViewColumnDefCmd>>) -> bool {
    let Some(cols) = cols else {
        return true;
    };
    for col in cols {
        if !sym_ok(graph, col.name) || !opt_sym_ok(graph, col.comment) {
            return false;
        }
    }
    true
}

fn column_position_ok(graph: &PlanGraph, pos: &ColumnPositionCmd) -> bool {
    match pos {
        ColumnPositionCmd::First => true,
        ColumnPositionCmd::After(sym) => sym_ok(graph, *sym),
    }
}

fn column_change_ok(graph: &PlanGraph, change: &ColumnChangeCmd) -> bool {
    match change {
        ColumnChangeCmd::Add {
            path,
            data_type,
            metadata,
            comment,
            default_sql,
            position,
            ..
        } => {
            name_ok(graph, path.as_slice())
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
                && opt_sym_ok(graph, *comment)
                && opt_sym_ok(graph, *default_sql)
                && match position {
                    Some(p) => column_position_ok(graph, p),
                    None => true,
                }
        }
        ColumnChangeCmd::Rename { path, new_name } => {
            name_ok(graph, path.as_slice()) && sym_ok(graph, *new_name)
        }
        ColumnChangeCmd::UpdateType {
            path,
            data_type,
            metadata,
        } => {
            name_ok(graph, path.as_slice())
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        ColumnChangeCmd::UpdateComment { path, comment } => {
            name_ok(graph, path.as_slice()) && opt_sym_ok(graph, *comment)
        }
        ColumnChangeCmd::UpdateNullability { path, .. } | ColumnChangeCmd::Drop { path, .. } => {
            name_ok(graph, path.as_slice())
        }
        ColumnChangeCmd::UpdatePosition { path, position } => {
            name_ok(graph, path.as_slice()) && column_position_ok(graph, position)
        }
        ColumnChangeCmd::UpdateDefault { path, default_sql } => {
            name_ok(graph, path.as_slice()) && opt_sym_ok(graph, *default_sql)
        }
    }
}

fn alter_partition_spec_ok(
    graph: &PlanGraph,
    add: &Option<(PartitionTransformCmd, Option<SymbolId>)>,
    drop: &Option<PartitionTransformCmd>,
) -> bool {
    let add_ok = match add {
        Some(pair) => {
            let t_ok = partition_transform_ok(graph, &pair.0);
            let n_ok = opt_sym_ok(graph, pair.1);
            t_ok && n_ok
        }
        None => true,
    };
    let drop_ok = match drop {
        Some(t) => partition_transform_ok(graph, t),
        None => true,
    };
    add_ok && drop_ok
}

fn alter_table_op_ok(graph: &PlanGraph, op: &AlterTableOpCmd) -> bool {
    match op {
        AlterTableOpCmd::AlterSnapshotReference { operation } => match operation {
            SnapshotReferenceOpCmd::Create { name, .. }
            | SnapshotReferenceOpCmd::Drop { name, .. } => sym_ok(graph, *name),
        },
        AlterTableOpCmd::AlterIdentifierFields { names, .. } => {
            all_names_ok(graph, names.as_slice())
        }
        AlterTableOpCmd::AlterPartitionSpec { add, drop } => {
            alter_partition_spec_ok(graph, add, drop)
        }
        AlterTableOpCmd::SetWriteOrder {
            order,
            distribution,
        } => {
            all_command_sort_orders_ok(graph, order.as_slice()) && opt_sym_ok(graph, *distribution)
        }
        AlterTableOpCmd::SetLocation { location } => sym_ok(graph, *location),
        AlterTableOpCmd::RenameTable { name } | AlterTableOpCmd::SyncIdentity { name } => {
            name_ok(graph, name.as_slice())
        }
        AlterTableOpCmd::Unknown => true,
        AlterTableOpCmd::ReplaceColumns { columns } => {
            all_column_changes_ok(graph, columns.as_slice())
        }
        AlterTableOpCmd::AlterColumns { changes } => {
            all_column_changes_ok(graph, changes.as_slice())
        }
        AlterTableOpCmd::SetTableProperties { properties } => {
            options_ok(graph, properties.as_slice())
        }
        AlterTableOpCmd::UnsetTableProperties { keys, .. } => syms_ok(graph, keys.as_slice()),
        AlterTableOpCmd::AlterColumnType {
            name,
            data_type,
            metadata,
        } => {
            name_ok(graph, name.as_slice())
                && dt_ok(graph, *data_type)
                && graph.is_valid_metadata(metadata)
        }
        AlterTableOpCmd::AlterColumnDefault { name, default_sql } => {
            name_ok(graph, name.as_slice()) && opt_sym_ok(graph, *default_sql)
        }
        AlterTableOpCmd::DropCheckConstraint { name, .. } => sym_ok(graph, *name),
        AlterTableOpCmd::AddCheckConstraint {
            name,
            expression,
            source,
        } => sym_ok(graph, *name) && expr_ok(graph, *expression) && opt_sym_ok(graph, *source),
        AlterTableOpCmd::ClusterBy { columns } => all_names_ok(graph, columns.as_slice()),
    }
}

fn is_valid_dml_command(graph: &PlanGraph, dml: &DmlCommand) -> bool {
    match dml {
        DmlCommand::Delete {
            table,
            table_alias,
            target,
            condition,
            condition_source,
            ..
        } => {
            name_ok(graph, table.as_slice())
                && opt_sym_ok(graph, *table_alias)
                && rel_ok(graph, *target)
                && opt_expr_ok(graph, *condition)
                && opt_sym_ok(graph, *condition_source)
        }
        DmlCommand::Update {
            table,
            table_alias,
            target,
            condition,
            condition_source,
            assignments,
            ..
        } => {
            name_ok(graph, table.as_slice())
                && opt_sym_ok(graph, *table_alias)
                && rel_ok(graph, *target)
                && opt_expr_ok(graph, *condition)
                && opt_sym_ok(graph, *condition_source)
                && all_dml_assignments_ok(graph, assignments.as_slice())
        }
        DmlCommand::Merge {
            target_table,
            target_alias,
            source_alias,
            target,
            source,
            match_condition,
            match_condition_source,
            clauses,
            ..
        } => {
            name_ok(graph, target_table.as_slice())
                && opt_sym_ok(graph, *target_alias)
                && opt_sym_ok(graph, *source_alias)
                && rel_ok(graph, *target)
                && rel_ok(graph, *source)
                && expr_ok(graph, *match_condition)
                && opt_sym_ok(graph, *match_condition_source)
                && all_merge_clauses_ok(graph, clauses.as_slice())
        }
        DmlCommand::ScopedExpressions {
            target,
            source,
            items,
        } => {
            rel_ok(graph, *target)
                && opt_rel_ok(graph, *source)
                && all_scoped_dml_items_ok(graph, items.as_slice())
        }
    }
}

fn is_valid_session_command(graph: &PlanGraph, cmd: &SessionCommand) -> bool {
    match cmd {
        SessionCommand::CurrentCatalog { .. } | SessionCommand::CurrentDatabase { .. } => true,
        SessionCommand::SetCurrentCatalog { catalog, .. } => sym_ok(graph, *catalog),
        SessionCommand::SetCurrentDatabase { database, .. } => name_ok(graph, database.as_slice()),
        SessionCommand::SetCurrentNamespace { name, .. } => name_ok(graph, name.as_slice()),
        SessionCommand::SetVariable {
            variable, value, ..
        } => sym_ok(graph, *variable) && sym_ok(graph, *value),
        SessionCommand::ResetVariable { variable, .. } => opt_sym_ok(graph, *variable),
    }
}

fn is_valid_catalog_command(graph: &PlanGraph, cmd: &CatalogCommand) -> bool {
    match cmd {
        CatalogCommand::ListCatalogs { pattern, .. } => opt_sym_ok(graph, *pattern),
        CatalogCommand::CreateCatalog {
            catalog, options, ..
        } => sym_ok(graph, *catalog) && options_ok(graph, options.as_slice()),
        CatalogCommand::DescribeCatalog { catalog, .. } => name_ok(graph, catalog.as_slice()),
        CatalogCommand::CommentOnCatalog { catalog, value, .. } => {
            name_ok(graph, catalog.as_slice()) && opt_sym_ok(graph, *value)
        }
        CatalogCommand::ListDatabases {
            qualifier, pattern, ..
        } => opt_name_ok(graph, qualifier) && opt_sym_ok(graph, *pattern),
        CatalogCommand::GetDatabase { database, .. }
        | CatalogCommand::DatabaseExists { database, .. }
        | CatalogCommand::DropDatabase { database, .. }
        | CatalogCommand::DescribeDatabase { database, .. } => name_ok(graph, database.as_slice()),
        CatalogCommand::CreateDatabase {
            database,
            comment,
            location,
            properties,
            ..
        } => {
            name_ok(graph, database.as_slice())
                && opt_sym_ok(graph, *comment)
                && opt_sym_ok(graph, *location)
                && options_ok(graph, properties.as_slice())
        }
        CatalogCommand::CommentOnDatabase {
            database, value, ..
        } => name_ok(graph, database.as_slice()) && opt_sym_ok(graph, *value),
        CatalogCommand::ShowTables {
            database, pattern, ..
        }
        | CatalogCommand::ListTables {
            database, pattern, ..
        }
        | CatalogCommand::ListViews {
            database, pattern, ..
        }
        | CatalogCommand::ShowFunctions {
            database, pattern, ..
        }
        | CatalogCommand::ListFunctions {
            database, pattern, ..
        } => opt_name_ok(graph, database) && opt_sym_ok(graph, *pattern),
        CatalogCommand::ShowTableExtended {
            database, pattern, ..
        } => opt_name_ok(graph, database) && sym_ok(graph, *pattern),
        CatalogCommand::GetTable { table, .. }
        | CatalogCommand::TableExists { table, .. }
        | CatalogCommand::ListColumns { table, .. }
        | CatalogCommand::ShowCreateTable { table, .. }
        | CatalogCommand::DropTable { table, .. } => name_ok(graph, table.as_slice()),
        CatalogCommand::ShowPartitions {
            table, partition, ..
        }
        | CatalogCommand::TruncateTable {
            table, partition, ..
        } => name_ok(graph, table.as_slice()) && partition_items_ok(graph, partition.as_slice()),
        CatalogCommand::ShowTableProperties {
            table, property, ..
        } => name_ok(graph, table.as_slice()) && opt_sym_ok(graph, *property),
        CatalogCommand::DescribeTable {
            table,
            partition,
            column,
            ..
        } => {
            name_ok(graph, table.as_slice())
                && partition_items_ok(graph, partition.as_slice())
                && opt_name_ok(graph, column)
        }
        CatalogCommand::DescribeQuery { query, .. } => rel_ok(graph, *query),
        CatalogCommand::CreateTable {
            table, definition, ..
        } => name_ok(graph, table.as_slice()) && table_def_ok(graph, definition),
        CatalogCommand::CreateTableAsSelect {
            table,
            definition,
            query,
            ..
        } => {
            name_ok(graph, table.as_slice())
                && table_def_ok(graph, definition)
                && rel_ok(graph, *query)
        }
        CatalogCommand::CreateTableLike {
            table,
            source,
            definition,
            ..
        } => {
            name_ok(graph, table.as_slice())
                && name_ok(graph, source.as_slice())
                && table_def_ok(graph, definition)
        }
        CatalogCommand::CloneTable {
            table,
            source,
            temporal,
            definition,
            ..
        } => {
            let temp_ok = match temporal {
                Some(CommandTemporal::Version { value })
                | Some(CommandTemporal::Timestamp { value }) => expr_ok(graph, *value),
                None => true,
            };
            name_ok(graph, table.as_slice())
                && name_ok(graph, source.as_slice())
                && temp_ok
                && table_def_ok(graph, definition)
        }
        CatalogCommand::ConvertToDelta {
            table,
            partition_by,
            ..
        } => {
            if !name_ok(graph, table.as_slice()) {
                return false;
            }
            for col in partition_by {
                if !table_col_def_ok(graph, col) {
                    return false;
                }
            }
            true
        }
        CatalogCommand::AlterTable {
            table, operation, ..
        } => name_ok(graph, table.as_slice()) && alter_table_op_ok(graph, operation),
        CatalogCommand::CommentOnTable { table, value, .. } => {
            name_ok(graph, table.as_slice()) && opt_sym_ok(graph, *value)
        }
        CatalogCommand::CommentOnColumn { column, value, .. } => {
            name_ok(graph, column.as_slice()) && opt_sym_ok(graph, *value)
        }
        CatalogCommand::CreateView {
            view,
            definition_sql,
            input,
            columns,
            comment,
            properties,
            ..
        } => {
            name_ok(graph, view.as_slice())
                && sym_ok(graph, *definition_sql)
                && rel_ok(graph, *input)
                && view_cols_ok(graph, columns)
                && opt_sym_ok(graph, *comment)
                && options_ok(graph, properties.as_slice())
        }
        CatalogCommand::DropView { view, .. } | CatalogCommand::AlterView { view, .. } => {
            name_ok(graph, view.as_slice())
        }
        CatalogCommand::CreateTemporaryView {
            view,
            input,
            columns,
            comment,
            properties,
            ..
        } => {
            sym_ok(graph, *view)
                && rel_ok(graph, *input)
                && view_cols_ok(graph, columns)
                && opt_sym_ok(graph, *comment)
                && options_ok(graph, properties.as_slice())
        }
        CatalogCommand::DropTemporaryView { view, .. } => sym_ok(graph, *view),
        CatalogCommand::GetFunction { function, .. }
        | CatalogCommand::FunctionExists { function, .. }
        | CatalogCommand::DescribeFunction { function, .. }
        | CatalogCommand::RefreshFunction { function, .. }
        | CatalogCommand::DropFunction { function, .. } => name_ok(graph, function.as_slice()),
        CatalogCommand::RegisterFunction {
            name, output_type, ..
        }
        | CatalogCommand::RegisterTableFunction {
            name, output_type, ..
        } => {
            sym_ok(graph, *name)
                && match output_type {
                    Some(dt) => dt_ok(graph, *dt),
                    None => true,
                }
        }
    }
}

fn insert_mode_ok(graph: &PlanGraph, mode: &InsertModeCmd) -> bool {
    match mode {
        InsertModeCmd::InsertByPosition { .. } | InsertModeCmd::InsertByName { .. } => true,
        InsertModeCmd::InsertByColumns { columns, .. }
        | InsertModeCmd::ReplaceUsing { columns, .. } => syms_ok(graph, columns.as_slice()),
        InsertModeCmd::Replace {
            condition,
            condition_source,
        } => {
            let c_ok = expr_ok(graph, *condition);
            let s_ok = opt_sym_ok(graph, *condition_source);
            c_ok && s_ok
        }
        InsertModeCmd::ReplaceOn {
            condition,
            condition_source,
            target_alias,
            ..
        } => {
            let c_ok = expr_ok(graph, *condition);
            let s_ok = opt_sym_ok(graph, *condition_source);
            let a_ok = opt_sym_ok(graph, *target_alias);
            c_ok && s_ok && a_ok
        }
    }
}

fn is_valid_write_command(graph: &PlanGraph, cmd: &WriteCommand) -> bool {
    match cmd {
        WriteCommand::Write {
            input,
            source,
            save_type,
            sort_columns,
            partitioning_columns,
            clustering_columns,
            bucket_by,
            options,
            ..
        } => {
            let save_ok = match save_type {
                SaveTypeCmd::Path(p) => sym_ok(graph, *p),
                SaveTypeCmd::Sink => true,
                SaveTypeCmd::Table { table, .. } => name_ok(graph, table.as_slice()),
            };
            rel_ok(graph, *input)
                && opt_sym_ok(graph, *source)
                && save_ok
                && syms_ok(graph, clustering_columns.as_slice())
                && bucket_by_ok(graph, bucket_by)
                && options_ok(graph, options.as_slice())
                && all_write_sorts_ok(graph, sort_columns.as_slice())
                && all_partition_transforms_ok(graph, partitioning_columns.as_slice())
        }
        WriteCommand::WriteTo {
            input,
            provider,
            table,
            mode,
            partitioning_columns,
            clustering_columns,
            options,
            table_properties,
            ..
        } => {
            let mode_ok = match mode {
                WriteToModeCmd::Overwrite { condition } => expr_ok(graph, *condition),
                _ => true,
            };
            rel_ok(graph, *input)
                && opt_sym_ok(graph, *provider)
                && name_ok(graph, table.as_slice())
                && mode_ok
                && syms_ok(graph, clustering_columns.as_slice())
                && options_ok(graph, options.as_slice())
                && options_ok(graph, table_properties.as_slice())
                && all_partition_transforms_ok(graph, partitioning_columns.as_slice())
        }
        WriteCommand::WriteStream {
            input,
            format,
            options,
            partitioning_column_names,
            query_name,
            clustering_column_names,
            sink_destination,
            ..
        } => {
            let dest_ok = match sink_destination {
                Some(WriteStreamSinkCmd::Path(p)) => sym_ok(graph, *p),
                Some(WriteStreamSinkCmd::Table(t)) => name_ok(graph, t.as_slice()),
                None => true,
            };
            rel_ok(graph, *input)
                && sym_ok(graph, *format)
                && options_ok(graph, options.as_slice())
                && syms_ok(graph, partitioning_column_names.as_slice())
                && sym_ok(graph, *query_name)
                && syms_ok(graph, clustering_column_names.as_slice())
                && dest_ok
        }
        WriteCommand::InsertInto {
            input,
            table,
            mode,
            partition,
            ..
        } => {
            let mode_ok = insert_mode_ok(graph, mode);
            let r_ok = rel_ok(graph, *input);
            let t_ok = name_ok(graph, table.as_slice());
            let p_ok = partition_items_ok(graph, partition.as_slice());
            r_ok && t_ok && mode_ok && p_ok
        }
        WriteCommand::InsertOverwriteDirectory {
            input,
            location,
            file_format,
            row_format,
            options,
            ..
        } => {
            rel_ok(graph, *input)
                && opt_sym_ok(graph, *location)
                && file_format_ok(graph, file_format)
                && row_format_ok(graph, row_format)
                && options_ok(graph, options.as_slice())
        }
        WriteCommand::RemoteCheckpoint {
            relation_id, input, ..
        } => sym_ok(graph, *relation_id) && rel_ok(graph, *input),
    }
}

fn is_valid_procedure_command(graph: &PlanGraph, cmd: &ProcedureCommand) -> bool {
    match cmd {
        ProcedureCommand::CallProcedure {
            procedure,
            arguments,
            named_arguments,
            ..
        } => {
            name_ok(graph, procedure.as_slice())
                && all_exprs_ok(graph, arguments.as_slice())
                && all_named_exprs_ok(graph, named_arguments.as_slice())
        }
        ProcedureCommand::CallTableProcedure {
            format,
            procedure,
            target,
            arguments,
            ..
        } => {
            let target_ok = match target {
                LakehouseTargetCmd::Table(t) => name_ok(graph, t.as_slice()),
                LakehouseTargetCmd::Path(p) => sym_ok(graph, *p),
            };
            sym_ok(graph, *format)
                && sym_ok(graph, *procedure)
                && target_ok
                && all_named_exprs_ok(graph, arguments.as_slice())
        }
    }
}

fn is_valid_maintenance_command(graph: &PlanGraph, cmd: &MaintenanceCommand) -> bool {
    match cmd {
        MaintenanceCommand::RecoverPartitions { table, .. }
        | MaintenanceCommand::IsCached { table, .. }
        | MaintenanceCommand::UncacheTable { table, .. }
        | MaintenanceCommand::RefreshTable { table, .. } => name_ok(graph, table.as_slice()),
        MaintenanceCommand::CacheTable { table, query, .. } => {
            name_ok(graph, table.as_slice()) && opt_rel_ok(graph, *query)
        }
        MaintenanceCommand::ClearCache { .. } => true,
        MaintenanceCommand::RefreshByPath { path, .. } => sym_ok(graph, *path),
        MaintenanceCommand::LoadData {
            location,
            table,
            partition,
            ..
        } => {
            sym_ok(graph, *location)
                && name_ok(graph, table.as_slice())
                && partition_items_ok(graph, partition.as_slice())
        }
        MaintenanceCommand::AnalyzeTable {
            table,
            partition,
            columns,
            ..
        } => {
            if !name_ok(graph, table.as_slice()) || !partition_items_ok(graph, partition.as_slice())
            {
                return false;
            }
            for col in columns {
                if !name_ok(graph, col.as_slice()) {
                    return false;
                }
            }
            true
        }
        MaintenanceCommand::AnalyzeTables { from, .. } => opt_name_ok(graph, from),
    }
}
