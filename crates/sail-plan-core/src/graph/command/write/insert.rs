// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::write::input::WriteInput;
use crate::graph::command::write::partition::{PartitionSpec, push_partition_scoped_expressions};
use crate::graph::command::write::target::WriteTarget;
use crate::graph::command::{
    are_symbols_valid, is_expression_valid, is_optional_symbol_valid, map_expression,
};
use crate::graph::id::{ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Conditional replacement predicate (`REPLACE WHERE` or `WriteTo.overwrite(condition)`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ReplaceWhere {
    pub condition: ExpressionId,
    pub condition_source: Option<SymbolId>,
}

/// Predicate-matched replacement (`INSERT INTO ... REPLACE ON`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ReplaceOn {
    pub condition: ExpressionId,
    pub condition_source: Option<SymbolId>,
    pub target_alias: Option<SymbolId>,
}

/// Key-matched replacement (`INSERT INTO ... REPLACE USING (...)`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ReplaceUsing {
    pub columns: Vec<SymbolId>,
}

/// Semantic insertion and replacement mode for input-driven writes.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum InsertMode {
    Append,
    Overwrite,
    OverwritePartitions,
    ReplaceWhere(ReplaceWhere),
    ReplaceOn(ReplaceOn),
    ReplaceUsing(ReplaceUsing),
}

/// Requested save behavior for existence-dependent writes such as `saveAsTable`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteSaveMode {
    Append,
    Overwrite,
    ErrorIfExists,
    IgnoreIfExists,
}

/// Target existence and creation policy for input-driven writes.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteExistencePolicy {
    /// Target table must already exist (SQL `INSERT`, `insertInto`, `WriteTo.append/overwrite`).
    RequireExisting,
    /// Save mode omitted on a path or sink write (uses Spark default behavior).
    Default,
    /// Fail if destination already exists.
    ErrorIfExists,
    /// Skip write if destination already exists.
    IgnoreIfExists,
    /// Create path/sink destination if absent, otherwise apply `InsertMode`.
    CreateIfAbsent,
    /// Existence-dependent table write (for example `saveAsTable`): resolves during planning
    /// to table creation (`Catalog::CreateTable`), data insertion (`Write::Insert`), skip,
    /// or error based on catalog existence and `save_mode`.
    TableSave { save_mode: Option<WriteSaveMode> },
}

/// Normalized input-driven data write command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Insert {
    pub target: WriteTarget,
    pub input: WriteInput,
    pub mode: InsertMode,
    pub partition: PartitionSpec,
    pub existence: WriteExistencePolicy,
    /// Preserves SQL insert validation and coercion semantics where they differ from DataFrame
    /// writes.
    pub is_sql_insert: bool,
    /// Whether a two-part table name may resolve to a registered format and path.
    pub resolve_format_path: bool,
}

impl Insert {
    pub(crate) fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        out.push(self.input.relation);
    }

    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match &self.mode {
            InsertMode::ReplaceWhere(replace) => {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: replace.condition,
                    scope: ExpressionScope::schema(0, None),
                    context: ExpressionUseContext::predicate(),
                    slot,
                });
            }
            InsertMode::ReplaceOn(replace) => {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: replace.condition,
                    scope: ExpressionScope::schema_and_relation(
                        0,
                        replace.target_alias,
                        self.input.relation,
                    ),
                    context: ExpressionUseContext::predicate(),
                    slot,
                });
            }
            InsertMode::Append
            | InsertMode::Overwrite
            | InsertMode::OverwritePartitions
            | InsertMode::ReplaceUsing(_) => {}
        }
        push_partition_scoped_expressions(self.partition.items.as_slice(), out);
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match &self.mode {
            InsertMode::ReplaceWhere(replace) => out.push(replace.condition),
            InsertMode::ReplaceOn(replace) => out.push(replace.condition),
            InsertMode::Append
            | InsertMode::Overwrite
            | InsertMode::OverwritePartitions
            | InsertMode::ReplaceUsing(_) => {}
        }
        let mut i = 0usize;
        while i < self.partition.items.len() {
            if let Some(expr) = self.partition.items[i].value {
                out.push(expr);
            }
            i += 1;
        }
    }

    pub(crate) fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let mode = match &self.mode {
            InsertMode::ReplaceWhere(r) => InsertMode::ReplaceWhere(ReplaceWhere {
                condition: map_expression(expression_map, r.condition, origin)?,
                condition_source: r.condition_source,
            }),
            InsertMode::ReplaceOn(r) => InsertMode::ReplaceOn(ReplaceOn {
                condition: map_expression(expression_map, r.condition, origin)?,
                condition_source: r.condition_source,
                target_alias: r.target_alias,
            }),
            InsertMode::Append | InsertMode::Overwrite | InsertMode::OverwritePartitions => {
                self.mode.clone()
            }
            InsertMode::ReplaceUsing(_) => self.mode.clone(),
        };
        Ok(Self {
            target: self.target.clone(),
            input: self.input.remap_relations(relation_map, origin)?,
            mode,
            partition: self.partition.remap_expressions(expression_map, origin)?,
            existence: self.existence,
            is_sql_insert: self.is_sql_insert,
            resolve_format_path: self.resolve_format_path,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        let mode_ok = match &self.mode {
            InsertMode::Append | InsertMode::Overwrite | InsertMode::OverwritePartitions => true,
            InsertMode::ReplaceWhere(r) => {
                is_expression_valid(graph, r.condition)
                    && is_optional_symbol_valid(graph, r.condition_source)
            }
            InsertMode::ReplaceOn(r) => {
                is_expression_valid(graph, r.condition)
                    && is_optional_symbol_valid(graph, r.condition_source)
                    && is_optional_symbol_valid(graph, r.target_alias)
            }
            InsertMode::ReplaceUsing(r) => are_symbols_valid(graph, r.columns.as_slice()),
        };
        self.target.is_valid(graph)
            && self.input.is_valid(graph)
            && mode_ok
            && self.partition.is_valid(graph)
    }
}
