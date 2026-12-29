// SPDX-License-Identifier: Apache-2.0

pub mod assignment;
pub mod delete;
pub mod input;
pub mod insert;
pub mod load;
pub mod merge;
pub mod partition;
pub mod target;
pub mod truncate;
pub mod update;

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
pub use crate::graph::command::write::assignment::Assignment;
pub use crate::graph::command::write::delete::Delete;
pub use crate::graph::command::write::input::{ColumnMapping, WriteInput, WriteOptions};
pub use crate::graph::command::write::insert::{
    Insert, InsertMode, ReplaceOn, ReplaceUsing, ReplaceWhere, WriteExistencePolicy, WriteSaveMode,
};
pub use crate::graph::command::write::load::Load;
pub use crate::graph::command::write::merge::{
    Merge, MergeActionKind, MergeClause, MergeClauseKind,
};
use crate::graph::command::write::partition::apply_partition_scoped_expressions;
pub use crate::graph::command::write::partition::{PartitionItem, PartitionSpec};
pub use crate::graph::command::write::target::{
    PathTarget, SinkTarget, TargetRelation, WriteTarget,
};
pub use crate::graph::command::write::truncate::Truncate;
pub use crate::graph::command::write::update::Update;
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::origin::Origin;

/// Consolidated family of commands modifying stored data.
#[expect(
    clippy::large_enum_variant,
    reason = "direct payload ownership avoids unnecessary heap indirection in no_std graphs"
)]
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteCommand {
    Insert(Insert),
    Delete(Delete),
    Update(Update),
    Merge(Merge),
    Truncate(Truncate),
    Load(Load),
}

impl WriteCommand {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        match self {
            WriteCommand::Insert(cmd)
                if matches!(cmd.existence, WriteExistencePolicy::TableSave { .. }) =>
            {
                None
            }
            WriteCommand::Insert(_)
            | WriteCommand::Delete(_)
            | WriteCommand::Update(_)
            | WriteCommand::Merge(_)
            | WriteCommand::Truncate(_)
            | WriteCommand::Load(_) => Some(CommandEffects::data_only()),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            WriteCommand::Insert(cmd) => cmd.push_input_relations(out),
            WriteCommand::Delete(cmd) => cmd.push_input_relations(out),
            WriteCommand::Update(cmd) => cmd.push_input_relations(out),
            WriteCommand::Merge(cmd) => cmd.push_input_relations(out),
            WriteCommand::Truncate(_) | WriteCommand::Load(_) => {}
        }
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            WriteCommand::Insert(cmd) => cmd.push_scoped_expressions(out),
            WriteCommand::Delete(cmd) => cmd.push_scoped_expressions(out),
            WriteCommand::Update(cmd) => cmd.push_scoped_expressions(out),
            WriteCommand::Merge(cmd) => cmd.push_scoped_expressions(out),
            WriteCommand::Truncate(cmd) => cmd.push_scoped_expressions(out),
            WriteCommand::Load(cmd) => cmd.push_scoped_expressions(out),
        }
    }

    pub fn apply_scoped_expressions(&mut self, replacements: &[ExpressionId], cursor: &mut usize) {
        match self {
            WriteCommand::Insert(cmd) => {
                match &mut cmd.mode {
                    InsertMode::ReplaceWhere(replace) => {
                        if *cursor < replacements.len() {
                            replace.condition = replacements[*cursor];
                        }
                        *cursor += 1;
                    }
                    InsertMode::ReplaceOn(replace) => {
                        if *cursor < replacements.len() {
                            replace.condition = replacements[*cursor];
                        }
                        *cursor += 1;
                    }
                    InsertMode::Append
                    | InsertMode::Overwrite
                    | InsertMode::OverwritePartitions
                    | InsertMode::ReplaceUsing(_) => {}
                }
                apply_partition_scoped_expressions(
                    cmd.partition.items.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            WriteCommand::Delete(cmd) => {
                if let Some(cond) = &mut cmd.condition {
                    if *cursor < replacements.len() {
                        *cond = replacements[*cursor];
                    }
                    *cursor += 1;
                }
            }
            WriteCommand::Update(cmd) => {
                if let Some(cond) = &mut cmd.condition {
                    if *cursor < replacements.len() {
                        *cond = replacements[*cursor];
                    }
                    *cursor += 1;
                }
                let mut i = 0usize;
                while i < cmd.assignments.len() {
                    if *cursor < replacements.len() {
                        cmd.assignments[i].value = replacements[*cursor];
                    }
                    *cursor += 1;
                    i += 1;
                }
            }
            WriteCommand::Merge(cmd) => {
                if *cursor < replacements.len() {
                    cmd.condition = replacements[*cursor];
                }
                *cursor += 1;
                let mut ci = 0usize;
                while ci < cmd.clauses.len() {
                    let clause = &mut cmd.clauses[ci];
                    if let Some(cond) = &mut clause.condition {
                        if *cursor < replacements.len() {
                            *cond = replacements[*cursor];
                        }
                        *cursor += 1;
                    }
                    match &mut clause.action {
                        MergeActionKind::Delete
                        | MergeActionKind::UpdateAll
                        | MergeActionKind::InsertAll => {}
                        MergeActionKind::UpdateSet(assignments) => {
                            let mut ai = 0usize;
                            while ai < assignments.len() {
                                if *cursor < replacements.len() {
                                    assignments[ai].value = replacements[*cursor];
                                }
                                *cursor += 1;
                                ai += 1;
                            }
                        }
                        MergeActionKind::InsertColumns { values, .. } => {
                            let mut vi = 0usize;
                            while vi < values.len() {
                                if *cursor < replacements.len() {
                                    values[vi] = replacements[*cursor];
                                }
                                *cursor += 1;
                                vi += 1;
                            }
                        }
                    }
                    ci += 1;
                }
            }
            WriteCommand::Truncate(cmd) => {
                apply_partition_scoped_expressions(
                    cmd.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            WriteCommand::Load(cmd) => {
                apply_partition_scoped_expressions(
                    cmd.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            WriteCommand::Insert(cmd) => cmd.push_all_expressions(out),
            WriteCommand::Delete(cmd) => cmd.push_all_expressions(out),
            WriteCommand::Update(cmd) => cmd.push_all_expressions(out),
            WriteCommand::Merge(cmd) => cmd.push_all_expressions(out),
            WriteCommand::Truncate(cmd) => cmd.push_all_expressions(out),
            WriteCommand::Load(cmd) => cmd.push_all_expressions(out),
        }
    }

    pub fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            WriteCommand::Insert(cmd) => Ok(WriteCommand::Insert(cmd.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Delete(cmd) => Ok(WriteCommand::Delete(cmd.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Update(cmd) => Ok(WriteCommand::Update(cmd.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Merge(cmd) => Ok(WriteCommand::Merge(cmd.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Truncate(cmd) => Ok(WriteCommand::Truncate(
                cmd.remap_expressions(expression_map, origin)?,
            )),
            WriteCommand::Load(cmd) => Ok(WriteCommand::Load(
                cmd.remap_expressions(expression_map, origin)?,
            )),
        }
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            WriteCommand::Insert(cmd) => cmd.is_valid(graph),
            WriteCommand::Delete(cmd) => cmd.is_valid(graph),
            WriteCommand::Update(cmd) => cmd.is_valid(graph),
            WriteCommand::Merge(cmd) => cmd.is_valid(graph),
            WriteCommand::Truncate(cmd) => cmd.is_valid(graph),
            WriteCommand::Load(cmd) => cmd.is_valid(graph),
        }
    }
}
