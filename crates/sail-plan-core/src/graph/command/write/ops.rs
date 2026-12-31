// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::scope::ScopedExpression;
use crate::graph::command::write::partition::apply_partition_scoped_expressions;
use crate::graph::command::write::{
    InsertMode, MergeActionKind, WriteCommand, WriteExistencePolicy,
};
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::origin::Origin;

impl WriteCommand {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        match self {
            WriteCommand::Insert(command)
                if matches!(command.existence, WriteExistencePolicy::TableSave { .. }) =>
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
            WriteCommand::Insert(command) => command.push_input_relations(out),
            WriteCommand::Delete(command) => command.push_input_relations(out),
            WriteCommand::Update(command) => command.push_input_relations(out),
            WriteCommand::Merge(command) => command.push_input_relations(out),
            WriteCommand::Truncate(_) | WriteCommand::Load(_) => {}
        }
    }

    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            WriteCommand::Insert(command) => command.push_scoped_expressions(out),
            WriteCommand::Delete(command) => command.push_scoped_expressions(out),
            WriteCommand::Update(command) => command.push_scoped_expressions(out),
            WriteCommand::Merge(command) => command.push_scoped_expressions(out),
            WriteCommand::Truncate(command) => command.push_scoped_expressions(out),
            WriteCommand::Load(command) => command.push_scoped_expressions(out),
        }
    }

    pub(crate) fn apply_scoped_expressions(
        &mut self,
        replacements: &[ExpressionId],
        cursor: &mut usize,
    ) {
        match self {
            WriteCommand::Insert(command) => {
                match &mut command.mode {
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
                    command.partition.items.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            WriteCommand::Delete(command) => {
                if let Some(condition) = &mut command.condition {
                    if *cursor < replacements.len() {
                        *condition = replacements[*cursor];
                    }
                    *cursor += 1;
                }
            }
            WriteCommand::Update(command) => {
                if let Some(condition) = &mut command.condition {
                    if *cursor < replacements.len() {
                        *condition = replacements[*cursor];
                    }
                    *cursor += 1;
                }
                let mut i = 0usize;
                while i < command.assignments.len() {
                    if *cursor < replacements.len() {
                        command.assignments[i].value = replacements[*cursor];
                    }
                    *cursor += 1;
                    i += 1;
                }
            }
            WriteCommand::Merge(command) => {
                if *cursor < replacements.len() {
                    command.condition = replacements[*cursor];
                }
                *cursor += 1;
                let mut clause_index = 0usize;
                while clause_index < command.clauses.len() {
                    let clause = &mut command.clauses[clause_index];
                    if let Some(condition) = &mut clause.condition {
                        if *cursor < replacements.len() {
                            *condition = replacements[*cursor];
                        }
                        *cursor += 1;
                    }
                    match &mut clause.action {
                        MergeActionKind::Delete
                        | MergeActionKind::UpdateAll
                        | MergeActionKind::InsertAll => {}
                        MergeActionKind::UpdateSet(assignments) => {
                            let mut assignment_index = 0usize;
                            while assignment_index < assignments.len() {
                                if *cursor < replacements.len() {
                                    assignments[assignment_index].value = replacements[*cursor];
                                }
                                *cursor += 1;
                                assignment_index += 1;
                            }
                        }
                        MergeActionKind::InsertColumns { values, .. } => {
                            let mut value_index = 0usize;
                            while value_index < values.len() {
                                if *cursor < replacements.len() {
                                    values[value_index] = replacements[*cursor];
                                }
                                *cursor += 1;
                                value_index += 1;
                            }
                        }
                    }
                    clause_index += 1;
                }
            }
            WriteCommand::Truncate(command) => {
                apply_partition_scoped_expressions(
                    command.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
            WriteCommand::Load(command) => {
                apply_partition_scoped_expressions(
                    command.partition.as_mut_slice(),
                    replacements,
                    cursor,
                );
            }
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            WriteCommand::Insert(command) => command.push_all_expressions(out),
            WriteCommand::Delete(command) => command.push_all_expressions(out),
            WriteCommand::Update(command) => command.push_all_expressions(out),
            WriteCommand::Merge(command) => command.push_all_expressions(out),
            WriteCommand::Truncate(command) => command.push_all_expressions(out),
            WriteCommand::Load(command) => command.push_all_expressions(out),
        }
    }

    pub(crate) fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            WriteCommand::Insert(command) => Ok(WriteCommand::Insert(command.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Delete(command) => Ok(WriteCommand::Delete(command.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Update(command) => Ok(WriteCommand::Update(command.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Merge(command) => Ok(WriteCommand::Merge(command.remap_ids(
                relation_map,
                expression_map,
                origin,
            )?)),
            WriteCommand::Truncate(command) => Ok(WriteCommand::Truncate(
                command.remap_expressions(expression_map, origin)?,
            )),
            WriteCommand::Load(command) => Ok(WriteCommand::Load(
                command.remap_expressions(expression_map, origin)?,
            )),
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            WriteCommand::Insert(command) => command.is_valid(graph),
            WriteCommand::Delete(command) => command.is_valid(graph),
            WriteCommand::Update(command) => command.is_valid(graph),
            WriteCommand::Merge(command) => command.is_valid(graph),
            WriteCommand::Truncate(command) => command.is_valid(graph),
            WriteCommand::Load(command) => command.is_valid(graph),
        }
    }
}
