// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{
    ExpressionScope, ExpressionUseContext, ScopeInput, ScopedExpression,
};
use crate::graph::command::write::assignment::{
    Assignment, are_assignments_valid, remap_assignments,
};
use crate::graph::command::write::target::TargetRelation;
use crate::graph::command::{
    ColumnPath, are_column_paths_valid, are_expressions_valid, is_expression_valid,
    is_optional_expression_valid, is_optional_symbol_valid, is_relation_valid, map_expression,
    map_optional_expression, map_relation, remap_expressions,
};
use crate::graph::id::{ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Visibility class of a `MERGE` clause.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeClauseKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

/// Action carried by one ordered `MERGE` clause.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeActionKind {
    Delete,
    UpdateAll,
    UpdateSet(Vec<Assignment>),
    InsertAll,
    InsertColumns {
        columns: Vec<ColumnPath>,
        values: Vec<ExpressionId>,
    },
}

/// One ordered `MERGE` clause preserving SQL clause order.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MergeClause {
    pub kind: MergeClauseKind,
    pub condition: Option<ExpressionId>,
    pub condition_source: Option<SymbolId>,
    pub action: MergeActionKind,
}

/// Row-level `MERGE INTO` command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Merge {
    pub target: TargetRelation,
    pub source: RelationId,
    pub source_alias: Option<SymbolId>,
    pub condition: ExpressionId,
    pub condition_source: Option<SymbolId>,
    pub clauses: Vec<MergeClause>,
    pub schema_evolution: bool,
    /// Optional index into `Command.schema_bindings` supplying the evolved target row schema
    /// after schema-evolution proposal resolution while preserving the catalog `Scan` relation.
    pub target_schema_binding: Option<u32>,
}

impl Merge {
    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        out.push(self.target.relation);
        out.push(self.source);
    }

    pub fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        let original_target = ScopeInput::Relation(self.target.relation);
        let original_target_and_source = ExpressionScope {
            inputs: vec![original_target, ScopeInput::Relation(self.source)],
        };
        let original_target_only = ExpressionScope {
            inputs: vec![original_target],
        };
        let target_input = match self.target_schema_binding {
            Some(index) => ScopeInput::Schema {
                index,
                alias: self.target.alias,
            },
            None => original_target,
        };
        let target_and_source = ExpressionScope {
            inputs: vec![target_input, ScopeInput::Relation(self.source)],
        };
        let target_only = ExpressionScope {
            inputs: vec![target_input],
        };
        let slot = out.len() as u32;
        out.push(ScopedExpression {
            expression: self.condition,
            scope: original_target_and_source.clone(),
            context: ExpressionUseContext::predicate(),
            slot,
        });
        let mut ci = 0usize;
        while ci < self.clauses.len() {
            let clause = &self.clauses[ci];
            let predicate_scope = match clause.kind {
                MergeClauseKind::Matched => original_target_and_source.clone(),
                MergeClauseKind::NotMatchedByTarget => ExpressionScope::relation(self.source),
                MergeClauseKind::NotMatchedBySource => original_target_only.clone(),
            };
            let action_scope = match clause.kind {
                MergeClauseKind::Matched => target_and_source.clone(),
                MergeClauseKind::NotMatchedByTarget => ExpressionScope::relation(self.source),
                MergeClauseKind::NotMatchedBySource => target_only.clone(),
            };
            if let Some(cond) = clause.condition {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: cond,
                    scope: predicate_scope,
                    context: ExpressionUseContext::predicate(),
                    slot,
                });
            }
            match &clause.action {
                MergeActionKind::Delete
                | MergeActionKind::UpdateAll
                | MergeActionKind::InsertAll => {}
                MergeActionKind::UpdateSet(assignments) => {
                    let mut ai = 0usize;
                    while ai < assignments.len() {
                        let slot = out.len() as u32;
                        out.push(ScopedExpression {
                            expression: assignments[ai].value,
                            scope: action_scope.clone(),
                            context: ExpressionUseContext::assignment(),
                            slot,
                        });
                        ai += 1;
                    }
                }
                MergeActionKind::InsertColumns { values, .. } => {
                    let mut vi = 0usize;
                    while vi < values.len() {
                        let slot = out.len() as u32;
                        out.push(ScopedExpression {
                            expression: values[vi],
                            scope: action_scope.clone(),
                            context: ExpressionUseContext::assignment(),
                            slot,
                        });
                        vi += 1;
                    }
                }
            }
            ci += 1;
        }
    }

    pub fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        out.push(self.condition);
        let mut ci = 0usize;
        while ci < self.clauses.len() {
            let clause = &self.clauses[ci];
            if let Some(cond) = clause.condition {
                out.push(cond);
            }
            match &clause.action {
                MergeActionKind::Delete
                | MergeActionKind::UpdateAll
                | MergeActionKind::InsertAll => {}
                MergeActionKind::UpdateSet(assignments) => {
                    let mut ai = 0usize;
                    while ai < assignments.len() {
                        out.push(assignments[ai].value);
                        ai += 1;
                    }
                }
                MergeActionKind::InsertColumns { values, .. } => {
                    let mut vi = 0usize;
                    while vi < values.len() {
                        out.push(values[vi]);
                        vi += 1;
                    }
                }
            }
            ci += 1;
        }
    }

    pub fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            target: self.target.remap_relations(relation_map, origin)?,
            source: map_relation(relation_map, self.source, origin)?,
            source_alias: self.source_alias,
            condition: map_expression(expression_map, self.condition, origin)?,
            condition_source: self.condition_source,
            clauses: remap_merge_clauses(self.clauses.as_slice(), expression_map, origin)?,
            schema_evolution: self.schema_evolution,
            target_schema_binding: self.target_schema_binding,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        self.target.is_valid(graph)
            && is_relation_valid(graph, self.source)
            && is_optional_symbol_valid(graph, self.source_alias)
            && is_expression_valid(graph, self.condition)
            && is_optional_symbol_valid(graph, self.condition_source)
            && are_merge_clauses_valid(graph, self.clauses.as_slice())
    }
}

fn remap_merge_clause(
    clause: &MergeClause,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<MergeClause> {
    let condition = map_optional_expression(expression_map, clause.condition, origin)?;
    let action =
        match &clause.action {
            MergeActionKind::Delete => MergeActionKind::Delete,
            MergeActionKind::UpdateAll => MergeActionKind::UpdateAll,
            MergeActionKind::InsertAll => MergeActionKind::InsertAll,
            MergeActionKind::UpdateSet(assignments) => MergeActionKind::UpdateSet(
                remap_assignments(assignments.as_slice(), expression_map, origin)?,
            ),
            MergeActionKind::InsertColumns { columns, values } => MergeActionKind::InsertColumns {
                columns: columns.clone(),
                values: remap_expressions(values.as_slice(), expression_map, origin)?,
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

fn is_merge_clause_valid(graph: &PlanGraph, clause: &MergeClause) -> bool {
    if !is_optional_expression_valid(graph, clause.condition)
        || !is_optional_symbol_valid(graph, clause.condition_source)
    {
        return false;
    }
    match &clause.action {
        MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => true,
        MergeActionKind::UpdateSet(assignments) => {
            are_assignments_valid(graph, assignments.as_slice())
        }
        MergeActionKind::InsertColumns { columns, values } => {
            are_column_paths_valid(graph, columns.as_slice())
                && are_expressions_valid(graph, values.as_slice())
        }
    }
}

fn are_merge_clauses_valid(graph: &PlanGraph, clauses: &[MergeClause]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < clauses.len() && valid {
        valid = is_merge_clause_valid(graph, &clauses[i]);
        i += 1;
    }
    valid
}
