// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{
    ExpressionScope, ExpressionUseContext, ScopeInput, ScopedExpression,
};
use crate::graph::command::write::assignment::{Assignment, all_assignments_ok, remap_assignments};
use crate::graph::command::write::target::TargetRelation;
use crate::graph::command::{
    ColumnPath, all_column_paths_ok, all_exprs_ok, expr_ok, map_expr, map_opt_expr, map_rel,
    opt_expr_ok, opt_sym_ok, rel_ok, remap_expr_list,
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
        let target_input = match self.target_schema_binding {
            Some(index) => ScopeInput::Schema {
                index,
                alias: self.target.alias,
            },
            None => ScopeInput::Relation(self.target.relation),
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
            scope: target_and_source.clone(),
            context: ExpressionUseContext::predicate(),
            slot,
        });
        let mut ci = 0usize;
        while ci < self.clauses.len() {
            let clause = &self.clauses[ci];
            let scope = match clause.kind {
                MergeClauseKind::Matched => target_and_source.clone(),
                MergeClauseKind::NotMatchedByTarget => ExpressionScope::relation(self.source),
                MergeClauseKind::NotMatchedBySource => target_only.clone(),
            };
            if let Some(cond) = clause.condition {
                let slot = out.len() as u32;
                out.push(ScopedExpression {
                    expression: cond,
                    scope: scope.clone(),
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
                            scope: scope.clone(),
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
                            scope: scope.clone(),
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
            source: map_rel(relation_map, self.source, origin)?,
            source_alias: self.source_alias,
            condition: map_expr(expression_map, self.condition, origin)?,
            condition_source: self.condition_source,
            clauses: remap_merge_clauses(self.clauses.as_slice(), expression_map, origin)?,
            schema_evolution: self.schema_evolution,
            target_schema_binding: self.target_schema_binding,
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        self.target.is_valid(graph)
            && rel_ok(graph, self.source)
            && opt_sym_ok(graph, self.source_alias)
            && expr_ok(graph, self.condition)
            && opt_sym_ok(graph, self.condition_source)
            && all_merge_clauses_ok(graph, self.clauses.as_slice())
    }
}

fn remap_merge_clause(
    clause: &MergeClause,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<MergeClause> {
    let condition = map_opt_expr(expression_map, clause.condition, origin)?;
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

fn merge_clause_ok(graph: &PlanGraph, clause: &MergeClause) -> bool {
    if !opt_expr_ok(graph, clause.condition) || !opt_sym_ok(graph, clause.condition_source) {
        return false;
    }
    match &clause.action {
        MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => true,
        MergeActionKind::UpdateSet(assignments) => {
            all_assignments_ok(graph, assignments.as_slice())
        }
        MergeActionKind::InsertColumns { columns, values } => {
            all_column_paths_ok(graph, columns.as_slice()) && all_exprs_ok(graph, values.as_slice())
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
