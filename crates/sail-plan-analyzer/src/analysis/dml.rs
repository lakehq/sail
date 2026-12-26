// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, CommandKind, DmlAssignment, DmlCommand, DmlExprScope, ExpressionId, MergeActionKind,
    MergeClause, MergeClauseKind, Origin, PlanGraph, PlanRoot, RelationId, RelationSchema,
    ScopedDmlExpr,
};

/// Rewriter for expressions attached directly to a native `CommandKind::Dml`.
pub(crate) trait DmlExprRewriter {
    fn rewrite_expr(
        &mut self,
        graph: &mut PlanGraph,
        expr: ExpressionId,
        scope: DmlExprScope,
    ) -> PlanResult<ExpressionId>;
}

/// Returns `(command_id, target, optional_source)` if the graph root is `CommandKind::Dml`.
pub(crate) fn root_dml_relations(
    graph: &PlanGraph,
) -> Option<(CommandId, RelationId, Option<RelationId>)> {
    let PlanRoot::Command(command_id) = graph.root() else {
        return None;
    };
    let command = graph.command(command_id)?;
    let CommandKind::Dml(dml) = &command.kind else {
        return None;
    };
    match dml {
        DmlCommand::Delete { target, .. } | DmlCommand::Update { target, .. } => {
            Some((command_id, *target, None))
        }
        DmlCommand::Merge { target, source, .. } => Some((command_id, *target, Some(*source))),
        DmlCommand::ScopedExpressions { target, source, .. } => {
            Some((command_id, *target, *source))
        }
    }
}

/// Builds a combined `RelationSchema` containing target attributes followed by source attributes.
pub(crate) fn combine_relation_schemas(
    target: &RelationSchema,
    source: &RelationSchema,
) -> RelationSchema {
    let mut attributes = Vec::with_capacity(target.attributes.len() + source.attributes.len());
    for attr in &target.attributes {
        attributes.push(attr.clone());
    }
    for attr in &source.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
}

/// Rewrites every expression attached to `CommandKind::Dml` at `command_id` using `rewriter`.
pub(crate) fn rewrite_dml_command_expressions<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    command_id: CommandId,
    rewriter: &mut R,
) -> PlanResult<()> {
    let Some(command) = graph.command(command_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let CommandKind::Dml(dml) = command.kind else {
        return Ok(());
    };
    let rewritten = match dml {
        DmlCommand::Delete {
            site,
            payload_id,
            target,
            condition,
        } => {
            let condition = rewrite_opt_dml_expr(graph, condition, DmlExprScope::Target, rewriter)?;
            DmlCommand::Delete {
                site,
                payload_id,
                target,
                condition,
            }
        }
        DmlCommand::Update {
            site,
            payload_id,
            target,
            condition,
            assignments,
        } => {
            let condition = rewrite_opt_dml_expr(graph, condition, DmlExprScope::Target, rewriter)?;
            let assignments = rewrite_dml_assignments(
                graph,
                assignments.as_slice(),
                DmlExprScope::Target,
                rewriter,
            )?;
            DmlCommand::Update {
                site,
                payload_id,
                target,
                condition,
                assignments,
            }
        }
        DmlCommand::Merge {
            site,
            payload_id,
            target,
            source,
            match_condition,
            clauses,
        } => {
            let match_condition =
                rewriter.rewrite_expr(graph, match_condition, DmlExprScope::TargetAndSource)?;
            let clauses = rewrite_merge_clauses(graph, clauses.as_slice(), rewriter)?;
            DmlCommand::Merge {
                site,
                payload_id,
                target,
                source,
                match_condition,
                clauses,
            }
        }
        DmlCommand::ScopedExpressions {
            target,
            source,
            items,
        } => {
            let items = rewrite_scoped_dml_exprs(graph, items.as_slice(), rewriter)?;
            DmlCommand::ScopedExpressions {
                target,
                source,
                items,
            }
        }
    };
    if let Some(slot) = graph.command_mut(command_id) {
        slot.kind = CommandKind::Dml(rewritten);
    }
    Ok(())
}

fn rewrite_opt_dml_expr<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    expr: Option<ExpressionId>,
    scope: DmlExprScope,
    rewriter: &mut R,
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(e) => Ok(Some(rewriter.rewrite_expr(graph, e, scope)?)),
        None => Ok(None),
    }
}

fn rewrite_dml_assignments<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    assignments: &[DmlAssignment],
    scope: DmlExprScope,
    rewriter: &mut R,
) -> PlanResult<Vec<DmlAssignment>> {
    let mut out = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        let value = rewriter.rewrite_expr(graph, assignment.value, scope)?;
        out.push(DmlAssignment {
            target_column: assignment.target_column.clone(),
            value,
        });
    }
    Ok(out)
}

fn clause_scope(kind: MergeClauseKind) -> DmlExprScope {
    match kind {
        MergeClauseKind::Matched => DmlExprScope::TargetAndSource,
        MergeClauseKind::NotMatchedByTarget => DmlExprScope::Source,
        MergeClauseKind::NotMatchedBySource => DmlExprScope::Target,
    }
}

fn rewrite_merge_clauses<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    clauses: &[MergeClause],
    rewriter: &mut R,
) -> PlanResult<Vec<MergeClause>> {
    let mut out = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let scope = clause_scope(clause.kind);
        let condition = rewrite_opt_dml_expr(graph, clause.condition, scope, rewriter)?;
        let action = rewrite_merge_action(graph, &clause.action, scope, rewriter)?;
        out.push(MergeClause {
            kind: clause.kind,
            condition,
            action,
        });
    }
    Ok(out)
}

fn rewrite_merge_action<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    action: &MergeActionKind,
    scope: DmlExprScope,
    rewriter: &mut R,
) -> PlanResult<MergeActionKind> {
    match action {
        MergeActionKind::Delete => Ok(MergeActionKind::Delete),
        MergeActionKind::UpdateAll => Ok(MergeActionKind::UpdateAll),
        MergeActionKind::InsertAll => Ok(MergeActionKind::InsertAll),
        MergeActionKind::UpdateSet(assignments) => Ok(MergeActionKind::UpdateSet(
            rewrite_dml_assignments(graph, assignments.as_slice(), scope, rewriter)?,
        )),
        MergeActionKind::InsertColumns { columns, values } => {
            let mut out_values = Vec::with_capacity(values.len());
            for &val in values {
                out_values.push(rewriter.rewrite_expr(graph, val, scope)?);
            }
            Ok(MergeActionKind::InsertColumns {
                columns: columns.clone(),
                values: out_values,
            })
        }
    }
}

fn rewrite_scoped_dml_exprs<R: DmlExprRewriter>(
    graph: &mut PlanGraph,
    items: &[ScopedDmlExpr],
    rewriter: &mut R,
) -> PlanResult<Vec<ScopedDmlExpr>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let expression = rewriter.rewrite_expr(graph, item.expression, item.scope)?;
        out.push(ScopedDmlExpr {
            expression,
            scope: item.scope,
        });
    }
    Ok(out)
}
