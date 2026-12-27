// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanRoot;
use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{ExpressionId, RelationId, SiteId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::TaskPlacement;

/// Publication and effect policy declared by a command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandEffect {
    ReadOnly,
    SessionState,
    CatalogMetadata,
    DataPublication,
}

/// Visibility scope for a DML expression relative to the command target and source relations.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DmlExprScope {
    /// Sees only the target relation (DELETE/UPDATE predicates, UPDATE values,
    /// MERGE NOT MATCHED BY SOURCE predicates and values).
    Target,
    /// Sees only the source relation (MERGE NOT MATCHED BY TARGET predicates and values).
    Source,
    /// Sees both target and source relations (MERGE ON condition, MATCHED predicates and values).
    TargetAndSource,
}

/// One typed column assignment (`destination = value`) in an UPDATE or MERGE command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DmlAssignment {
    pub target_column: Vec<SymbolId>,
    pub value: ExpressionId,
}

/// One expression resolved against an explicit DML visibility scope.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ScopedDmlExpr {
    pub expression: ExpressionId,
    pub scope: DmlExprScope,
}

/// Visibility class of a MERGE clause.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeClauseKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

/// Action carried by one ordered MERGE clause.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeActionKind {
    Delete,
    UpdateAll,
    UpdateSet(Vec<DmlAssignment>),
    InsertAll,
    InsertColumns {
        columns: Vec<Vec<SymbolId>>,
        values: Vec<ExpressionId>,
    },
}

/// One ordered MERGE clause preserving SQL clause order.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct MergeClause {
    pub kind: MergeClauseKind,
    pub condition: Option<ExpressionId>,
    pub action: MergeActionKind,
}

/// Native portable DML command resolved with explicit target/source visibility rules.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum DmlCommand {
    Delete {
        site: SiteId,
        payload_id: u32,
        target: RelationId,
        condition: Option<ExpressionId>,
    },
    Update {
        site: SiteId,
        payload_id: u32,
        target: RelationId,
        condition: Option<ExpressionId>,
        assignments: Vec<DmlAssignment>,
    },
    Merge {
        site: SiteId,
        payload_id: u32,
        target: RelationId,
        source: RelationId,
        match_condition: ExpressionId,
        clauses: Vec<MergeClause>,
    },
    /// Scoped DML expression resolution command with explicit target and optional source relations.
    ScopedExpressions {
        target: RelationId,
        source: Option<RelationId>,
        items: Vec<ScopedDmlExpr>,
    },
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
        match self {
            DmlCommand::Delete { condition, .. } => {
                if let Some(cond) = condition {
                    stack.push(*cond);
                }
            }
            DmlCommand::Update {
                condition,
                assignments,
                ..
            } => {
                if let Some(cond) = condition {
                    stack.push(*cond);
                }
                push_assignment_expressions(assignments.as_slice(), stack);
            }
            DmlCommand::Merge {
                match_condition,
                clauses,
                ..
            } => {
                stack.push(*match_condition);
                push_merge_clause_expressions(clauses.as_slice(), stack);
            }
            DmlCommand::ScopedExpressions { items, .. } => {
                push_scoped_dml_expressions(items.as_slice(), stack);
            }
        }
    }
}

fn push_assignment_expressions(assignments: &[DmlAssignment], stack: &mut Vec<ExpressionId>) {
    for assignment in assignments {
        stack.push(assignment.value);
    }
}

fn push_merge_clause_expressions(clauses: &[MergeClause], stack: &mut Vec<ExpressionId>) {
    for clause in clauses {
        if let Some(cond) = clause.condition {
            stack.push(cond);
        }
        match &clause.action {
            MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => {}
            MergeActionKind::UpdateSet(assignments) => {
                push_assignment_expressions(assignments.as_slice(), stack);
            }
            MergeActionKind::InsertColumns { values, .. } => {
                for &val in values {
                    stack.push(val);
                }
            }
        }
    }
}

fn push_scoped_dml_expressions(items: &[ScopedDmlExpr], stack: &mut Vec<ExpressionId>) {
    for item in items {
        stack.push(item.expression);
    }
}

/// Closed set of command kinds in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CommandKind {
    Explain {
        target: PlanRoot,
    },
    Noop,
    ShowString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
        vertical: bool,
    },
    HtmlString {
        input: RelationId,
        num_rows: u32,
        truncate: u32,
    },
    Action {
        site: SiteId,
        kind: SymbolId,
        payload_id: u32,
        inputs: Vec<RelationId>,
        declared_effect: CommandEffect,
    },
    Dml(DmlCommand),
}

/// Command arena entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Command {
    pub kind: CommandKind,
    pub schema: Deferred<Schema>,
    pub effect: Deferred<CommandEffect>,
    pub placement: Deferred<TaskPlacement>,
    pub requires_driver_handle: bool,
    pub origin: Origin,
}

impl Command {
    pub fn new(kind: CommandKind, origin: Origin) -> Self {
        Self {
            kind,
            schema: Deferred::pending(),
            effect: Deferred::pending(),
            placement: Deferred::pending(),
            requires_driver_handle: false,
            origin,
        }
    }

    /// Pushes all direct child relation IDs referenced by this command onto `stack`.
    pub fn push_input_relations(&self, stack: &mut Vec<RelationId>) {
        match &self.kind {
            CommandKind::Noop => {}
            CommandKind::Explain {
                target: PlanRoot::Relation(relation_id),
            } => stack.push(*relation_id),
            CommandKind::Explain {
                target: PlanRoot::Command(_),
            } => {}
            CommandKind::ShowString { input, .. } | CommandKind::HtmlString { input, .. } => {
                stack.push(*input);
            }
            CommandKind::Action { inputs, .. } => {
                for &input in inputs {
                    stack.push(input);
                }
            }
            CommandKind::Dml(dml) => {
                dml.push_input_relations(stack);
            }
        }
    }

    /// Pushes all root expression IDs owned directly by this command onto `stack`.
    pub fn push_expressions(&self, stack: &mut Vec<ExpressionId>) {
        if let CommandKind::Dml(dml) = &self.kind {
            dml.push_expressions(stack);
        }
    }
}
