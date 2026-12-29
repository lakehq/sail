// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{MergeClause, MergeClauseKind, Origin};

/// Portable error identifying which SQL MERGE clause class has an unconditional clause before
/// a subsequent clause of the same class.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum MergeClauseOrderViolation {
    Matched,
    NotMatchedBySource,
    NotMatchedByTarget,
}

fn step_merge_clause_order(
    clause: &MergeClause,
    unconditional_matched: bool,
    unconditional_not_matched: bool,
    unconditional_not_matched_by_source: bool,
    violation: Option<MergeClauseOrderViolation>,
) -> (bool, bool, bool, Option<MergeClauseOrderViolation>) {
    let is_unconditional = clause.condition.is_none();
    match clause.kind {
        MergeClauseKind::Matched => (
            unconditional_matched || is_unconditional,
            unconditional_not_matched,
            unconditional_not_matched_by_source,
            match violation {
                Some(v) => Some(v),
                None if unconditional_matched => Some(MergeClauseOrderViolation::Matched),
                None => None,
            },
        ),
        MergeClauseKind::NotMatchedByTarget => (
            unconditional_matched,
            unconditional_not_matched || is_unconditional,
            unconditional_not_matched_by_source,
            match violation {
                Some(v) => Some(v),
                None if unconditional_not_matched => {
                    Some(MergeClauseOrderViolation::NotMatchedByTarget)
                }
                None => None,
            },
        ),
        MergeClauseKind::NotMatchedBySource => (
            unconditional_matched,
            unconditional_not_matched,
            unconditional_not_matched_by_source || is_unconditional,
            match violation {
                Some(v) => Some(v),
                None if unconditional_not_matched_by_source => {
                    Some(MergeClauseOrderViolation::NotMatchedBySource)
                }
                None => None,
            },
        ),
    }
}

/// Validates SQL MERGE clause ordering: an unconditional clause within a clause class
/// (`MATCHED`, `NOT MATCHED BY TARGET`, or `NOT MATCHED BY SOURCE`) must be the last clause
/// of that class.
pub fn check_merge_clause_order(clauses: &[MergeClause]) -> Result<(), MergeClauseOrderViolation> {
    let mut unconditional_matched = false;
    let mut unconditional_not_matched = false;
    let mut unconditional_not_matched_by_source = false;
    let mut violation = None;
    let mut i = 0usize;
    while i < clauses.len() {
        let next = step_merge_clause_order(
            &clauses[i],
            unconditional_matched,
            unconditional_not_matched,
            unconditional_not_matched_by_source,
            violation,
        );
        unconditional_matched = next.0;
        unconditional_not_matched = next.1;
        unconditional_not_matched_by_source = next.2;
        violation = next.3;
        i += 1;
    }
    match violation {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

pub fn validate_merge_clause_order(clauses: &[MergeClause], origin: Origin) -> PlanResult<()> {
    match check_merge_clause_order(clauses) {
        Ok(()) => Ok(()),
        Err(_) => Err(PlanError::InvalidGraph { origin }),
    }
}
