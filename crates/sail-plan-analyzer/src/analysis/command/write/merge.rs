// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{MergeClause, MergeClauseKind, Origin};

/// Validates SQL MERGE clause ordering: an unconditional clause within a clause class
/// (`MATCHED`, `NOT MATCHED BY TARGET`, or `NOT MATCHED BY SOURCE`) must be the last clause
/// of that class.
fn step_merge_clause_order(
    clause: &MergeClause,
    unconditional_matched: bool,
    unconditional_not_matched: bool,
    unconditional_not_matched_by_source: bool,
    invalid: bool,
) -> (bool, bool, bool, bool) {
    let is_unconditional = clause.condition.is_none();
    match clause.kind {
        MergeClauseKind::Matched => (
            unconditional_matched || is_unconditional,
            unconditional_not_matched,
            unconditional_not_matched_by_source,
            invalid || unconditional_matched,
        ),
        MergeClauseKind::NotMatchedByTarget => (
            unconditional_matched,
            unconditional_not_matched || is_unconditional,
            unconditional_not_matched_by_source,
            invalid || unconditional_not_matched,
        ),
        MergeClauseKind::NotMatchedBySource => (
            unconditional_matched,
            unconditional_not_matched,
            unconditional_not_matched_by_source || is_unconditional,
            invalid || unconditional_not_matched_by_source,
        ),
    }
}

pub fn validate_merge_clause_order(clauses: &[MergeClause], origin: Origin) -> PlanResult<()> {
    let mut unconditional_matched = false;
    let mut unconditional_not_matched = false;
    let mut unconditional_not_matched_by_source = false;
    let mut invalid = false;
    let mut i = 0usize;
    while i < clauses.len() {
        let next = step_merge_clause_order(
            &clauses[i],
            unconditional_matched,
            unconditional_not_matched,
            unconditional_not_matched_by_source,
            invalid,
        );
        unconditional_matched = next.0;
        unconditional_not_matched = next.1;
        unconditional_not_matched_by_source = next.2;
        invalid = next.3;
        i += 1;
    }
    if invalid {
        Err(PlanError::InvalidGraph { origin })
    } else {
        Ok(())
    }
}
