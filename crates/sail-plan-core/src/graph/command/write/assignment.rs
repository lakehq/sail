// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::{
    ColumnPath, is_column_path_valid, is_expression_valid, map_expression,
};
use crate::graph::id::ExpressionId;
use crate::graph::origin::Origin;

/// One typed column assignment (`destination = value`) in an `UPDATE` or `MERGE` command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Assignment {
    pub column: ColumnPath,
    pub value: ExpressionId,
}

pub(crate) fn remap_assignments(
    assignments: &[Assignment],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<Assignment>> {
    let mut out = Vec::with_capacity(assignments.len());
    let mut i = 0usize;
    while i < assignments.len() {
        out.push(Assignment {
            column: assignments[i].column.clone(),
            value: map_expression(expression_map, assignments[i].value, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn is_assignment_valid(graph: &PlanGraph, assignment: &Assignment) -> bool {
    is_column_path_valid(graph, &assignment.column) && is_expression_valid(graph, assignment.value)
}

pub(crate) fn are_assignments_valid(graph: &PlanGraph, assignments: &[Assignment]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < assignments.len() && valid {
        valid = is_assignment_valid(graph, &assignments[i]);
        i += 1;
    }
    valid
}
