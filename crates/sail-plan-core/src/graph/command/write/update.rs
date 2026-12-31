// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::write::assignment::{
    Assignment, are_assignments_valid, remap_assignments,
};
use crate::graph::command::write::target::TargetRelation;
use crate::graph::command::{
    is_optional_expression_valid, is_optional_symbol_valid, map_optional_expression,
};
use crate::graph::id::{ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Row-level `UPDATE` command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Update {
    pub target: TargetRelation,
    pub condition: Option<ExpressionId>,
    pub condition_source: Option<SymbolId>,
    pub assignments: Vec<Assignment>,
}

impl Update {
    pub(crate) fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        out.push(self.target.relation);
    }

    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let Some(cond) = self.condition {
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: cond,
                scope: ExpressionScope::relation(self.target.relation),
                context: ExpressionUseContext::predicate(),
                slot,
            });
        }
        let mut i = 0usize;
        while i < self.assignments.len() {
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: self.assignments[i].value,
                scope: ExpressionScope::relation(self.target.relation),
                context: ExpressionUseContext::assignment(),
                slot,
            });
            i += 1;
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let Some(cond) = self.condition {
            out.push(cond);
        }
        let mut i = 0usize;
        while i < self.assignments.len() {
            out.push(self.assignments[i].value);
            i += 1;
        }
    }

    pub(crate) fn remap_ids(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            target: self.target.remap_relations(relation_map, origin)?,
            condition: map_optional_expression(expression_map, self.condition, origin)?,
            condition_source: self.condition_source,
            assignments: remap_assignments(self.assignments.as_slice(), expression_map, origin)?,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        self.target.is_valid(graph)
            && is_optional_expression_valid(graph, self.condition)
            && is_optional_symbol_valid(graph, self.condition_source)
            && are_assignments_valid(graph, self.assignments.as_slice())
    }
}
