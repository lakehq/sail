// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::write::target::TargetRelation;
use crate::graph::command::{
    is_optional_expression_valid, is_optional_symbol_valid, map_optional_expression,
};
use crate::graph::id::{ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Row-level `DELETE FROM` command.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Delete {
    pub target: TargetRelation,
    pub condition: Option<ExpressionId>,
    pub condition_source: Option<SymbolId>,
}

impl Delete {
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
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let Some(cond) = self.condition {
            out.push(cond);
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
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        self.target.is_valid(graph)
            && is_optional_expression_valid(graph, self.condition)
            && is_optional_symbol_valid(graph, self.condition_source)
    }
}
