// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::{
    is_optional_expression_valid, is_symbol_valid, map_optional_expression,
};
use crate::graph::id::{ExpressionId, SymbolId};
use crate::graph::origin::Origin;

/// One column entry in a `PARTITION (...)` specification with an optional static value.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PartitionItem {
    pub column: SymbolId,
    pub value: Option<ExpressionId>,
}

/// Ordered partition assignment specification with optional `IF NOT EXISTS` guard.
#[derive(Clone, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PartitionSpec {
    pub items: Vec<PartitionItem>,
    pub if_not_exists: bool,
}

impl PartitionSpec {
    #[cfg(not(lean))]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub(crate) fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            items: map_partition_items(self.items.as_slice(), expression_map, origin)?,
            if_not_exists: self.if_not_exists,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        are_partition_items_valid(graph, self.items.as_slice())
    }
}

pub(crate) fn push_partition_scoped_expressions(
    partition: &[PartitionItem],
    out: &mut Vec<ScopedExpression>,
) {
    let mut i = 0usize;
    while i < partition.len() {
        let val = partition[i].value;
        if let Some(expr) = val {
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: expr,
                scope: ExpressionScope::empty(),
                context: ExpressionUseContext::scalar(),
                slot,
            });
        }
        i += 1;
    }
}

pub(crate) fn apply_partition_scoped_expressions(
    partition: &mut [PartitionItem],
    replacements: &[ExpressionId],
    cursor: &mut usize,
) {
    let mut i = 0usize;
    while i < partition.len() {
        if let Some(expr) = &mut partition[i].value {
            if *cursor < replacements.len() {
                *expr = replacements[*cursor];
            }
            *cursor += 1;
        }
        i += 1;
    }
}

pub(crate) fn map_partition_items(
    items: &[PartitionItem],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<PartitionItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(PartitionItem {
            column: items[i].column,
            value: map_optional_expression(expression_map, items[i].value, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn are_partition_items_valid(graph: &PlanGraph, items: &[PartitionItem]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < items.len() && valid {
        valid = is_symbol_valid(graph, items[i].column)
            && is_optional_expression_valid(graph, items[i].value);
        i += 1;
    }
    valid
}
