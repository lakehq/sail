// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::create::CreateTableMode;
use crate::graph::command::catalog::table::definition::TableDefinition;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::{ObjectName, is_expression_valid, is_name_valid, map_expression};
use crate::graph::id::ExpressionId;
use crate::graph::origin::Origin;

/// Temporal selector for `CloneTable` (`VERSION AS OF` or `TIMESTAMP AS OF`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableTemporal {
    Version { value: ExpressionId },
    Timestamp { value: ExpressionId },
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CloneTable {
    pub table: ObjectName,
    pub source: ObjectName,
    pub temporal: Option<TableTemporal>,
    pub mode: CreateTableMode,
    pub definition: TableDefinition,
}

impl CloneTable {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        if let Some(temporal) = self.temporal {
            let expr = match temporal {
                TableTemporal::Version { value } | TableTemporal::Timestamp { value } => value,
            };
            let slot = out.len() as u32;
            out.push(ScopedExpression {
                expression: expr,
                scope: ExpressionScope::empty(),
                context: ExpressionUseContext::scalar(),
                slot,
            });
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        if let Some(temporal) = self.temporal {
            let expr = match temporal {
                TableTemporal::Version { value } | TableTemporal::Timestamp { value } => value,
            };
            out.push(expr);
        }
    }

    pub(crate) fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let temporal = match self.temporal {
            Some(TableTemporal::Version { value }) => Some(TableTemporal::Version {
                value: map_expression(expression_map, value, origin)?,
            }),
            Some(TableTemporal::Timestamp { value }) => Some(TableTemporal::Timestamp {
                value: map_expression(expression_map, value, origin)?,
            }),
            None => None,
        };
        Ok(Self {
            table: self.table.clone(),
            source: self.source.clone(),
            temporal,
            mode: self.mode,
            definition: self.definition.clone(),
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        let temp_ok = match self.temporal {
            Some(TableTemporal::Version { value }) | Some(TableTemporal::Timestamp { value }) => {
                is_expression_valid(graph, value)
            }
            None => true,
        };
        is_name_valid(graph, &self.table)
            && is_name_valid(graph, &self.source)
            && temp_ok
            && self.definition.is_valid(graph)
    }
}
