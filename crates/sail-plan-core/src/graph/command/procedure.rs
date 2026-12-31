// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::scope::{ExpressionScope, ExpressionUseContext, ScopedExpression};
use crate::graph::command::{
    ObjectName, are_expressions_valid, are_named_expressions_valid, is_name_valid, is_symbol_valid,
    remap_expressions, remap_named_expressions,
};
use crate::graph::id::{ExpressionId, SymbolId};
use crate::graph::origin::Origin;

/// Target for `CallTableProcedure`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ProcedureTarget {
    Table(ObjectName),
    Path(SymbolId),
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CallProcedure {
    pub procedure: ObjectName,
    pub arguments: Vec<ExpressionId>,
    pub named_arguments: Vec<(SymbolId, ExpressionId)>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CallTableProcedure {
    pub format: SymbolId,
    pub procedure: SymbolId,
    pub target: ProcedureTarget,
    pub arguments: Vec<(SymbolId, ExpressionId)>,
}

/// Commands invoking registered catalog or storage procedures.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ProcedureCommand {
    CallProcedure(CallProcedure),
    CallTableProcedure(CallTableProcedure),
}

impl ProcedureCommand {
    pub(crate) fn push_scoped_expressions(&self, out: &mut Vec<ScopedExpression>) {
        match self {
            ProcedureCommand::CallProcedure(cmd) => {
                let mut i = 0usize;
                while i < cmd.arguments.len() {
                    let slot = out.len() as u32;
                    out.push(ScopedExpression {
                        expression: cmd.arguments[i],
                        scope: ExpressionScope::empty(),
                        context: ExpressionUseContext::scalar(),
                        slot,
                    });
                    i += 1;
                }
                let mut j = 0usize;
                while j < cmd.named_arguments.len() {
                    let slot = out.len() as u32;
                    out.push(ScopedExpression {
                        expression: cmd.named_arguments[j].1,
                        scope: ExpressionScope::empty(),
                        context: ExpressionUseContext::scalar(),
                        slot,
                    });
                    j += 1;
                }
            }
            ProcedureCommand::CallTableProcedure(cmd) => {
                let mut j = 0usize;
                while j < cmd.arguments.len() {
                    let slot = out.len() as u32;
                    out.push(ScopedExpression {
                        expression: cmd.arguments[j].1,
                        scope: ExpressionScope::empty(),
                        context: ExpressionUseContext::scalar(),
                        slot,
                    });
                    j += 1;
                }
            }
        }
    }

    pub(crate) fn apply_scoped_expressions(
        &mut self,
        replacements: &[ExpressionId],
        cursor: &mut usize,
    ) {
        match self {
            ProcedureCommand::CallProcedure(cmd) => {
                let mut i = 0usize;
                while i < cmd.arguments.len() {
                    if *cursor < replacements.len() {
                        cmd.arguments[i] = replacements[*cursor];
                    }
                    *cursor += 1;
                    i += 1;
                }
                let mut j = 0usize;
                while j < cmd.named_arguments.len() {
                    if *cursor < replacements.len() {
                        cmd.named_arguments[j].1 = replacements[*cursor];
                    }
                    *cursor += 1;
                    j += 1;
                }
            }
            ProcedureCommand::CallTableProcedure(cmd) => {
                let mut j = 0usize;
                while j < cmd.arguments.len() {
                    if *cursor < replacements.len() {
                        cmd.arguments[j].1 = replacements[*cursor];
                    }
                    *cursor += 1;
                    j += 1;
                }
            }
        }
    }

    pub(crate) fn push_all_expressions(&self, out: &mut Vec<ExpressionId>) {
        match self {
            ProcedureCommand::CallProcedure(cmd) => {
                for &expr in &cmd.arguments {
                    out.push(expr);
                }
                for &(_, expr) in &cmd.named_arguments {
                    out.push(expr);
                }
            }
            ProcedureCommand::CallTableProcedure(cmd) => {
                for &(_, expr) in &cmd.arguments {
                    out.push(expr);
                }
            }
        }
    }

    pub(crate) fn remap_expressions(
        &self,
        expression_map: Option<&[Option<ExpressionId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            ProcedureCommand::CallProcedure(cmd) => {
                let arguments =
                    remap_expressions(cmd.arguments.as_slice(), expression_map, origin)?;
                let named_arguments = remap_named_expressions(
                    cmd.named_arguments.as_slice(),
                    expression_map,
                    origin,
                )?;
                Ok(ProcedureCommand::CallProcedure(CallProcedure {
                    procedure: cmd.procedure.clone(),
                    arguments,
                    named_arguments,
                }))
            }
            ProcedureCommand::CallTableProcedure(cmd) => {
                let arguments =
                    remap_named_expressions(cmd.arguments.as_slice(), expression_map, origin)?;
                Ok(ProcedureCommand::CallTableProcedure(CallTableProcedure {
                    format: cmd.format,
                    procedure: cmd.procedure,
                    target: cmd.target.clone(),
                    arguments,
                }))
            }
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            ProcedureCommand::CallProcedure(cmd) => {
                is_name_valid(graph, &cmd.procedure)
                    && are_expressions_valid(graph, cmd.arguments.as_slice())
                    && are_named_expressions_valid(graph, cmd.named_arguments.as_slice())
            }
            ProcedureCommand::CallTableProcedure(cmd) => {
                let target_ok = match &cmd.target {
                    ProcedureTarget::Table(t) => is_name_valid(graph, t),
                    ProcedureTarget::Path(p) => is_symbol_valid(graph, *p),
                };
                is_symbol_valid(graph, cmd.format)
                    && is_symbol_valid(graph, cmd.procedure)
                    && target_ok
                    && are_named_expressions_valid(graph, cmd.arguments.as_slice())
            }
        }
    }
}
