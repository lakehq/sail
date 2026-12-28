// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CallProcedure, CallTableProcedure, CommandKind, ProcedureCommand, ProcedureTarget,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(super) fn translate_procedure_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::CallProcedure {
                procedure,
                arguments,
                named_arguments,
            } => {
                let origin = self.origins.record("CallProcedure", plan_id);
                let procedure = self.intern_name(procedure)?;
                let mut args = Vec::with_capacity(arguments.len());
                for a in arguments {
                    args.push(self.translate_expression(a, plan_id)?);
                }
                let mut named = Vec::with_capacity(named_arguments.len());
                for (k, v) in named_arguments {
                    named.push((
                        self.intern(k.as_ref())?,
                        self.translate_expression(v, plan_id)?,
                    ));
                }
                self.set_root_site_command(
                    CommandKind::Procedure(ProcedureCommand::CallProcedure(CallProcedure {
                        procedure,
                        arguments: args,
                        named_arguments: named,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CallTableProcedure {
                format,
                procedure,
                target,
                arguments,
            } => {
                let origin = self.origins.record("CallTableProcedure", plan_id);
                let format = self.intern(format)?;
                let procedure = self.intern(procedure)?;
                let target = match target {
                    spec::LakehouseCommandTarget::Table(t) => {
                        ProcedureTarget::Table(self.intern_name(t)?)
                    }
                    spec::LakehouseCommandTarget::Path(p) => ProcedureTarget::Path(self.intern(p)?),
                };
                let mut args = Vec::with_capacity(arguments.len());
                for (k, v) in arguments {
                    args.push((
                        self.intern(k.as_ref())?,
                        self.translate_expression(v, plan_id)?,
                    ));
                }
                self.set_root_site_command(
                    CommandKind::Procedure(ProcedureCommand::CallTableProcedure(
                        CallTableProcedure {
                            format,
                            procedure,
                            target,
                            arguments: args,
                        },
                    )),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in procedure translation".to_string(),
            )),
        }
    }
}
