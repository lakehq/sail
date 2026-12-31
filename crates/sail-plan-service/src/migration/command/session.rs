// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    Checkpoint, CommandKind, ResetVariable, SessionCommand, SetCurrentCatalog, SetCurrentDatabase,
    SetCurrentNamespace, SetVariable,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_session_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::CurrentCatalog => {
                let origin = self.origins.record("CurrentCatalog", plan_id);
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::CurrentCatalog),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentCatalog { catalog } => {
                let origin = self.origins.record("SetCurrentCatalog", plan_id);
                let catalog = self.intern(catalog.as_ref())?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::SetCurrentCatalog(SetCurrentCatalog {
                        catalog,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CurrentDatabase => {
                let origin = self.origins.record("CurrentDatabase", plan_id);
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::CurrentDatabase),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentDatabase { database } => {
                let origin = self.origins.record("SetCurrentDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::SetCurrentDatabase(SetCurrentDatabase {
                        database,
                    })),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentNamespace { name } => {
                let origin = self.origins.record("SetCurrentNamespace", plan_id);
                let name = self.intern_name(name)?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::SetCurrentNamespace(
                        SetCurrentNamespace { name },
                    )),
                    origin,
                )
            }
            spec::CommandNode::SetVariable { variable, value } => {
                let origin = self.origins.record("SetVariable", plan_id);
                let variable = self.intern(variable)?;
                let value = self.intern(value)?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::SetVariable(SetVariable {
                        variable,
                        value,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ResetVariable { variable } => {
                let origin = self.origins.record("ResetVariable", plan_id);
                let variable = self.intern_optional_string(variable.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::ResetVariable(ResetVariable { variable })),
                    origin,
                )
            }
            spec::CommandNode::RemoteCheckpoint { relation_id, input } => {
                let origin = self.origins.record("RemoteCheckpoint", plan_id);
                let relation_id = self.intern(relation_id)?;
                let input = self.translate_query(input)?;
                self.set_root_site_command(
                    CommandKind::Session(SessionCommand::Checkpoint(Checkpoint {
                        relation_id,
                        input,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in session translation".to_string(),
            )),
        }
    }
}
