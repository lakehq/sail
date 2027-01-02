// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::command::Command;

impl PlanGraph {
    pub(crate) fn are_all_commands_valid(&self) -> bool {
        for (i, command) in self.commands.iter().enumerate() {
            if !self.are_command_edges_valid(command, i) {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_command_edges_valid(
        &self,
        command: &Command,
        max_command_rank: usize,
    ) -> bool {
        command.is_valid(self, max_command_rank)
    }
}
