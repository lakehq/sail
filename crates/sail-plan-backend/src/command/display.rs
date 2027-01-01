// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::DisplayCommand;

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::build_show_string_execution_plan;

/// Builds a formatted display execution plan (`ShowString` or `HtmlString`) from its already
/// built relational input.
pub(crate) fn build_display_execution_plan(
    command: &DisplayCommand,
    mut inputs: Vec<Arc<dyn ExecutionPlan>>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let Some(child) = inputs.pop() else {
        return Err(PlanBackendError::Admission(
            "display command requires one executable input".to_string(),
        ));
    };
    if !inputs.is_empty() {
        return Err(PlanBackendError::Admission(
            "display command received unexpected extra inputs".to_string(),
        ));
    }
    match command {
        DisplayCommand::ShowString(cmd) => {
            build_show_string_execution_plan(child, cmd.num_rows, cmd.truncate, cmd.vertical, false)
        }
        DisplayCommand::HtmlString(cmd) => {
            build_show_string_execution_plan(child, cmd.num_rows, cmd.truncate, false, true)
        }
    }
}
