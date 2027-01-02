// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::Load;

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn resolve(_cmd: &Load) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "LOAD DATA is not yet supported in unified planner".to_string(),
    ))
}
