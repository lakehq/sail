// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{RefreshByPath, RefreshTable};

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn resolve_table(_cmd: &RefreshTable) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "REFRESH TABLE is not yet supported in unified planner".to_string(),
    ))
}

pub(crate) fn resolve_by_path(
    _cmd: &RefreshByPath,
) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "REFRESH BY PATH is not yet supported in unified planner".to_string(),
    ))
}
