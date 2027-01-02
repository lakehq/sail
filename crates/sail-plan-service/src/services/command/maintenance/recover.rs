// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::RecoverPartitions;

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn resolve(_cmd: &RecoverPartitions) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "RECOVER PARTITIONS is not yet supported in unified planner".to_string(),
    ))
}
