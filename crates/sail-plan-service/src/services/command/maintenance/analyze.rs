// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::{AnalyzeTable, AnalyzeTables};

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn resolve_table(_cmd: &AnalyzeTable) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "ANALYZE TABLE is not yet supported in unified planner".to_string(),
    ))
}

pub(crate) fn resolve_tables(_cmd: &AnalyzeTables) -> PlanServiceResult<ExternalSchemaDescription> {
    Err(PlanServiceError::Unsupported(
        "ANALYZE TABLES is not yet supported in unified planner".to_string(),
    ))
}
