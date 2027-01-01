// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_core::graph::CacheCommand;

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn resolve(cmd: &CacheCommand) -> PlanServiceResult<ExternalSchemaDescription> {
    let label = match cmd {
        CacheCommand::IsCached(_) => "IS CACHED",
        CacheCommand::Cache(_) => "CACHE TABLE",
        CacheCommand::Uncache(_) => "UNCACHE TABLE",
        CacheCommand::Clear => "CLEAR CACHE",
    };
    Err(PlanServiceError::Unsupported(format!(
        "{label} is not yet supported in unified planner"
    )))
}
