// SPDX-License-Identifier: Apache-2.0

use sail_plan_analyzer::analysis::ExternalCommandAnalysis;
use sail_plan_core::graph::{CreateTemporaryView, CreateView, PlanGraph};

use crate::error::{PlanServiceError, PlanServiceResult};

pub(crate) fn analyze_create_view(
    graph: &PlanGraph,
    c: &CreateView,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if let Some(cols) = c.columns.as_ref() {
        let relation_schema = graph.relation_schema(c.input).ok_or_else(|| {
            PlanServiceError::InvalidInput("CREATE VIEW query schema not ready".to_string())
        })?;
        let field_count = relation_schema.attributes.len();
        if cols.len() != field_count {
            return Err(PlanServiceError::InvalidInput(format!(
                "CREATE VIEW column list has {} columns, but the query produces {} columns",
                cols.len(),
                field_count
            )));
        }
    }
    Ok(ExternalCommandAnalysis::done())
}

pub(crate) fn analyze_create_temporary_view(
    graph: &PlanGraph,
    c: &CreateTemporaryView,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if let Some(cols) = c.columns.as_ref() {
        let relation_schema = graph.relation_schema(c.input).ok_or_else(|| {
            PlanServiceError::InvalidInput(
                "CREATE TEMPORARY VIEW query schema not ready".to_string(),
            )
        })?;
        let field_count = relation_schema.attributes.len();
        if cols.len() != field_count {
            return Err(PlanServiceError::Unsupported(format!(
                "temporary view column count ({}) does not match input schema ({})",
                cols.len(),
                field_count
            )));
        }
    }
    Ok(ExternalCommandAnalysis::done())
}
