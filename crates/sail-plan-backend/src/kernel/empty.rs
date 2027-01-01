// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use sail_plan_core::graph::Empty;

use crate::error::PlanBackendResult;

/// Builds an `EmptyExec` (zero rows) or `PlaceholderRowExec` (one row) matching `expected_schema`.
pub fn build_empty_execution_plan(
    empty: &Empty,
    expected_schema: Arc<Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if empty.produce_one_row {
        Ok(Arc::new(PlaceholderRowExec::new(expected_schema)))
    } else {
        Ok(Arc::new(EmptyExec::new(expected_schema)))
    }
}
