// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::ExecutionPlan;
use sail_common_datafusion::datasource::PhysicalSinkMode;

mod change_data;
mod commit;
pub mod context;
mod log_scan;
mod log_segment;
pub(crate) mod metadata_predicate;
pub mod utils;

mod op_delete;
mod op_merge;
mod op_truncate;
mod op_update;
mod op_write;
mod row_level;

pub use context::{DeltaPlannerConfig, PlannerContext};
pub use op_delete::{build_delete_plan as plan_delete, build_delete_plan_mor as plan_delete_mor};
pub use op_merge::{
    RowLevelWriteInfo, build_merge_plan as plan_merge, build_merge_plan_mor as plan_merge_mor,
};
pub use op_update::{build_update_plan as plan_update, build_update_plan_mor as plan_update_mor};
pub(crate) use op_write::canonicalize_condition_expr_for_schema;
pub use row_level::create_row_level_write_physical_plan;

pub struct DeltaPhysicalPlanner<'a> {
    ctx: PlannerContext<'a>,
}

impl<'a> DeltaPhysicalPlanner<'a> {
    pub fn new(ctx: PlannerContext<'a>) -> Self {
        Self { ctx }
    }

    pub async fn create_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        sink_mode: PhysicalSinkMode,
        sort_order: Option<LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        op_write::build_write_plan(&self.ctx, input, sink_mode, sort_order).await
    }
}
