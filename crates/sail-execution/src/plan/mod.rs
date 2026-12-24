// SPDX-License-Identifier: Apache-2.0

mod shuffle_buffer;
mod shuffle_compact;
mod shuffle_read;
mod shuffle_write;
mod stage_input;

use datafusion::physical_plan::ExecutionPlan;
use sail_iceberg::physical_plan::IcebergRewriteExec;
pub(crate) use shuffle_read::ShuffleReadExec;
pub(crate) use shuffle_write::{ShufflePartitioning, ShuffleWriteExec};
pub(crate) use stage_input::StageInputExec;

#[expect(clippy::allow_attributes)]
pub(crate) mod r#gen {
    tonic::include_proto!("sail.plan");
}

/// The way in which a shuffle stream is consumed by downstream tasks.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ShuffleConsumption {
    /// Each shuffle stream is consumed by a single downstream tasks.
    Single,
    /// Each shuffle stream is consumed by multiple downstream tasks.
    Multiple,
}

/// These batches must reach the consumer before the producing task finishes.
pub(crate) fn requires_eager_shuffle(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<IcebergRewriteExec>()
        .is_some_and(IcebergRewriteExec::partial_progress)
}
