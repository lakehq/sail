// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, LexRequirement, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, lit};

use crate::schema::converter::find_field_index_case_insensitive;

mod action_schema;
mod commit_exec;
pub mod discovery_exec;
mod dv_writer_exec;
mod log_replay_exec;
mod merge_change_data;
mod meta_adds;
mod metadata_stats_exec;
mod path_decode;
mod path_key;
mod remove_actions_exec;
mod scan_by_adds_exec;
mod write_context;
mod writer_exec;
mod writer_options;

pub use action_schema::{
    COL_ACTION, ExecCommitMeta, decode_actions_and_meta_from_batch, decode_adds_from_batch,
    delta_action_schema, encode_actions,
};
pub use commit_exec::DeltaCommitExec;
pub use discovery_exec::DeltaDiscoveryExec;
pub use dv_writer_exec::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
};
pub use log_replay_exec::{DeltaLogReplayExec, DeltaLogReplayMode};
pub use metadata_stats_exec::DeltaMetadataStatsExec;
pub use path_decode::DeltaDecodePath;
pub use path_key::DeltaPathKey;

pub use crate::procedure::{
    DeltaMaintenanceExec, DeltaMaintenancePredicate, DeltaOptimizePlan, DeltaOptimizeRewriteExec,
};
pub mod planner;
pub use planner::{
    DeltaPhysicalPlanner, DeltaPlannerConfig, PlannerContext, plan_delete, plan_delete_mor,
    plan_merge, plan_merge_mor, plan_update,
};
pub use remove_actions_exec::DeltaRemoveActionsExec;
pub use scan_by_adds_exec::DeltaScanByAddsExec;
pub use write_context::{
    DeltaCommitContext, DeltaSnapshotContext, DeltaTableReplacement, DeltaWriteContext,
    prepare_delta_write_context,
};
pub use writer_exec::DeltaWriterExec;
pub use writer_options::DeltaWriterExecOptions;

/// Top-level derived column used to co-locate log actions by file path for parallel replay.
pub const COL_REPLAY_PATH: &str = "__sail_delta_replay_path";

/// Derived boolean marker indicating whether a log row is a `remove(path)` action.
///
/// This is computed by the planner and consumed by `DeltaLogReplayExec` to avoid decoding the
/// `remove` struct during streaming replay.
pub const COL_LOG_IS_REMOVE: &str = "__sail_delta_is_remove";

/// Derived log row version (from the 20-digit `_delta_log` filename prefix).
///
/// The planner attaches this as a partition column during log scanning so downstream nodes can
/// order actions deterministically for replay.
pub const COL_LOG_VERSION: &str = "__sail_delta_log_version";

/// Internal replay column carrying `add.stats_parsed` from Parquet checkpoints so
/// `DeltaLogReplayExec` can reconstruct `stats_json` when `writeStatsAsJson` is disabled.
pub const COL_LOG_STATS_PARSED: &str = "__sail_delta_stats_parsed";

/// Create a `ProjectionExec` instance that reorders columns so that partition columns
/// are placed at the end of the `RecordBatch`.
pub fn create_projection(
    input: Arc<dyn ExecutionPlan>,
    partition_columns: Vec<String>,
) -> Result<Arc<ProjectionExec>> {
    let input_schema = input.schema();
    let projection_exprs = create_projection_expressions(&input_schema, &partition_columns)?;

    Ok(Arc::new(ProjectionExec::try_new(projection_exprs, input)?))
}

fn create_projection_expressions(
    input_schema: &ArrowSchema,
    partition_columns: &[String],
) -> Result<Vec<(Arc<dyn PhysicalExpr>, String)>> {
    let mut projection_exprs = Vec::with_capacity(input_schema.fields().len());
    let mut partition_indices = Vec::with_capacity(partition_columns.len());
    let mut partition_index_set = HashSet::with_capacity(partition_columns.len());

    for col_name in partition_columns {
        let idx = find_field_index_case_insensitive(input_schema.fields(), col_name)?.ok_or_else(
            || DataFusionError::Plan(format!("Partition column '{col_name}' not found in schema")),
        )?;
        if !partition_index_set.insert(idx) {
            return Err(DataFusionError::Plan(format!(
                "Duplicate partition column '{col_name}'"
            )));
        }
        partition_indices.push((col_name, idx));
    }

    // First, add all non-partition columns
    for (i, field) in input_schema.fields().iter().enumerate() {
        if !partition_index_set.contains(&i) {
            let column_expr = Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>;
            projection_exprs.push((column_expr, field.name().clone()));
        }
    }

    // Then, add partition columns in the specified order, aliasing to canonical partition names
    for (col_name, idx) in partition_indices {
        let field = input_schema.fields().get(idx).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Partition column index {idx} out of bounds for '{col_name}'"
            ))
        })?;
        let column_expr = Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>;
        projection_exprs.push((column_expr, col_name.clone()));
    }

    Ok(projection_exprs)
}

/// Create a `SortExec` instance for Delta Lake data sorting.
pub fn create_sort(
    input: Arc<dyn ExecutionPlan>,
    partition_columns: Vec<String>,
    sort_order: Option<LexRequirement>,
) -> Result<Arc<SortExec>> {
    let schema = input.schema();
    let num_cols = schema.fields().len();
    let num_part_cols = partition_columns.len();

    let mut sort_exprs: Vec<PhysicalSortExpr> = (num_cols - num_part_cols..num_cols)
        .zip(partition_columns.iter())
        .map(|(idx, name)| PhysicalSortExpr {
            expr: Arc::new(PhysicalColumn::new(name, idx)) as Arc<dyn PhysicalExpr>,
            options: SortOptions::default(), // Default ascending
        })
        .collect();

    // Add user-specified sort columns
    if let Some(ref user_sort_order) = sort_order {
        for req in user_sort_order {
            sort_exprs.push(PhysicalSortExpr {
                expr: req.expr.clone(),
                options: req.options.unwrap_or_default(),
            });
        }
    }

    let sort_exec = if !sort_exprs.is_empty() {
        let lex_ordering = LexOrdering::new(sort_exprs)
            .ok_or_else(|| DataFusionError::Internal("Failed to create LexOrdering".to_string()))?;
        // We've already partitioned data in the Repartition node,
        // sorting is only within each physical partition, so we must preserve partitioning.
        Arc::new(SortExec::new(lex_ordering, input).with_preserve_partitioning(true))
    } else {
        // No sorting needed, create a minimal SortExec with empty ordering
        let dummy_expr = PhysicalSortExpr {
            expr: lit(ScalarValue::Int32(Some(1))),
            options: SortOptions::default(),
        };
        let lex_ordering = LexOrdering::new(vec![dummy_expr]).ok_or_else(|| {
            DataFusionError::Internal("Failed to create dummy LexOrdering".to_string())
        })?;
        Arc::new(SortExec::new(lex_ordering, input))
    };

    Ok(sort_exec)
}

pub(crate) fn current_timestamp_millis() -> Result<i64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}
