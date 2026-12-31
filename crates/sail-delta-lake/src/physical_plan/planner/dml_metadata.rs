// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::common::Result;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::ExecutionPlan;

use super::context::PlannerContext;
use super::utils::{LogReplayOptions, build_log_replay_pipeline_with_options};
use crate::datasource::{COMMIT_TIMESTAMP_COLUMN, COMMIT_VERSION_COLUMN, PATH_COLUMN};
use crate::physical_plan::{INLINE_ADD_BUDGET, add_payload_fits};
use crate::schema::PhysicalPartitionColumn;
use crate::snapshot::materialize::encode_snapshot_add_rows;
use crate::spec::{Add, TableFeature};
use crate::table::DeltaSnapshot;

/// Row-level writes use the complete active set at the target scan's pinned version.
/// A metadata-only snapshot has no such set, even when its file count is known.
pub(super) async fn build_dml_file_metadata(
    ctx: &PlannerContext<'_>,
    snapshot: &DeltaSnapshot,
    extended: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    if snapshot.has_loaded_files()
        && let Some(input) = inline_metadata(
            snapshot.adds(),
            &snapshot.physical_partition_columns(),
            extended,
            snapshot
                .protocol()
                .supports_writer_feature(&TableFeature::RowTracking),
            INLINE_ADD_BUDGET,
        )?
    {
        return Ok(input);
    }
    build_log_replay_pipeline_with_options(
        ctx,
        snapshot,
        LogReplayOptions {
            include_extended_add_metadata: extended,
            ..Default::default()
        },
    )
    .await
}

fn inline_metadata(
    adds: &[Add],
    columns: &[PhysicalPartitionColumn],
    extended: bool,
    row_tracking: bool,
    mut budget: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // Reject large snapshots before copying wide statistics into Arrow arrays.
    if !add_payload_fits(adds, budget) {
        return Ok(None);
    }
    let mut batches = Vec::new();
    for chunk in adds.chunks(1024) {
        let batch = metadata_batch(chunk, columns, extended, row_tracking)?;
        let Some(remaining) = budget.checked_sub(batch.get_array_memory_size()) else {
            return Ok(None);
        };
        budget = remaining;
        batches.push(batch);
    }
    if batches.is_empty() {
        batches.push(metadata_batch(&[], columns, extended, row_tracking)?);
    }
    let schema = batches[0].schema();
    Ok(Some(MemorySourceConfig::try_new_exec(
        &[batches],
        schema,
        None,
    )?))
}

/// Match the replay projection without parsing every column's statistics on the driver.
/// Keep log URIs intact. Only the join and file routing keys use decoded paths.
fn metadata_batch(
    adds: &[Add],
    partitions: &[PhysicalPartitionColumn],
    extended: bool,
    row_tracking: bool,
) -> Result<RecordBatch> {
    let raw = encode_snapshot_add_rows(adds)?;
    let field = |name: &str| -> Result<ArrayRef> {
        Ok(Arc::clone(raw.column(raw.schema().index_of(name)?)))
    };
    let mut columns = vec![
        (PATH_COLUMN, field("path")?, true),
        ("size_bytes", field("size")?, true),
        ("modification_time", field("modificationTime")?, true),
        (
            COMMIT_VERSION_COLUMN,
            Arc::new(Int64Array::from_iter(adds.iter().map(|a| a.commit_version))),
            true,
        ),
        (
            COMMIT_TIMESTAMP_COLUMN,
            Arc::new(Int64Array::from_iter(
                adds.iter().map(|a| a.commit_timestamp),
            )),
            true,
        ),
    ];
    for partition in partitions {
        let values = StringArray::from_iter(adds.iter().map(|add| {
            add.partition_values
                .get(&partition.physical_name)
                .and_then(Option::as_deref)
        }));
        columns.push((partition.logical_name.as_str(), Arc::new(values), true));
    }
    columns.push(("stats_json", field("stats")?, true));
    columns.push(("deletionVector", field("deletionVector")?, true));
    if extended || row_tracking {
        for name in ["baseRowId", "defaultRowCommitVersion"] {
            columns.push((name, field(name)?, true));
        }
    }
    if extended {
        for name in ["tags", "clusteringProvider"] {
            columns.push((name, field(name)?, true));
        }
    }
    Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical_plan::meta_adds::decode_adds_from_meta_batch_with_partition_value_columns;
    use crate::spec::DeletionVectorDescriptor;

    #[test]
    fn inline_metadata_limits_the_entire_plan_and_respects_user_columns() -> Result<()> {
        let columns = [PhysicalPartitionColumn::new("baseRowId", "baseRowId")];
        let adds = vec![Add::default(); 1025];
        let first = metadata_batch(&adds[..1024], &columns, false, false)?;
        assert_eq!(
            first
                .schema()
                .fields()
                .iter()
                .filter(|f| f.name() == "baseRowId")
                .count(),
            1
        );
        let budget = first.get_array_memory_size();
        assert!(inline_metadata(&adds[..1024], &columns, false, false, budget)?.is_some());
        assert!(inline_metadata(&adds, &columns, false, false, budget)?.is_none());
        Ok(())
    }

    #[test]
    fn pinned_adds_preserve_log_identity_and_dv_metadata() -> Result<()> {
        let columns = [PhysicalPartitionColumn::new("p", "physical")];
        let add = Add {
            path: "p=a+b%20c/part.parquet".into(),
            partition_values: [("physical".into(), Some("a+b c".into()))].into(),
            data_change: true,
            size: 1024,
            modification_time: 42,
            stats: Some(r#"{"numRecords":12}"#.into()),
            tags: Some([("key".into(), Some("value".into()))].into()),
            deletion_vector: Some(DeletionVectorDescriptor {
                path_or_inline_dv: "dv".into(),
                offset: Some(1),
                size_in_bytes: 25,
                cardinality: 3,
                ..Default::default()
            }),
            base_row_id: Some(32),
            default_row_commit_version: Some(4),
            clustering_provider: Some("liquid".into()),
            commit_version: Some(7),
            commit_timestamp: Some(100),
        };
        let batch = metadata_batch(std::slice::from_ref(&add), &columns, true, false)?;
        assert_eq!(
            batch.schema(),
            metadata_batch(&[], &columns, true, false)?.schema()
        );
        let decoded =
            decode_adds_from_meta_batch_with_partition_value_columns(&batch, Some(&columns))?;
        assert_eq!(decoded, [add]);
        Ok(())
    }
}
