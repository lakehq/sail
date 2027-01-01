// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{Result, exec_err, internal_datafusion_err, internal_err};
use futures::{StreamExt, TryStreamExt, stream};
use sail_common_datafusion::error::NonRetryableError;
use sail_common_datafusion::extension::{EagerShuffleRead, task_context_with_extension};
use url::Url;

use super::{PartialProgress, RewriteDataFilesPlan, RewriteStatisticsMode};
use crate::operations::SnapshotUpdateKind;
use crate::physical_plan::IcebergCommitExec;
use crate::physical_plan::action_schema::{CommitMeta, encode_commit_meta, iceberg_action_schema};
use crate::physical_plan::commit::commit_exec::{
    CommitOutput, CommitResult, RewriteStatisticsCommitConfig, commit_output_batch,
};
use crate::procedure::is_fatal_partial_progress_error;
use crate::procedure::snapshot::{commit_snapshot_operation, load_commit_metadata};
use crate::procedure::stats::ComputeStats;
use crate::procedure::table::ProcedureTable;
use crate::spec::{DeleteFileIdentity, ManifestContentType, Snapshot};
use crate::table::files::{EntrySelection, manifest_entries};
use crate::wap::target_snapshot;

struct RewriteCommitter {
    context: Arc<TaskContext>,
    table: ProcedureTable,
    table_url: Url,
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    plan: RewriteDataFilesPlan,
    head: Option<i64>,
    rewritten: i32,
    bytes: i64,
    added: usize,
    removed_deletes: usize,
    failed: i32,
}

impl RewriteDataFilesPlan {
    pub(crate) async fn execute(
        mut self,
        context: Arc<TaskContext>,
        table: ProcedureTable,
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
    ) -> Result<RecordBatch> {
        if input.output_partitioning().partition_count() != 1 {
            return internal_err!("Iceberg rewrite requires exactly one writer input partition");
        }
        if i32::try_from(self.removed_data_file_paths.len()) != Ok(self.rewritten_data_files_count)
        {
            return internal_err!("Iceberg rewrite input count does not match its removal paths");
        }
        let table_url = table.table_url().await?;
        let table_url = self.metadata_root(&table_url).unwrap_or(table_url);
        let partial = self.partial_progress.take();
        let mut committer = RewriteCommitter {
            context,
            table,
            table_url,
            input,
            schema,
            head: self.expected_snapshot_id,
            plan: self,
            rewritten: 0,
            bytes: 0,
            added: 0,
            removed_deletes: 0,
            failed: 0,
        };
        // Preserve the worker's per-group flushes through the shuffle reader.
        let input_context = if partial.is_some() {
            task_context_with_extension(&committer.context, Arc::new(EagerShuffleRead))
        } else {
            committer.context.clone()
        };
        let stream = committer.input.execute(0, input_context)?;
        if let Some(partial) = partial {
            // A retry of the entire task would replay published groups against the old
            // head and replace the real failure with stale snapshot conflicts.
            committer
                .rewrite_groups(stream, partial)
                .await
                .map_err(NonRetryableError::wrap)?;
        } else {
            let removed = std::mem::take(&mut committer.plan.removed_data_file_paths);
            let bytes = committer.plan.rewritten_bytes_count;
            let stats_config = RewriteStatisticsCommitConfig {
                mode: committer.plan.statistics_mode,
                digested_deletes: committer.plan.digested_deletes,
                allow_inline_recompute: true,
            };
            committer
                .commit(stream, removed, bytes, HashSet::new(), stats_config)
                .await?;
        }
        if committer.plan.remove_dangling_deletes {
            committer
                .remove_dangling_deletes()
                .await
                .map_err(NonRetryableError::wrap)?;
        }
        commit_output_batch(
            committer.schema,
            &CommitOutput::RewriteDataFiles {
                rewritten_data_files_count: committer.rewritten,
                rewritten_bytes_count: committer.bytes,
                starting_sequence_number: committer.plan.starting_sequence_number,
            },
            0,
            committer.added,
            committer.removed_deletes,
            committer.failed,
        )
    }
}

impl RewriteCommitter {
    async fn commit(
        &mut self,
        actions: SendableRecordBatchStream,
        paths: Vec<String>,
        bytes: i64,
        deletes: HashSet<DeleteFileIdentity>,
        stats_config: RewriteStatisticsCommitConfig,
    ) -> Result<CommitResult> {
        let count = i32::try_from(paths.len())
            .map_err(|_| internal_datafusion_err!("Iceberg rewrite count overflow"))?;
        let commit = IcebergCommitExec::new(
            self.input.clone(),
            self.table_url.clone(),
            self.table.lakehouse_table().cloned(),
            SnapshotUpdateKind::RewriteDataFiles,
        )
        .with_commit_target(self.plan.commit_target.clone())
        .with_expected_snapshot_id(Some(self.head))
        .with_removed_data_file_paths(paths)
        .with_rewrite_statistics(Some(stats_config))
        .with_rewrite_data_files_output(
            self.schema.clone(),
            count,
            bytes,
            self.plan.starting_sequence_number,
        );
        let result = commit
            .commit_stream(self.context.clone(), actions, deletes)
            .await?;
        if let Some(snapshot_id) = result.snapshot_id {
            self.head = Some(snapshot_id);
        } else if count != 0 {
            return internal_err!("Iceberg rewrite did not publish a snapshot");
        }
        self.rewritten += count;
        self.bytes += bytes;
        self.added += result.added_data_files_count;
        self.removed_deletes += result.removed_delete_files_count;
        Ok(result)
    }

    async fn rewrite_groups(
        &mut self,
        mut stream: SendableRecordBatchStream,
        progress: PartialProgress,
    ) -> Result<()> {
        let group_count = progress.groups.len();
        if progress.max_commits == 0 || group_count == 0 {
            return internal_err!("Invalid Iceberg partial progress plan");
        }
        let per_commit = group_count.div_ceil(progress.max_commits);
        let mut inputs = std::mem::take(&mut self.plan.removed_data_file_paths).into_iter();
        let mut groups = Vec::with_capacity(group_count);
        let mut remaining_bytes = self.plan.rewritten_bytes_count;
        for (idx, (count, bytes)) in progress.groups.into_iter().enumerate() {
            if count == 0 || count > inputs.len() || bytes < 0 || bytes > remaining_bytes {
                return internal_err!("Invalid Iceberg rewrite group size");
            }
            remaining_bytes -= bytes;
            let group_digested_deletes = progress
                .group_digested_deletes
                .get(idx)
                .copied()
                .unwrap_or(self.plan.digested_deletes);
            groups.push(Some((
                inputs.by_ref().take(count).collect::<Vec<_>>(),
                bytes,
                group_digested_deletes,
            )));
        }
        if inputs.next().is_some() || remaining_bytes != 0 {
            return internal_err!("Incomplete Iceberg rewrite group plan");
        }
        let mut actions = Vec::new();
        let mut paths = Vec::new();
        let mut bytes = 0;
        let mut batch_digested_deletes = false;
        let mut any_committed_digested_deletes = false;
        let mut received = 0;
        let mut committed = 0;
        while let Some(batch) = stream.try_next().await? {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| internal_datafusion_err!("Missing Iceberg rewrite group ids"))?;
            let results = batch
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| internal_datafusion_err!("Missing Iceberg rewrite group results"))?;
            for row in 0..batch.num_rows() {
                let id = ids.value(row) as usize;
                let (files, size, group_digested) =
                    groups.get_mut(id).and_then(Option::take).ok_or_else(|| {
                        internal_datafusion_err!("Unexpected Iceberg rewrite group {id}")
                    })?;
                received += 1;
                let result = results.value(row);
                if result.is_empty() {
                    self.failed += files.len() as i32;
                } else {
                    actions.push(RecordBatch::try_new(
                        iceberg_action_schema()?,
                        vec![result],
                    )?);
                    paths.extend(files);
                    bytes += size;
                    batch_digested_deletes |= group_digested;
                }
                if actions.is_empty() || (actions.len() < per_commit && received < group_count) {
                    continue;
                }
                let input = action_stream(std::mem::take(&mut actions))?;
                let current_batch_digested = std::mem::take(&mut batch_digested_deletes);
                let stats_config = RewriteStatisticsCommitConfig {
                    mode: self.plan.statistics_mode,
                    // Once a group consumed deletes, later batches must not inherit a
                    // partial file that would suppress the final full refresh.
                    digested_deletes: current_batch_digested || any_committed_digested_deletes,
                    // Defer self-healing recompute until after all partial-progress batches
                    // commit so the table is scanned at most once.
                    allow_inline_recompute: false,
                };
                match self
                    .commit(
                        input,
                        std::mem::take(&mut paths),
                        std::mem::take(&mut bytes),
                        HashSet::new(),
                        stats_config,
                    )
                    .await
                {
                    // A metadata-only upgrade can race a plan made on v2. Do not
                    // publish more files whose writers never saw the assigned IDs.
                    Ok(result) if result.assigned_legacy_row_ids && received < group_count => {
                        return exec_err!(
                            "Iceberg table upgraded during rewrite. Rerun rewrite_data_files to preserve newly assigned row IDs"
                        );
                    }
                    Ok(_) => {
                        committed += 1;
                        any_committed_digested_deletes |= current_batch_digested;
                    }
                    Err(error) if is_fatal_partial_progress_error(&error) => return Err(error),
                    Err(error) => log::warn!("Iceberg rewrite commit failed: {error}"),
                }
            }
        }
        if received != group_count {
            return internal_err!("Incomplete Iceberg rewrite group results");
        }
        // Iceberg measures the shortfall against min(total groups, max commits),
        // even if rounding the batch size up produces fewer batches.
        let failed = group_count.min(progress.max_commits) - committed;
        if failed > progress.max_failed_commits {
            return exec_err!(
                "partial-progress.enabled is true but {failed} rewrite commits failed. This is more than the maximum allowed failures of {}",
                progress.max_failed_commits
            );
        }
        if any_committed_digested_deletes
            && matches!(
                self.plan.statistics_mode,
                RewriteStatisticsMode::Auto | RewriteStatisticsMode::Refresh
            )
            && let Some(snapshot_id) = self.head
            && let Err(error) = self.refresh_partial_progress_statistics(snapshot_id).await
        {
            log::warn!(
                "Failed to refresh Iceberg Puffin statistics after partial-progress rewrite_data_files (committed snapshot {snapshot_id} is preserved): {error}"
            );
        }
        Ok(())
    }

    async fn refresh_partial_progress_statistics(&self, snapshot_id: i64) -> Result<()> {
        let stats_schema = crate::procedure::IcebergProcedureType::ComputeTableStats
            .descriptor()
            .ok_or_else(|| internal_datafusion_err!("Missing compute_table_stats descriptor"))?
            .schema();
        commit_snapshot_operation(
            &self.context,
            &self.table_url,
            &self.table.table_properties,
            self.table.lakehouse_table(),
            ComputeStats::RewriteRefresh {
                snapshot_id,
                mode: self.plan.statistics_mode,
                cached: None,
            },
            stats_schema,
        )
        .await?;
        Ok(())
    }

    async fn remove_dangling_deletes(&mut self) -> Result<()> {
        let (store, metadata) = load_commit_metadata(
            &self.context,
            &self.table_url,
            &self.table.table_properties,
            self.table.lakehouse_table(),
        )
        .await?;
        let snapshot = target_snapshot(&metadata, &self.plan.commit_target)?;
        if snapshot.map(Snapshot::snapshot_id) != self.head {
            return exec_err!("Cannot remove dangling deletes: branch snapshot changed");
        }
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let manifests = crate::io::load_snapshot_manifest_list(&store, snapshot).await?;
        let index = crate::io::load_delete_file_index(
            &metadata.partition_specs,
            metadata.format_version,
            &store,
            &manifests,
            crate::io::DEFAULT_MANIFEST_FETCH_CONCURRENCY,
        )
        .await?;
        let mut dangling = index
            .files()
            .map(|file| DeleteFileIdentity::from_data_file(&file.data_file))
            .collect::<HashSet<_>>();
        if dangling.is_empty() {
            return Ok(());
        }
        // Match every live file on this branch, including files outside the rewrite predicate
        // and groups whose rewrites failed. Puffin siblings are distinct by blob range.
        let mapping = metadata
            .name_mapping()
            .map_err(datafusion_common::DataFusionError::Plan)?;
        let trusted_imports = crate::spec::TrustedImports::new(&metadata, mapping.as_ref())?;
        let selection = EntrySelection::live_data();
        let data_manifests: Vec<_> = manifests
            .entries()
            .iter()
            .filter(|m| m.content == ManifestContentType::Data)
            .cloned()
            .collect();
        let entry_futures: Vec<_> = data_manifests
            .into_iter()
            .map(|manifest| {
                let store = &store;
                async move { manifest_entries(store, &manifest).await }
            })
            .collect();
        let mut entry_stream =
            stream::iter(entry_futures).buffered(crate::io::DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        while let Some(entries) = entry_stream.try_next().await? {
            for mut entry in entries.into_iter().filter(|e| selection.matches(e)) {
                trusted_imports.discard_unverified_metrics(
                    &mut entry.data_file,
                    entry.snapshot_id,
                    metadata.current_schema(),
                );
                let sequence = entry.sequence_number.ok_or_else(|| {
                    internal_datafusion_err!("Missing Iceberg data sequence number")
                })?;
                let matched = index.for_data_file(&entry.data_file, sequence);
                for file in matched.positional.iter().chain(&matched.equality) {
                    dangling.remove(&DeleteFileIdentity::from_data_file(&file.data_file));
                }
                if dangling.is_empty() {
                    return Ok(());
                }
            }
        }
        let meta = encode_commit_meta(CommitMeta {
            table_uri: self.table_url.to_string(),
            table_properties: self.table.table_properties.clone(),
            snapshot_properties: crate::options::session_snapshot_properties(
                self.context.session_config(),
            )?,
            ..Default::default()
        })?;
        self.commit(
            action_stream(vec![meta])?,
            vec![],
            0,
            dangling,
            RewriteStatisticsCommitConfig {
                mode: self.plan.statistics_mode,
                digested_deletes: false,
                allow_inline_recompute: false,
            },
        )
        .await?;
        Ok(())
    }
}

fn action_stream(actions: Vec<RecordBatch>) -> Result<SendableRecordBatchStream> {
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        iceberg_action_schema()?,
        stream::iter(actions.into_iter().map(Ok)),
    )))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, Int64Array};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::physical_plan::IcebergRewriteExec;
    use crate::physical_plan::action_schema::encode_add_data_files;
    use crate::procedure::IcebergProcedureType;
    use crate::spec::{DataFile, NestedField, PrimitiveType, Schema, TableRequirement, Type};
    use crate::table::files::collect_live_files_for_snapshot;

    #[tokio::test]
    async fn rejected_middle_commit_is_excluded_from_totals_and_later_commits()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let ctx = SessionContext::new();
        let url = Url::parse("file:///test-rewrite/")?;
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(object_store::memory::InMemory::new()));
        let schema = iceberg_action_schema()?;
        let file = |name: &str| {
            serde_json::from_value::<DataFile>(serde_json::json!({
                "content":"DATA", "file_path":name, "file_format":"PARQUET", "partition":[],
                "record_count":1, "file_size_in_bytes":1, "partition_spec_id":0
            }))
        };
        let old = ["a", "b", "c"];
        let rows = concat_batches(
            &schema,
            &[
                encode_add_data_files(
                    old.iter()
                        .map(|name| file(name))
                        .collect::<std::result::Result<_, _>>()?,
                )?,
                encode_commit_meta(CommitMeta {
                    table_uri: url.to_string(),
                    row_count: 3,
                    schema: Some(
                        Schema::builder()
                            .with_fields([Arc::new(NestedField::required(
                                1,
                                "id",
                                Type::Primitive(PrimitiveType::Int),
                            ))])
                            .build()?,
                    ),
                    ..Default::default()
                })?,
            ],
        )?;
        let input = MemorySourceConfig::try_new_exec(&[vec![rows]], schema.clone(), None)?;
        IcebergCommitExec::new(input, url.clone(), None, SnapshotUpdateKind::FastAppend)
            .execute(0, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        let (_, before) = load_commit_metadata(&ctx.task_ctx(), &url, &[], None).await?;

        let mut writers = Vec::new();
        for name in old {
            let rows = concat_batches(
                &schema,
                &[
                    encode_add_data_files(vec![file(&format!("new-{name}"))?])?,
                    encode_commit_meta(CommitMeta {
                        table_uri: url.to_string(),
                        row_count: 1,
                        requirements: if name == "b" {
                            vec![TableRequirement::NotExist]
                        } else {
                            vec![]
                        },
                        ..Default::default()
                    })?,
                ],
            )?;
            writers.push(vec![rows]);
        }
        let writers = MemorySourceConfig::try_new_exec(&writers, schema, None)?;
        let runner = IcebergRewriteExec::try_new_with_progress(writers, vec![vec![2, 1, 0]], true)?;
        let groups = runner
            .execute(0, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;
        // Coalesce out-of-order worker results as a shuffle reader may do.
        let batch = concat_batches(&runner.schema(), &groups)?;
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], runner.schema(), None)?;
        let plan = RewriteDataFilesPlan {
            metadata_root: None,
            commit_target: Default::default(),
            expected_snapshot_id: before.current_snapshot_id,
            starting_sequence_number: Some(before.last_sequence_number),
            removed_data_file_paths: old.into_iter().map(String::from).collect(),
            rewritten_data_files_count: 3,
            rewritten_bytes_count: 3,
            partial_progress: Some(PartialProgress {
                max_commits: 3,
                max_failed_commits: 1,
                groups: vec![(1, 1); 3],
                group_digested_deletes: vec![false; 3],
            }),
            remove_dangling_deletes: false,
            digested_deletes: false,
            statistics_mode: RewriteStatisticsMode::Auto,
        };
        let table = ProcedureTable {
            table_location: url.to_string(),
            table_properties: vec![],
            lakehouse_table: None,
        };
        let output = IcebergProcedureType::RewriteDataFiles
            .descriptor()
            .ok_or("missing descriptor")?
            .schema();
        let result = plan.execute(ctx.task_ctx(), table, input, output).await?;
        assert_eq!(result.column(0).as_ref(), &Int32Array::from(vec![2]));
        assert_eq!(result.column(1).as_ref(), &Int32Array::from(vec![2]));
        assert_eq!(result.column(2).as_ref(), &Int64Array::from(vec![2]));
        assert_eq!(result.column(3).as_ref(), &Int32Array::from(vec![0]));
        let (store, after) = load_commit_metadata(&ctx.task_ctx(), &url, &[], None).await?;
        assert_eq!(after.snapshots.len(), 3);
        let mut live = collect_live_files_for_snapshot(
            &store,
            &after,
            after.current_snapshot_id.ok_or("missing snapshot")?,
            1,
            |file| Ok(Some(file.file_path)),
        )
        .await?;
        live.sort();
        assert_eq!(live, ["b", "new-a", "new-c"]);
        Ok(())
    }
}
