// SPDX-License-Identifier: Apache-2.0

//! File selection shared by logical metadata evaluation and physical scans.
use std::collections::{BTreeMap, HashMap, HashSet};

use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_datafusion_err};
use datafusion::logical_expr::Expr;
use futures::{StreamExt, TryStreamExt, stream};
use url::Url;

use super::IcebergScan;
use crate::datasource::predicate::Predicate;
use crate::datasource::pruning::{
    prune_data_files_by_partition_values, prune_manifests_by_partition_summaries,
};
use crate::io::{StoreContext, load_manifest_cached, load_snapshot_manifest_list};
use crate::spec::delete_index::{DeleteFileIndex, MatchedDeletes};
use crate::spec::snapshots::Operation;
use crate::spec::{
    DataFile, ManifestContentType, ManifestList, ManifestStatus, PartitionSpec, TableMetadata,
};
use crate::utils::get_object_store_from_session;

/// A live data file loaded from a manifest.
#[derive(Debug, PartialEq)]
pub(crate) struct ManifestDataFile {
    pub data_file: DataFile,
    pub data_sequence_number: i64,
    /// The ID of the snapshot that added the file, inherited from the manifest when the entry
    /// has none.
    pub added_snapshot_id: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct IcebergFileScanTask {
    pub data_file: DataFile,
    pub data_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub deletes: MatchedDeletes,
    pub residual: Vec<Expr>,
}

/// A request-scoped selection from the source's fixed snapshot. Projection does
/// not change the selected rows, so residual aggregates can reuse these tasks.
#[derive(Debug)]
pub(crate) struct IcebergScanPlan {
    pub tasks: Vec<IcebergFileScanTask>,
    filters: Vec<Expr>,
    pub limit: Option<usize>,
}

impl IcebergScanPlan {
    #[cfg(test)]
    pub(crate) fn from_tasks(tasks: Vec<IcebergFileScanTask>) -> Self {
        Self {
            tasks,
            filters: Vec::new(),
            limit: None,
        }
    }

    pub fn matches(&self, filters: &[Expr], limit: Option<usize>) -> bool {
        self.filters == filters && self.limit == limit
    }

    pub fn residual_filters(&self) -> Vec<Expr> {
        self.filters
            .iter()
            .filter(|filter| self.tasks.iter().any(|task| task.residual.contains(filter)))
            .cloned()
            .collect()
    }
}

impl IcebergScan {
    pub(crate) fn with_incremental_appends(
        mut self,
        start: i64,
        metadata: &TableMetadata,
    ) -> Result<Self> {
        let mut snapshot = self
            .snapshot
            .as_ref()
            .ok_or_else(|| plan_datafusion_err!("Missing end snapshot"))?;
        let end = snapshot.snapshot_id();
        let mut by_id: HashMap<_, _> = metadata
            .snapshots
            .iter()
            .map(|s| (s.snapshot_id(), s))
            .collect();
        let mut appends = BTreeMap::new();
        loop {
            if snapshot.summary().operation == Operation::Append {
                appends.insert(snapshot.snapshot_id(), snapshot.clone());
            }
            // An exclusive boundary can be an expired parent of a retained snapshot.
            if snapshot.parent_snapshot_id() == Some(start) {
                break;
            }
            snapshot = snapshot.parent_snapshot_id()
                .and_then(|parent| by_id.remove(&parent))
                .ok_or_else(|| plan_datafusion_err!(
                    "Starting snapshot (exclusive) {start} is not a parent ancestor of end snapshot {end}"
                ))?;
        }
        self.append_snapshots = Some(appends.into());
        Ok(self)
    }

    pub(crate) async fn plan_files(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<IcebergScanPlan> {
        let mut planned = IcebergScanPlan {
            tasks: vec![],
            filters: filters.to_vec(),
            limit,
        };
        if self.snapshot.is_none() {
            return Ok(planned);
        }
        let table_url = Url::parse(&self.table_uri)
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
        let store = get_object_store_from_session(session, &table_url)?;
        let store_ctx =
            StoreContext::new(store, &table_url)?.with_session_cache(session, &table_url);
        let concurrency = usize::from(session.config().options().execution.meta_fetch_concurrency);
        let manifests = if let Some(appends) = &self.append_snapshots {
            // An earlier append may no longer be live at the end of the interval.
            let store = &store_ctx;
            let mut lists = stream::iter(appends.values().cloned())
                .map(|snapshot| async move { load_snapshot_manifest_list(store, &snapshot).await })
                .buffered(concurrency.max(1));
            let mut paths = HashSet::new();
            let mut manifests = Vec::new();
            while let Some(list) = lists.try_next().await? {
                manifests.extend(list.into_entries().into_iter().filter(|manifest| {
                    manifest.content == ManifestContentType::Data
                        && appends.contains_key(&manifest.added_snapshot_id)
                        && paths.insert(manifest.manifest_path.clone())
                }));
            }
            ManifestList::new(manifests)
        } else {
            self.load_manifest_list(&store_ctx).await?
        };
        let (pruning_filters, _) = self.separate_filters(filters);
        let data_manifests = self.prune_data_manifests(&manifests, &pruning_filters);
        if data_manifests.is_empty() {
            return Ok(planned);
        }
        let has_delete_manifests = manifests
            .entries()
            .iter()
            .any(|manifest| manifest.content == ManifestContentType::Deletes);
        let (mut files, deletes) = if has_delete_manifests {
            tokio::try_join!(
                self.load_data_files_from_manifests(
                    &pruning_filters,
                    &store_ctx,
                    data_manifests,
                    concurrency
                ),
                self.build_delete_file_index(&store_ctx, &manifests, concurrency),
            )?
        } else {
            let files = self
                .load_data_files_from_manifests(
                    &pruning_filters,
                    &store_ctx,
                    data_manifests,
                    concurrency,
                )
                .await?;
            (files, DeleteFileIndex::new())
        };
        if let Some(predicate) = &self.candidate_file_predicate {
            files = crate::datasource::copy_on_write::select_copy_on_write_files(
                predicate,
                &self.schema,
                &self.partition_specs,
                files,
            )
            .candidates;
        }
        let file_limit = limit.filter(|_| filters.is_empty() && !has_delete_manifests);
        if let Some(limit) = file_limit {
            let mut rows = 0u64;
            files.retain(|file| {
                let keep = rows < limit as u64;
                rows = rows.saturating_add(file.data_file.record_count());
                keep
            });
        }
        if files.is_empty() {
            return Ok(planned);
        }
        planned.tasks = files
            .into_iter()
            .map(|file| {
                let ManifestDataFile {
                    data_file,
                    data_sequence_number,
                    added_snapshot_id,
                } = file;
                let spec = self
                    .partition_specs
                    .iter()
                    .find(|spec| spec.spec_id() == data_file.partition_spec_id);
                let residual = filters
                    .iter()
                    .filter(|filter| {
                        !Predicate::new(&self.schema, filter).file_all_match(&data_file, spec)
                    })
                    .cloned()
                    .collect();
                let deletes = deletes.for_data_file(&data_file, data_sequence_number);
                IcebergFileScanTask {
                    data_file,
                    data_sequence_number,
                    added_snapshot_id,
                    deletes,
                    residual,
                }
            })
            .collect();
        Ok(planned)
    }

    /// Load manifest list from snapshot
    pub(super) async fn load_manifest_list(
        &self,
        store_ctx: &StoreContext,
    ) -> Result<ManifestList> {
        let snapshot = self.snapshot.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(
                "Iceberg table has no current snapshot".to_string(),
            )
        })?;
        load_snapshot_manifest_list(store_ctx, snapshot).await
    }

    fn prune_data_manifests(
        &self,
        manifest_list: &ManifestList,
        filters: &[Expr],
    ) -> Vec<crate::spec::ManifestFile> {
        let spec_map: HashMap<i32, PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|s| (s.spec_id(), s.clone()))
            .collect();
        let candidate_filters = self
            .candidate_file_predicate
            .as_ref()
            .map(|predicate| vec![predicate.clone()]);
        prune_manifests_by_partition_summaries(
            manifest_list,
            &self.schema,
            &spec_map,
            candidate_filters.as_deref().unwrap_or(filters),
        )
        .into_iter()
        .filter(|mf| mf.content == ManifestContentType::Data)
        .cloned()
        .collect()
    }

    /// Load live data files from manifests, preserving per-file data sequence numbers and the
    /// IDs of the snapshots that added them.
    pub(crate) async fn load_data_files_with_seq(
        &self,
        filters: &[Expr],
        store_ctx: &StoreContext,
        manifest_list: &ManifestList,
        concurrency: usize,
    ) -> Result<Vec<ManifestDataFile>> {
        let data_manifests = self.prune_data_manifests(manifest_list, filters);
        self.load_data_files_from_manifests(filters, store_ctx, data_manifests, concurrency)
            .await
    }

    async fn load_data_files_from_manifests(
        &self,
        filters: &[Expr],
        store_ctx: &StoreContext,
        data_manifests: Vec<crate::spec::ManifestFile>,
        concurrency: usize,
    ) -> Result<Vec<ManifestDataFile>> {
        let spec_map: HashMap<i32, PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|s| (s.spec_id(), s.clone()))
            .collect();

        let mut manifest_stream = stream::iter(data_manifests)
            .map(|manifest_file| async move {
                let manifest_path_str = manifest_file.manifest_path.as_str();
                log::trace!("Loading manifest: {}", manifest_path_str);
                let manifest = load_manifest_cached(store_ctx, manifest_path_str).await?;
                Ok::<_, DataFusionError>((manifest_file, manifest))
            })
            .buffered(concurrency.max(1));

        let mut out: Vec<ManifestDataFile> = Vec::new();
        while let Some((manifest_file, manifest)) = manifest_stream.try_next().await? {
            let partition_spec_id = manifest_file.partition_spec_id;
            let parent_seq = manifest_file.sequence_number;
            let mut inherited_next_row_id = manifest_file.first_row_id;

            // Collect files with their sequence numbers and snapshot IDs, preserving inheritance.
            let mut live_files: Vec<ManifestDataFile> = Vec::new();
            for entry_ref in manifest.entries().iter() {
                let entry = entry_ref.as_ref();
                if !matches!(
                    entry.status,
                    ManifestStatus::Added | ManifestStatus::Existing
                ) {
                    continue;
                }
                let mut df = entry.data_file.clone();
                df.partition_spec_id = partition_spec_id;
                if df.first_row_id.is_none() {
                    df.first_row_id = inherited_next_row_id;
                    if let Some(next_row_id) = &mut inherited_next_row_id {
                        let count = i64::try_from(df.record_count).map_err(|error| {
                            datafusion_common::plan_datafusion_err!(
                                "Iceberg row count overflow: {error}"
                            )
                        })?;
                        *next_row_id = next_row_id.checked_add(count).ok_or_else(|| {
                            datafusion_common::plan_datafusion_err!("Iceberg row ID overflow")
                        })?;
                    }
                }
                let added_snapshot_id =
                    entry.snapshot_id.unwrap_or(manifest_file.added_snapshot_id);
                if let Some(appends) = &self.append_snapshots
                    && (entry.status != ManifestStatus::Added
                        || !appends.contains_key(&added_snapshot_id))
                {
                    continue;
                }
                live_files.push(ManifestDataFile {
                    data_file: df,
                    data_sequence_number: entry.sequence_number.unwrap_or(parent_seq),
                    added_snapshot_id,
                });
            }

            // Early prune at manifest entry level using DataFusion predicate over metrics.
            if !filters.is_empty() && !live_files.is_empty() {
                // Preserve pairing by keying on file_path before/after prune.
                let mut files_only: Vec<DataFile> = live_files
                    .iter()
                    .map(|file| file.data_file.clone())
                    .collect();
                let ids_by_path: HashMap<String, (i64, i64)> = live_files
                    .into_iter()
                    .map(|file| {
                        (
                            file.data_file.file_path,
                            (file.data_sequence_number, file.added_snapshot_id),
                        )
                    })
                    .collect();
                if let Some(spec) = spec_map.get(&partition_spec_id) {
                    files_only = prune_data_files_by_partition_values(
                        files_only,
                        &self.schema,
                        spec,
                        filters,
                    );
                }
                let (kept, _mask) = crate::datasource::pruning::prune_files(
                    filters,
                    None,
                    files_only,
                    &self.schema,
                );
                for df in kept {
                    let (data_sequence_number, added_snapshot_id) = *ids_by_path
                        .get(&df.file_path)
                        .unwrap_or(&(parent_seq, manifest_file.added_snapshot_id));
                    out.push(ManifestDataFile {
                        data_file: df,
                        data_sequence_number,
                        added_snapshot_id,
                    });
                }
            } else {
                out.extend(live_files);
            }
        }

        Ok(out)
    }

    pub(crate) async fn build_delete_file_index(
        &self,
        store_ctx: &StoreContext,
        manifest_list: &ManifestList,
        concurrency: usize,
    ) -> Result<DeleteFileIndex> {
        crate::io::load_delete_file_index(
            &self.partition_specs,
            self.format_version,
            store_ctx,
            manifest_list,
            concurrency,
        )
        .await
    }
}
