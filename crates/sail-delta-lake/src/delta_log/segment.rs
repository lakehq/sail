// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use log::debug;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};

use super::timestamps::version_uses_in_commit_timestamps;
use super::{
    CheckpointFileSet, complete_checkpoint_file_sets, list_delta_log_entries_from,
    parse_checkpoint_version_from_location, parse_checksum_version_from_location,
    parse_commit_version_from_location, parse_compacted_json_versions_from_location,
    read_last_checkpoint_hint_from_store, read_last_checkpoint_version_from_store,
    v2_checkpoint_path_from_hint,
};
use crate::delta_log::LogStore;
use crate::snapshot::{CatalogManagedCommitSet, catalog_managed_commit_path};
use crate::spec::{
    DeltaError, DeltaResult, DomainMetadata, Metadata, Protocol, Transaction, VersionChecksum,
    checksum_path,
};

const CHECKSUM_LOOKBACK_WINDOW: i64 = 100;

pub(crate) type ListedLogFiles = (
    Vec<(i64, ObjectMeta)>,
    Option<CheckpointFileSet>,
    Vec<(i64, ObjectMeta)>,
    Vec<((i64, i64), ObjectMeta)>,
);

#[derive(Debug, Clone)]
pub(crate) struct ReplayedTableHeader {
    pub version: i64,
    pub protocol: Protocol,
    pub metadata: Metadata,
    pub txns: Arc<HashMap<String, Transaction>>,
    pub domain_metadata: Arc<HashMap<String, DomainMetadata>>,
    pub commit_timestamps: Arc<BTreeMap<i64, i64>>,
}

#[derive(Debug)]
pub(crate) enum ResolvedLogSegment {
    ExactChecksum {
        header: ReplayedTableHeader,
    },
    Incremental {
        base: ReplayedTableHeader,
        checkpoint: Option<CheckpointFileSet>,
        commit_files: Vec<(i64, ObjectMeta)>,
        compaction_files: Vec<((i64, i64), ObjectMeta)>,
    },
    FullReplay {
        checkpoint: Option<CheckpointFileSet>,
        commit_files: Vec<(i64, ObjectMeta)>,
        compaction_files: Vec<((i64, i64), ObjectMeta)>,
        target_version: i64,
    },
}

pub(crate) struct LogSegmentResolver<'a> {
    log_store: &'a dyn LogStore,
    target_version: i64,
    replay_hint: Option<&'a ReplayedTableHeader>,
    catalog_managed_commits: Option<&'a CatalogManagedCommitSet>,
}

impl<'a> LogSegmentResolver<'a> {
    pub(crate) fn new(
        log_store: &'a dyn LogStore,
        target_version: i64,
        replay_hint: Option<&'a ReplayedTableHeader>,
        catalog_managed_commits: Option<&'a CatalogManagedCommitSet>,
    ) -> Self {
        Self {
            log_store,
            target_version,
            replay_hint,
            catalog_managed_commits,
        }
    }

    fn has_catalog_managed_commits_in_range(&self, start_version: i64, end_version: i64) -> bool {
        self.catalog_managed_commits
            .map(|commits| {
                commits
                    .commits
                    .iter()
                    .any(|commit| commit.version >= start_version && commit.version <= end_version)
            })
            .unwrap_or(false)
    }

    async fn resolve_catalog_managed_commit_files(
        &self,
        store: Arc<dyn ObjectStore>,
        start_version: i64,
        end_version: i64,
    ) -> DeltaResult<Vec<(i64, ObjectMeta)>> {
        let Some(commits) = self.catalog_managed_commits else {
            return Ok(Vec::new());
        };

        let mut files = Vec::new();
        for commit in commits
            .commits
            .iter()
            .filter(|commit| commit.version >= start_version && commit.version <= end_version)
        {
            // The catalog returns the size and the modification time of the file, so the file
            // is not looked up. A file that is missing fails the read of the commit.
            let meta = match commit.object_meta() {
                Some(meta) => meta,
                None => {
                    let path = catalog_managed_commit_path(&commit.file_name);
                    let mut meta = store.head(&path).await.map_err(|e| {
                        DeltaError::generic(format!(
                            "Catalog-managed Delta commit file `{path}` for version {} is not readable: {e}",
                            commit.version
                        ))
                    })?;
                    meta.location = path;
                    meta
                }
            };
            files.push((commit.version, meta));
        }
        files.sort_by_key(|(version, _)| *version);
        Ok(files)
    }

    pub(crate) async fn resolve_for_header(&self) -> DeltaResult<ResolvedLogSegment> {
        let version = self.target_version;

        let store = self.log_store.object_store(None);
        if !self.has_catalog_managed_commits_in_range(0, version)
            && let Some(header) = try_read_checksum_header(store.clone(), version).await
        {
            debug!("crc-header: exact checksum hit target_version={version}");
            return Ok(ResolvedLogSegment::ExactChecksum { header });
        }

        let lower_bound = {
            let lookback = version.saturating_sub(CHECKSUM_LOOKBACK_WINDOW);
            let hint_floor = self
                .replay_hint
                .map(|h| h.version.saturating_add(1))
                .unwrap_or(0);
            lookback.max(hint_floor)
        };

        let last_cp_hint_version = read_last_checkpoint_version_from_store(store.clone())
            .await
            .filter(|v| *v >= 0 && *v <= version)
            .map(|v| v.saturating_sub(1).max(0))
            .unwrap_or(0);
        let list_offset = lower_bound.min(last_cp_hint_version);

        let (checksum_candidates, checkpoint_candidate, all_commits, all_compactions) =
            list_log_files(store.clone(), list_offset, version).await?;

        let mut older_crc_base: Option<ReplayedTableHeader> = None;
        for (crc_version, meta) in &checksum_candidates {
            if *crc_version < lower_bound || *crc_version >= version {
                continue;
            }
            let bytes = match store.get(&meta.location).await {
                Ok(r) => match r.bytes().await {
                    Ok(b) => b,
                    Err(err) => {
                        debug!(
                            "crc-header: failed to read older checksum at version {crc_version}: {err}"
                        );
                        continue;
                    }
                },
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(err) => {
                    debug!(
                        "crc-header: failed to fetch older checksum at version {crc_version}: {err}"
                    );
                    continue;
                }
            };
            let checksum: VersionChecksum = match serde_json::from_slice(&bytes) {
                Ok(c) => c,
                Err(err) => {
                    debug!(
                        "crc-header: failed to deserialize older checksum at version {crc_version}: {err}"
                    );
                    continue;
                }
            };
            if let Some(header) = validate_and_build_header(*crc_version, checksum) {
                older_crc_base = Some(header);
                break;
            }
        }

        if let Some(ref base) = older_crc_base {
            debug!(
                "crc-header: older checksum hint hit target_version={version}, checksum_version={}",
                base.version
            );
        }

        let used_older_crc = older_crc_base.is_some();
        let base = match older_crc_base.or_else(|| self.replay_hint.cloned()) {
            Some(b) => {
                if !used_older_crc {
                    debug!(
                        "crc-header: reused snapshot hint target_version={version}, hint_version={}",
                        b.version
                    );
                }
                b
            }
            None => {
                debug!("crc-header: no usable checksum or replay hint target_version={version}");
                let start_version = match &checkpoint_candidate {
                    Some(checkpoint) => checkpoint.version().saturating_add(1),
                    None => 0,
                };
                let commit_files: Vec<(i64, ObjectMeta)> = all_commits
                    .into_iter()
                    .filter(|(v, _)| *v >= start_version && *v <= version)
                    .collect();
                let catalog_commit_files = self
                    .resolve_catalog_managed_commit_files(store.clone(), start_version, version)
                    .await?;
                let compaction_files =
                    filter_compactions_for_range(&all_compactions, start_version, version);
                let compaction_files =
                    filter_compactions_for_catalog_commits(compaction_files, &catalog_commit_files);
                let commit_files =
                    merge_catalog_managed_commits(commit_files, catalog_commit_files);
                let (commit_files, compaction_files) =
                    resolve_compactions(commit_files, compaction_files);
                validate_commit_contiguity_with_compactions(
                    &commit_files,
                    &compaction_files,
                    start_version,
                    version,
                )?;
                return Ok(ResolvedLogSegment::FullReplay {
                    checkpoint: checkpoint_candidate,
                    commit_files,
                    compaction_files,
                    target_version: version,
                });
            }
        };

        let use_checkpoint = checkpoint_candidate
            .as_ref()
            .map(CheckpointFileSet::version)
            .map(|v| v > base.version)
            .unwrap_or(false);

        let (checkpoint, commit_files, start_version) = if use_checkpoint {
            let checkpoint_files = checkpoint_candidate.ok_or_else(|| {
                DeltaError::generic("checkpoint_candidate was None after use_checkpoint check")
            })?;
            let checkpoint_version = checkpoint_files.version();
            let commits: Vec<(i64, ObjectMeta)> = all_commits
                .into_iter()
                .filter(|(v, _)| *v > checkpoint_version && *v <= version)
                .collect();
            (
                Some(checkpoint_files),
                commits,
                checkpoint_version.saturating_add(1),
            )
        } else {
            let start = base.version.saturating_add(1);
            let commits: Vec<(i64, ObjectMeta)> = all_commits
                .into_iter()
                .filter(|(v, _)| *v >= start && *v <= version)
                .collect();
            (None, commits, start)
        };

        let catalog_commit_files = self
            .resolve_catalog_managed_commit_files(store.clone(), start_version, version)
            .await?;
        let compaction_files =
            filter_compactions_for_range(&all_compactions, start_version, version);
        let compaction_files =
            filter_compactions_for_catalog_commits(compaction_files, &catalog_commit_files);
        let commit_files = merge_catalog_managed_commits(commit_files, catalog_commit_files);
        let (commit_files, compaction_files) = resolve_compactions(commit_files, compaction_files);

        validate_commit_contiguity_with_compactions(
            &commit_files,
            &compaction_files,
            start_version,
            version,
        )?;

        Ok(ResolvedLogSegment::Incremental {
            base,
            checkpoint,
            commit_files,
            compaction_files,
        })
    }

    pub(crate) async fn resolve_for_full_state(&self) -> DeltaResult<ResolvedLogSegment> {
        let version = self.target_version;
        let store = self.log_store.object_store(None);

        let last_cp_hint_version = read_last_checkpoint_version_from_store(store.clone())
            .await
            .filter(|v| *v >= 0 && *v <= version)
            .map(|v| v.saturating_sub(1).max(0))
            .unwrap_or(0);

        let (_, checkpoint, all_commits, all_compactions) =
            list_log_files(store.clone(), last_cp_hint_version, version).await?;

        let start_version = match &checkpoint {
            Some(checkpoint) => checkpoint.version().saturating_add(1),
            None => 0,
        };
        let commit_files: Vec<(i64, ObjectMeta)> = all_commits
            .into_iter()
            .filter(|(v, _)| *v >= start_version && *v <= version)
            .collect();
        let catalog_commit_files = self
            .resolve_catalog_managed_commit_files(store.clone(), start_version, version)
            .await?;
        let compaction_files =
            filter_compactions_for_range(&all_compactions, start_version, version);
        let compaction_files =
            filter_compactions_for_catalog_commits(compaction_files, &catalog_commit_files);
        let commit_files = merge_catalog_managed_commits(commit_files, catalog_commit_files);
        let (commit_files, compaction_files) = resolve_compactions(commit_files, compaction_files);
        validate_commit_contiguity_with_compactions(
            &commit_files,
            &compaction_files,
            start_version,
            version,
        )?;

        Ok(ResolvedLogSegment::FullReplay {
            checkpoint,
            commit_files,
            compaction_files,
            target_version: version,
        })
    }
}

async fn try_read_checksum_header(
    store: Arc<dyn ObjectStore>,
    version: i64,
) -> Option<ReplayedTableHeader> {
    let path = checksum_path(version);
    let bytes = store.get(&path).await.ok()?.bytes().await.ok()?;
    let checksum: VersionChecksum = match serde_json::from_slice(&bytes) {
        Ok(c) => c,
        Err(err) => {
            debug!("crc-header: failed to deserialize checksum at version {version}: {err}");
            return None;
        }
    };
    validate_and_build_header(version, checksum)
}

fn validate_and_build_header(
    version: i64,
    checksum: VersionChecksum,
) -> Option<ReplayedTableHeader> {
    if checksum.num_metadata != 1 || checksum.num_protocol != 1 {
        debug!(
            "crc-header: invalid checksum at version {version}: \
             num_metadata={}, num_protocol={}",
            checksum.num_metadata, checksum.num_protocol
        );
        return None;
    }
    let domain_metadata = match checksum.domain_metadata {
        Some(domains) => {
            let mut map = HashMap::with_capacity(domains.len());
            for domain in domains {
                if domain.removed || map.insert(domain.domain.clone(), domain).is_some() {
                    debug!(
                        "crc-header: invalid domainMetadata entry in checksum at version \
                         {version}; falling back to log replay"
                    );
                    return None;
                }
            }
            map
        }
        None if checksum.protocol.may_have_domain_metadata() => {
            debug!(
                "crc-header: checksum at version {version} omits optional domainMetadata \
                 for domainMetadata-enabled protocol; falling back to log replay"
            );
            return None;
        }
        None => HashMap::new(),
    };
    let txns = checksum
        .set_transactions
        .unwrap_or_default()
        .into_iter()
        .map(|txn| (txn.app_id.clone(), txn))
        .collect::<HashMap<_, _>>();
    let commit_timestamps =
        if version_uses_in_commit_timestamps(version, &checksum.protocol, &checksum.metadata) {
            checksum
                .in_commit_timestamp_opt
                .into_iter()
                .map(|timestamp| (version, timestamp))
                .collect()
        } else {
            BTreeMap::new()
        };
    Some(ReplayedTableHeader {
        version,
        protocol: checksum.protocol,
        metadata: checksum.metadata,
        txns: Arc::new(txns),
        domain_metadata: Arc::new(domain_metadata),
        commit_timestamps: Arc::new(commit_timestamps),
    })
}

pub(crate) async fn list_log_files(
    store: Arc<dyn ObjectStore>,
    list_offset_version: i64,
    max_version: i64,
) -> DeltaResult<ListedLogFiles> {
    let last_checkpoint_hint = read_last_checkpoint_hint_from_store(store.clone()).await;
    let entries = list_delta_log_entries_from(store.clone(), list_offset_version).await?;
    let files = classify_log_files(entries, max_version, last_checkpoint_hint.as_ref())?;
    if files.1.is_none() && list_offset_version > 0 {
        let entries = list_delta_log_entries_from(store, 0).await?;
        return classify_log_files(entries, max_version, last_checkpoint_hint.as_ref());
    }
    Ok(files)
}

fn classify_log_files(
    entries: Vec<ObjectMeta>,
    max_version: i64,
    last_checkpoint_hint: Option<&crate::spec::LastCheckpointHint>,
) -> DeltaResult<ListedLogFiles> {
    let mut checkpoint_candidates: Vec<ObjectMeta> = Vec::new();
    let mut commit_candidates: Vec<(i64, ObjectMeta)> = Vec::new();
    let mut checksum_candidates: Vec<(i64, ObjectMeta)> = Vec::new();
    let mut compaction_candidates: Vec<((i64, i64), ObjectMeta)> = Vec::new();

    for meta in entries {
        if let Some(v) = parse_checkpoint_version_from_location(&meta.location)
            && v <= max_version
        {
            checkpoint_candidates.push(meta);
            continue;
        }
        if let Some(v) = parse_commit_version_from_location(&meta.location)
            && v <= max_version
        {
            commit_candidates.push((v, meta));
            continue;
        }
        if let Some(v) = parse_checksum_version_from_location(&meta.location)
            && v <= max_version
        {
            checksum_candidates.push((v, meta));
            continue;
        }
        if let Some(versions) = parse_compacted_json_versions_from_location(&meta.location) {
            // Only include compactions whose end_version is within our range.
            if versions.1 <= max_version {
                compaction_candidates.push((versions, meta));
            }
        }
    }

    let checkpoint = select_checkpoint_candidate(checkpoint_candidates, last_checkpoint_hint)?;

    commit_candidates.sort_by_key(|(av, _)| *av);
    checksum_candidates.sort_by(|(av, _), (bv, _)| bv.cmp(av));
    // Sort compaction candidates by start_version (ascending).
    compaction_candidates.sort_by_key(|((a_start, _), _)| *a_start);

    Ok((
        checksum_candidates,
        checkpoint,
        commit_candidates,
        compaction_candidates,
    ))
}

fn select_checkpoint_candidate(
    candidates: Vec<ObjectMeta>,
    last_checkpoint_hint: Option<&crate::spec::LastCheckpointHint>,
) -> DeltaResult<Option<CheckpointFileSet>> {
    let mut complete_checkpoints = complete_checkpoint_file_sets(candidates);
    let Some(latest_version) = complete_checkpoints.last().map(CheckpointFileSet::version) else {
        return Ok(None);
    };

    if let Some(hint) = last_checkpoint_hint
        && hint.version == latest_version
        && let Some(hinted_path) = v2_checkpoint_path_from_hint(hint)?
    {
        if let Some(checkpoint) = complete_checkpoints.iter().find(|checkpoint| {
            checkpoint.version() == hint.version && checkpoint.contains_location(&hinted_path)
        }) {
            return Ok(Some(checkpoint.clone()));
        }
        complete_checkpoints.retain(|checkpoint| checkpoint.version() != hint.version);
    }

    Ok(complete_checkpoints.pop())
}

fn validate_commit_contiguity<T>(
    commit_files: &[(i64, T)],
    start_version: i64,
    end_version: i64,
) -> DeltaResult<()> {
    if start_version > end_version {
        return Ok(());
    }
    let mut expected = start_version;
    for (v, _) in commit_files {
        if *v < start_version || *v > end_version {
            continue;
        }
        if *v != expected {
            return Err(DeltaError::generic(format!(
                "Missing commit file: expected version {expected}, found {v}"
            )));
        }
        expected = expected.saturating_add(1);
    }
    if expected.saturating_sub(1) != end_version {
        return Err(DeltaError::generic(format!(
            "Missing commit file: expected final version {end_version}, replay reached {}",
            expected.saturating_sub(1)
        )));
    }
    Ok(())
}

/// Filter compaction candidates to only include those fully contained within [start, end].
fn filter_compactions_for_range(
    compactions: &[((i64, i64), ObjectMeta)],
    start_version: i64,
    end_version: i64,
) -> Vec<((i64, i64), ObjectMeta)> {
    compactions
        .iter()
        .filter(|((s, e), _)| *s >= start_version && *e <= end_version)
        .cloned()
        .collect()
}

fn merge_catalog_managed_commits(
    commit_files: Vec<(i64, ObjectMeta)>,
    catalog_commit_files: Vec<(i64, ObjectMeta)>,
) -> Vec<(i64, ObjectMeta)> {
    let mut by_version = commit_files.into_iter().collect::<BTreeMap<_, _>>();
    for (version, meta) in catalog_commit_files {
        by_version.insert(version, meta);
    }
    by_version.into_iter().collect()
}

fn filter_compactions_for_catalog_commits(
    compaction_files: Vec<((i64, i64), ObjectMeta)>,
    catalog_commit_files: &[(i64, ObjectMeta)],
) -> Vec<((i64, i64), ObjectMeta)> {
    if catalog_commit_files.is_empty() {
        return compaction_files;
    }
    compaction_files
        .into_iter()
        .filter(|((start, end), _)| {
            !catalog_commit_files
                .iter()
                .any(|(version, _)| version >= start && version <= end)
        })
        .collect()
}

/// Resolve which compaction files to use, removing covered individual commits.
/// Returns the remaining commit files and the selected compaction files.
#[expect(clippy::type_complexity)]
fn resolve_compactions(
    mut commit_files: Vec<(i64, ObjectMeta)>,
    mut compaction_files: Vec<((i64, i64), ObjectMeta)>,
) -> (Vec<(i64, ObjectMeta)>, Vec<((i64, i64), ObjectMeta)>) {
    if compaction_files.is_empty() {
        return (commit_files, Vec::new());
    }

    // Sort compactions by end_version descending for greedy backward selection.
    compaction_files.sort_by(|((_, a_end), _), ((_, b_end), _)| b_end.cmp(a_end));

    // Build a set of version ranges covered by selected compactions.
    let mut selected_compactions: Vec<((i64, i64), ObjectMeta)> = Vec::new();
    let mut covered_up_to: Option<i64> = None; // lowest version covered so far

    for ((start, end), meta) in compaction_files {
        // Skip if this compaction overlaps with an already-selected one.
        if let Some(boundary) = covered_up_to
            && end >= boundary
        {
            continue;
        }
        selected_compactions.push(((start, end), meta));
        covered_up_to = Some(start);
    }

    // Remove individual commits that fall within selected compaction ranges.
    let is_covered = |version: i64| -> bool {
        selected_compactions
            .iter()
            .any(|((s, e), _)| version >= *s && version <= *e)
    };
    commit_files.retain(|(v, _)| !is_covered(*v));

    // Sort selected compactions by start_version ascending for ordered replay.
    selected_compactions.sort_by_key(|((a_start, _), _)| *a_start);

    (commit_files, selected_compactions)
}

/// Validate that commit files and compaction files together cover [start_version, end_version]
/// contiguously with no gaps.
pub(crate) fn validate_commit_contiguity_with_compactions<T>(
    commit_files: &[(i64, T)],
    compaction_files: &[((i64, i64), T)],
    start_version: i64,
    end_version: i64,
) -> DeltaResult<()> {
    if start_version > end_version {
        return Ok(());
    }
    if compaction_files.is_empty() {
        return validate_commit_contiguity(commit_files, start_version, end_version);
    }

    // Build a sorted sequence of coverage intervals.
    // Each interval is (start, end) representing a contiguous range of versions.
    let mut intervals: Vec<(i64, i64)> = Vec::new();
    for (v, _) in commit_files {
        if *v >= start_version && *v <= end_version {
            intervals.push((*v, *v));
        }
    }
    for ((s, e), _) in compaction_files {
        intervals.push((*s, *e));
    }
    intervals.sort_by_key(|(s, _)| *s);

    // Verify contiguous coverage.
    let mut expected = start_version;
    for (s, e) in &intervals {
        if *s != expected {
            return Err(DeltaError::generic(format!(
                "Missing commit file: expected version {expected}, found gap at {s}"
            )));
        }
        expected = e.saturating_add(1);
    }
    if expected.saturating_sub(1) != end_version {
        return Err(DeltaError::generic(format!(
            "Missing commit file: expected final version {end_version}, replay reached {}",
            expected.saturating_sub(1)
        )));
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::*;
    use crate::spec::{
        LastCheckpointHint, LastCheckpointV2, StructType, commit_path, last_checkpoint_path,
    };

    fn make_test_checksum(
        num_metadata: i64,
        num_protocol: i64,
        in_commit_timestamp_opt: Option<i64>,
    ) -> VersionChecksum {
        use crate::spec::{Metadata, Protocol, StructType};

        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([]).unwrap(),
            vec![],
            0,
            Default::default(),
        )
        .unwrap();

        VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_metadata,
            num_protocol,
            in_commit_timestamp_opt,
            set_transactions: None,
            domain_metadata: None,
            metadata,
            protocol,
            file_size_histogram: None,
            all_files: None,
        }
    }

    #[test]
    fn valid_checksum_builds_header() {
        let checksum = make_test_checksum(1, 1, None);
        let header = validate_and_build_header(42, checksum);
        assert!(header.is_some());
        let h = header.unwrap();
        assert_eq!(h.version, 42);
        assert!(h.txns.is_empty());
        assert!(h.commit_timestamps.is_empty());
    }

    #[test]
    fn checksum_header_keeps_in_commit_timestamp() {
        let mut checksum = make_test_checksum(1, 1, Some(123));
        checksum.protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![crate::spec::TableFeature::InCommitTimestamp]),
        );
        checksum.metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([]).unwrap(),
            vec![],
            0,
            HashMap::from([(
                "delta.enableInCommitTimestamps".to_string(),
                "true".to_string(),
            )]),
        )
        .unwrap();
        let header = validate_and_build_header(42, checksum);
        assert!(header.is_some());
        let header = header.unwrap();
        assert_eq!(header.commit_timestamps.get(&42), Some(&123));
    }

    #[test]
    fn checksum_header_ignores_pre_enable_in_commit_timestamp() {
        let checksum = make_test_checksum(1, 1, Some(123));
        let header = validate_and_build_header(42, checksum);
        assert!(header.is_some());
        let header = header.unwrap();
        assert!(header.commit_timestamps.is_empty());
    }

    #[test]
    fn checksum_with_num_metadata_zero_is_rejected() {
        let checksum = make_test_checksum(0, 1, None);
        assert!(validate_and_build_header(1, checksum).is_none());
    }

    #[test]
    fn checksum_with_num_protocol_zero_is_rejected() {
        let checksum = make_test_checksum(1, 0, None);
        assert!(validate_and_build_header(1, checksum).is_none());
    }

    #[test]
    fn checksum_with_num_metadata_two_is_rejected() {
        let checksum = make_test_checksum(2, 1, None);
        assert!(validate_and_build_header(1, checksum).is_none());
    }

    #[test]
    fn checksum_with_both_invalid_is_rejected() {
        let checksum = make_test_checksum(0, 0, None);
        assert!(validate_and_build_header(1, checksum).is_none());
    }

    #[test]
    fn checksum_omitting_domain_metadata_is_rejected_when_domain_metadata_enabled() {
        for feature in [
            crate::spec::TableFeature::DomainMetadata,
            crate::spec::TableFeature::RowTracking,
            crate::spec::TableFeature::Clustering,
        ] {
            let mut checksum = make_test_checksum(1, 1, None);
            checksum.protocol = Protocol::new(1, 7, None, Some(vec![feature]));
            checksum.domain_metadata = None;
            assert!(
                validate_and_build_header(1, checksum).is_none(),
                "CRC omitting optional domainMetadata must be rejected when feature is enabled"
            );
        }
    }

    #[test]
    fn checksum_with_empty_domain_metadata_array_is_accepted_when_domain_metadata_enabled() {
        let mut checksum = make_test_checksum(1, 1, None);
        checksum.protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![crate::spec::TableFeature::DomainMetadata]),
        );
        checksum.domain_metadata = Some(vec![]);
        let header = validate_and_build_header(1, checksum).unwrap();
        assert!(header.domain_metadata.is_empty());
    }

    #[test]
    fn checksum_with_removed_or_duplicate_domain_metadata_is_rejected() {
        let mut removed = make_test_checksum(1, 1, None);
        removed.protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![crate::spec::TableFeature::DomainMetadata]),
        );
        removed.domain_metadata = Some(vec![DomainMetadata {
            domain: "com.example.meta".to_string(),
            configuration: "{}".to_string(),
            removed: true,
        }]);
        assert!(validate_and_build_header(1, removed).is_none());

        let mut duplicate = make_test_checksum(1, 1, None);
        duplicate.protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![crate::spec::TableFeature::DomainMetadata]),
        );
        duplicate.domain_metadata = Some(vec![
            DomainMetadata {
                domain: "com.example.meta".to_string(),
                configuration: r#"{"v":1}"#.to_string(),
                removed: false,
            },
            DomainMetadata {
                domain: "com.example.meta".to_string(),
                configuration: r#"{"v":2}"#.to_string(),
                removed: false,
            },
        ]);
        assert!(validate_and_build_header(1, duplicate).is_none());
    }

    fn dummy_meta(version: i64) -> ObjectMeta {
        use object_store::path::Path;

        ObjectMeta {
            location: Path::from(format!("_delta_log/{version:020}.json")),
            last_modified: chrono::Utc::now(),
            size: 0,
            e_tag: None,
            version: None,
        }
    }

    fn dummy_meta_path(path: &str) -> ObjectMeta {
        use object_store::path::Path;

        ObjectMeta {
            location: Path::from(path),
            last_modified: chrono::Utc::now(),
            size: 0,
            e_tag: None,
            version: None,
        }
    }

    fn checkpoint_meta_path(path: &str) -> ObjectMeta {
        ObjectMeta {
            size: 1,
            ..dummy_meta_path(path)
        }
    }

    #[test]
    fn checkpoint_selection_returns_every_multi_part_file_in_order() {
        let selected = select_checkpoint_candidate(
            vec![
                checkpoint_meta_path(
                    "_delta_log/00000000000000000010.checkpoint.0000000003.0000000003.parquet",
                ),
                checkpoint_meta_path(
                    "_delta_log/00000000000000000010.checkpoint.0000000001.0000000003.parquet",
                ),
                checkpoint_meta_path(
                    "_delta_log/00000000000000000010.checkpoint.0000000002.0000000003.parquet",
                ),
            ],
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(selected.version(), 10);
        assert_eq!(
            selected
                .files()
                .iter()
                .map(|file| file.location.filename().unwrap())
                .collect::<Vec<_>>(),
            vec![
                "00000000000000000010.checkpoint.0000000001.0000000003.parquet",
                "00000000000000000010.checkpoint.0000000002.0000000003.parquet",
                "00000000000000000010.checkpoint.0000000003.0000000003.parquet",
            ]
        );
    }

    #[test]
    fn checkpoint_selection_ignores_incomplete_multi_part_checkpoint() {
        let classic = checkpoint_meta_path("_delta_log/00000000000000000009.checkpoint.parquet");
        let selected = select_checkpoint_candidate(
            vec![
                classic.clone(),
                checkpoint_meta_path(
                    "_delta_log/00000000000000000010.checkpoint.0000000001.0000000003.parquet",
                ),
                checkpoint_meta_path(
                    "_delta_log/00000000000000000010.checkpoint.0000000003.0000000003.parquet",
                ),
            ],
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(selected.version(), 9);
        assert_eq!(selected.files()[0].location, classic.location);
    }

    #[test]
    fn checkpoint_selection_prefers_more_parts_at_the_same_version() {
        let mut candidates = vec![checkpoint_meta_path(
            "_delta_log/00000000000000000010.checkpoint.parquet",
        )];
        for (part, parts) in [(1, 2), (2, 2), (1, 3), (2, 3), (3, 3)] {
            candidates.push(checkpoint_meta_path(&format!(
                "_delta_log/00000000000000000010.checkpoint.{part:010}.{parts:010}.parquet"
            )));
        }

        let selected = select_checkpoint_candidate(candidates, None)
            .unwrap()
            .unwrap();
        assert_eq!(selected.files().len(), 3);
        assert!(
            selected
                .files()
                .iter()
                .all(|file| file.location.as_ref().contains(".0000000003.parquet"))
        );
    }

    #[tokio::test]
    async fn log_listing_falls_back_to_an_older_complete_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let hint = LastCheckpointHint {
            version: 20,
            parts: Some(3),
            ..Default::default()
        };
        store
            .put(
                &last_checkpoint_path(),
                serde_json::to_vec(&hint).unwrap().into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000010.checkpoint.parquet"),
                b"checkpoint".to_vec().into(),
            )
            .await
            .unwrap();
        for version in 11..=20 {
            store
                .put(
                    &commit_path(version),
                    format!("{{\"commitInfo\":{{\"version\":{version}}}}}\n")
                        .into_bytes()
                        .into(),
                )
                .await
                .unwrap();
        }
        for part in [1, 3] {
            store
                .put(
                    &Path::from(format!(
                        "_delta_log/00000000000000000020.checkpoint.{part:010}.0000000003.parquet"
                    )),
                    format!("part {part}").into_bytes().into(),
                )
                .await
                .unwrap();
        }

        let (_, checkpoint, commits, _) = list_log_files(store, 19, 20).await.unwrap();
        assert_eq!(checkpoint.unwrap().version(), 10);
        assert_eq!(
            commits
                .iter()
                .map(|(version, _)| *version)
                .collect::<Vec<_>>(),
            (11..=20).collect::<Vec<_>>()
        );
    }

    #[test]
    fn catalog_managed_commit_path_normalizes_uc_filenames() {
        // The catalog may return a commit that is published.
        assert_eq!(
            catalog_managed_commit_path("00000000000000000001.json").as_ref(),
            "_delta_log/00000000000000000001.json"
        );
        assert_eq!(
            catalog_managed_commit_path("/tmp/table/_delta_log/00000000000000000001.json").as_ref(),
            "_delta_log/00000000000000000001.json"
        );
        assert_eq!(
            catalog_managed_commit_path("00000000000000000001.uuid.json").as_ref(),
            "_delta_log/_staged_commits/00000000000000000001.uuid.json"
        );
        assert_eq!(
            catalog_managed_commit_path("_staged_commits/00000000000000000001.uuid.json").as_ref(),
            "_delta_log/_staged_commits/00000000000000000001.uuid.json"
        );
        assert_eq!(
            catalog_managed_commit_path(
                "_delta_log/_staged_commits/00000000000000000001.uuid.json"
            )
            .as_ref(),
            "_delta_log/_staged_commits/00000000000000000001.uuid.json"
        );
        assert_eq!(
            catalog_managed_commit_path(
                "/tmp/table/_delta_log/_staged_commits/00000000000000000001.uuid.json"
            )
            .as_ref(),
            "_delta_log/_staged_commits/00000000000000000001.uuid.json"
        );
    }

    #[test]
    fn catalog_managed_commits_override_published_files_and_sort_by_version() {
        let published_v1 = dummy_meta_path("_delta_log/00000000000000000001.json");
        let published_v2 = dummy_meta_path("_delta_log/00000000000000000002.json");
        let staged_v2 =
            dummy_meta_path("_delta_log/_staged_commits/00000000000000000002.uuid.json");
        let staged_v3 =
            dummy_meta_path("_delta_log/_staged_commits/00000000000000000003.uuid.json");

        let merged = merge_catalog_managed_commits(
            vec![(2, published_v2), (1, published_v1.clone())],
            vec![(3, staged_v3.clone()), (2, staged_v2.clone())],
        );

        assert_eq!(
            merged
                .iter()
                .map(|(version, _)| *version)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(merged[0].1.location, published_v1.location);
        assert_eq!(merged[1].1.location, staged_v2.location);
        assert_eq!(merged[2].1.location, staged_v3.location);
    }

    #[test]
    fn catalog_managed_commits_remove_overlapping_compactions() {
        let compactions = vec![
            (
                (0, 3),
                dummy_meta_path(
                    "_delta_log/00000000000000000000.00000000000000000003.compacted.json",
                ),
            ),
            (
                (4, 5),
                dummy_meta_path(
                    "_delta_log/00000000000000000004.00000000000000000005.compacted.json",
                ),
            ),
        ];
        let catalog_commits = vec![(
            2,
            dummy_meta_path("_delta_log/_staged_commits/00000000000000000002.uuid.json"),
        )];

        let filtered = filter_compactions_for_catalog_commits(compactions, &catalog_commits);

        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].0, (4, 5));
    }

    #[test]
    fn catalog_managed_compaction_removal_exposes_missing_versions() {
        let commit_files = merge_catalog_managed_commits(
            vec![(0, dummy_meta(0)), (1, dummy_meta(1))],
            vec![(
                2,
                dummy_meta_path("_delta_log/_staged_commits/00000000000000000002.uuid.json"),
            )],
        );
        let compactions = vec![(
            (0, 3),
            dummy_meta_path("_delta_log/00000000000000000000.00000000000000000003.compacted.json"),
        )];
        let catalog_commits = vec![(
            2,
            dummy_meta_path("_delta_log/_staged_commits/00000000000000000002.uuid.json"),
        )];
        let compactions = filter_compactions_for_catalog_commits(compactions, &catalog_commits);

        let err = validate_commit_contiguity_with_compactions(&commit_files, &compactions, 0, 3)
            .unwrap_err();
        assert!(err.to_string().contains("Missing commit file"));
    }

    #[tokio::test]
    async fn catalog_commit_files_are_not_looked_up_when_the_catalog_returns_their_size() {
        use url::Url;

        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::snapshot::CatalogManagedCommitFile;

        let store = Arc::new(crate::test_store::ObservedStore::default());
        let staged = Path::from("_delta_log/_staged_commits/00000000000000000001.uuid.json");
        for path in [&commit_path(0), &staged] {
            store.put(path, b"{}".to_vec().into()).await.unwrap();
        }
        let object_store = store.clone() as Arc<dyn ObjectStore>;
        let log_store = default_logstore(
            object_store.clone(),
            object_store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        );
        let commits = |file_size, file_name: &str| CatalogManagedCommitSet {
            latest_table_version: 1,
            commits: vec![CatalogManagedCommitFile {
                version: 1,
                file_name: file_name.to_string(),
                file_size,
                file_modification_timestamp: 1_700_000_000_000,
            }],
        };
        let resolve = |commits: CatalogManagedCommitSet| {
            let log_store = log_store.clone();
            async move {
                let resolver = LogSegmentResolver::new(log_store.as_ref(), 1, None, Some(&commits));
                match resolver.resolve_for_full_state().await? {
                    ResolvedLogSegment::FullReplay { commit_files, .. } => Ok(commit_files),
                    segment => Err(DeltaError::generic(format!("{segment:?}"))),
                }
            }
        };

        // The metadata of the file is what the catalog returns.
        let files = resolve(commits(123, "00000000000000000001.uuid.json"))
            .await
            .unwrap();
        let (version, meta) = &files[1];
        assert_eq!(*version, 1);
        assert_eq!(meta.location, staged);
        assert_eq!(meta.size, 123);
        assert_eq!(meta.last_modified.timestamp_millis(), 1_700_000_000_000);
        assert!(store.heads().is_empty(), "{:?}", store.heads());

        // A file that is missing is not found before it is read.
        let files = resolve(commits(123, "00000000000000000001.missing.json"))
            .await
            .unwrap();
        assert_eq!(files.len(), 2);
        assert!(store.heads().is_empty(), "{:?}", store.heads());

        // The file is looked up when the catalog does not return its size.
        let files = resolve(commits(0, "00000000000000000001.uuid.json"))
            .await
            .unwrap();
        assert_eq!(files[1].1.location, staged);
        assert_eq!(files[1].1.size, 2);
        assert_eq!(store.heads(), vec![staged.clone()]);
        let error = resolve(commits(0, "00000000000000000001.missing.json"))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("for version 1 is not readable"), "{error}");
    }

    #[test]
    fn contiguous_commits_pass() {
        let files = vec![
            (3i64, dummy_meta(3)),
            (4, dummy_meta(4)),
            (5, dummy_meta(5)),
        ];
        assert!(validate_commit_contiguity(&files, 3, 5).is_ok());
    }

    #[test]
    fn empty_range_passes() {
        let files: Vec<(i64, ObjectMeta)> = vec![];
        assert!(validate_commit_contiguity(&files, 6, 5).is_ok());
    }

    #[test]
    fn gap_in_commits_fails() {
        let files = vec![(3i64, dummy_meta(3)), (5, dummy_meta(5))];
        let err = validate_commit_contiguity(&files, 3, 5).unwrap_err();
        assert!(err.to_string().contains("Missing commit file"));
    }

    #[test]
    fn missing_final_commit_fails() {
        let files = vec![(3i64, dummy_meta(3)), (4, dummy_meta(4))];
        let err = validate_commit_contiguity(&files, 3, 5).unwrap_err();
        assert!(err.to_string().contains("Missing commit file"));
    }

    #[test]
    fn single_commit_passes() {
        let files = vec![(7i64, dummy_meta(7))];
        assert!(validate_commit_contiguity(&files, 7, 7).is_ok());
    }

    #[tokio::test]
    async fn lower_bound_ignores_last_checkpoint_hint() {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let checksum_55 = make_test_checksum(1, 1, None);
        let crc_bytes = serde_json::to_vec(&checksum_55).unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000055.crc"),
                crc_bytes.into(),
            )
            .await
            .unwrap();

        let last_cp = serde_json::json!({"version": 120});
        store
            .put(
                &Path::from("_delta_log/_last_checkpoint"),
                serde_json::to_vec(&last_cp).unwrap().into(),
            )
            .await
            .unwrap();

        let (checksums, _, _, _) = list_log_files(store, 50, 150).await.unwrap();
        let found = checksums.iter().find(|(v, _)| *v == 55).map(|(v, _)| *v);
        assert_eq!(
            found,
            Some(55),
            "should find CRC at version 55 even though _last_checkpoint points to 120"
        );
    }

    #[tokio::test]
    async fn lower_bound_respects_replay_hint_floor() {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let checksum_55 = make_test_checksum(1, 1, None);
        let crc_bytes = serde_json::to_vec(&checksum_55).unwrap();
        store
            .put(
                &Path::from("_delta_log/00000000000000000055.crc"),
                crc_bytes.into(),
            )
            .await
            .unwrap();

        let (checksums, _, _, _) = list_log_files(store, 61, 150).await.unwrap();
        let found = checksums
            .iter()
            .find(|(v, _)| *v >= 61 && *v < 150)
            .map(|(v, _)| *v);
        assert_eq!(
            found, None,
            "resolver should ignore CRCs below the replay_hint floor"
        );
    }

    #[tokio::test]
    async fn list_log_files_includes_target_version_when_offset_is_prefix() {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();

        let (_, _, commits, _) = list_log_files(store, 0, 0).await.unwrap();
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].0, 0);
    }

    #[tokio::test]
    async fn list_log_files_selects_the_v2_checkpoint_named_by_the_hint() {
        use object_store::memory::InMemory;
        use object_store::path::Path;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first = Path::from(
            "_delta_log/00000000000000000002.checkpoint.00000000-0000-0000-0000-000000000001.parquet",
        );
        let selected = Path::from(
            "_delta_log/00000000000000000002.checkpoint.00000000-0000-0000-0000-000000000002.parquet",
        );
        store.put(&first, b"first".to_vec().into()).await.unwrap();
        store
            .put(&selected, b"selected".to_vec().into())
            .await
            .unwrap();
        let hint = LastCheckpointHint {
            version: 2,
            v2_checkpoint: Some(LastCheckpointV2 {
                path: selected.filename().unwrap().to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        store
            .put(
                &Path::from("_delta_log/_last_checkpoint"),
                serde_json::to_vec(&hint).unwrap().into(),
            )
            .await
            .unwrap();

        let (_, checkpoint, _, _) = list_log_files(store, 0, 2).await.unwrap();
        assert_eq!(checkpoint.unwrap().files()[0].location, selected);
    }
}
