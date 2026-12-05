// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/table/builder.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use chrono::DateTime;
use object_store::ObjectMeta;
use object_store::path::Path;
use serde::{Deserialize, Serialize};

use crate::spec::parse_commit_version;

/// Configuration options for loading Delta table snapshots.
///
/// Controls how the log-replay reads the `_delta_log`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogManagedCommitFile {
    pub version: i64,
    pub file_name: String,
    /// The size of the file in bytes that the catalog returns, or zero when it is not known.
    #[serde(default)]
    pub file_size: i64,
    /// The modification time of the file in milliseconds since the epoch that the catalog
    /// returns.
    #[serde(default)]
    pub file_modification_timestamp: i64,
}

impl CatalogManagedCommitFile {
    /// Returns the metadata of the file from what the catalog returns, so that the file is not
    /// looked up in the object store. Returns `None` when the catalog does not return the size.
    pub(crate) fn object_meta(&self) -> Option<ObjectMeta> {
        let size = u64::try_from(self.file_size)
            .ok()
            .filter(|size| *size > 0)?;
        let last_modified = DateTime::from_timestamp_millis(self.file_modification_timestamp)?;
        Some(ObjectMeta {
            location: catalog_managed_commit_path(&self.file_name),
            last_modified,
            size,
            e_tag: None,
            version: None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogManagedCommitSet {
    pub latest_table_version: i64,
    pub commits: Vec<CatalogManagedCommitFile>,
}

impl CatalogManagedCommitSet {
    pub fn latest_replay_version(&self) -> Option<i64> {
        (self.latest_table_version >= 0).then_some(self.latest_table_version)
    }

    /// Returns the catalog-ratified commit path for `version` when listed in this commit set.
    pub(crate) fn commit_path(&self, version: i64) -> Option<Path> {
        self.commits
            .iter()
            .rev()
            .find(|commit| {
                commit.version == version
                    && catalog_managed_commit_version(&commit.file_name) == Some(version)
            })
            .map(|commit| catalog_managed_commit_path(&commit.file_name))
    }

    /// Returns a copy of this commit set restricted to versions at or before `max_version`.
    pub(crate) fn clamped_to_version(&self, max_version: i64) -> Self {
        let latest_table_version = if self.latest_table_version >= 0 {
            self.latest_table_version.min(max_version)
        } else {
            self.latest_table_version
        };
        let commit_upper_bound = if latest_table_version >= 0 {
            latest_table_version
        } else {
            max_version
        };
        Self {
            latest_table_version,
            commits: self
                .commits
                .iter()
                .filter(|commit| commit.version <= commit_upper_bound)
                .cloned()
                .collect(),
        }
    }
}

/// Returns the path of a commit file returned by the catalog. The catalog may return a commit
/// after it is published, so a published file name (`<version>.json`) is a file of the Delta
/// log directory, and any other file name is a staged commit.
pub(crate) fn catalog_managed_commit_path(file_name: &str) -> Path {
    let file_name = file_name.trim_start_matches('/');
    if parse_commit_version(file_name).is_some() {
        Path::from(format!("_delta_log/{file_name}"))
    } else if let Some(index) = file_name.find("_delta_log/") {
        Path::from(&file_name[index..])
    } else if let Some(index) = file_name.find("_staged_commits/") {
        Path::from(format!("_delta_log/{}", &file_name[index..]))
    } else if file_name.starts_with("_delta_log/") {
        Path::from(file_name)
    } else if file_name.starts_with("_staged_commits/") {
        Path::from(format!("_delta_log/{file_name}"))
    } else {
        Path::from(format!("_delta_log/_staged_commits/{file_name}"))
    }
}

/// Returns the version that the file name of a commit returned by the catalog starts with.
/// The file name of a published commit is `<version>.json`, and the file name of a staged
/// commit is `<version>.<uuid>.json`, with the version padded to 20 digits.
pub(crate) fn catalog_managed_commit_version(file_name: &str) -> Option<i64> {
    let path = catalog_managed_commit_path(file_name);
    let name = path.filename()?;
    let (version, _) = name.split_once('.')?;
    if version.len() != 20 || !version.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    name.ends_with(".json")
        .then(|| version.parse().ok())
        .flatten()
}

pub(crate) fn catalog_managed_commit_file_name(file_name: &str) -> String {
    catalog_managed_commit_path(file_name)
        .as_ref()
        .trim_start_matches("_delta_log/")
        .to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaSnapshotConfig {
    /// Whether snapshots should eagerly load file level metadata.
    pub require_files: bool,
    /// Replay transaction actions even when the checksum omits them.
    pub require_transactions: bool,
    /// Number of log files buffered concurrently when replaying the Delta log.
    pub log_buffer_size: usize,
    /// Number of log entries pulled per batch when materializing logs.
    pub log_batch_size: usize,
    /// Catalog-ratified commits for a catalog-managed Delta snapshot.
    pub catalog_managed_commits: Option<CatalogManagedCommitSet>,
}

impl DeltaSnapshotConfig {
    /// Returns a copy of this config with any catalog-managed commits clamped to `max_version`.
    pub(crate) fn clamped_to_version(mut self, max_version: i64) -> Self {
        self.catalog_managed_commits = self
            .catalog_managed_commits
            .as_ref()
            .map(|commits| commits.clamped_to_version(max_version));
        self
    }
}

impl Default for DeltaSnapshotConfig {
    fn default() -> Self {
        Self {
            require_files: true,
            require_transactions: false,
            log_buffer_size: default_parallelism() * 4,
            log_batch_size: 1024,
            catalog_managed_commits: None,
        }
    }
}

fn default_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}
