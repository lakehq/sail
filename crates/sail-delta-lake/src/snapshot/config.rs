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
    /// The in-commit timestamp in milliseconds since the epoch that the catalog returns, when
    /// known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_commit_timestamp: Option<i64>,
}

impl CatalogManagedCommitFile {
    /// Returns the metadata of the file from what the catalog returns, so that the file is not
    /// looked up in the object store. Returns `None` when the catalog does not return a valid
    /// size and modification timestamp.
    pub(crate) fn object_meta(&self) -> Option<ObjectMeta> {
        let size = u64::try_from(self.file_size)
            .ok()
            .filter(|size| *size > 0)?;
        if self.file_modification_timestamp <= 0 {
            return None;
        }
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

    /// Returns the catalog-ratified commit metadata for `version` when listed in this commit set.
    pub(crate) fn commit_file(&self, version: i64) -> Option<&CatalogManagedCommitFile> {
        self.commits.iter().rev().find(|commit| {
            commit.version == version
                && catalog_managed_commit_version(&commit.file_name) == Some(version)
        })
    }

    /// Returns the catalog-ratified commit path for `version` when listed in this commit set.
    pub(crate) fn commit_path(&self, version: i64) -> Option<Path> {
        self.commit_file(version)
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
    } else if let Some(tail) = file_name
        .find("_delta_log/")
        .and_then(|index| file_name.get(index..))
    {
        Path::from(tail)
    } else if let Some(tail) = file_name
        .find("_staged_commits/")
        .and_then(|index| file_name.get(index..))
    {
        Path::from(format!("_delta_log/{tail}"))
    } else {
        Path::from(format!("_delta_log/_staged_commits/{file_name}"))
    }
}

/// Returns the version encoded by a valid catalog-managed commit path:
/// either a published commit `_delta_log/<20-digit version>.json` or a staged commit
/// `_delta_log/_staged_commits/<20-digit version>.<token>.json`.
pub(crate) fn catalog_managed_commit_version(file_name: &str) -> Option<i64> {
    let path = catalog_managed_commit_path(file_name);
    let path_str = path.as_ref();
    if let Some(name) = path_str.strip_prefix("_delta_log/_staged_commits/") {
        if name.contains('/') {
            return None;
        }
        let stem = name.strip_suffix(".json")?;
        let (version, token) = stem.split_once('.')?;
        if version.len() != 20
            || !version.bytes().all(|b| b.is_ascii_digit())
            || token.is_empty()
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return None;
        }
        return version.parse().ok();
    }
    if let Some(name) = path_str.strip_prefix("_delta_log/")
        && !name.contains('/')
    {
        return parse_commit_version(name);
    }
    None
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
