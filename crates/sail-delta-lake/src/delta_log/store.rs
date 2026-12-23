// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/logstore/mod.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

//! Local log store abstraction backed by `object_store`.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::execution::context::TaskContext;
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use log::{debug, error};
use object_store::path::Path;
use object_store::{Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sail_common_datafusion::error::CommitStateUnknownError;
use serde_json::Deserializer as JsonDeserializer;
use url::Url;
use uuid::Uuid;

use crate::delta_log::latest_version_from_listing;
use crate::spec::{
    Action, DeltaError as DeltaTableError, DeltaError, DeltaResult, TransactionError, commit_path,
};

mod config;

pub use config::StorageConfig;

pub type ObjectStoreRef = Arc<dyn ObjectStore>;
pub type LogStoreRef = Arc<dyn LogStore>;

/// Retrieve an object store for the provided table URL from the given TaskContext.
pub fn get_object_store_from_context(
    context: &Arc<TaskContext>,
    table_url: &Url,
) -> DataFusionResult<ObjectStoreRef> {
    context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// Holder for temporary commit paths or prepared bytes.
#[derive(Clone)]
pub enum CommitOrBytes {
    TmpCommit(Path),
    LogBytes(Bytes),
}

/// Configuration parameters for a log store.
#[derive(Debug, Clone)]
pub struct LogStoreConfig {
    /// URL corresponding to the storage location.
    pub location: Url,
    /// Options used for configuring backend storage.
    pub options: StorageConfig,
}

impl LogStoreConfig {
    pub fn decorate_store(
        &self,
        store: Arc<dyn ObjectStore>,
        table_root: Option<&Url>,
    ) -> DeltaResult<Arc<dyn ObjectStore>> {
        let table_url = table_root.unwrap_or(&self.location);
        self.options.decorate_store(store, table_url)
    }
}

/// Return the default log store implementation for the provided configuration.
pub fn default_logstore(
    prefixed_store: ObjectStoreRef,
    root_store: ObjectStoreRef,
    location: &Url,
    options: &StorageConfig,
) -> LogStoreRef {
    Arc::new(DefaultLogStore::new(
        prefixed_store,
        root_store,
        LogStoreConfig {
            location: location.clone(),
            options: options.clone(),
        },
    ))
}

/// Reads a commit and gets list of actions.
pub fn get_actions(version: i64, commit_log_bytes: &Bytes) -> Result<Vec<Action>, DeltaTableError> {
    debug!("parsing commit with version {version}...");
    JsonDeserializer::from_slice(commit_log_bytes)
        .into_iter::<Action>()
        .map(|result| {
            result.map_err(|e| {
                let line = format!("Error at line {}, column {}", e.line(), e.column());
                DeltaTableError::generic(format!(
                    "Invalid JSON in log record, version={version}, {line}"
                ))
            })
        })
        .collect()
}

#[async_trait]
pub trait LogStore: Send + Sync {
    /// Return the name of this LogStore implementation.
    fn name(&self) -> String;

    /// Trigger sync operation on log store.
    async fn refresh(&self) -> DeltaResult<()> {
        Ok(())
    }

    /// Read data for commit entry with the given version.
    async fn read_commit_entry(&self, version: i64) -> DeltaResult<Option<Bytes>>;

    /// Write list of actions as delta commit entry for given version.
    async fn write_commit_entry(
        &self,
        version: i64,
        commit_or_bytes: CommitOrBytes,
        operation_id: Uuid,
    ) -> Result<(), TransactionError>;

    /// Abort the commit entry for the given version.
    async fn abort_commit_entry(
        &self,
        version: i64,
        commit_or_bytes: CommitOrBytes,
        operation_id: Uuid,
    ) -> Result<(), TransactionError>;

    /// Find latest version currently stored in the delta log.
    async fn get_latest_version(&self, start_version: i64) -> DeltaResult<i64>;

    /// Get object store, can pass operation_id for stores linked to an operation.
    fn object_store(&self, operation_id: Option<Uuid>) -> Arc<dyn ObjectStore>;

    /// Get the root object store (without table prefix).
    fn root_object_store(&self, operation_id: Option<Uuid>) -> Arc<dyn ObjectStore>;

    /// Get configuration representing configured log store.
    fn config(&self) -> &LogStoreConfig;

    /// Get fully qualified uri for table root.
    fn root_uri(&self) -> String {
        to_uri(&self.config().location, &Path::from(""))
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/logstore/default_logstore.rs
#[derive(Debug, Clone)]
struct DefaultLogStore {
    prefixed_store: ObjectStoreRef,
    root_store: ObjectStoreRef,
    config: LogStoreConfig,
}

impl DefaultLogStore {
    fn new(
        prefixed_store: ObjectStoreRef,
        root_store: ObjectStoreRef,
        config: LogStoreConfig,
    ) -> Self {
        Self {
            prefixed_store,
            root_store,
            config,
        }
    }
}

fn is_definitive_put_rejection(err: &ObjectStoreError) -> bool {
    matches!(
        err,
        ObjectStoreError::NotFound { .. }
            | ObjectStoreError::InvalidPath { .. }
            | ObjectStoreError::NotImplemented { .. }
            | ObjectStoreError::NotSupported { .. }
            | ObjectStoreError::PermissionDenied { .. }
            | ObjectStoreError::Unauthenticated { .. }
            | ObjectStoreError::Precondition { .. }
    )
}

#[async_trait]
impl LogStore for DefaultLogStore {
    fn name(&self) -> String {
        "DefaultLogStore".into()
    }

    async fn read_commit_entry(&self, version: i64) -> DeltaResult<Option<Bytes>> {
        read_commit_entry(self.object_store(None).as_ref(), version).await
    }

    async fn write_commit_entry(
        &self,
        version: i64,
        commit_or_bytes: CommitOrBytes,
        _: Uuid,
    ) -> Result<(), TransactionError> {
        match commit_or_bytes {
            CommitOrBytes::LogBytes(log_bytes) => {
                let store = self.object_store(None);
                let path = commit_path(version);
                match store
                    .put_opts(&path, log_bytes.clone().into(), put_options().clone())
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(ObjectStoreError::AlreadyExists { .. }) => {
                        // A conditional PUT retry may collide with its own durable write.
                        let existing = async { store.get(&path).await?.bytes().await }
                            .await
                            .map_err(|source| {
                                let msg = format!(
                                    "Failed to verify Delta commit at version {version} ({path}): \
                                     commit outcome unknown; commit may have succeeded"
                                );
                                TransactionError::LogStoreError {
                                    source: Box::new(CommitStateUnknownError::with_source(
                                        msg.clone(),
                                        source,
                                    )),
                                    msg,
                                }
                            })?;
                        if existing == log_bytes {
                            Ok(())
                        } else {
                            Err(TransactionError::VersionAlreadyExists(version))
                        }
                    }
                    Err(err) if is_definitive_put_rejection(&err) => {
                        Err(TransactionError::from(err))
                    }
                    Err(put_err) => {
                        // An ambiguous PUT failure (for example, a lost acknowledgement or
                        // timeout) may still have committed or remain in flight. Verify storage
                        // before deciding the outcome and fail closed if unresolved.
                        match async { store.get(&path).await?.bytes().await }.await {
                            Ok(existing) if existing == log_bytes => Ok(()),
                            Ok(_) => Err(TransactionError::VersionAlreadyExists(version)),
                            Err(read_err) => {
                                let msg = format!(
                                    "Delta commit PUT at version {version} ({path}) returned an \
                                     ambiguous error and verification failed ({read_err}): \
                                     commit outcome unknown; commit may have succeeded"
                                );
                                Err(TransactionError::LogStoreError {
                                    source: Box::new(CommitStateUnknownError::with_source(
                                        msg.clone(),
                                        put_err,
                                    )),
                                    msg,
                                })
                            }
                        }
                    }
                }
            }
            CommitOrBytes::TmpCommit(_) => {
                unreachable!("DefaultLogStore should not receive temporary commits")
            }
        }
    }

    async fn abort_commit_entry(
        &self,
        _: i64,
        commit_or_bytes: CommitOrBytes,
        _: Uuid,
    ) -> Result<(), TransactionError> {
        match commit_or_bytes {
            CommitOrBytes::LogBytes(_) => Ok(()),
            CommitOrBytes::TmpCommit(_) => {
                unreachable!("DefaultLogStore should not receive temporary commits")
            }
        }
    }

    async fn get_latest_version(&self, start_version: i64) -> DeltaResult<i64> {
        let start = start_version.max(0);
        let latest = latest_version_from_listing(self.object_store(None)).await?;
        match latest {
            Some(version) if version >= start => Ok(version),
            Some(_) | None => Err(DeltaError::MissingVersion),
        }
    }

    fn object_store(&self, _: Option<Uuid>) -> Arc<dyn ObjectStore> {
        self.prefixed_store.clone()
    }

    fn root_object_store(&self, _: Option<Uuid>) -> Arc<dyn ObjectStore> {
        self.root_store.clone()
    }

    fn config(&self) -> &LogStoreConfig {
        &self.config
    }
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/logstore/default_logstore.rs
fn put_options() -> &'static PutOptions {
    static PUT_OPTS: LazyLock<PutOptions> = LazyLock::new(|| PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    });
    &PUT_OPTS
}
// SPDX-SnippetEnd

async fn read_commit_entry(storage: &dyn ObjectStore, version: i64) -> DeltaResult<Option<Bytes>> {
    let commit_uri = commit_path(version);
    match storage.get(&commit_uri).await {
        Ok(res) => {
            let bytes = res.bytes().await?;
            debug!(
                "commit entry read successfully (size={} bytes)",
                bytes.len()
            );
            Ok(Some(bytes))
        }
        Err(ObjectStoreError::NotFound { .. }) => {
            debug!("commit entry not found");
            Ok(None)
        }
        Err(err) => {
            error!(
                target: "sail-delta-lake",
                "failed to read commit entry (version={version}): {err}"
            );
            Err(err.into())
        }
    }
}

fn to_uri(root: &Url, location: &Path) -> String {
    if location.as_ref().is_empty() || location.as_ref() == "/" {
        root.as_ref().to_string()
    } else if root.as_ref().ends_with('/') {
        format!("{}{}", root.as_ref(), location.as_ref())
    } else {
        format!("{}/{}", root.as_ref(), location.as_ref())
    }
}
