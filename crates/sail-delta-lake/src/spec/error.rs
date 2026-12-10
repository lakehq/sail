// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use datafusion_common::{Column, DataFusionError, SchemaError};
use object_store::Error as ObjectStoreError;
use thiserror::Error;

use crate::spec::protocol::TableFeature;

pub type DeltaResult<T> = Result<T, DeltaError>;

/// Returns the names of the table features as the Delta protocol declares them.
pub(crate) fn table_feature_names(features: &[TableFeature]) -> String {
    features
        .iter()
        .map(TableFeature::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Conflict during commit due to concurrent changes.
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/conflict_checker.rs#L21-L85
#[derive(Error, Debug)]
pub enum CommitConflictError {
    #[error(
        "Commit failed: a concurrent transactions added new data.\nHelp: This transaction's query must be rerun to include the new data. Also, if you don't care to require this check to pass in the future, the isolation level can be set to Snapshot Isolation."
    )]
    ConcurrentAppend,

    #[error(
        "Commit failed: a concurrent transaction deleted data this operation read.\nHelp: This transaction's query must be rerun to exclude the removed data. Also, if you don't care to require this check to pass in the future, the isolation level can be set to Snapshot Isolation."
    )]
    ConcurrentDeleteRead,

    #[error(
        "Commit failed: a concurrent transaction deleted the same data your transaction deletes.\nHelp: you should retry this write operation. If it was based on data contained in the table, you should rerun the query generating the data."
    )]
    ConcurrentDeleteDelete,

    #[error("Metadata changed since last commit.")]
    MetadataChanged,

    #[error("Domain metadata changed since last commit for domain '{0}'.")]
    ConcurrentDomainMetadata(String),

    #[error("Concurrent transaction failed.")]
    ConcurrentTransaction,

    #[error("Protocol changed since last commit: {0}")]
    ProtocolChanged(String),

    #[error("Sail Delta Lake does not support writer version {0}")]
    UnsupportedWriterVersion(i32),

    #[error("Sail Delta Lake does not support reader version {0}")]
    UnsupportedReaderVersion(i32),

    #[error("Snapshot is corrupted: {source}")]
    CorruptedState {
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    #[error("Error evaluating predicate: {source}")]
    Predicate {
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    #[error("No metadata found, please make sure table is loaded.")]
    NoMetadata,
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/mod.rs#L150-L203
#[derive(Error, Debug)]
pub enum TransactionError {
    #[error("Tried committing existing table version: {0}")]
    VersionAlreadyExists(i64),

    #[error("Error serializing commit log to json: {json_err}")]
    SerializeLogJson { json_err: serde_json::error::Error },

    #[error("Log storage error: {source}")]
    ObjectStore {
        #[from]
        source: object_store::Error,
    },

    #[error("Failed to commit transaction: {0}")]
    CommitConflict(#[from] CommitConflictError),

    #[error("Failed to commit transaction: {0}")]
    MaxCommitAttempts(i32),

    #[error(
        "The transaction includes Remove action with data change but Delta table is append-only"
    )]
    DeltaTableAppendOnly,

    #[error("Unsupported table features required: [{}]", table_feature_names(.0))]
    UnsupportedTableFeatures(Vec<TableFeature>),

    #[error("Invalid Delta protocol: {0}")]
    InvalidProtocol(String),

    #[error("Table features must be specified, please specify: {}", .0.as_str())]
    TableFeaturesRequired(TableFeature),

    #[error("[DELTA_TABLE_ALREADY_EXISTS] Table or path already exists at {0}")]
    TableAlreadyExists(String),

    #[error("Table creation ignored because target table already exists")]
    CreationIgnored,

    #[error("Transaction failed: {msg}")]
    LogStoreError {
        msg: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/error.rs#L21-L180
#[derive(Debug, Error)]
pub enum DeltaError {
    #[error("No table version found.")]
    MissingVersion,

    #[error("Delta table `{0}` doesn't exist.")]
    TableNotFound(String),

    #[error("No commit files found in _delta_log")]
    MissingDeltaLog,

    #[error("Invalid table location: {0}")]
    InvalidTableLocation(String),

    #[error("File not found: {0}")]
    FileNotFound(String),

    #[error("Missing column: {0}")]
    MissingColumn(String),

    #[error("{0}")]
    Schema(String),

    #[error("{0}")]
    Generic(String),

    #[error(transparent)]
    External(#[from] Box<dyn std::error::Error + Send + Sync + 'static>),

    #[error(transparent)]
    Arrow(#[from] datafusion::arrow::error::ArrowError),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    ObjectStore(#[from] ObjectStoreError),

    #[error(transparent)]
    ObjectStorePath(#[from] object_store::path::Error),

    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error(transparent)]
    InvalidUrl(#[from] url::ParseError),

    #[error("{0}")]
    Unsupported(String),

    #[error("{0}")]
    InternalError(String),

    #[error("No table metadata found in delta log.")]
    MissingMetadata,

    #[error("No protocol found in delta log.")]
    MissingProtocol,

    #[error("No table metadata or protocol found in delta log.")]
    MissingMetadataAndProtocol,

    #[error("Failed to parse value '{0}' as '{1}'")]
    ParseError(String, String),

    #[error(transparent)]
    DataFusion(#[from] DataFusionError),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error("Invalid configuration: {0}")]
    Config(String),

    #[error("Delta transaction error: {0}")]
    Transaction(#[from] TransactionError),
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/error.rs#L216-L279
impl DeltaError {
    pub fn generic(msg: impl ToString) -> Self {
        Self::Generic(msg.to_string())
    }

    pub fn generic_err(
        source: impl Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
    ) -> Self {
        Self::External(source.into())
    }

    pub fn schema(msg: impl ToString) -> Self {
        Self::Schema(msg.to_string())
    }

    pub fn missing_column(name: impl ToString) -> Self {
        Self::MissingColumn(name.to_string())
    }
}
// SPDX-SnippetEnd

impl From<DeltaError> for DataFusionError {
    fn from(err: DeltaError) -> Self {
        match err {
            DeltaError::DataFusion(inner) => inner,
            DeltaError::Io(err) => DataFusionError::IoError(err),
            DeltaError::Arrow(err) => DataFusionError::ArrowError(Box::new(err), None),
            DeltaError::ObjectStore(err) => DataFusionError::ObjectStore(Box::new(err)),
            DeltaError::ObjectStorePath(source) => {
                DataFusionError::ObjectStore(Box::new(ObjectStoreError::InvalidPath { source }))
            }
            DeltaError::Parquet(err) => DataFusionError::ParquetError(Box::new(err)),
            DeltaError::Json(err) => DataFusionError::External(Box::new(err)),
            DeltaError::Config(msg) => DataFusionError::Configuration(msg),
            DeltaError::Transaction(err) => DataFusionError::External(Box::new(err)),
            DeltaError::FileNotFound(path) => {
                DataFusionError::ObjectStore(Box::new(ObjectStoreError::NotFound {
                    path,
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        "File not found in Delta kernel",
                    )),
                }))
            }
            DeltaError::MissingColumn(column) => DataFusionError::SchemaError(
                Box::new(SchemaError::FieldNotFound {
                    field: Box::new(Column::from_name(column)),
                    valid_fields: vec![],
                }),
                Box::new(None),
            ),
            DeltaError::InvalidUrl(err) => {
                DataFusionError::Configuration(format!("Invalid Delta URL: {err}"))
            }
            DeltaError::TableNotFound(path) => {
                sail_common_datafusion::error::ReadPathError::DeltaTableNotFound(path).into()
            }
            DeltaError::InvalidTableLocation(location) => {
                DataFusionError::Configuration(format!("Invalid table location: {location}"))
            }
            DeltaError::MissingVersion => {
                sail_common_datafusion::error::MissingLakeTableLocationError::into_datafusion_error(
                    "No table version found.",
                )
            }
            DeltaError::MissingDeltaLog => {
                sail_common_datafusion::error::MissingLakeTableLocationError::into_datafusion_error(
                    "Invalid table location: No commit files found in _delta_log",
                )
            }
            DeltaError::Unsupported(msg) => DataFusionError::NotImplemented(msg),
            DeltaError::Generic(msg) | DeltaError::Schema(msg) => DataFusionError::Execution(msg),
            DeltaError::External(source) => DataFusionError::External(source),
            DeltaError::InternalError(msg) => DataFusionError::Internal(msg),
            DeltaError::MissingMetadata => {
                DataFusionError::Execution("No table metadata found in delta log.".to_string())
            }
            DeltaError::MissingProtocol => {
                DataFusionError::Execution("No protocol found in delta log.".to_string())
            }
            DeltaError::MissingMetadataAndProtocol => DataFusionError::Execution(
                "No table metadata or protocol found in delta log.".to_string(),
            ),
            DeltaError::ParseError(value, ty) => {
                DataFusionError::Execution(format!("Failed to parse value '{value}' as '{ty}'"))
            }
        }
    }
}
