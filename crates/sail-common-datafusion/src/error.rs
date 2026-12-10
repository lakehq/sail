// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt;
use std::fmt::Formatter;

use datafusion::arrow::error::ArrowError;
use datafusion_common::DataFusionError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Error, Serialize, Deserialize)]
pub enum ReadPathError {
    #[error("Path does not exist: {0}.")]
    PathNotFound(String),
    #[error("Delta table `{0}` doesn't exist. No commits found in _delta_log.")]
    DeltaTableNotFound(String),
    #[error("Iceberg table not found at `{0}`. No table metadata found.")]
    IcebergTableNotFound(String),
    #[error("Unable to infer schema for {format} at {locations}. It must be specified manually.")]
    UnableToInferSchema { format: String, locations: String },
}

impl From<ReadPathError> for DataFusionError {
    fn from(error: ReadPathError) -> Self {
        Self::External(Box::new(error))
    }
}

/// An error with a cause received from a remote worker.
#[derive(Debug, Clone, Error)]
#[error("remote error: {cause}")]
pub struct RemoteError {
    pub cause: CommonErrorCause,
}

/// An error indicating that an upstream task stream ended without committing.
#[derive(Debug, Clone)]
pub struct StreamAbortedError(pub Option<RemoteError>);

impl fmt::Display for StreamAbortedError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(e) => write!(f, "task stream aborted: {e}"),
            None => write!(f, "task stream aborted"),
        }
    }
}

impl std::error::Error for StreamAbortedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.as_ref().map(|e| e as _)
    }
}

/// A mutation may have committed and must not be retried automatically.
#[derive(Debug, Error)]
pub struct CommitStateUnknownError {
    message: String,
    #[source]
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

impl CommitStateUnknownError {
    pub fn with_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }
}

impl From<String> for CommitStateUnknownError {
    fn from(message: String) -> Self {
        Self {
            message,
            source: None,
        }
    }
}

impl fmt::Display for CommitStateUnknownError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "commit state unknown: {}", self.message)?;
        if let Some(source) = &self.source {
            write!(f, ": {source}")?;
        }
        Ok(())
    }
}

/// A definite rejection invalidated prepared output; retry requires a new plan.
#[derive(Debug, Error)]
#[error("commit requires replanning: {0}")]
pub struct CommitRequiresReplanningError(pub String);

/// Marks an error as non-retryable by the distributed job scheduler while
/// preserving the underlying error message and Spark exception class.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct NonRetryableError(#[source] pub Box<dyn std::error::Error + Send + Sync + 'static>);

/// Typed marker indicating that a lakehouse table path or metadata log does not exist in storage.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct MissingLakeTableLocationError(pub String);

impl MissingLakeTableLocationError {
    pub fn into_datafusion_error(message: impl Into<String>) -> DataFusionError {
        DataFusionError::External(Box::new(Self(message.into())))
    }
}

fn is_missing_lake_table_std_error(
    mut err: &(dyn std::error::Error + 'static),
    seen: &mut HashSet<*const dyn std::error::Error>,
) -> bool {
    loop {
        let ptr = err as *const _;
        if !seen.insert(ptr) {
            return false;
        }
        if err
            .downcast_ref::<MissingLakeTableLocationError>()
            .is_some()
        {
            return true;
        }
        if let Some(os_err) = err.downcast_ref::<object_store::Error>() {
            return matches!(os_err, object_store::Error::NotFound { .. });
        }
        if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
            return io_err.kind() == std::io::ErrorKind::NotFound;
        }
        if let Some(df_err) = err.downcast_ref::<DataFusionError>() {
            return is_missing_lake_table_location_error_inner(df_err, seen);
        }
        if let Some(arrow_err) = err.downcast_ref::<ArrowError>() {
            return match arrow_err {
                ArrowError::ExternalError(ext) => {
                    is_missing_lake_table_std_error(ext.as_ref(), seen)
                }
                ArrowError::IoError(_, io_err) => io_err.kind() == std::io::ErrorKind::NotFound,
                _ => false,
            };
        }
        if let Some(nr) = err.downcast_ref::<NonRetryableError>() {
            return is_missing_lake_table_std_error(nr.0.as_ref(), seen);
        }
        let Some(source) = err.source() else {
            return false;
        };
        err = source;
    }
}

fn is_missing_lake_table_location_error_inner(
    err: &DataFusionError,
    seen: &mut HashSet<*const dyn std::error::Error>,
) -> bool {
    match err {
        DataFusionError::ObjectStore(os_err) => {
            matches!(os_err.as_ref(), object_store::Error::NotFound { .. })
        }
        DataFusionError::IoError(io_err) => io_err.kind() == std::io::ErrorKind::NotFound,
        DataFusionError::External(ext) => is_missing_lake_table_std_error(ext.as_ref(), seen),
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            is_missing_lake_table_location_error_inner(inner, seen)
        }
        DataFusionError::Shared(inner) => is_missing_lake_table_location_error_inner(inner, seen),
        DataFusionError::ArrowError(arrow_err, _) => {
            is_missing_lake_table_std_error(arrow_err.as_ref(), seen)
        }
        _ => false,
    }
}

/// Typed predicate replacing cross-crate error string guessing.
/// Unwraps `DataFusionError::Context` / `Shared` recursively and returns `true` for
/// `External(MissingLakeTableLocationError)`, `ObjectStore(NotFound)`, or `IoError(NotFound)`.
pub fn is_missing_lake_table_location_error(err: &DataFusionError) -> bool {
    is_missing_lake_table_location_error_inner(err, &mut HashSet::new())
}

impl NonRetryableError {
    pub fn wrap(error: DataFusionError) -> DataFusionError {
        if matches!(
            &error,
            DataFusionError::External(e)
                if e.is::<CommitStateUnknownError>()
                    || e.is::<CommitRequiresReplanningError>()
                    || e.is::<Self>()
        ) {
            return error;
        }
        DataFusionError::External(Box::new(Self(Box::new(error))))
    }
}

/// Extracts the message string slice from a caught panic payload if it is a `&str` or `String`.
pub fn panic_payload_str(panic: &(dyn std::any::Any + Send)) -> Option<&str> {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
}

/// Returns the message of a caught panic payload, or `"unknown panic"` for non-string payloads.
pub fn panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic_payload_str(panic).unwrap_or("unknown panic")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PythonErrorCause {
    pub summary: String,
    pub traceback: Option<Vec<String>>,
}

/// A trait to extract Python error cause from a generic error.
///
/// The implementation should inspect the provided error without
/// recursively inspecting its inner errors.
///
/// This trait avoids direct dependency on `PyO3` for this crate.
/// Since this crate is used by many other crates, we can therefore
/// avoid unnecessary recompilation when switching Python environments.
pub trait PythonErrorCauseExtractor {
    fn extract(error: &(dyn std::error::Error + 'static)) -> Option<PythonErrorCause>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CommonErrorCause {
    Unknown(String),
    Internal(String),
    NotImplemented(String),
    InvalidArgument(String),
    Io(String),
    Python(PythonErrorCause),
    ArrowCast(String),
    ArrowMemory(String),
    ArrowParse(String),
    ArrowCompute(String),
    ArrowIpc(String),
    ArrowCDataInterface(String),
    ArrowDivideByZero(String),
    ArrowArithmeticOverflow(String),
    ArrowDictionaryKeyOverflow(String),
    ArrowRunEndIndexOverflow(String),
    ArrowOffsetOverflow(String),
    FormatCsv(String),
    FormatJson(String),
    FormatParquet(String),
    FormatAvro(String),
    Plan(String),
    Schema(String),
    Configuration(String),
    Execution(String),
    DeltaTable(String),
    CommitStateUnknown(String),
    CommitRequiresReplanning(String),
    ReadPath(ReadPathError),
    /// A producer task stream ended without committing (optionally carrying the producer's cause).
    StreamAborted(Option<Box<CommonErrorCause>>),
    /// Wraps an error cause whose operation cannot be safely retried by the scheduler.
    NonRetryable(Box<CommonErrorCause>),
}

impl fmt::Display for CommonErrorCause {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            CommonErrorCause::Unknown(x)
            | CommonErrorCause::Internal(x)
            | CommonErrorCause::NotImplemented(x)
            | CommonErrorCause::InvalidArgument(x)
            | CommonErrorCause::Io(x)
            | CommonErrorCause::ArrowCast(x)
            | CommonErrorCause::ArrowMemory(x)
            | CommonErrorCause::ArrowParse(x)
            | CommonErrorCause::ArrowCompute(x)
            | CommonErrorCause::ArrowIpc(x)
            | CommonErrorCause::ArrowCDataInterface(x)
            | CommonErrorCause::ArrowDivideByZero(x)
            | CommonErrorCause::ArrowArithmeticOverflow(x)
            | CommonErrorCause::ArrowDictionaryKeyOverflow(x)
            | CommonErrorCause::ArrowRunEndIndexOverflow(x)
            | CommonErrorCause::ArrowOffsetOverflow(x)
            | CommonErrorCause::FormatCsv(x)
            | CommonErrorCause::FormatJson(x)
            | CommonErrorCause::FormatParquet(x)
            | CommonErrorCause::FormatAvro(x)
            | CommonErrorCause::Plan(x)
            | CommonErrorCause::Schema(x)
            | CommonErrorCause::Configuration(x)
            | CommonErrorCause::Execution(x)
            | CommonErrorCause::DeltaTable(x)
            | CommonErrorCause::CommitStateUnknown(x)
            | CommonErrorCause::CommitRequiresReplanning(x) => write!(f, "{x}"),
            CommonErrorCause::ReadPath(error) => error.fmt(f),
            CommonErrorCause::Python(PythonErrorCause { summary, .. }) => {
                write!(f, "{summary}")
            }
            CommonErrorCause::StreamAborted(Some(cause)) => {
                write!(f, "task stream aborted: {cause}")
            }
            CommonErrorCause::StreamAborted(None) => write!(f, "task stream aborted"),
            CommonErrorCause::NonRetryable(cause) => write!(f, "{cause}"),
        }
    }
}

impl CommonErrorCause {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::CommitStateUnknown(_)
            | Self::CommitRequiresReplanning(_)
            | Self::NonRetryable(_) => false,
            Self::StreamAborted(Some(cause)) => cause.is_retryable(),
            _ => true,
        }
    }

    fn build<Py: PythonErrorCauseExtractor>(
        error: &(dyn std::error::Error + 'static),
        seen: &mut HashSet<*const dyn std::error::Error>,
    ) -> Self {
        let ptr = error as *const _;
        if seen.contains(&ptr) {
            return Self::Unknown("circular error reference".to_string());
        }
        seen.insert(ptr);
        if let Some(e) = error.downcast_ref::<ArrowError>() {
            return match e {
                ArrowError::NotYetImplemented(x) => Self::NotImplemented(x.clone()),
                ArrowError::ExternalError(e) => Self::build::<Py>(e.as_ref(), seen),
                ArrowError::CastError(x) => Self::ArrowCast(x.clone()),
                ArrowError::MemoryError(x) => Self::ArrowMemory(x.clone()),
                ArrowError::ParseError(x) => Self::ArrowParse(x.clone()),
                ArrowError::SchemaError(x) => Self::Schema(x.clone()),
                ArrowError::ComputeError(x) => Self::ArrowCompute(x.clone()),
                ArrowError::DivideByZero => Self::ArrowDivideByZero("divide by zero".to_string()),
                ArrowError::ArithmeticOverflow(x) => Self::ArrowArithmeticOverflow(x.clone()),
                ArrowError::CsvError(x) => Self::FormatCsv(x.clone()),
                ArrowError::JsonError(x) => Self::FormatJson(x.clone()),
                ArrowError::IoError(message, e) => Self::Io(format!("{message}: {e}")),
                ArrowError::IpcError(x) => Self::ArrowIpc(x.clone()),
                ArrowError::InvalidArgumentError(x) => Self::InvalidArgument(x.clone()),
                ArrowError::ParquetError(x) => Self::FormatParquet(x.clone()),
                ArrowError::AvroError(x) => Self::FormatAvro(x.clone()),
                ArrowError::CDataInterface(x) => Self::ArrowCDataInterface(x.clone()),
                ArrowError::DictionaryKeyOverflowError => {
                    Self::ArrowDictionaryKeyOverflow("dictionary key overflow".to_string())
                }
                ArrowError::RunEndIndexOverflowError => {
                    Self::ArrowRunEndIndexOverflow("run-end index overflow".to_string())
                }
                ArrowError::OffsetOverflowError(x) => {
                    Self::ArrowOffsetOverflow(format!("offset overflow: {x}"))
                }
            };
        }

        if let Some(e) = error.downcast_ref::<DataFusionError>() {
            return match e {
                DataFusionError::ArrowError(e, _) => Self::build::<Py>(e.as_ref(), seen),
                DataFusionError::ParquetError(e) => Self::FormatParquet(e.to_string()),
                DataFusionError::ObjectStore(e) => Self::Io(e.to_string()),
                DataFusionError::IoError(e) => Self::Io(e.to_string()),
                DataFusionError::NotImplemented(x) => Self::NotImplemented(x.clone()),
                DataFusionError::Internal(x) => Self::Internal(x.clone()),
                DataFusionError::Plan(x) => Self::Plan(x.clone()),
                DataFusionError::Configuration(x) => Self::Configuration(x.clone()),
                DataFusionError::SchemaError(e, _) => Self::Schema(e.to_string()),
                DataFusionError::Execution(x) => Self::Execution(x.clone()),
                DataFusionError::ExecutionJoin(e) => Self::Execution(e.to_string()),
                DataFusionError::ResourcesExhausted(x) => Self::Execution(x.clone()),
                DataFusionError::External(e) => Self::build::<Py>(e.as_ref(), seen),
                DataFusionError::Context(_, e) => Self::build::<Py>(e.as_ref(), seen),
                DataFusionError::Substrait(x) => Self::Unknown(x.clone()),
                DataFusionError::Diagnostic(_, e) => Self::build::<Py>(e.as_ref(), seen),
                DataFusionError::Collection(errors) => {
                    let causes = errors
                        .iter()
                        .map(|e| Self::build::<Py>(e, seen))
                        .collect::<Vec<_>>();
                    causes
                        .iter()
                        .find(|cause| matches!(cause, Self::CommitStateUnknown(_)))
                        .or_else(|| causes.iter().find(|cause| !cause.is_retryable()))
                        .or_else(|| causes.first())
                        .cloned()
                        .unwrap_or_else(|| Self::Unknown("empty error collection".to_string()))
                }
                DataFusionError::Shared(e) => Self::build::<Py>(e.as_ref(), seen),
                DataFusionError::Ffi(x) => Self::Unknown(x.clone()),
            };
        }

        if let Some(error) = error.downcast_ref::<ReadPathError>() {
            return Self::ReadPath(error.clone());
        }

        if let Some(e) = error.downcast_ref::<object_store::Error>() {
            return Self::Io(e.to_string());
        }

        if let Some(cause) = Py::extract(error) {
            return Self::Python(cause);
        }

        if let Some(e) = error.downcast_ref::<StreamAbortedError>() {
            return match &e.0 {
                Some(RemoteError {
                    cause: Self::StreamAborted(inner),
                }) => Self::StreamAborted(inner.clone()),
                Some(RemoteError { cause }) => Self::StreamAborted(Some(Box::new(cause.clone()))),
                None => Self::StreamAborted(None),
            };
        }

        if let Some(e) = error.downcast_ref::<RemoteError>() {
            return e.cause.clone();
        }

        if let Some(e) = error.downcast_ref::<CommitStateUnknownError>() {
            return Self::CommitStateUnknown(e.to_string());
        }

        if let Some(e) = error.downcast_ref::<CommitRequiresReplanningError>() {
            return Self::CommitRequiresReplanning(e.to_string());
        }

        if let Some(e) = error.downcast_ref::<MissingLakeTableLocationError>() {
            return Self::Plan(e.0.clone());
        }

        if let Some(e) = error.downcast_ref::<NonRetryableError>() {
            let inner = Self::build::<Py>(e.0.as_ref(), seen);
            return match inner {
                Self::CommitStateUnknown(_)
                | Self::CommitRequiresReplanning(_)
                | Self::NonRetryable(_) => inner,
                other => Self::NonRetryable(Box::new(other)),
            };
        }

        if let Some(e) = error.source() {
            Self::build::<Py>(e, seen)
        } else {
            Self::Unknown(error.to_string())
        }
    }

    /// Recursively traverse the error source and determine the best error cause
    /// from the innermost error.
    pub fn new<Py: PythonErrorCauseExtractor>(error: &(dyn std::error::Error + 'static)) -> Self {
        Self::build::<Py>(error, &mut HashSet::new())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::error::Error;
    use std::io;

    use super::*;

    struct NoPythonError;

    impl PythonErrorCauseExtractor for NoPythonError {
        fn extract(_: &(dyn std::error::Error + 'static)) -> Option<PythonErrorCause> {
            None
        }
    }

    #[test]
    fn replanning_cause_survives_wrappers_and_serialization() {
        fn rejection() -> DataFusionError {
            DataFusionError::External(Box::new(CommitRequiresReplanningError(
                "prepared output is stale".into(),
            )))
        }
        for error in [
            rejection(),
            DataFusionError::Context("commit failed".into(), Box::new(rejection())),
            DataFusionError::Shared(std::sync::Arc::new(rejection())),
            DataFusionError::ArrowError(
                Box::new(ArrowError::ExternalError(Box::new(rejection()))),
                None,
            ),
            DataFusionError::Collection(vec![
                DataFusionError::Execution("worker disconnected".into()),
                rejection(),
            ]),
        ] {
            let cause = CommonErrorCause::new::<NoPythonError>(&error);
            assert!(!cause.is_retryable());
            let json = serde_json::to_value(&cause).unwrap();
            assert_eq!(
                json,
                serde_json::json!({
                    "commitRequiresReplanning": "commit requires replanning: prepared output is stale"
                })
            );
            let remote = DataFusionError::External(Box::new(RemoteError {
                cause: serde_json::from_value(json).unwrap(),
            }));
            assert!(matches!(CommonErrorCause::new::<NoPythonError>(&remote),
                CommonErrorCause::CommitRequiresReplanning(message)
                    if message == "commit requires replanning: prepared output is stale"));
        }
        assert!(
            CommonErrorCause::new::<NoPythonError>(&DataFusionError::Execution(
                "worker disconnected".into()
            ))
            .is_retryable()
        );
    }

    #[test]
    fn unknown_commit_takes_precedence_over_definite_rejection() {
        let error = DataFusionError::Collection(vec![
            DataFusionError::External(Box::new(CommitRequiresReplanningError(
                "stale output".into(),
            ))),
            DataFusionError::External(Box::new(CommitStateUnknownError::from(
                "response lost".to_string(),
            ))),
        ]);
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&error),
            CommonErrorCause::CommitStateUnknown(_)
        ));
    }

    #[test]
    fn commit_state_unknown_without_source_preserves_behavior() {
        let error = CommitStateUnknownError::from("catalog commit may have succeeded".to_string());
        let expected = "commit state unknown: catalog commit may have succeeded";
        assert_eq!(error.to_string(), expected);
        assert!(error.source().is_none());
        let cause =
            CommonErrorCause::new::<NoPythonError>(&DataFusionError::External(Box::new(error)));
        assert!(
            matches!(&cause, CommonErrorCause::CommitStateUnknown(message) if message == expected)
        );
        assert!(!cause.is_retryable());
    }

    #[test]
    fn commit_state_unknown_with_source_preserves_typed_cause() {
        let error = CommitStateUnknownError::with_source(
            "commit may have succeeded",
            io::Error::new(io::ErrorKind::PermissionDenied, "verification denied"),
        );
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(source.to_string(), "verification denied");
        let expected = "commit state unknown: commit may have succeeded: verification denied";
        assert_eq!(error.to_string(), expected);
        let cause =
            CommonErrorCause::new::<NoPythonError>(&DataFusionError::External(Box::new(error)));
        assert!(
            matches!(&cause, CommonErrorCause::CommitStateUnknown(message) if message == expected)
        );
        assert!(!cause.is_retryable());
    }

    #[test]
    fn extracts_panic_messages() {
        let literal: Box<dyn std::any::Any + Send> = Box::new("literal panic");
        let owned: Box<dyn std::any::Any + Send> = Box::new("owned panic".to_string());
        let non_str: Box<dyn std::any::Any + Send> = Box::new(42);
        assert_eq!(panic_payload_str(literal.as_ref()), Some("literal panic"));
        assert_eq!(panic_message(literal.as_ref()), "literal panic");
        assert_eq!(panic_payload_str(owned.as_ref()), Some("owned panic"));
        assert_eq!(panic_message(owned.as_ref()), "owned panic");
        assert_eq!(panic_payload_str(non_str.as_ref()), None);
        assert_eq!(panic_message(non_str.as_ref()), "unknown panic");
    }

    #[test]
    fn non_retryable_wrapper_preserves_inner_cause_and_prevents_retry() {
        let io_err = NonRetryableError::wrap(DataFusionError::IoError(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "permission denied",
        )));
        let cause = CommonErrorCause::new::<NoPythonError>(&io_err);
        assert!(!cause.is_retryable());
        assert_eq!(cause.to_string(), "permission denied");
        assert!(matches!(
            cause,
            CommonErrorCause::NonRetryable(inner)
                if matches!(*inner, CommonErrorCause::Io(ref m) if m == "permission denied")
        ));

        let unknown = NonRetryableError::wrap(DataFusionError::External(Box::new(
            CommitStateUnknownError::from("may have published".to_string()),
        )));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&unknown),
            CommonErrorCause::CommitStateUnknown(_)
        ));
    }

    #[test]
    fn stream_aborted_delegates_retryability() {
        let retryable = CommonErrorCause::StreamAborted(None);
        assert!(retryable.is_retryable());
        assert_eq!(retryable.to_string(), "task stream aborted");

        let with_io = CommonErrorCause::StreamAborted(Some(Box::new(CommonErrorCause::Io(
            "disk full".into(),
        ))));
        assert!(with_io.is_retryable());
        assert_eq!(with_io.to_string(), "task stream aborted: disk full");

        let non_retryable =
            CommonErrorCause::StreamAborted(Some(Box::new(CommonErrorCause::NonRetryable(
                Box::new(CommonErrorCause::Execution("permanent".into())),
            ))));
        assert!(!non_retryable.is_retryable());
    }

    #[test]
    fn stream_aborted_error_preserves_stream_aborted_cause_through_wrappers() {
        let bare = DataFusionError::External(Box::new(StreamAbortedError(None)));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&bare),
            CommonErrorCause::StreamAborted(None)
        ));

        let with_cause =
            DataFusionError::External(Box::new(StreamAbortedError(Some(RemoteError {
                cause: CommonErrorCause::Execution("upstream failed".into()),
            }))));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&with_cause),
            CommonErrorCause::StreamAborted(Some(inner))
                if matches!(inner.as_ref(), CommonErrorCause::Execution(msg) if msg == "upstream failed")
        ));
    }

    #[test]
    fn object_store_error_downcasts_preserving_outer_message_and_source_chain() {
        #[derive(Debug, Error)]
        #[error("outer context ({0})")]
        struct WrappedSource(#[source] io::Error);

        let wrapped = WrappedSource(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "inner denied",
        ));
        assert!(wrapped.source().is_some());

        let os_err = object_store::Error::Generic {
            store: "S3",
            source: Box::new(wrapped),
        };
        let expected = os_err.to_string();
        assert!(expected.contains("outer context"));
        assert!(expected.contains("inner denied"));

        let df_external = DataFusionError::External(Box::new(os_err));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&df_external),
            CommonErrorCause::Io(ref msg) if msg == &expected
        ));

        let arrow_external = DataFusionError::ArrowError(
            Box::new(ArrowError::ExternalError(Box::new(
                object_store::Error::PermissionDenied {
                    path: "bucket/key".to_string(),
                    source: Box::new(WrappedSource(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "access denied",
                    ))),
                },
            ))),
            None,
        );
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&arrow_external),
            CommonErrorCause::Io(ref msg)
                if msg.contains("outer context") && msg.contains("access denied")
        ));
    }
}
