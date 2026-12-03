// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use arrow_flight::error::FlightError;
use sail_common_datafusion::error::{CommonErrorCause, RemoteError, StreamAbortedError};
use sail_python_udf::error::PyErrExtractor;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

pub type TaskStreamResult<T> = Result<T, TaskStreamError>;

#[derive(Debug, Clone)]
pub enum TaskStreamError {
    Aborted(StreamAbortedError),
    Unknown(String),
    External(Arc<dyn std::error::Error + Send + Sync + 'static>),
}

impl TaskStreamError {
    pub fn aborted(remote: Option<RemoteError>) -> Self {
        Self::Aborted(StreamAbortedError(remote))
    }
}

impl fmt::Display for TaskStreamError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TaskStreamError::Aborted(e) => write!(f, "{e}"),
            TaskStreamError::Unknown(x) => write!(f, "{x}"),
            TaskStreamError::External(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for TaskStreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TaskStreamError::Aborted(e) => Some(e),
            TaskStreamError::Unknown(_) => None,
            TaskStreamError::External(e) => Some(e.as_ref()),
        }
    }
}

impl From<Status> for TaskStreamError {
    fn from(status: Status) -> Self {
        if status.code() == Code::Aborted {
            let details = status.get_error_details();
            if let Some(info) = details.error_info()
                && (info.reason.as_str(), info.domain.as_str()) == ("task stream aborted", "sail")
            {
                let cause = info
                    .metadata
                    .get("cause")
                    .and_then(|raw| serde_json::from_str::<CommonErrorCause>(raw).ok())
                    .map(|cause| RemoteError { cause });
                return Self::aborted(cause);
            }
            return Self::aborted(None);
        }
        if status.code() == Code::Internal {
            let details = status.get_error_details();
            if let Some(info) = details.error_info()
                && let ("task stream", "sail", Some(cause)) = (
                    info.reason.as_str(),
                    info.domain.as_str(),
                    info.metadata.get("cause"),
                )
                && let Ok(cause) = serde_json::from_str::<CommonErrorCause>(cause)
            {
                return cause.into();
            }
        }
        Self::Unknown(status.message().to_string())
    }
}

impl From<TaskStreamError> for Status {
    fn from(error: TaskStreamError) -> Self {
        if let TaskStreamError::Aborted(StreamAbortedError(remote)) = error {
            let mut metadata = HashMap::new();
            if let Some(remote) = remote
                && let Ok(cause) = serde_json::to_string(&remote.cause)
            {
                metadata.insert("cause".into(), cause);
            }
            let mut details = ErrorDetails::new();
            details.set_error_info("task stream aborted", "sail", metadata);
            return Status::with_error_details(Code::Aborted, "task stream aborted", details);
        }

        let mut metadata = HashMap::new();
        if let Ok(cause) = serde_json::to_string(&CommonErrorCause::from(error)) {
            metadata.insert("cause".into(), cause);
        }

        let mut details = ErrorDetails::new();
        details.set_error_info("task stream", "sail", metadata);

        Status::with_error_details(Code::Internal, "task stream error", details)
    }
}

impl From<FlightError> for TaskStreamError {
    fn from(value: FlightError) -> Self {
        match value {
            FlightError::Arrow(e) => Self::External(Arc::new(e)),
            FlightError::Tonic(status) => (*status).into(),
            FlightError::NotYetImplemented(x)
            | FlightError::ProtocolError(x)
            | FlightError::DecodeError(x) => Self::Unknown(x),
            FlightError::ExternalError(e) => Self::External(Arc::from(e)),
        }
    }
}

impl From<CommonErrorCause> for TaskStreamError {
    fn from(value: CommonErrorCause) -> Self {
        match value {
            CommonErrorCause::StreamAborted(cause) => {
                Self::aborted(cause.map(|cause| RemoteError { cause: *cause }))
            }
            other => Self::External(Arc::new(RemoteError { cause: other })),
        }
    }
}

impl From<TaskStreamError> for CommonErrorCause {
    fn from(value: TaskStreamError) -> Self {
        match value {
            TaskStreamError::Aborted(StreamAbortedError(remote)) => match remote {
                Some(RemoteError {
                    cause: CommonErrorCause::StreamAborted(inner),
                }) => CommonErrorCause::StreamAborted(inner),
                Some(RemoteError { cause }) => {
                    CommonErrorCause::StreamAborted(Some(Box::new(cause)))
                }
                None => CommonErrorCause::StreamAborted(None),
            },
            TaskStreamError::Unknown(x) => CommonErrorCause::Unknown(x),
            TaskStreamError::External(e) => CommonErrorCause::new::<PyErrExtractor>(e.as_ref()),
        }
    }
}
