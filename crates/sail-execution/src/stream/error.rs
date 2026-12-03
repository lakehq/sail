// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use arrow_flight::error::FlightError;
use sail_common_datafusion::error::{
    CommonErrorCause, PythonErrorCause, RemoteError, StreamAbortedError,
};
use sail_python_udf::error::PyErrExtractor;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

pub type TaskStreamResult<T> = Result<T, TaskStreamError>;

/// Maximum serialized JSON byte size for an inline [`CommonErrorCause`] attached to an Arrow Flight
/// `tonic::Status` trailer (`grpc-status-details-bin`).
///
/// Arrow Flight clients cap HTTP/2 header and trailer lists at
/// [`crate::rpc::CLIENT_MAX_HEADER_LIST_SIZE`] (1 MiB), and `grpc-status-details-bin` is
/// base64-encoded inside the trailer frame. Bounding inline Flight error details to 64 KiB stays
/// well below that limit so large task error payloads cannot overflow HTTP/2 headers or tear down
/// the shared Flight connection. When an inline cause exceeds this budget, string fields are
/// truncated while preserving the error variant and head/tail diagnostics (falling back to a bare
/// status if serialization still exceeds the budget), while the driver still receives the full
/// untruncated [`CommonErrorCause`] over the `ReportTaskStatus` gRPC message body.
const MAX_FLIGHT_ERROR_CAUSE_BYTES: usize = 64 * 1024;

/// Per-field UTF-8 byte budget when truncating an oversized [`CommonErrorCause`] for a Flight
/// trailer.
const MAX_FLIGHT_CAUSE_STRING_BYTES: usize = 8 * 1024;

/// Maximum number of trailing Python traceback frames kept when truncating an oversized
/// [`PythonErrorCause`] for a Flight trailer.
const MAX_FLIGHT_TRACEBACK_FRAMES: usize = 32;

/// Maximum nesting depth for recursive [`CommonErrorCause`] wrappers when bounding for Flight.
const MAX_FLIGHT_CAUSE_DEPTH: usize = 4;

/// Maximum UTF-8 byte length for a fallback `tonic::Status` message when a non-abort
/// [`CommonErrorCause`] still exceeds [`MAX_FLIGHT_ERROR_CAUSE_BYTES`] after bounding.
const MAX_FLIGHT_STATUS_MESSAGE_BYTES: usize = 4 * 1024;

const TRUNCATED_MARKER: &str = "\n[truncated]\n";

fn truncate_str(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let keep = max_bytes.saturating_sub(TRUNCATED_MARKER.len());
    let head = s.floor_char_boundary(keep / 2);
    let tail = s.ceil_char_boundary(s.len().saturating_sub(keep - keep / 2));
    format!("{}{TRUNCATED_MARKER}{}", &s[..head], &s[tail..])
}

fn bound_cause_for_flight(cause: &CommonErrorCause, depth: usize) -> CommonErrorCause {
    let truncate = |s: &str| truncate_str(s, MAX_FLIGHT_CAUSE_STRING_BYTES);
    match cause {
        CommonErrorCause::Unknown(s) => CommonErrorCause::Unknown(truncate(s)),
        CommonErrorCause::Internal(s) => CommonErrorCause::Internal(truncate(s)),
        CommonErrorCause::NotImplemented(s) => CommonErrorCause::NotImplemented(truncate(s)),
        CommonErrorCause::InvalidArgument(s) => CommonErrorCause::InvalidArgument(truncate(s)),
        CommonErrorCause::Io(s) => CommonErrorCause::Io(truncate(s)),
        CommonErrorCause::Python(py) => {
            let traceback = py.traceback.as_ref().map(|frames| {
                let start = frames.len().saturating_sub(MAX_FLIGHT_TRACEBACK_FRAMES);
                let kept = frames.len().clamp(1, MAX_FLIGHT_TRACEBACK_FRAMES);
                let per_frame = (MAX_FLIGHT_CAUSE_STRING_BYTES / kept).max(256);
                frames[start..]
                    .iter()
                    .map(|frame| truncate_str(frame, per_frame))
                    .collect()
            });
            CommonErrorCause::Python(PythonErrorCause {
                summary: truncate(&py.summary),
                traceback,
            })
        }
        CommonErrorCause::ArrowCast(s) => CommonErrorCause::ArrowCast(truncate(s)),
        CommonErrorCause::ArrowMemory(s) => CommonErrorCause::ArrowMemory(truncate(s)),
        CommonErrorCause::ArrowParse(s) => CommonErrorCause::ArrowParse(truncate(s)),
        CommonErrorCause::ArrowCompute(s) => CommonErrorCause::ArrowCompute(truncate(s)),
        CommonErrorCause::ArrowIpc(s) => CommonErrorCause::ArrowIpc(truncate(s)),
        CommonErrorCause::ArrowCDataInterface(s) => {
            CommonErrorCause::ArrowCDataInterface(truncate(s))
        }
        CommonErrorCause::ArrowDivideByZero(s) => CommonErrorCause::ArrowDivideByZero(truncate(s)),
        CommonErrorCause::ArrowArithmeticOverflow(s) => {
            CommonErrorCause::ArrowArithmeticOverflow(truncate(s))
        }
        CommonErrorCause::ArrowDictionaryKeyOverflow(s) => {
            CommonErrorCause::ArrowDictionaryKeyOverflow(truncate(s))
        }
        CommonErrorCause::ArrowRunEndIndexOverflow(s) => {
            CommonErrorCause::ArrowRunEndIndexOverflow(truncate(s))
        }
        CommonErrorCause::ArrowOffsetOverflow(s) => {
            CommonErrorCause::ArrowOffsetOverflow(truncate(s))
        }
        CommonErrorCause::FormatCsv(s) => CommonErrorCause::FormatCsv(truncate(s)),
        CommonErrorCause::FormatJson(s) => CommonErrorCause::FormatJson(truncate(s)),
        CommonErrorCause::FormatParquet(s) => CommonErrorCause::FormatParquet(truncate(s)),
        CommonErrorCause::FormatAvro(s) => CommonErrorCause::FormatAvro(truncate(s)),
        CommonErrorCause::Plan(s) => CommonErrorCause::Plan(truncate(s)),
        CommonErrorCause::Schema(s) => CommonErrorCause::Schema(truncate(s)),
        CommonErrorCause::Configuration(s) => CommonErrorCause::Configuration(truncate(s)),
        CommonErrorCause::Execution(s) => CommonErrorCause::Execution(truncate(s)),
        CommonErrorCause::DeltaTable(s) => CommonErrorCause::DeltaTable(truncate(s)),
        CommonErrorCause::CommitStateUnknown(s) => {
            CommonErrorCause::CommitStateUnknown(truncate(s))
        }
        CommonErrorCause::CommitRequiresReplanning(s) => {
            CommonErrorCause::CommitRequiresReplanning(truncate(s))
        }
        CommonErrorCause::StreamAborted(inner) => CommonErrorCause::StreamAborted(
            inner
                .as_deref()
                .filter(|_| depth < MAX_FLIGHT_CAUSE_DEPTH)
                .map(|c| Box::new(bound_cause_for_flight(c, depth + 1))),
        ),
        CommonErrorCause::NonRetryable(inner) => {
            let bounded = if depth < MAX_FLIGHT_CAUSE_DEPTH {
                bound_cause_for_flight(inner, depth + 1)
            } else {
                CommonErrorCause::Internal(truncate(&inner.to_string()))
            };
            CommonErrorCause::NonRetryable(Box::new(bounded))
        }
    }
}

fn serialize_flight_cause(cause: &CommonErrorCause) -> Option<String> {
    if let Ok(json) = serde_json::to_string(cause)
        && json.len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES
    {
        return Some(json);
    }
    let bounded = bound_cause_for_flight(cause, 0);
    serde_json::to_string(&bounded)
        .ok()
        .filter(|json| json.len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES)
}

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
            if let Some(remote) = remote
                && let Some(cause) = serialize_flight_cause(&remote.cause)
            {
                let mut metadata = HashMap::new();
                metadata.insert("cause".into(), cause);
                let mut details = ErrorDetails::new();
                details.set_error_info("task stream aborted", "sail", metadata);
                return Status::with_error_details(Code::Aborted, "task stream aborted", details);
            }
            return Status::aborted("task stream aborted");
        }

        let cause = CommonErrorCause::from(error);
        if let Some(serialized) = serialize_flight_cause(&cause) {
            let mut metadata = HashMap::new();
            metadata.insert("cause".into(), serialized);
            let mut details = ErrorDetails::new();
            details.set_error_info("task stream", "sail", metadata);
            return Status::with_error_details(Code::Internal, "task stream error", details);
        }

        Status::internal(truncate_str(
            &cause.to_string(),
            MAX_FLIGHT_STATUS_MESSAGE_BYTES,
        ))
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

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn aborted_status_round_trips_none_and_causes_up_to_limit() -> TestResult {
        let status = Status::from(TaskStreamError::aborted(None));
        assert_eq!(status.code(), Code::Aborted);
        assert_eq!(status.message(), "task stream aborted");
        assert!(status.details().is_empty());
        assert!(matches!(
            TaskStreamError::from(status),
            TaskStreamError::Aborted(StreamAbortedError(None))
        ));

        let overhead = serde_json::to_string(&CommonErrorCause::Unknown(String::new()))?.len();
        let exact_payload = "x".repeat(MAX_FLIGHT_ERROR_CAUSE_BYTES - overhead);
        let exact_cause = CommonErrorCause::Unknown(exact_payload.clone());
        assert_eq!(
            serde_json::to_string(&exact_cause)?.len(),
            MAX_FLIGHT_ERROR_CAUSE_BYTES
        );
        let status = Status::from(TaskStreamError::aborted(Some(RemoteError {
            cause: exact_cause,
        })));
        assert_eq!(status.code(), Code::Aborted);
        assert_eq!(status.message(), "task stream aborted");
        assert!(!status.details().is_empty());
        match TaskStreamError::from(status) {
            TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
                cause: CommonErrorCause::Unknown(msg),
            }))) => assert_eq!(msg, exact_payload),
            other => return Err(format!("unexpected decoded error: {other:?}").into()),
        }

        Ok(())
    }

    #[test]
    fn aborted_status_bounds_oversized_cause_and_falls_back_when_still_over_budget() -> TestResult {
        let overhead = serde_json::to_string(&CommonErrorCause::Unknown(String::new()))?.len();
        let just_over =
            CommonErrorCause::Unknown("x".repeat(MAX_FLIGHT_ERROR_CAUSE_BYTES - overhead + 1));
        assert_eq!(
            serde_json::to_string(&just_over)?.len(),
            MAX_FLIGHT_ERROR_CAUSE_BYTES + 1
        );
        let status = Status::from(TaskStreamError::aborted(Some(RemoteError {
            cause: just_over,
        })));
        assert_eq!(status.code(), Code::Aborted);
        assert!(status.details().len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES + 256);
        match TaskStreamError::from(status) {
            TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
                cause: CommonErrorCause::Unknown(msg),
            }))) => {
                assert!(msg.contains(TRUNCATED_MARKER));
                assert!(msg.len() <= MAX_FLIGHT_CAUSE_STRING_BYTES);
            }
            other => return Err(format!("unexpected decoded error: {other:?}").into()),
        }

        let huge_python = CommonErrorCause::Python(PythonErrorCause {
            summary: format!("ValueError: HEAD_{}_TAIL", "A".repeat(1_200_000)),
            traceback: Some(vec![
                "Traceback (most recent call last):\n".to_string(),
                format!("ValueError: HEAD_{}_TAIL\n", "B".repeat(1_200_000)),
            ]),
        });
        let status = Status::from(TaskStreamError::aborted(Some(RemoteError {
            cause: huge_python,
        })));
        assert_eq!(status.code(), Code::Aborted);
        assert!(status.details().len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES + 256);
        match TaskStreamError::from(status) {
            TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
                cause: CommonErrorCause::Python(PythonErrorCause { summary, traceback }),
            }))) => {
                assert!(summary.starts_with("ValueError: HEAD_"));
                assert!(summary.ends_with("_TAIL"));
                assert!(summary.contains(TRUNCATED_MARKER));
                assert!(summary.len() <= MAX_FLIGHT_CAUSE_STRING_BYTES);
                let frames = traceback.ok_or("missing bounded traceback")?;
                assert_eq!(frames.len(), 2);
                assert!(frames[1].contains(TRUNCATED_MARKER));
            }
            other => return Err(format!("unexpected decoded error: {other:?}").into()),
        }

        // Control characters expand 6x in JSON (`\u0000`), so even after per-field truncation
        // both fields together exceed 64 KiB and must drop cleanly to `Aborted(None)`.
        let pathological = CommonErrorCause::Python(PythonErrorCause {
            summary: "\0".repeat(100_000),
            traceback: Some(vec!["\0".repeat(100_000)]),
        });
        let status = Status::from(TaskStreamError::aborted(Some(RemoteError {
            cause: pathological,
        })));
        assert_eq!(status.code(), Code::Aborted);
        assert_eq!(status.message(), "task stream aborted");
        assert!(status.details().is_empty());
        assert!(matches!(
            TaskStreamError::from(status),
            TaskStreamError::Aborted(StreamAbortedError(None))
        ));

        Ok(())
    }

    #[test]
    fn internal_status_preserves_small_cause_and_bounds_oversized_cause() -> TestResult {
        let small = Status::from(TaskStreamError::Unknown("short stream failure".to_string()));
        assert_eq!(small.code(), Code::Internal);
        assert!(!small.details().is_empty());
        assert!(matches!(
            CommonErrorCause::from(TaskStreamError::from(small)),
            CommonErrorCause::Unknown(msg) if msg == "short stream failure"
        ));

        let huge_ascii = Status::from(TaskStreamError::Unknown(format!(
            "PREFIX_{}_SUFFIX",
            "E".repeat(1_200_000)
        )));
        assert_eq!(huge_ascii.code(), Code::Internal);
        assert!(huge_ascii.details().len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES + 256);
        match CommonErrorCause::from(TaskStreamError::from(huge_ascii)) {
            CommonErrorCause::Unknown(msg) => {
                assert!(msg.starts_with("PREFIX_"));
                assert!(msg.ends_with("_SUFFIX"));
                assert!(msg.contains(TRUNCATED_MARKER));
                assert!(msg.len() <= MAX_FLIGHT_CAUSE_STRING_BYTES);
            }
            other => return Err(format!("unexpected decoded cause: {other:?}").into()),
        }

        let huge_utf8 = Status::from(TaskStreamError::Unknown("é".repeat(100_000)));
        assert_eq!(huge_utf8.code(), Code::Internal);
        assert!(huge_utf8.details().len() <= MAX_FLIGHT_ERROR_CAUSE_BYTES + 256);
        match CommonErrorCause::from(TaskStreamError::from(huge_utf8)) {
            CommonErrorCause::Unknown(msg) => {
                assert!(msg.contains(TRUNCATED_MARKER));
                assert!(msg.len() <= MAX_FLIGHT_CAUSE_STRING_BYTES);
            }
            other => return Err(format!("unexpected decoded cause: {other:?}").into()),
        }

        let pathological = TaskStreamError::from(CommonErrorCause::Python(PythonErrorCause {
            summary: "\0".repeat(100_000),
            traceback: Some(vec!["\0".repeat(100_000)]),
        }));
        let status = Status::from(pathological);
        assert_eq!(status.code(), Code::Internal);
        assert!(status.details().is_empty());
        assert!(status.message().len() <= MAX_FLIGHT_STATUS_MESSAGE_BYTES);

        Ok(())
    }
}
