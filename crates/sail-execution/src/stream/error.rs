// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::Arc;
use std::{fmt, io};

use arrow_flight::error::FlightError;
use sail_common_datafusion::error::{CommonErrorCause, PythonErrorCause, RemoteError};
use sail_python_udf::error::PyErrExtractor;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

/// Maximum serialized JSON size for a [`CommonErrorCause`] propagated across task streams
/// (both Flight `grpc-status-details-bin` headers/trailers and fanned-out local-stream failures).
///
/// Internal Flight clients cap `http2_max_header_list_size` at 1 MiB (`CLIENT_MAX_HEADER_LIST_SIZE`).
/// Bounding the JSON payload to 64 KiB keeps the base64-encoded protobuf `grpc-status-details-bin`
/// header/trailer under ~90 KiB, leaving more than 11x headroom so large errors never close the
/// shared HTTP/2 connection, and prevents in-process failure fan-out from amplifying large errors.
pub(crate) const MAX_STATUS_CAUSE_JSON_BYTES: usize = 64 * 1024;
/// Maximum UTF-8 byte size for a task status message reported from a task runner.
pub(crate) const MAX_STATUS_MESSAGE_BYTES: usize = 4 * 1024;
/// Initial raw-byte truncation budget when a cause exceeds [`MAX_STATUS_CAUSE_JSON_BYTES`].
/// Starting at 3/4 of the JSON limit fits typical ASCII and newline-escaped tracebacks on
/// the first pass while preserving more context than starting at the full limit and halving.
const INITIAL_TRUNCATE_BUDGET: usize = MAX_STATUS_CAUSE_JSON_BYTES * 3 / 4;
const TRUNCATED_MARKER: &str = "\n[truncated]\n";
/// Minimum per-element JSON framing overhead (`"",`) for a traceback frame.
const JSON_FRAME_OVERHEAD: usize = 3;

struct BoundedCounter {
    len: usize,
    limit: usize,
}

impl BoundedCounter {
    fn new(limit: usize) -> Self {
        Self { len: 0, limit }
    }
}

impl io::Write for BoundedCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let next = self.len.saturating_add(buf.len());
        if next > self.limit {
            return Err(io::Error::other("limit exceeded"));
        }
        self.len = next;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BoundedJsonWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedJsonWriter {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
        }
    }

    fn into_string(self) -> Option<String> {
        String::from_utf8(self.buf).ok()
    }
}

impl io::Write for BoundedJsonWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let next = self.buf.len().saturating_add(buf.len());
        if next > self.limit {
            return Err(io::Error::other("limit exceeded"));
        }
        if next > self.buf.capacity() {
            let target = self
                .buf
                .capacity()
                .saturating_mul(2)
                .max(next)
                .max(128)
                .min(self.limit);
            self.buf.reserve_exact(target - self.buf.len());
        }
        self.buf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn raw_cause_exceeds(cause: &CommonErrorCause, limit: usize) -> bool {
    match cause {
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
        | CommonErrorCause::CommitRequiresReplanning(x) => x.len() > limit,
        CommonErrorCause::Python(PythonErrorCause { summary, traceback }) => {
            if summary.len() > limit {
                return true;
            }
            if let Some(frames) = traceback {
                let mut total = summary.len();
                for frame in frames {
                    total = total.saturating_add(frame.len()).saturating_add(2);
                    if total > limit {
                        return true;
                    }
                }
            }
            false
        }
    }
}

fn fits_json_limit(cause: &CommonErrorCause, limit: usize) -> bool {
    if raw_cause_exceeds(cause, limit) {
        return false;
    }
    serde_json::to_writer(BoundedCounter::new(limit), cause).is_ok()
}

fn serialize_if_within_limit(cause: &CommonErrorCause, limit: usize) -> Option<String> {
    if raw_cause_exceeds(cause, limit) {
        return None;
    }
    let mut writer = BoundedJsonWriter::new(limit);
    serde_json::to_writer(&mut writer, cause).ok()?;
    writer.into_string()
}

pub type TaskStreamResult<T> = Result<T, TaskStreamError>;

/// Truncates `text` to at most `max_bytes` UTF-8 bytes, keeping both head and tail context.
fn truncate_head_tail(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    if max_bytes <= TRUNCATED_MARKER.len() {
        let end = text.floor_char_boundary(max_bytes);
        return text[..end].to_string();
    }

    let keep = max_bytes - TRUNCATED_MARKER.len();
    let head_take = keep / 3;
    let tail_take = keep - head_take;

    let head_end = text.floor_char_boundary(head_take);
    let tail_start = text.ceil_char_boundary(text.len().saturating_sub(tail_take));

    format!(
        "{}{TRUNCATED_MARKER}{}",
        &text[..head_end],
        &text[tail_start..]
    )
}

fn truncate_traceback(frames: &[String], budget: usize) -> Vec<String> {
    if frames.is_empty() || budget <= JSON_FRAME_OVERHEAD {
        return Vec::new();
    }

    let mut total_cost = 0usize;
    for frame in frames {
        total_cost = total_cost
            .saturating_add(frame.len())
            .saturating_add(JSON_FRAME_OVERHEAD);
        if total_cost > budget {
            break;
        }
    }
    if total_cost <= budget {
        return frames.to_vec();
    }

    if let [only] = frames {
        return vec![truncate_head_tail(only, budget - JSON_FRAME_OVERHEAD)];
    }

    let marker_cost = TRUNCATED_MARKER.len() + JSON_FRAME_OVERHEAD;
    if budget <= marker_cost {
        return frames
            .last()
            .map(|last| vec![truncate_head_tail(last, budget - JSON_FRAME_OVERHEAD)])
            .unwrap_or_default();
    }

    let content_budget = budget - marker_cost;
    let tail_budget = content_budget - (content_budget / 3);

    let mut tail = Vec::new();
    let mut tail_used = 0usize;
    let mut tail_consumed = 0usize;
    for frame in frames.iter().rev() {
        let frame_cost = frame.len().saturating_add(JSON_FRAME_OVERHEAD);
        if tail_used.saturating_add(frame_cost) > tail_budget {
            break;
        }
        tail.push(frame.clone());
        tail_used += frame_cost;
        tail_consumed += 1;
    }
    if tail.is_empty()
        && tail_budget > JSON_FRAME_OVERHEAD
        && let Some(last) = frames.last()
    {
        let truncated = truncate_head_tail(last, tail_budget - JSON_FRAME_OVERHEAD);
        tail_used = truncated.len().saturating_add(JSON_FRAME_OVERHEAD);
        tail.push(truncated);
        tail_consumed = 1;
    }
    tail.reverse();

    let max_head = frames.len().saturating_sub(tail_consumed);
    let head_budget = content_budget.saturating_sub(tail_used);
    let mut head = Vec::new();
    let mut head_used = 0usize;
    let mut head_consumed = 0usize;
    for frame in frames.iter().take(max_head) {
        let frame_cost = frame.len().saturating_add(JSON_FRAME_OVERHEAD);
        if head_used.saturating_add(frame_cost) > head_budget {
            break;
        }
        head.push(frame.clone());
        head_used += frame_cost;
        head_consumed += 1;
    }
    if head.is_empty()
        && max_head > 0
        && head_budget > JSON_FRAME_OVERHEAD
        && let Some(first) = frames.first()
    {
        head.push(truncate_head_tail(first, head_budget - JSON_FRAME_OVERHEAD));
        head_consumed = 1;
    }

    if head_consumed + tail_consumed < frames.len() {
        head.push(TRUNCATED_MARKER.to_string());
    }
    head.extend(tail);
    head
}

fn truncate_cause(cause: &CommonErrorCause, budget: usize) -> CommonErrorCause {
    let truncate = |text: &str| truncate_head_tail(text, budget);
    match cause {
        CommonErrorCause::Unknown(x) => CommonErrorCause::Unknown(truncate(x)),
        CommonErrorCause::Internal(x) => CommonErrorCause::Internal(truncate(x)),
        CommonErrorCause::NotImplemented(x) => CommonErrorCause::NotImplemented(truncate(x)),
        CommonErrorCause::InvalidArgument(x) => CommonErrorCause::InvalidArgument(truncate(x)),
        CommonErrorCause::Io(x) => CommonErrorCause::Io(truncate(x)),
        CommonErrorCause::Python(PythonErrorCause { summary, traceback }) => {
            let summary_budget = if traceback.is_some() {
                budget / 4
            } else {
                budget
            };
            let summary = truncate_head_tail(summary, summary_budget);
            let traceback = traceback.as_ref().map(|frames| {
                let traceback_budget = budget.saturating_sub(summary.len());
                truncate_traceback(frames, traceback_budget)
            });
            CommonErrorCause::Python(PythonErrorCause { summary, traceback })
        }
        CommonErrorCause::ArrowCast(x) => CommonErrorCause::ArrowCast(truncate(x)),
        CommonErrorCause::ArrowMemory(x) => CommonErrorCause::ArrowMemory(truncate(x)),
        CommonErrorCause::ArrowParse(x) => CommonErrorCause::ArrowParse(truncate(x)),
        CommonErrorCause::ArrowCompute(x) => CommonErrorCause::ArrowCompute(truncate(x)),
        CommonErrorCause::ArrowIpc(x) => CommonErrorCause::ArrowIpc(truncate(x)),
        CommonErrorCause::ArrowCDataInterface(x) => {
            CommonErrorCause::ArrowCDataInterface(truncate(x))
        }
        CommonErrorCause::ArrowDivideByZero(x) => CommonErrorCause::ArrowDivideByZero(truncate(x)),
        CommonErrorCause::ArrowArithmeticOverflow(x) => {
            CommonErrorCause::ArrowArithmeticOverflow(truncate(x))
        }
        CommonErrorCause::ArrowDictionaryKeyOverflow(x) => {
            CommonErrorCause::ArrowDictionaryKeyOverflow(truncate(x))
        }
        CommonErrorCause::ArrowRunEndIndexOverflow(x) => {
            CommonErrorCause::ArrowRunEndIndexOverflow(truncate(x))
        }
        CommonErrorCause::ArrowOffsetOverflow(x) => {
            CommonErrorCause::ArrowOffsetOverflow(truncate(x))
        }
        CommonErrorCause::FormatCsv(x) => CommonErrorCause::FormatCsv(truncate(x)),
        CommonErrorCause::FormatJson(x) => CommonErrorCause::FormatJson(truncate(x)),
        CommonErrorCause::FormatParquet(x) => CommonErrorCause::FormatParquet(truncate(x)),
        CommonErrorCause::FormatAvro(x) => CommonErrorCause::FormatAvro(truncate(x)),
        CommonErrorCause::Plan(x) => CommonErrorCause::Plan(truncate(x)),
        CommonErrorCause::Schema(x) => CommonErrorCause::Schema(truncate(x)),
        CommonErrorCause::Configuration(x) => CommonErrorCause::Configuration(truncate(x)),
        CommonErrorCause::Execution(x) => CommonErrorCause::Execution(truncate(x)),
        CommonErrorCause::DeltaTable(x) => CommonErrorCause::DeltaTable(truncate(x)),
        CommonErrorCause::CommitStateUnknown(x) => {
            CommonErrorCause::CommitStateUnknown(truncate(x))
        }
        CommonErrorCause::CommitRequiresReplanning(x) => {
            CommonErrorCause::CommitRequiresReplanning(truncate(x))
        }
    }
}

#[derive(Debug, Clone)]
pub enum TaskStreamError {
    Unknown(String),
    External(Arc<dyn std::error::Error + Send + Sync + 'static>),
}

impl fmt::Display for TaskStreamError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TaskStreamError::Unknown(x) => write!(f, "{x}"),
            TaskStreamError::External(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for TaskStreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TaskStreamError::Unknown(_) => None,
            TaskStreamError::External(e) => Some(e.as_ref()),
        }
    }
}

impl TaskStreamError {
    pub fn cause_from_status(status: &Status) -> Option<CommonErrorCause> {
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
                return Some(cause);
            }
        }
        None
    }

    pub(crate) fn bound_message(message: String) -> String {
        if message.len() <= MAX_STATUS_MESSAGE_BYTES {
            message
        } else {
            truncate_head_tail(&message, MAX_STATUS_MESSAGE_BYTES)
        }
    }

    pub(crate) fn bound_cause(cause: CommonErrorCause) -> CommonErrorCause {
        if fits_json_limit(&cause, MAX_STATUS_CAUSE_JSON_BYTES) {
            return cause;
        }
        let mut budget = INITIAL_TRUNCATE_BUDGET;
        loop {
            let bounded = truncate_cause(&cause, budget);
            if fits_json_limit(&bounded, MAX_STATUS_CAUSE_JSON_BYTES) || budget == 0 {
                return bounded;
            }
            budget /= 2;
        }
    }

    pub fn status_from_cause(cause: &CommonErrorCause) -> Status {
        let json = serialize_if_within_limit(cause, MAX_STATUS_CAUSE_JSON_BYTES).or_else(|| {
            let mut budget = INITIAL_TRUNCATE_BUDGET;
            loop {
                let bounded = truncate_cause(cause, budget);
                if let Some(json) = serialize_if_within_limit(&bounded, MAX_STATUS_CAUSE_JSON_BYTES)
                {
                    return Some(json);
                }
                if budget == 0 {
                    return None;
                }
                budget /= 2;
            }
        });

        let mut metadata = HashMap::new();
        if let Some(cause) = json {
            metadata.insert("cause".into(), cause);
        }

        let mut details = ErrorDetails::new();
        details.set_error_info("task stream", "sail", metadata);

        Status::with_error_details(Code::Internal, "task stream error", details)
    }
}

impl From<Status> for TaskStreamError {
    fn from(status: Status) -> Self {
        match Self::cause_from_status(&status) {
            Some(cause) => cause.into(),
            None => Self::Unknown(status.message().to_string()),
        }
    }
}

impl From<TaskStreamError> for Status {
    fn from(error: TaskStreamError) -> Self {
        TaskStreamError::status_from_cause(&CommonErrorCause::from(error))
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
        Self::External(Arc::new(RemoteError { cause: value }))
    }
}

impl From<TaskStreamError> for CommonErrorCause {
    fn from(value: TaskStreamError) -> Self {
        match value {
            TaskStreamError::Unknown(x) => CommonErrorCause::Unknown(x),
            TaskStreamError::External(e) => CommonErrorCause::new::<PyErrExtractor>(e.as_ref()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ExecutionError;
    use crate::rpc::CLIENT_MAX_HEADER_LIST_SIZE;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn assert_bounded_and_decode(status: &Status) -> TestResult<CommonErrorCause> {
        let details = status.get_error_details();
        let info = details.error_info().ok_or("missing error info")?;
        let json = info.metadata.get("cause").ok_or("missing cause metadata")?;
        assert!(
            json.len() <= MAX_STATUS_CAUSE_JSON_BYTES,
            "cause json exceeded bound: {} > {MAX_STATUS_CAUSE_JSON_BYTES}",
            json.len(),
        );
        assert!(
            status.details().len() * 4 / 3 < CLIENT_MAX_HEADER_LIST_SIZE as usize,
            "encoded status details exceeded client header limit"
        );
        TaskStreamError::cause_from_status(status)
            .ok_or_else(|| "failed to decode cause from status".into())
    }

    #[test]
    fn small_cause_round_trips_verbatim() -> TestResult {
        let cause = CommonErrorCause::Python(PythonErrorCause {
            summary: "ValueError: bad value".into(),
            traceback: Some(vec![
                "Traceback (most recent call last):\n".into(),
                "ValueError: bad value\n".into(),
            ]),
        });
        let status = TaskStreamError::status_from_cause(&cause);
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(matches!(
            decoded,
            CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: Some(frames),
            }) if summary == "ValueError: bad value"
                && frames
                    == [
                        "Traceback (most recent call last):\n",
                        "ValueError: bad value\n",
                    ]
        ));
        Ok(())
    }

    #[test]
    fn huge_python_causes_are_bounded_and_preserve_head_and_tail() -> TestResult {
        // 1. Huge multibyte UTF-8 summary with no traceback.
        let huge_utf8 = format!("HEAD_🚀\n{}\nTAIL_🎯", "🦀".repeat(300_000));
        let status =
            TaskStreamError::status_from_cause(&CommonErrorCause::Python(PythonErrorCause {
                summary: huge_utf8,
                traceback: None,
            }));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(matches!(
            decoded,
            CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: None,
            }) if summary.starts_with("HEAD_🚀\n")
                && summary.contains(TRUNCATED_MARKER)
                && summary.ends_with("\nTAIL_🎯")
        ));

        // 2. Huge 20,000-frame traceback.
        let mut frames = Vec::with_capacity(20_000);
        frames.push("Traceback (most recent call last):\n".to_string());
        for i in 1..19_999 {
            frames.push(format!("  File \"udf.py\", line {i}, in run\n"));
        }
        frames.push("ValueError: final python failure\n".to_string());
        let status =
            TaskStreamError::status_from_cause(&CommonErrorCause::Python(PythonErrorCause {
                summary: "ValueError: final python failure".into(),
                traceback: Some(frames),
            }));
        let decoded = assert_bounded_and_decode(&status)?;
        let CommonErrorCause::Python(PythonErrorCause {
            summary,
            traceback: Some(decoded_frames),
        }) = decoded
        else {
            return Err("expected Python cause with traceback".into());
        };
        assert_eq!(summary, "ValueError: final python failure");
        assert_eq!(
            decoded_frames.first().map(String::as_str),
            Some("Traceback (most recent call last):\n")
        );
        assert_eq!(
            decoded_frames.last().map(String::as_str),
            Some("ValueError: final python failure\n")
        );
        assert!(decoded_frames.iter().any(|frame| frame == TRUNCATED_MARKER));

        // 3. Single oversized 1 MiB frame.
        let huge_frame = format!("FRAME_HEAD\n{}\nFRAME_TAIL\n", "x".repeat(1024 * 1024));
        let status =
            TaskStreamError::status_from_cause(&CommonErrorCause::Python(PythonErrorCause {
                summary: "RuntimeError".into(),
                traceback: Some(vec![huge_frame]),
            }));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(matches!(
            decoded,
            CommonErrorCause::Python(PythonErrorCause {
                traceback: Some(frames),
                ..
            }) if frames.len() == 1
                && frames[0].starts_with("FRAME_HEAD\n")
                && frames[0].contains(TRUNCATED_MARKER)
                && frames[0].ends_with("\nFRAME_TAIL\n")
        ));

        // 4. Pathological NUL bytes that expand 6x in JSON (`\u0000`).
        let nul_summary = format!("HEAD_NUL:{}:TAIL_NUL", "\0".repeat(1024 * 1024));
        let nul_frame = format!(
            "NUL_FRAME_HEAD:{}:NUL_FRAME_TAIL\n",
            "\0".repeat(1024 * 1024)
        );
        let status =
            TaskStreamError::status_from_cause(&CommonErrorCause::Python(PythonErrorCause {
                summary: nul_summary,
                traceback: Some(vec![nul_frame]),
            }));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(matches!(
            decoded,
            CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: Some(frames),
            }) if summary.starts_with("HEAD_NUL:")
                && summary.contains(TRUNCATED_MARKER)
                && summary.ends_with(":TAIL_NUL")
                && frames.len() == 1
                && frames[0].starts_with("NUL_FRAME_HEAD:")
                && frames[0].contains(TRUNCATED_MARKER)
                && frames[0].ends_with(":NUL_FRAME_TAIL\n")
        ));

        // 5. Many empty frames whose JSON framing alone exceeds the 64 KiB cap.
        let status =
            TaskStreamError::status_from_cause(&CommonErrorCause::Python(PythonErrorCause {
                summary: "empty frames".into(),
                traceback: Some(vec![String::new(); 50_000]),
            }));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(matches!(
            decoded,
            CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: Some(_),
            }) if summary == "empty frames"
        ));

        Ok(())
    }

    #[test]
    fn huge_non_retryable_causes_preserve_variant_and_retryability() -> TestResult {
        let unknown = CommonErrorCause::CommitStateUnknown(format!(
            "HEAD_UNKNOWN:{}:TAIL_UNKNOWN",
            "u".repeat(1024 * 1024)
        ));
        let status = Status::from(ExecutionError::from(RemoteError { cause: unknown }));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(!decoded.is_retryable());
        assert!(matches!(
            decoded,
            CommonErrorCause::CommitStateUnknown(message)
                if message.starts_with("HEAD_UNKNOWN:")
                    && message.contains(TRUNCATED_MARKER)
                    && message.ends_with(":TAIL_UNKNOWN")
        ));

        let replan = CommonErrorCause::CommitRequiresReplanning(format!(
            "HEAD_REPLAN:{}:TAIL_REPLAN",
            "\0".repeat(1024 * 1024)
        ));
        let status = Status::from(TaskStreamError::from(replan));
        let decoded = assert_bounded_and_decode(&status)?;
        assert!(!decoded.is_retryable());
        assert!(matches!(
            decoded,
            CommonErrorCause::CommitRequiresReplanning(message)
                if message.starts_with("HEAD_REPLAN:")
                    && message.contains(TRUNCATED_MARKER)
                    && message.ends_with(":TAIL_REPLAN")
        ));

        Ok(())
    }

    #[test]
    fn bound_cause_preserves_small_causes_and_is_idempotent_on_huge_causes() -> TestResult {
        let small = CommonErrorCause::InvalidArgument("small error".into());
        let expected_small = serde_json::to_string(&small)?;
        let bounded_small = TaskStreamError::bound_cause(small);
        assert_eq!(serde_json::to_string(&bounded_small)?, expected_small);

        let huge = CommonErrorCause::Python(PythonErrorCause {
            summary: format!("HEAD_B:{}:TAIL_B", "x".repeat(512 * 1024)),
            traceback: Some(vec![
                "Traceback (most recent call last):\n".into(),
                format!("  File \"udf.py\", line 1: {}\n", "y".repeat(512 * 1024)),
                "ValueError: boom\n".into(),
            ]),
        });
        let bounded = TaskStreamError::bound_cause(huge);
        let bounded_json = serde_json::to_string(&bounded)?;
        assert!(bounded_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        let bounded_again = TaskStreamError::bound_cause(bounded);
        assert_eq!(serde_json::to_string(&bounded_again)?, bounded_json);
        Ok(())
    }

    #[test]
    fn huge_10mib_nul_cause_bounds_with_status_parity() -> TestResult {
        let cause = CommonErrorCause::Execution(format!(
            "HEAD_10M:{}:TAIL_10M",
            "\0".repeat(10 * 1024 * 1024)
        ));
        let status = TaskStreamError::status_from_cause(&cause);
        let decoded = assert_bounded_and_decode(&status)?;
        let status_json = serde_json::to_string(&decoded)?;

        let bounded = TaskStreamError::bound_cause(cause);
        let bounded_json = serde_json::to_string(&bounded)?;
        assert!(bounded_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert_eq!(bounded_json, status_json);
        assert!(matches!(
            &bounded,
            CommonErrorCause::Execution(message)
                if message.starts_with("HEAD_10M:")
                    && message.contains(TRUNCATED_MARKER)
                    && message.ends_with(":TAIL_10M")
        ));

        let bounded_again = TaskStreamError::bound_cause(bounded);
        assert_eq!(serde_json::to_string(&bounded_again)?, bounded_json);
        Ok(())
    }

    #[test]
    fn raw_under_limit_but_escaped_over_limit_nul_cause_truncates_cleanly() -> TestResult {
        let cause =
            CommonErrorCause::Execution(format!("HEAD_20K:{}:TAIL_20K", "\0".repeat(20 * 1024)));
        assert!(!raw_cause_exceeds(&cause, MAX_STATUS_CAUSE_JSON_BYTES));
        assert!(!fits_json_limit(&cause, MAX_STATUS_CAUSE_JSON_BYTES));

        let status = TaskStreamError::status_from_cause(&cause);
        let decoded = assert_bounded_and_decode(&status)?;
        let status_json = serde_json::to_string(&decoded)?;

        let bounded = TaskStreamError::bound_cause(cause);
        let bounded_json = serde_json::to_string(&bounded)?;
        assert!(bounded_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert_eq!(bounded_json, status_json);
        assert!(matches!(
            bounded,
            CommonErrorCause::Execution(message)
                if message.starts_with("HEAD_20K:")
                    && message.contains(TRUNCATED_MARKER)
                    && message.ends_with(":TAIL_20K")
        ));
        Ok(())
    }

    #[test]
    fn bound_message_preserves_small_and_truncates_huge_utf8_and_nul() {
        let small = "short task failure".to_string();
        assert_eq!(TaskStreamError::bound_message(small.clone()), small);

        let exact = "a".repeat(MAX_STATUS_MESSAGE_BYTES);
        assert_eq!(TaskStreamError::bound_message(exact.clone()), exact);

        let huge_utf8 = format!("HEAD_🚀:{}:TAIL_🎯", "🦀".repeat(50_000));
        let bounded_utf8 = TaskStreamError::bound_message(huge_utf8);
        assert!(bounded_utf8.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(bounded_utf8.starts_with("HEAD_🚀:"));
        assert!(bounded_utf8.contains(TRUNCATED_MARKER));
        assert!(bounded_utf8.ends_with(":TAIL_🎯"));

        let huge_nul = format!("HEAD_NUL:{}:TAIL_NUL", "\0".repeat(1024 * 1024));
        let bounded_nul = TaskStreamError::bound_message(huge_nul);
        assert!(bounded_nul.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(bounded_nul.starts_with("HEAD_NUL:"));
        assert!(bounded_nul.contains(TRUNCATED_MARKER));
        assert!(bounded_nul.ends_with(":TAIL_NUL"));
    }

    #[test]
    fn deep_50k_frame_python_traceback_bounds_with_status_parity() -> TestResult {
        let mut frames = Vec::with_capacity(50_000);
        frames.push("Traceback (most recent call last):\n".to_string());
        for i in 1..49_999 {
            frames.push(format!("  File \"deep.py\", line {i}, in run\n"));
        }
        frames.push("ValueError: deep failure\n".to_string());
        let cause = CommonErrorCause::Python(PythonErrorCause {
            summary: "ValueError: deep failure".into(),
            traceback: Some(frames),
        });

        let status = TaskStreamError::status_from_cause(&cause);
        let decoded = assert_bounded_and_decode(&status)?;
        let status_json = serde_json::to_string(&decoded)?;

        let bounded = TaskStreamError::bound_cause(cause);
        let bounded_json = serde_json::to_string(&bounded)?;
        assert!(bounded_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert_eq!(bounded_json, status_json);

        let CommonErrorCause::Python(PythonErrorCause {
            summary,
            traceback: Some(tb),
        }) = bounded
        else {
            return Err("expected Python cause with traceback".into());
        };
        assert_eq!(summary, "ValueError: deep failure");
        assert_eq!(
            tb.first().map(String::as_str),
            Some("Traceback (most recent call last):\n")
        );
        assert!(tb.iter().any(|frame| frame == TRUNCATED_MARKER));
        assert_eq!(
            tb.last().map(String::as_str),
            Some("ValueError: deep failure\n")
        );
        Ok(())
    }
}
