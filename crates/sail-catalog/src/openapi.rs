// SPDX-License-Identifier: Apache-2.0

//! Shared OpenAPI client runtime types, URL/error sanitization, and credential redaction.

use std::sync::LazyLock;

use base64::Engine;
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use regex::Regex;
use reqwest::header::HeaderMap;
use serde_json::Value;
use url::Url;

/// Placeholder emitted in place of redacted credentials and sensitive values.
pub const REDACTED: &str = "[REDACTED]";

/// Fixed message returned when an HTTP 2xx response body cannot be decoded.
pub const INVALID_RESPONSE_BODY_MESSAGE: &str = "invalid response body";

/// The maximum length of an error response body that is read.
pub const MAX_ERROR_BODY_LENGTH: usize = 1024 * 1024;

/// The maximum length of the sanitized error message kept for display.
///
/// Bounded to 1 KiB because worst-case 100% multi-byte non-ASCII UTF-8 expands ~3x via
/// percent-encoding in `grpc-message` plus ~1.33x via base64 in `grpc-status-details-bin`
/// (~4.33x total), so `1024` bytes stays safely under HTTP/2's 8 KiB
/// `SETTINGS_MAX_HEADER_LIST_SIZE` across both local and cluster Spark Connect responses.
pub const MAX_ERROR_MESSAGE_BODY_LENGTH: usize = 1024;

/// Minimum byte length of a standalone secret eligible for scrubbing, so short
/// tokens do not corrupt unrelated error fields.
const MIN_SCRUB_SECRET_LENGTH: usize = 4;

/// Maximum byte length of an allowlisted error token on signed requests.
const MAX_ALLOWLISTED_ERROR_TOKEN_LEN: usize = 128;

/// Response headers safe to retain on [`ErrorResponse`].
const SAFE_ERROR_RESPONSE_HEADERS: &[&str] = &[
    "retry-after",
    "content-type",
    "x-request-id",
    "x-amzn-requestid",
    "x-amzn-errortype",
    "x-ms-request-id",
    "x-correlation-id",
];

/// Outbound request header names always treated as sensitive.
const SENSITIVE_REQUEST_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "x-amz-security-token",
    "original-authorization",
    "original-x-amz-security-token",
    "x-api-key",
    "x-identity-header",
];

/// Auth-header names whose values follow `<scheme> <credentials>` syntax.
const AUTH_SCHEME_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "original-authorization",
];

/// Allowlisted secret key-value parameter names inside `Authorization` headers.
/// Non-secret parameters (`SignedHeaders`, `Algorithm`, `qop`, `nc`, `realm`) are intentionally excluded.
const SECRET_AUTH_PARAMS: &[&str] = &[
    "credential",
    "signature",
    "response",
    "nonce",
    "opaque",
    "token",
    "sig",
    "key",
];

/// Pattern matching sensitive SAS / presigned / credential query parameter prefixes,
/// including XML/HTML `&amp;` and JSON `\u0026`/`\u003f`/`\u003d` escapes.
static SENSITIVE_QUERY_PREFIX_RE: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:[?&]|&amp;|\\u0026|\\u003f)(?:sig|signature|x-amz-signature|x-amz-security-token|x-amz-credential|x-goog-signature|x-goog-credential|awsaccesskeyid|googleaccessid|access_token|access-token|refresh_token|refresh-token|id_token|id-token|session_token|session-token|security_token|security-token|sas_token|sas-token|sastoken|client_secret|client-secret|api_key|api-key|apikey|x-api-key|auth_token|auth-token|token)(?:=|\\u003d)"#,
    )
    .ok()
});

/// Request signer hook for OpenAPI clients (e.g., AWS SigV4).
pub trait RequestSigner: std::fmt::Debug + Send + Sync {
    fn sign(
        &self,
        request: &mut reqwest::Request,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Successful HTTP response returned by generated OpenAPI client methods.
#[derive(Debug)]
pub struct Response<T> {
    pub inner: T,
    pub status: reqwest::StatusCode,
    pub headers: HeaderMap,
}

/// Sanitized HTTP error response returned inside [`ApiError`].
pub struct ErrorResponse<T> {
    pub inner: T,
    pub status: reqwest::StatusCode,
    /// Safe allowlisted response headers only (e.g. `Retry-After`, `Content-Type`).
    pub headers: HeaderMap,
    /// Scrubbed response body text, or `"invalid response body"` for undecodable 2xx responses.
    /// Always empty for signed requests.
    pub body: String,
    /// Scrubbed (or fail-closed allowlisted for signed requests) structured error type extracted
    /// from `object["error"]["type"]` or top-level `object["type"]`.
    pub error_type: Option<String>,
    /// Sanitized, credential-scrubbed, length-bounded error message for display.
    /// Always `None` for signed requests and unstructured non-JSON error responses.
    pub message: Option<String>,
    /// Omit server details from Display and Debug while keeping them for classification.
    pub suppress_details: bool,
}

impl<T> std::fmt::Debug for ErrorResponse<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("ErrorResponse");
        debug.field("status", &self.status);
        if !self.suppress_details {
            debug
                .field("error_type", &self.error_type)
                .field("message", &self.message)
                .field("body_len", &self.body.len());
        }
        debug.finish_non_exhaustive()
    }
}

impl<T> ErrorResponse<T> {
    /// Returns the sanitized error message suffix to show in `Display`.
    fn body_suffix(&self) -> String {
        match self.message.as_deref().map(str::trim) {
            Some(text) if !self.suppress_details && !text.is_empty() => format!(": {text}"),
            _ => String::new(),
        }
    }
}

/// Unified OpenAPI client error type shared across all generated clients.
#[derive(Debug, thiserror::Error)]
pub enum ApiError<E> {
    #[error("request signing error: {0}")]
    Sign(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("request error: {0}")]
    Request(#[source] reqwest::Error),
    #[error("response error: status code {}{}", .0.status, .0.body_suffix())]
    Response(Box<ErrorResponse<E>>),
    #[error("unknown error: status code {}{}", .0.status, .0.body_suffix())]
    Unknown(Box<ErrorResponse<()>>),
}

impl<E> From<reqwest::Error> for ApiError<E> {
    fn from(error: reqwest::Error) -> Self {
        Self::Request(sanitize_reqwest_error(error))
    }
}

impl<E> ApiError<E> {
    /// Returns the HTTP status code associated with this error, if any.
    pub fn status(&self) -> Option<reqwest::StatusCode> {
        match self {
            Self::Sign(_) => None,
            Self::Request(error) => error.status(),
            Self::Response(response) => Some(response.status),
            Self::Unknown(response) => Some(response.status),
        }
    }

    /// Returns the allowlisted response headers of an error response.
    pub fn headers(&self) -> Option<&HeaderMap> {
        match self {
            Self::Response(response) => Some(&response.headers),
            Self::Unknown(response) => Some(&response.headers),
            Self::Sign(_) | Self::Request(_) => None,
        }
    }

    /// Returns the scrubbed response body text of an error response.
    pub fn body(&self) -> Option<&str> {
        match self {
            Self::Response(response) => Some(response.body.as_str()),
            Self::Unknown(response) => Some(response.body.as_str()),
            Self::Sign(_) | Self::Request(_) => None,
        }
    }

    /// Returns the scrubbed structured error type (`object["error"]["type"]` or top-level
    /// `object["type"]`) of an error response, if available.
    pub fn error_type(&self) -> Option<&str> {
        match self {
            Self::Response(response) => response.error_type.as_deref(),
            Self::Unknown(response) => response.error_type.as_deref(),
            Self::Sign(_) | Self::Request(_) => None,
        }
    }

    /// Returns the structured message for classification, even if its display is suppressed.
    /// Use Display when reporting errors to the caller.
    pub fn message(&self) -> Option<&str> {
        match self {
            Self::Response(response) => response.message.as_deref(),
            Self::Unknown(response) => response.message.as_deref(),
            Self::Sign(_) | Self::Request(_) => None,
        }
    }
}

/// Extracted outbound secret candidate for response-body scrubbing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SensitiveSecret {
    scheme: Option<String>,
    payload: String,
    require_scheme: bool,
}

impl SensitiveSecret {
    /// Creates a standalone secret candidate if it meets the minimum length threshold.
    pub fn standalone(payload: impl Into<String>) -> Option<Self> {
        let payload = payload.into();
        if payload.len() < MIN_SCRUB_SECRET_LENGTH {
            return None;
        }
        Some(Self {
            scheme: None,
            payload,
            require_scheme: false,
        })
    }

    /// Creates a scheme-qualified secret candidate (e.g. `Bearer <token>`).
    pub fn with_scheme(scheme: impl Into<String>, payload: impl Into<String>) -> Option<Self> {
        let scheme = scheme.into();
        let payload = payload.into();
        if scheme.is_empty() || payload.is_empty() {
            return None;
        }
        let require_scheme = payload.len() < MIN_SCRUB_SECRET_LENGTH;
        Some(Self {
            scheme: Some(scheme),
            payload,
            require_scheme,
        })
    }
}

/// Prepared, sanitized error payload produced before deserializing typed error models.
#[derive(Debug)]
pub struct PreparedErrorResponse {
    pub body: String,
    pub error_type: Option<String>,
    pub message: Option<String>,
    pub sanitized_json: Option<Value>,
}

/// Percent-encodes all non-alphanumeric bytes in `value`.
pub fn eager_percent_encode(value: impl AsRef<str>) -> String {
    utf8_percent_encode(value.as_ref(), NON_ALPHANUMERIC).to_string()
}

/// Sanitizes a [`reqwest::Error`] in place by clearing URL username, password, query, and
/// fragment. Falls back to `.without_url()` if `set_username("")` or `set_password(None)`
/// returns `Err(())`, so `Display`, `Debug`, `.url()`, and `Error::source()` never leak secrets.
pub fn sanitize_reqwest_error(mut err: reqwest::Error) -> reqwest::Error {
    let strip_url = match err.url_mut() {
        Some(url) => {
            let username_ok = url.set_username("").is_ok();
            let password_ok = url.set_password(None).is_ok();
            url.set_query(None);
            url.set_fragment(None);
            !(username_ok
                && password_ok
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none())
        }
        None => false,
    };
    if strip_url { err.without_url() } else { err }
}

/// Sanitizes a URL string for diagnostic / `Debug` output by stripping userinfo, query, and
/// fragment. Fails closed to `"[REDACTED]"` if credentials or query parameters cannot be safely
/// removed.
pub fn sanitize_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(mut url) = Url::parse(trimmed) {
        let username_ok = url.set_username("").is_ok();
        let password_ok = url.set_password(None).is_ok();
        url.set_query(None);
        url.set_fragment(None);
        if (username_ok && password_ok)
            || (!url.cannot_be_a_base()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none())
        {
            return url.to_string();
        }
        return REDACTED.to_string();
    }
    if trimmed.contains(['@', '?', '#']) {
        REDACTED.to_string()
    } else {
        raw.to_string()
    }
}

/// Retains only safe allowlisted headers from an HTTP error response.
pub fn filter_response_headers(headers: &HeaderMap) -> HeaderMap {
    let mut filtered = HeaderMap::new();
    for (name, value) in headers {
        if SAFE_ERROR_RESPONSE_HEADERS
            .iter()
            .any(|allowed| name.as_str().eq_ignore_ascii_case(allowed))
        {
            filtered.append(name.clone(), value.clone());
        }
    }
    filtered
}

/// Reads the error response body without buffering more than [`MAX_ERROR_BODY_LENGTH`] bytes.
pub async fn read_error_body(mut response: reqwest::Response) -> Vec<u8> {
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY_LENGTH {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let length = chunk
                    .len()
                    .min(MAX_ERROR_BODY_LENGTH.saturating_sub(body.len()));
                if let Some(slice) = chunk.get(..length) {
                    body.extend_from_slice(slice);
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    body
}

/// Collects outbound secrets from a [`reqwest::Request`] (URL userinfo, sensitive query params,
/// and sensitive headers). Call once before signing and extend via [`extend_request_secrets`]
/// after signing so both pre-sign and post-sign secrets are captured.
pub fn collect_request_secrets(request: &reqwest::Request) -> Vec<SensitiveSecret> {
    let mut secrets = Vec::new();
    collect_url_secrets_into(request.url(), &mut secrets);
    collect_header_secrets_into(request.headers(), &mut secrets);
    finalize_secrets(&mut secrets);
    secrets
}

/// Extends an existing secret list with any secrets present on `request` (e.g., added by a
/// [`RequestSigner`]) and normalizes ordering/deduplication.
pub fn extend_request_secrets(request: &reqwest::Request, secrets: &mut Vec<SensitiveSecret>) {
    collect_url_secrets_into(request.url(), secrets);
    collect_header_secrets_into(request.headers(), secrets);
    finalize_secrets(secrets);
}

/// Extends an existing secret list with any secrets parsed from a raw URL string (such as URL
/// userinfo that `reqwest::Client::request` strips into `Authorization: Basic` before explicit
/// client headers can overwrite it) and normalizes ordering/deduplication.
pub fn extend_url_secrets(raw_url: &str, secrets: &mut Vec<SensitiveSecret>) {
    if let Ok(url) = Url::parse(raw_url) {
        collect_url_secrets_into(&url, secrets);
        finalize_secrets(secrets);
    }
}

/// Extends an existing secret list with raw secret strings (e.g., OAuth `client_secret`,
/// federated `client_assertion`, or MSI `identity_header`), including trimmed and
/// percent-decoded variants, and normalizes ordering/deduplication.
pub fn extend_raw_secrets(raw_secrets: &[&str], secrets: &mut Vec<SensitiveSecret>) {
    for &raw in raw_secrets {
        push_raw_and_decoded_secret(raw, secrets);
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed != raw {
            push_raw_and_decoded_secret(trimmed, secrets);
        }
    }
    finalize_secrets(secrets);
}

/// Sorts secrets longest-first (preferring scheme-qualified entries on ties) and deduplicates.
pub fn finalize_secrets(secrets: &mut Vec<SensitiveSecret>) {
    secrets.sort_by(|a, b| {
        b.payload
            .len()
            .cmp(&a.payload.len())
            .then_with(|| b.scheme.is_some().cmp(&a.scheme.is_some()))
            .then_with(|| a.payload.cmp(&b.payload))
            .then_with(|| a.scheme.cmp(&b.scheme))
            .then_with(|| a.require_scheme.cmp(&b.require_scheme))
    });
    secrets.dedup();
}

/// Scrubs all extracted secrets (literal, JSON/Unicode-escaped, single/double percent-encoded,
/// partial-safe-set encoded, and form-urlencoded with case-insensitive hex) AND unconditionally
/// scrubs SAS/presigned/credential query parameter patterns even when `secrets` is empty.
pub fn scrub_text_with_secrets(text: &str, secrets: &[SensitiveSecret]) -> String {
    let mut current = text.to_string();
    for secret in secrets {
        current = scrub_secret_literal_and_json_escaped(&current, secret);
        current = scrub_secret_encoded_variants(&current, secret);
    }
    scrub_presigned_query_params(&current)
}

/// Recursively scrubs all string values and object keys in a [`serde_json::Value`].
pub fn scrub_json_value(value: &mut Value, secrets: &[SensitiveSecret]) {
    match value {
        Value::String(text) => {
            *text = scrub_text_with_secrets(text, secrets);
        }
        Value::Array(items) => {
            for item in items {
                scrub_json_value(item, secrets);
            }
        }
        Value::Object(map) => {
            let entries = std::mem::take(map);
            for (key, mut val) in entries {
                let scrubbed_key = scrub_text_with_secrets(&key, secrets);
                scrub_json_value(&mut val, secrets);
                map.insert(scrubbed_key, val);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// Prepares a sanitized error payload from a raw non-2xx response body BEFORE deserializing any
/// typed `inner` error model.
///
/// - For `signed == false`: parses JSON if valid, scrubs all JSON strings/keys unconditionally
///   before returning `sanitized_json`, extracts bounded `error_type` and `message`, and scrubs
///   raw plain-text / truncated bodies with full escape and presigned-query redaction.
/// - For `signed == true`: keeps `body = ""` and `message = None` and rebuilds `sanitized_json`
///   via a strict fail-closed allowlist (preserving `{"error": {...}}` wrapper when present,
///   HTTP-range integer `code` `100..=599`, allowlisted `^[A-Za-z0-9_.-]{1,128}$` string
///   `type`/`code`, injecting `"message": ""`, and dropping all other fields).
pub fn prepare_error_response(
    body: &[u8],
    signed: bool,
    secrets: &[SensitiveSecret],
) -> PreparedErrorResponse {
    let raw = String::from_utf8_lossy(body);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return PreparedErrorResponse {
            body: String::new(),
            error_type: None,
            message: None,
            sanitized_json: None,
        };
    }

    if signed {
        let sanitized_json = serde_json::from_str::<Value>(trimmed)
            .ok()
            .and_then(|mut v| {
                // Scrub before allowlisting so alphanumeric secrets (e.g. AWS AKIDs) become
                // `[REDACTED]` and are rejected by the fail-closed token allowlist.
                scrub_json_value(&mut v, secrets);
                rebuild_signed_error_json(&v)
            });
        let error_type = sanitized_json
            .as_ref()
            .and_then(extract_structured_error_type)
            .map(str::to_string);
        return PreparedErrorResponse {
            body: String::new(),
            error_type,
            message: None,
            sanitized_json,
        };
    }

    if let Ok(mut value) = serde_json::from_str::<Value>(trimmed) {
        scrub_json_value(&mut value, secrets);
        let error_type = extract_structured_error_type(&value).map(truncate_error_message);
        let message = extract_structured_error_message(&value).map(truncate_error_message);
        let safe_body = serde_json::to_string(&value).unwrap_or_default();
        return PreparedErrorResponse {
            body: safe_body,
            error_type,
            message,
            sanitized_json: Some(value),
        };
    }

    let safe_body = scrub_text_with_secrets(trimmed, secrets);
    PreparedErrorResponse {
        body: safe_body,
        error_type: None,
        message: None,
        sanitized_json: None,
    }
}

fn push_standalone(value: &str, secrets: &mut Vec<SensitiveSecret>) {
    if let Some(secret) = SensitiveSecret::standalone(value) {
        secrets.push(secret);
    }
}

fn push_raw_and_decoded_secret(raw: &str, secrets: &mut Vec<SensitiveSecret>) {
    visit_raw_and_decoded_secret(raw, |value| push_standalone(value, secrets));
}

fn visit_raw_and_decoded_secret(raw: &str, mut visit: impl FnMut(&str)) -> bool {
    if raw.is_empty() {
        return true;
    }
    visit(raw);
    let Ok(decoded) = percent_decode_str(raw).decode_utf8() else {
        return false;
    };
    if decoded.as_ref() != raw {
        visit(decoded.as_ref());
        let decoded_trimmed = decoded.trim();
        if !decoded_trimmed.is_empty() && decoded_trimmed != decoded.as_ref() {
            visit(decoded_trimmed);
        }
    }
    // We decode once and do not interpret quoted-pair escapes. An endpoint
    // may echo a different value after removing another layer of escaping.
    !decoded.contains('\\')
        && !decoded.as_bytes().windows(3).any(
            |w| matches!(w, [b'%', hi, lo] if hi.is_ascii_hexdigit() && lo.is_ascii_hexdigit()),
        )
}

/// Check the raw and trimmed variants collected by `extend_raw_secrets`.
pub fn can_safely_scrub_raw_secret(raw: &str) -> bool {
    let mut safe = true;
    let mut check = |value: &str| safe &= value.len() >= MIN_SCRUB_SECRET_LENGTH;
    let parsed = visit_raw_and_decoded_secret(raw, &mut check)
        && (raw == raw.trim() || visit_raw_and_decoded_secret(raw.trim(), check));
    parsed && safe
}

fn collect_url_secrets_into(url: &Url, secrets: &mut Vec<SensitiveSecret>) {
    let raw_user = url.username();
    let decoded_user = percent_decode_str(raw_user).decode_utf8().ok();
    let user_dec = decoded_user.as_deref().unwrap_or(raw_user);

    if !raw_user.is_empty() {
        push_raw_and_decoded_secret(raw_user, secrets);
        push_standalone(&format!("//{raw_user}@"), secrets);
        if user_dec != raw_user {
            push_standalone(&format!("//{user_dec}@"), secrets);
        }
    }
    if let Some(raw_pass) = url.password() {
        let decoded_pass = percent_decode_str(raw_pass).decode_utf8().ok();
        let pass_dec = decoded_pass.as_deref().unwrap_or(raw_pass);
        if !raw_pass.is_empty() {
            push_raw_and_decoded_secret(raw_pass, secrets);
            push_standalone(&format!("//:{raw_pass}@"), secrets);
            if pass_dec != raw_pass {
                push_standalone(&format!("//:{pass_dec}@"), secrets);
            }
        }
        if !raw_user.is_empty() {
            push_standalone(&format!("{raw_user}:{raw_pass}"), secrets);
            push_standalone(&format!("//{raw_user}:{raw_pass}@"), secrets);
            if user_dec != raw_user || pass_dec != raw_pass {
                push_standalone(&format!("{user_dec}:{pass_dec}"), secrets);
                push_standalone(&format!("//{user_dec}:{pass_dec}@"), secrets);
            }
        }
    }

    if let Some(query) = url.query() {
        for segment in query.split('&') {
            let Some((raw_key, raw_val)) = segment.split_once('=') else {
                continue;
            };
            let key_decoded = form_urlencoded_decode(raw_key);
            if !is_sensitive_query_param(&key_decoded) && !is_sensitive_query_param(raw_key) {
                continue;
            }
            push_raw_and_decoded_secret(raw_val, secrets);
            let form_decoded = form_urlencoded_decode(raw_val);
            if form_decoded != raw_val {
                push_standalone(&form_decoded, secrets);
                let form_trimmed = form_decoded.trim();
                if !form_trimmed.is_empty() && form_trimmed != form_decoded {
                    push_standalone(form_trimmed, secrets);
                }
            }
            if key_decoded.eq_ignore_ascii_case("x-amz-credential")
                || key_decoded.eq_ignore_ascii_case("x-goog-credential")
            {
                if let Some(akid) = form_decoded.split('/').next() {
                    push_standalone(akid, secrets);
                }
                if let Ok(pct_decoded) = percent_decode_str(raw_val).decode_utf8()
                    && let Some(akid) = pct_decoded.split('/').next()
                {
                    push_standalone(akid, secrets);
                }
            }
        }
    }
}

fn form_urlencoded_decode(raw: &str) -> String {
    let plus_replaced = raw.replace('+', " ");
    percent_decode_str(&plus_replaced)
        .decode_utf8_lossy()
        .into_owned()
}

pub fn is_sensitive_query_param(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "pagetoken"
            | "page_token"
            | "page-token"
            | "next_page_token"
            | "next-page-token"
            | "nextpagetoken"
    ) {
        return false;
    }
    matches!(lower.as_str(), "sig" | "auth" | "key" | "pwd" | "sas")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
        || lower.contains("passwd")
        || lower.contains("signature")
        || lower.contains("credential")
        || lower.contains("apikey")
        || lower.contains("api_key")
        || lower.contains("api-key")
        || lower.contains("awsaccesskeyid")
        || lower.contains("googleaccessid")
}

fn is_sensitive_header_name(name: &str) -> bool {
    SENSITIVE_REQUEST_HEADERS
        .iter()
        .any(|sensitive| name.eq_ignore_ascii_case(sensitive))
}

fn is_auth_scheme_header_name(name: &str) -> bool {
    AUTH_SCHEME_HEADERS
        .iter()
        .any(|auth| name.eq_ignore_ascii_case(auth))
}

fn collect_header_secrets_into(headers: &HeaderMap, secrets: &mut Vec<SensitiveSecret>) {
    for (name, value) in headers {
        let header_name = name.as_str();
        if !(value.is_sensitive() || is_sensitive_header_name(header_name)) {
            continue;
        }
        let Ok(raw) = value.to_str() else {
            continue;
        };
        visit_header_secrets(header_name, raw, |payload, scheme| {
            if let Some(scheme) = scheme {
                if let Some(secret) = SensitiveSecret::with_scheme(scheme, payload) {
                    secrets.push(secret);
                }
            } else {
                push_standalone(payload, secrets);
            }
        });
    }
}

/// Whether all parts of a sensitive header can be scrubbed when echoed on their
/// own. A scheme-qualified match alone cannot protect an unqualified payload.
pub fn can_safely_scrub_header(name: &str, raw: &str) -> bool {
    if !raw.is_ascii() {
        return false;
    }
    let mut safe = true;
    let parsed = visit_header_secrets(name, raw, |payload, _| {
        safe &= payload.is_empty() || payload.len() >= MIN_SCRUB_SECRET_LENGTH;
    });
    parsed && safe
}

/// Visit candidates before filtering out short values. Return false when a
/// structured credential cannot be decoded.
fn visit_header_secrets(name: &str, raw: &str, mut visit: impl FnMut(&str, Option<&str>)) -> bool {
    let mut parsed = true;
    let decoded = visit_raw_and_decoded_secret(raw.trim(), |value| {
        if name.eq_ignore_ascii_case("cookie") {
            visit(value, None);
            for pair in value.split(';') {
                let part = pair.split_once('=').map_or(pair, |(_, v)| v).trim();
                parsed &= visit_raw_and_decoded_secret(part, |v| visit(v, None));
                if let Some(unquoted) = part.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                    parsed &= visit_raw_and_decoded_secret(unquoted.trim(), |v| visit(v, None));
                }
            }
        } else if let Some((scheme, rest)) = value.split_once([' ', '\t'])
            && (is_auth_scheme_header_name(name)
                || matches!(
                    scheme.to_ascii_lowercase().as_str(),
                    "bearer" | "basic" | "token" | "digest" | "aws4-hmac-sha256" | "apikey"
                ))
        {
            let payload = rest.trim_start();
            visit(payload, Some(scheme));
            if scheme.eq_ignore_ascii_case("basic") {
                parsed &= visit_basic_secrets(payload, |v| visit(v, None));
            }
            visit_auth_param_secrets(payload, |v| visit(v, None));
        } else {
            visit(value, None);
        }
    });
    parsed && decoded
}

fn visit_basic_secrets(payload: &str, mut visit: impl FnMut(&str)) -> bool {
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(payload));
    let Some(user_pass) = decoded.ok().and_then(|bytes| String::from_utf8(bytes).ok()) else {
        return false;
    };
    visit(&user_pass);
    if let Some((user, password)) = user_pass.split_once(':') {
        // Token-as-username Basic auth uses an empty password.
        let secret = if password.is_empty() { user } else { password };
        return visit_raw_and_decoded_secret(secret.trim(), visit);
    }
    true
}

fn visit_auth_param_secrets(payload: &str, mut visit: impl FnMut(&str)) {
    for (param_name, param_value) in parse_auth_params(payload) {
        if !SECRET_AUTH_PARAMS
            .iter()
            .any(|allowed| param_name.eq_ignore_ascii_case(allowed))
        {
            continue;
        }
        // Decode each parameter independently so encoded separators remain
        // part of its value.
        visit_raw_and_decoded_secret(param_value.trim(), |value| {
            visit(value);
            if param_name.eq_ignore_ascii_case("credential")
                && let Some((akid, _)) = value.split_once('/')
            {
                visit(akid.trim());
            }
        });
    }
}

/// Parses comma/whitespace-separated `key=value` and `key="quoted"` auth parameters.
fn parse_auth_params(input: &str) -> Vec<(&str, &str)> {
    let mut params = Vec::new();
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    while i < len {
        // Skip whitespace and commas.
        while let Some(&b) = bytes.get(i) {
            if b.is_ascii_whitespace() || b == b',' {
                i = i.saturating_add(1);
            } else {
                break;
            }
        }
        if i >= len {
            break;
        }

        let key_start = i;
        while let Some(&b) = bytes.get(i) {
            if b == b'=' || b == b',' || b.is_ascii_whitespace() {
                break;
            }
            i = i.saturating_add(1);
        }
        let key_end = i;

        // Skip optional whitespace before '='.
        while let Some(&b) = bytes.get(i) {
            if b.is_ascii_whitespace() {
                i = i.saturating_add(1);
            } else {
                break;
            }
        }

        if bytes.get(i) != Some(&b'=') {
            // Skip to next comma or whitespace if not a key=value pair.
            while let Some(&b) = bytes.get(i) {
                if b == b',' || b.is_ascii_whitespace() {
                    break;
                }
                i = i.saturating_add(1);
            }
            continue;
        }
        i = i.saturating_add(1);

        // Skip optional whitespace after '='.
        while let Some(&b) = bytes.get(i) {
            if b.is_ascii_whitespace() {
                i = i.saturating_add(1);
            } else {
                break;
            }
        }

        let (val_start, val_end) = if bytes.get(i) == Some(&b'"') {
            i = i.saturating_add(1);
            let start = i;
            while let Some(&b) = bytes.get(i) {
                if b == b'\\' && i.saturating_add(1) < len {
                    i = i.saturating_add(2);
                } else if b == b'"' {
                    break;
                } else {
                    i = i.saturating_add(1);
                }
            }
            let end = i;
            if bytes.get(i) == Some(&b'"') {
                i = i.saturating_add(1);
            }
            (start, end)
        } else {
            let start = i;
            while let Some(&b) = bytes.get(i) {
                if b == b',' || b.is_ascii_whitespace() {
                    break;
                }
                i = i.saturating_add(1);
            }
            (start, i)
        };

        if let (Some(key), Some(val)) =
            (input.get(key_start..key_end), input.get(val_start..val_end))
            && !key.is_empty()
            && !val.is_empty()
        {
            params.push((key, val));
        }
    }

    params
}

fn match_ci_prefix(rest: &str, expected: &str) -> Option<usize> {
    let prefix = rest.get(..expected.len())?;
    prefix
        .eq_ignore_ascii_case(expected)
        .then_some(expected.len())
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_hex_byte(hi: u8, lo: u8) -> Option<u8> {
    let h = hex_nibble(hi)?;
    let l = hex_nibble(lo)?;
    Some((h << 4) | l)
}

fn parse_hex_u16(bytes: &[u8]) -> Option<u16> {
    let b0 = u16::from(hex_nibble(*bytes.first()?)?);
    let b1 = u16::from(hex_nibble(*bytes.get(1)?)?);
    let b2 = u16::from(hex_nibble(*bytes.get(2)?)?);
    let b3 = u16::from(hex_nibble(*bytes.get(3)?)?);
    Some((b0 << 12) | (b1 << 8) | (b2 << 4) | b3)
}

fn parse_json_unicode_escape(rest: &str) -> Option<(char, usize)> {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'\\') || bytes.get(1) != Some(&b'u') {
        return None;
    }
    let unit = parse_hex_u16(bytes.get(2..6)?)?;
    if (0xD800..=0xDBFF).contains(&unit) {
        if bytes.get(6) != Some(&b'\\') || bytes.get(7) != Some(&b'u') {
            return None;
        }
        let low = parse_hex_u16(bytes.get(8..12)?)?;
        if !(0xDC00..=0xDFFF).contains(&low) {
            return None;
        }
        let code_point = 0x10000u32 + (u32::from(unit - 0xD800) << 10) + u32::from(low - 0xDC00);
        return char::from_u32(code_point).map(|ch| (ch, 12));
    }
    char::from_u32(u32::from(unit)).map(|ch| (ch, 6))
}

fn match_json_escaped_char(rest: &str, ch: char) -> Option<usize> {
    if let Some((decoded, consumed)) = parse_json_unicode_escape(rest)
        && decoded == ch
    {
        return Some(consumed);
    }
    match ch {
        '\\' => rest
            .starts_with("\\\\")
            .then_some(2)
            .or_else(|| rest.starts_with('\\').then_some(1)),
        '&' => match_ci_prefix(rest, "&amp;").or_else(|| rest.starts_with('&').then_some(1)),
        '/' => rest
            .starts_with('/')
            .then_some(1)
            .or_else(|| rest.starts_with("\\/").then_some(2)),
        '"' => rest
            .starts_with('"')
            .then_some(1)
            .or_else(|| rest.starts_with("\\\"").then_some(2)),
        '\n' => rest
            .starts_with('\n')
            .then_some(1)
            .or_else(|| rest.starts_with("\\n").then_some(2)),
        '\r' => rest
            .starts_with('\r')
            .then_some(1)
            .or_else(|| rest.starts_with("\\r").then_some(2)),
        '\t' => rest
            .starts_with('\t')
            .then_some(1)
            .or_else(|| rest.starts_with("\\t").then_some(2)),
        _ => rest.starts_with(ch).then(|| ch.len_utf8()),
    }
}

fn match_literal_or_json_escaped(rest: &str, payload: &str) -> Option<usize> {
    if rest.starts_with(payload) {
        return Some(payload.len());
    }
    let mut offset = 0usize;
    for ch in payload.chars() {
        let tail = rest.get(offset..)?;
        let consumed = match_json_escaped_char(tail, ch)?;
        offset = offset.saturating_add(consumed);
    }
    Some(offset)
}

fn next_literal_or_escaped_candidate(rest: &str, first_char: char) -> Option<usize> {
    rest.find([first_char, '\\'])
}

fn scheme_prefix_start(
    before: &str,
    scheme: Option<&str>,
    allow_encoded_ws: bool,
) -> Option<usize> {
    let scheme = scheme?;
    let trimmed_before = if allow_encoded_ws {
        strip_encoded_ws_suffix(before)
    } else {
        before.trim_end_matches([' ', '\t'])
    };
    if trimmed_before.len() == before.len() {
        return None;
    }
    let prefix_start = trimmed_before.len().checked_sub(scheme.len())?;
    let candidate = trimmed_before.get(prefix_start..)?;
    if !candidate.eq_ignore_ascii_case(scheme) {
        return None;
    }
    let prev_is_alnum = trimmed_before
        .get(..prefix_start)
        .and_then(|s| s.chars().next_back())
        .is_some_and(|c| c.is_ascii_alphanumeric());
    if prev_is_alnum {
        return None;
    }
    Some(prefix_start)
}

fn strip_encoded_ws_suffix(mut text: &str) -> &str {
    loop {
        if let Some(stripped) = text.strip_suffix([' ', '\t', '+']) {
            text = stripped;
            continue;
        }
        if let Some(len) = text.len().checked_sub(5)
            && let Some(suffix) = text.get(len..)
            && (suffix.eq_ignore_ascii_case("%2520")
                || suffix.eq_ignore_ascii_case("%2509")
                || suffix.eq_ignore_ascii_case("%252b"))
            && let Some(stripped) = text.get(..len)
        {
            text = stripped;
            continue;
        }
        if let Some(len) = text.len().checked_sub(3)
            && let Some(suffix) = text.get(len..)
            && (suffix.eq_ignore_ascii_case("%20")
                || suffix.eq_ignore_ascii_case("%09")
                || suffix.eq_ignore_ascii_case("%2b"))
            && let Some(stripped) = text.get(..len)
        {
            text = stripped;
            continue;
        }
        break;
    }
    text
}

fn scrub_secret_with_matcher(
    text: &str,
    secret: &SensitiveSecret,
    allow_encoded_ws: bool,
    next_candidate: impl Fn(&str) -> Option<usize>,
    match_at: impl Fn(&str) -> Option<usize>,
) -> String {
    let mut output = String::with_capacity(text.len());
    let mut scheme_floor = 0usize;
    let mut rest = text;
    while let Some(pos) = next_candidate(rest) {
        let Some(before) = rest.get(..pos) else {
            break;
        };
        let Some(candidate) = rest.get(pos..) else {
            break;
        };
        if let Some(matched_len) = match_at(candidate)
            && matched_len > 0
        {
            let after_pos = pos.saturating_add(matched_len);
            let Some(after) = rest.get(after_pos..) else {
                break;
            };
            output.push_str(before);
            let prefix_window = output.get(scheme_floor..).unwrap_or("");
            if let Some(start) =
                scheme_prefix_start(prefix_window, secret.scheme.as_deref(), allow_encoded_ws)
            {
                let truncate_to = scheme_floor.saturating_add(start);
                if output.is_char_boundary(truncate_to) {
                    output.truncate(truncate_to);
                }
                output.push_str(REDACTED);
                scheme_floor = output.len();
                rest = after;
            } else if secret.require_scheme {
                let trimmed = if allow_encoded_ws {
                    strip_encoded_ws_suffix(prefix_window)
                } else {
                    prefix_window.trim_end_matches([' ', '\t'])
                };
                if trimmed.len() < prefix_window.len() {
                    scheme_floor = output.len();
                }
                let step = candidate.chars().next().map_or(1, char::len_utf8);
                if let Some(ch) = candidate.get(..step) {
                    output.push_str(ch);
                }
                rest = candidate.get(step..).unwrap_or("");
            } else {
                output.push_str(REDACTED);
                scheme_floor = output.len();
                rest = after;
            }
        } else {
            let step = candidate.chars().next().map_or(1, char::len_utf8);
            let next_pos = pos.saturating_add(step);
            let Some(advance) = rest.get(..next_pos) else {
                break;
            };
            let Some(after) = rest.get(next_pos..) else {
                break;
            };
            output.push_str(advance);
            rest = after;
        }
    }
    output.push_str(rest);
    output
}

fn scrub_secret_literal_and_json_escaped(text: &str, secret: &SensitiveSecret) -> String {
    let payload = secret.payload.as_str();
    let Some(first_char) = payload.chars().next() else {
        return text.to_string();
    };
    scrub_secret_with_matcher(
        text,
        secret,
        false,
        |rest| next_literal_or_escaped_candidate(rest, first_char),
        |candidate| match_literal_or_json_escaped(candidate, payload),
    )
}

#[derive(Clone, Copy)]
enum PercentMatchMode {
    DoubleOrSingle,
    SingleOnly,
    LiteralPercent,
}

fn match_encoded_byte(rest: &[u8], expected: u8, mode: PercentMatchMode) -> Option<usize> {
    if rest.first() == Some(&b'%') {
        let allow_double = expected != b'%' || matches!(mode, PercentMatchMode::DoubleOrSingle);
        let allow_single = expected != b'%' || !matches!(mode, PercentMatchMode::LiteralPercent);
        if allow_double
            && let Some(&[b'%', b'2', b'5', hi, lo]) = rest.get(..5)
            && let Some(decoded) = parse_hex_byte(hi, lo)
            && (decoded == expected || (expected == b' ' && decoded == b'+'))
        {
            return Some(5);
        }
        if allow_single
            && let Some(&[b'%', hi, lo]) = rest.get(..3)
            && let Some(decoded) = parse_hex_byte(hi, lo)
            && (decoded == expected || (expected == b' ' && decoded == b'+'))
        {
            return Some(3);
        }
    }
    if expected == b' ' {
        if rest.first().is_some_and(|&b| b == b' ' || b == b'+') {
            return Some(1);
        }
        if let Some(prefix) = rest.get(..6)
            && prefix.eq_ignore_ascii_case(b"\\u002b")
        {
            return Some(6);
        }
        return None;
    }
    if expected == b'+'
        && let Some(prefix) = rest.get(..6)
        && prefix.eq_ignore_ascii_case(b"\\u002b")
    {
        return Some(6);
    }
    (rest.first() == Some(&expected)).then_some(1)
}

fn match_encoded_secret_with_mode(
    rest: &[u8],
    payload: &[u8],
    mode: PercentMatchMode,
) -> Option<usize> {
    let mut offset = 0usize;
    for &expected in payload {
        let tail = rest.get(offset..)?;
        let consumed = match_encoded_byte(tail, expected, mode)?;
        offset = offset.saturating_add(consumed);
    }
    Some(offset)
}

fn match_encoded_secret(rest: &[u8], payload: &[u8], has_percent: bool) -> Option<usize> {
    match_encoded_secret_with_mode(rest, payload, PercentMatchMode::DoubleOrSingle).or_else(|| {
        if !has_percent {
            return None;
        }
        match_encoded_secret_with_mode(rest, payload, PercentMatchMode::SingleOnly).or_else(|| {
            match_encoded_secret_with_mode(rest, payload, PercentMatchMode::LiteralPercent)
        })
    })
}

fn next_encoded_candidate(rest: &str, first_byte: u8) -> Option<usize> {
    rest.as_bytes().iter().position(|&b| {
        b == first_byte
            || b == b'%'
            || (first_byte == b' ' && (b == b'+' || b == b'\\'))
            || (first_byte == b'+' && b == b'\\')
    })
}

fn scrub_secret_encoded_variants(text: &str, secret: &SensitiveSecret) -> String {
    let payload = secret.payload.as_bytes();
    let Some(&first_byte) = payload.first() else {
        return text.to_string();
    };
    let has_percent = payload.contains(&b'%');
    scrub_secret_with_matcher(
        text,
        secret,
        true,
        |rest| next_encoded_candidate(rest, first_byte),
        |candidate| match_encoded_secret(candidate.as_bytes(), payload, has_percent),
    )
}

fn starts_with_json_query_delimiter_escape(tail: &str) -> bool {
    tail.starts_with("\\\"")
        || tail.starts_with("\\n")
        || tail.starts_with("\\r")
        || tail.starts_with("\\t")
        || match_ci_prefix(tail, "\\u0026").is_some()
        || match_ci_prefix(tail, "\\u0022").is_some()
        || match_ci_prefix(tail, "\\u0027").is_some()
        || match_ci_prefix(tail, "\\u003c").is_some()
        || match_ci_prefix(tail, "\\u003e").is_some()
        || match_ci_prefix(tail, "\\u0020").is_some()
}

fn scrub_presigned_query_params(text: &str) -> String {
    let Some(re) = SENSITIVE_QUERY_PREFIX_RE.as_ref() else {
        return text.to_string();
    };
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(mat) = re.find_at(text, cursor) {
        if let Some(before) = text.get(cursor..mat.end()) {
            output.push_str(before);
        }
        let val_start = mat.end();
        let mut offset = 0usize;
        if let Some(rest) = text.get(val_start..) {
            while offset < rest.len() {
                let Some(tail) = rest.get(offset..) else {
                    break;
                };
                if tail.starts_with(REDACTED) {
                    offset = offset.saturating_add(REDACTED.len());
                    continue;
                }
                if starts_with_json_query_delimiter_escape(tail) {
                    break;
                }
                let Some(ch) = tail.chars().next() else {
                    break;
                };
                if ch.is_whitespace()
                    || matches!(
                        ch,
                        '&' | '#' | '"' | '\'' | '<' | '>' | ')' | ']' | '}' | ',' | ';'
                    )
                {
                    break;
                }
                offset = offset.saturating_add(ch.len_utf8());
            }
        }
        if offset > 0 {
            output.push_str(REDACTED);
        }
        cursor = val_start.saturating_add(offset);
    }
    if let Some(tail) = text.get(cursor..) {
        output.push_str(tail);
    }
    output
}

/// Extracts a trimmed, non-empty string from an optional JSON value.
pub fn non_empty_json_str(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn extract_structured_error_type(value: &Value) -> Option<&str> {
    let object = value.as_object()?;
    non_empty_json_str(object.get("error").and_then(|error| error.get("type")))
        .or_else(|| non_empty_json_str(object.get("type")))
}

fn extract_structured_error_message(value: &Value) -> Option<&str> {
    let object = value.as_object()?;
    non_empty_json_str(object.get("error").and_then(|error| error.get("message")))
        .or_else(|| non_empty_json_str(object.get("message")))
        .or_else(|| non_empty_json_str(object.get("error_description")))
        .or_else(|| non_empty_json_str(object.get("error_code")))
}

/// Truncates `text` to at most [`MAX_ERROR_MESSAGE_BODY_LENGTH`] UTF-8 bytes, appending `"..."`
/// when truncated so Spark Connect gRPC error trailers stay within HTTP/2 header limits.
pub fn truncate_error_message(text: &str) -> String {
    if text.len() <= MAX_ERROR_MESSAGE_BODY_LENGTH {
        return text.to_string();
    }
    let mut end = MAX_ERROR_MESSAGE_BODY_LENGTH;
    while end > 0 && !text.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    format!("{}...", text.get(..end).unwrap_or(""))
}

fn is_allowlisted_error_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_ALLOWLISTED_ERROR_TOKEN_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn rebuild_signed_error_object(
    object: &serde_json::Map<String, Value>,
) -> Option<serde_json::Map<String, Value>> {
    let mut rebuilt = serde_json::Map::new();
    let mut has_signal = false;

    if let Some(error_type) = object.get("type").and_then(Value::as_str).map(str::trim)
        && is_allowlisted_error_token(error_type)
    {
        rebuilt.insert("type".to_string(), Value::String(error_type.to_string()));
        has_signal = true;
    }

    if let Some(code_val) = object.get("code") {
        if let Some(num) = code_val.as_u64()
            && (100..=599).contains(&num)
        {
            rebuilt.insert("code".to_string(), Value::Number(num.into()));
            has_signal = true;
        } else if let Some(code_str) = code_val.as_str().map(str::trim)
            && is_allowlisted_error_token(code_str)
        {
            rebuilt.insert("code".to_string(), Value::String(code_str.to_string()));
            has_signal = true;
        }
    }

    if !has_signal {
        return None;
    }

    // Inject empty `message` so required `message: String` fields on `ErrorModel`/`DeltaErrorModel`
    // deserialize cleanly while keeping all server-supplied message text redacted.
    rebuilt.insert("message".to_string(), Value::String(String::new()));
    Some(rebuilt)
}

fn rebuild_signed_error_json(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    if let Some(inner) = object.get("error").and_then(Value::as_object) {
        let rebuilt_inner = rebuild_signed_error_object(inner)?;
        let mut wrapper = serde_json::Map::new();
        wrapper.insert("error".to_string(), Value::Object(rebuilt_inner));
        return Some(Value::Object(wrapper));
    }
    rebuild_signed_error_object(object).map(Value::Object)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use reqwest::header::{
        AUTHORIZATION, COOKIE, HeaderName, HeaderValue, RETRY_AFTER, SET_COOKIE,
    };
    use url::form_urlencoded;

    use super::*;

    #[test]
    fn suppressed_response_details_remain_available_for_classification_only() {
        for wrap in [ApiError::<()>::Response, ApiError::<()>::Unknown] {
            let error = wrap(Box::new(ErrorResponse {
                inner: (),
                status: reqwest::StatusCode::NOT_FOUND,
                headers: HeaderMap::new(),
                body: String::new(),
                error_type: Some("EntityNotFoundException".into()),
                message: Some("Table missing not found.".into()),
                suppress_details: true,
            }));
            assert_eq!(error.error_type(), Some("EntityNotFoundException"));
            assert_eq!(error.message(), Some("Table missing not found."));
            for rendered in [error.to_string(), format!("{error:?}")] {
                assert!(rendered.contains("404"));
                assert!(!rendered.contains("EntityNotFoundException"));
                assert!(!rendered.contains("Table missing"));
            }
        }
    }

    #[test]
    fn sensitive_query_regex_compiles() {
        assert!(SENSITIVE_QUERY_PREFIX_RE.is_some());
    }

    #[test]
    fn sanitize_url_strips_userinfo_query_fragment_and_fails_closed() {
        assert_eq!(
            sanitize_url("https://user:secret@catalog.example.com:8443/v1?sig=abc#frag"),
            "https://catalog.example.com:8443/v1"
        );
        assert_eq!(
            sanitize_url("https://onlyuser@catalog.example.com/v1"),
            "https://catalog.example.com/v1"
        );
        assert_eq!(
            sanitize_url("file:///tmp/warehouse?token=xyz#frag"),
            "file:///tmp/warehouse"
        );
        assert_eq!(sanitize_url("data:text/plain,secret_value"), REDACTED);
        assert_eq!(sanitize_url("not-a-url?secret=abc"), REDACTED);
        assert_eq!(sanitize_url("plain-host"), "plain-host");
    }

    #[test]
    fn sanitize_reqwest_error_strips_url_secrets_and_falls_back_to_without_url() {
        let client = reqwest::Client::new();
        let req = client
            .get("http://user:s3cr3t@127.0.0.1:1/v1/config?sig=tok999#frag")
            .build()
            .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt.block_on(client.execute(req)).unwrap_err();
        let api_err: ApiError<()> = ApiError::from(err);
        let rendered = format!("{api_err} | {api_err:?}");
        assert!(!rendered.contains("s3cr3t"), "{rendered}");
        assert!(!rendered.contains("user"), "{rendered}");
        assert!(!rendered.contains("tok999"), "{rendered}");
        assert!(!rendered.contains("frag"), "{rendered}");
        assert!(
            matches!(
                &api_err,
                ApiError::Request(inner)
                    if inner.url().map(Url::as_str) == Some("http://127.0.0.1:1/v1/config")
            ),
            "unexpected api_err: {api_err:?}"
        );

        // Non-http scheme where `set_username("")` fails -> `.without_url()` fallback.
        let file_req = client
            .get("file:///tmp/nonexistent?sig=file_secret")
            .build();
        if let Ok(req) = file_req {
            let err = rt.block_on(client.execute(req)).unwrap_err();
            let sanitized = sanitize_reqwest_error(err);
            assert!(sanitized.url().is_none());
            assert!(!sanitized.to_string().contains("file_secret"));
        }
    }

    #[test]
    fn sensitive_header_checks_cover_embedded_and_decoded_values() {
        for (name, value) in [
            ("Cookie", "session=Q9x"),
            ("COOKIE", r#"first=long-value; second="%51%39%78""#),
            ("Cookie", "session=%22Q9x%22"),
            ("X-Auth", "Bearer Q9x"),
            ("X-Auth", "Bearer%20Q9x"),
            ("X-Auth", "Bearer %2551%2539%2578"),
            ("X-Auth", r#"Digest nonce="Q\9x""#),
            ("X-Auth", r#"Digest nonce="Q%5C9x""#),
            ("Cookie", r#"session="Q\9x""#),
            ("X-Auth", "Basic dXNlcjpROXg="),
            ("X-Auth", "Basic UTl4Og=="),
            ("X-Auth", "Basic invalid!"),
            ("X-Auth", r#"Digest realm="public", nonce="Q9x""#),
            (
                "Original-Authorization",
                "AWS4-HMAC-SHA256 Credential=Q9x/scope",
            ),
            ("X-Key", "%20Q9x%20"),
            ("X-Key", "%ff%ff"),
            ("X-Key", "non-ascii-ä"),
        ] {
            assert!(!can_safely_scrub_header(name, value), "{name}");
        }
        for (name, value) in [
            ("Cookie", "session=Q9xy; empty="),
            ("X-Auth", "Bearer Q9xy"),
            ("X-Auth", "Bearer %51%39%78%79"),
            ("X-Auth", r#"Digest realm="abc", nonce="Q9xy""#),
            ("X-Key", "%20Q9xy%20"),
        ] {
            assert!(can_safely_scrub_header(name, value), "{name}");
        }
    }

    #[test]
    fn collect_and_scrub_cookies_userinfo_auth_params_and_encodings() {
        let client = reqwest::Client::new();
        let mut req = client
            .get("https://alice_tok@example.com/v1?sig=Raw%2BSig%3D1&pageToken=keep_page_tok")
            .header(
                AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/execute-api/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef0123456789",
            )
            .header(COOKIE, "session=cook_val_1234; csrf=\"csrf_tok=99==\"")
            .header("original-authorization", "Digest nonce=fixture%2Cembedded")
            .header(
                HeaderName::from_static("x-amz-security-token"),
                HeaderValue::from_static("IQoJb3Jp/tok+val=1"),
            )
            .build()
            .unwrap();

        let mut secrets = collect_request_secrets(&req);
        // Simulate signer adding another header post-build.
        req.headers_mut().insert(
            HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("post sign~key/1"),
        );
        extend_request_secrets(&req, &mut secrets);

        let raw_truncated_body = concat!(
            r#"{"msg":"user alice_tok akid AKIAIOSFODNN7EXAMPLE sig deadbeef0123456789 "#,
            r#"nonce fixture,embedded "#,
            r#"cookie1 cook_val_1234 cookie2 csrf_tok\u003D99\u003d\u003d "#,
            r#"stoken IQoJb3Jp\/tok\u002bval\u003d1 "#,
            r#"form post+sign%7ekey%2f1 rfc3986 post%20sign~key%2F1 nonalnum post%20sign%7Ekey%2f1 "#,
            r#"SignedHeaders=host;x-amz-date Algorithm=AWS4-HMAC-SHA256 qop=auth nc=00000001 realm=r1 "#,
            r#"page=keep_page_tok url=https://b.example/p?sv=2022&amp;sig=unseen_sas_sig_999&amp;se=2026"#,
        );

        let scrubbed = scrub_text_with_secrets(raw_truncated_body, &secrets);
        for forbidden in [
            "alice_tok",
            "AKIAIOSFODNN7EXAMPLE",
            "deadbeef0123456789",
            "cook_val_1234",
            "embedded",
            "csrf_tok",
            "IQoJb3Jp",
            "post+sign",
            "post%20sign",
            "unseen_sas_sig_999",
        ] {
            assert!(
                !scrubbed.contains(forbidden),
                "leaked {forbidden} in: {scrubbed}"
            );
        }
        // Non-secret auth params and pagination tokens must NEVER be scrubbed.
        for preserved in [
            "SignedHeaders=host;x-amz-date",
            "Algorithm=AWS4-HMAC-SHA256",
            "qop=auth",
            "nc=00000001",
            "realm=r1",
            "keep_page_tok",
        ] {
            assert!(
                scrubbed.contains(preserved),
                "wrongly scrubbed {preserved} in: {scrubbed}"
            );
        }
    }

    #[test]
    fn unconditional_presigned_query_scrubbing_runs_when_secrets_empty() {
        let body = r#"failed GET https://acct.blob.core.windows.net/c/f?sv=2022\u0026sig=AbC\u002b123\u003d\u0026se=2026 and https://s3.example/k?X-Amz-Signature=deadbeef&amp;X-Amz-Credential=AKIA123%2Fscope&amp;X-Amz-Expires=60"#;
        let scrubbed = scrub_text_with_secrets(body, &[]);
        assert!(!scrubbed.contains("AbC"), "{scrubbed}");
        assert!(!scrubbed.contains("deadbeef"), "{scrubbed}");
        assert!(!scrubbed.contains("AKIA123"), "{scrubbed}");
        assert!(scrubbed.contains("sv=2022"), "{scrubbed}");
        assert!(scrubbed.contains("se=2026"), "{scrubbed}");
        assert!(scrubbed.contains("X-Amz-Expires=60"), "{scrubbed}");
    }

    #[test]
    fn signed_error_prepare_is_fail_closed_and_preserves_wrapper() {
        let body = br#"{"error":{"type":"NoSuchTableException","code":404,"message":"echoed secret","stack":["frame1"],"extra":"leak"},"top_extra":"leak2"}"#;
        let prepared = prepare_error_response(body, true, &[]);
        assert!(prepared.body.is_empty());
        assert_eq!(prepared.message, None);
        assert_eq!(prepared.error_type.as_deref(), Some("NoSuchTableException"));
        let json = prepared.sanitized_json.unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "error": {
                    "type": "NoSuchTableException",
                    "code": 404,
                    "message": ""
                }
            })
        );

        // Top-level ErrorModel (without wrapper) also preserved cleanly.
        let top_level =
            br#"{"type":"NotFoundException","code":404,"message":"secret","stack":["x"]}"#;
        let prepared_top = prepare_error_response(top_level, true, &[]);
        assert_eq!(
            prepared_top.error_type.as_deref(),
            Some("NotFoundException")
        );
        assert_eq!(
            prepared_top.sanitized_json.unwrap(),
            serde_json::json!({
                "type": "NotFoundException",
                "code": 404,
                "message": ""
            })
        );

        // Out-of-range integer code and non-allowlisted type are rejected.
        let bad = br#"{"error":{"type":"secret=leak/bad","code":9999,"message":"nope"}}"#;
        let prepared_bad = prepare_error_response(bad, true, &[]);
        assert!(prepared_bad.sanitized_json.is_none());
        assert!(prepared_bad.error_type.is_none());
    }

    #[test]
    fn filter_response_headers_keeps_only_allowlist() {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("5"));
        headers.insert(SET_COOKIE, HeaderValue::from_static("sid=secret"));
        headers.insert(
            HeaderName::from_static("www-authenticate"),
            HeaderValue::from_static("Bearer error=invalid_token"),
        );
        headers.insert(
            HeaderName::from_static("x-request-id"),
            HeaderValue::from_static("req-123"),
        );
        let filtered = filter_response_headers(&headers);
        assert_eq!(filtered.get(RETRY_AFTER).unwrap(), "5");
        assert_eq!(filtered.get("x-request-id").unwrap(), "req-123");
        assert!(filtered.get(SET_COOKIE).is_none());
        assert!(filtered.get("www-authenticate").is_none());
    }

    #[test]
    fn raw_secret_scrubber_handles_form_urlencoded_double_percent_and_unicode_escapes() {
        let secret = "my Secret~Val*1/2+3=4";
        let encoded_form: String = form_urlencoded::byte_serialize(secret.as_bytes()).collect();
        let lower_hex_form = encoded_form
            .replace("%7E", "%7e")
            .replace("%2F", "%2f")
            .replace("%2B", "%2b")
            .replace("%3D", "%3d");
        let text = format!(
            "form={encoded_form} lower={lower_hex_form} \
             partial=my%20Secret~Val%2A1/2%2B3%3D4 \
             dbl_upper=my%2520Secret~Val%252A1%252F2%252B3%253D4 \
             dbl_lower=my%2520Secret~Val%252a1%252f2%252b3%253d4 \
             dbl_form=my%2BSecret~Val%252A1%252F2%252B3%253D4 \
             json=\\u006dy Secret~Val*1\\/2\\u002b3\\u003D4"
        );
        let mut secrets = Vec::new();
        extend_raw_secrets(&[secret], &mut secrets);
        let scrubbed = scrub_text_with_secrets(&text, &secrets);
        assert_eq!(
            scrubbed,
            "form=[REDACTED] lower=[REDACTED] partial=[REDACTED] dbl_upper=[REDACTED] \
             dbl_lower=[REDACTED] dbl_form=[REDACTED] json=[REDACTED]"
        );

        // Non-ASCII UTF-8 + astral surrogate pair + trailing newline in raw secret.
        let unicode_secret = "café'🔑+99\n";
        let mut unicode_secrets = Vec::new();
        extend_raw_secrets(&[unicode_secret], &mut unicode_secrets);
        let unicode_text = concat!(
            r#"uni=caf\u00e9\u0027\uD83D\uDD11\u002b99 "#,
            "dbl=caf%25c3%25a9%2527%25f0%259f%2594%2591%252b99",
        );
        let unicode_scrubbed = scrub_text_with_secrets(unicode_text, &unicode_secrets);
        assert_eq!(unicode_scrubbed, "uni=[REDACTED] dbl=[REDACTED]");
    }

    #[test]
    fn short_url_userinfo_authority_markers_are_scrubbed() {
        for (url, expected_leak) in [
            ("http://a:b@127.0.0.1:8080/token", "a:b@"),
            ("http://u@127.0.0.1:8080/token", "//u@"),
            ("http://:p@127.0.0.1:8080/token", "//:p@"),
        ] {
            let mut secrets = Vec::new();
            extend_url_secrets(url, &mut secrets);
            let body = serde_json::json!({
                "message": format!("failed calling {url} (truncated)")
            })
            .to_string();
            let prepared = prepare_error_response(body.as_bytes(), false, &secrets);
            let message = prepared.message.unwrap();
            assert!(
                !message.contains(expected_leak),
                "leaked {expected_leak} in {message}"
            );
            assert!(message.contains(REDACTED), "{message}");
        }
    }

    #[test]
    fn scheme_prefix_redaction_survives_false_candidate_splits() {
        let short_slash = SensitiveSecret::with_scheme("Bearer", "x/y").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer%20x%2Fy", std::slice::from_ref(&short_slash)),
            REDACTED
        );
        assert_eq!(
            scrub_text_with_secrets("Bearer%2520x%252Fy", std::slice::from_ref(&short_slash)),
            REDACTED
        );

        let short_ab = SensitiveSecret::with_scheme("Bearer", "ab").unwrap();
        assert_eq!(
            scrub_text_with_secrets("failed: Bearer ab", std::slice::from_ref(&short_ab)),
            "failed: [REDACTED]"
        );

        let long_tok = SensitiveSecret::with_scheme("Bearer", "my/tok").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer%20my%2Ftok", std::slice::from_ref(&long_tok)),
            REDACTED
        );

        let bearer_ear = SensitiveSecret::with_scheme("Bearer", "ear").unwrap();
        assert_eq!(
            scrub_text_with_secrets(
                "Authorization: Bearer ear",
                std::slice::from_ref(&bearer_ear)
            ),
            "Authorization: [REDACTED]"
        );
        assert_eq!(
            scrub_text_with_secrets(
                "Authorization: Bearer%20ear",
                std::slice::from_ref(&bearer_ear)
            ),
            "Authorization: [REDACTED]"
        );

        let bearer_a = SensitiveSecret::with_scheme("Bearer", "a").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer a", std::slice::from_ref(&bearer_a)),
            REDACTED
        );

        let basic_sic = SensitiveSecret::with_scheme("Basic", "sic").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Basic sic", std::slice::from_ref(&basic_sic)),
            REDACTED
        );

        let bearer_plus = SensitiveSecret::with_scheme("Bearer", "+").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer+%2B", std::slice::from_ref(&bearer_plus)),
            REDACTED
        );

        let bearer_plus2 = SensitiveSecret::with_scheme("Bearer", "++").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer+%2B%2B", std::slice::from_ref(&bearer_plus2)),
            REDACTED
        );
    }

    #[test]
    fn percent_containing_secrets_match_single_and_double_encoded_forms() {
        let mut secrets = Vec::new();
        extend_raw_secrets(
            &[
                "a%25b",
                "a%25+",
                "my_secret%25%ff_tok",
                "my_secret%25%ff+tok",
            ],
            &mut secrets,
        );
        assert_eq!(
            scrub_text_with_secrets("err a%2525b and a%252525b and a%25%62", &secrets),
            "err [REDACTED] and [REDACTED] and [REDACTED]"
        );
        assert_eq!(
            scrub_text_with_secrets("a%25%2B and a%2525%252B", &secrets),
            "[REDACTED] and [REDACTED]"
        );
        assert_eq!(
            scrub_text_with_secrets("my_secret%2525%25ff_tok", &secrets),
            REDACTED
        );
        assert_eq!(
            scrub_text_with_secrets(
                "my_secret%25%ff%2Btok and my_secret%2525%25ff%252Btok",
                &secrets
            ),
            "[REDACTED] and [REDACTED]"
        );

        let bearer_pct = SensitiveSecret::with_scheme("Bearer", "a%25b").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer%20a%2525b", std::slice::from_ref(&bearer_pct)),
            REDACTED
        );

        let bearer_pct_plus = SensitiveSecret::with_scheme("Bearer", "x%25y+z").unwrap();
        assert_eq!(
            scrub_text_with_secrets("Bearer x%25y%2Bz", std::slice::from_ref(&bearer_pct_plus)),
            REDACTED
        );
    }

    #[test]
    fn truncate_error_message_bounds_multibyte_utf8_for_grpc_headers() {
        // 3-byte UTF-8 character (`€`): 1000 chars = 3000 bytes > MAX_ERROR_MESSAGE_BODY_LENGTH.
        let long_msg = "€".repeat(1000);
        let body = serde_json::json!({ "message": long_msg }).to_string();
        let prepared = prepare_error_response(body.as_bytes(), false, &[]);
        let message = prepared.message.unwrap();
        assert!(message.ends_with("..."));
        let prefix = message.strip_suffix("...").unwrap();
        assert!(prefix.len() <= MAX_ERROR_MESSAGE_BODY_LENGTH);
        assert!(prefix.len() > MAX_ERROR_MESSAGE_BODY_LENGTH - 3);
        assert!(prefix.chars().all(|c| c == '€'));
    }
}
