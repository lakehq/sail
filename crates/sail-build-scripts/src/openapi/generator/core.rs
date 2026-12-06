// SPDX-License-Identifier: Apache-2.0

use std::path::Path;

use proc_macro2::TokenStream;
use quote::quote;

use super::config::OpenApiConfig;
use crate::error::{BuildError, BuildResult};
use crate::openapi::generator::operation::OperationDefinition;
use crate::openapi::generator::schema::SchemaDefinition;
use crate::openapi::spec::{
    MaybeRef, OpenApi, Parameter, PathItem, RequestBody, Response, Schema, SchemaReference,
    load_spec,
};

pub fn generate_openapi_client(
    spec_path: impl AsRef<Path>,
    output_path: impl AsRef<Path>,
    config: OpenApiConfig,
) -> BuildResult<()> {
    let spec_path = spec_path.as_ref();
    println!("cargo:rerun-if-changed={}", spec_path.display());
    let openapi = load_spec(spec_path)?;
    let tokens = OpenApiGenerator::new(&openapi, config).generate_client()?;
    std::fs::write(output_path, prettyplease::unparse(&syn::parse2(tokens)?))?;
    Ok(())
}

/// OpenAPI code generator.
///
/// The generator supports a deliberately small OpenAPI subset to cover services
/// used in the codebase.
pub(super) struct OpenApiGenerator<'a> {
    pub(super) openapi: &'a OpenApi,
    pub(super) config: OpenApiConfig,
}

impl<'a> OpenApiGenerator<'a> {
    pub(super) fn new(openapi: &'a OpenApi, config: OpenApiConfig) -> Self {
        Self { openapi, config }
    }

    pub(super) fn generate_client(&self) -> BuildResult<TokenStream> {
        let operations = self.operation_definitions()?;
        let methods = operations
            .iter()
            .map(OperationDefinition::method_tokens)
            .collect::<Result<Vec<_>, _>>()?;
        let errors = operations
            .iter()
            .map(OperationDefinition::error_enum_tokens)
            .collect::<Result<Vec<_>, _>>()?;
        let schemas = self
            .schema_definitions()?
            .iter()
            .map(SchemaDefinition::tokens)
            .collect::<BuildResult<Vec<_>>>()?;

        Ok(quote! {
            pub trait RequestSigner: std::fmt::Debug + Send + Sync {
                fn sign(&self, request: &mut reqwest::Request) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
            }

            #[derive(Debug)]
            pub struct ApiClient {
                pub base: String,
                pub client: reqwest::Client,
                pub headers: reqwest::header::HeaderMap,
                pub signer: Option<std::sync::Arc<dyn RequestSigner>>,
            }

            #[derive(Debug)]
            pub struct Response<T> {
                pub inner: T,
                pub status: reqwest::StatusCode,
                pub headers: reqwest::header::HeaderMap,
            }

            pub struct ErrorResponse<T> {
                pub inner: T,
                pub status: reqwest::StatusCode,
                pub headers: reqwest::header::HeaderMap,
                /// The scrubbed response body text, or the reason the response body is invalid.
                /// The text is cut at `MAX_ERROR_BODY_LENGTH` bytes of the response body.
                /// This does not contain the response body text for signed requests.
                pub body: String,
                /// The sanitized, credential-scrubbed, length-bounded error message extracted from
                /// a structured error response (or a fixed reason for invalid 2xx bodies) for display.
                /// This is `None` for signed requests and unstructured non-JSON error responses.
                pub message: Option<String>,
            }

            impl<T> std::fmt::Debug for ErrorResponse<T> {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.debug_struct("ErrorResponse")
                        .field("status", &self.status)
                        .field("message", &self.message)
                        .field("body_len", &self.body.len())
                        .finish_non_exhaustive()
                }
            }

            impl<T> ErrorResponse<T> {
                /// Returns the sanitized error message suffix to show in `Display`.
                fn body_suffix(&self) -> String {
                    match self.message.as_deref().map(str::trim) {
                        Some(text) if !text.is_empty() => format!(": {text}"),
                        _ => String::new(),
                    }
                }
            }

            #[derive(Debug, thiserror::Error)]
            pub enum ApiError<E> {
                #[error("request signing error: {0}")]
                Sign(#[source] Box<dyn std::error::Error + Send + Sync>),
                #[error("request error: {0}")]
                Request(#[from] reqwest::Error),
                #[error("response error: status code {}{}", .0.status, .0.body_suffix())]
                Response(Box<ErrorResponse<E>>),
                #[error("unknown error: status code {}{}", .0.status, .0.body_suffix())]
                Unknown(Box<ErrorResponse<()>>),
            }

            impl<E> ApiError<E> {
                pub fn status(&self) -> Option<reqwest::StatusCode> {
                    match self {
                        Self::Sign(_) => None,
                        Self::Request(error) => error.status(),
                        Self::Response(response) => Some(response.status),
                        Self::Unknown(response) => Some(response.status),
                    }
                }

                /// Returns the response body text of an error response.
                pub fn body(&self) -> Option<&str> {
                    match self {
                        Self::Response(response) => Some(response.body.as_str()),
                        Self::Unknown(response) => Some(response.body.as_str()),
                        Self::Sign(_) | Self::Request(_) => None,
                    }
                }

                /// Returns the sanitized error message of an error response, if available.
                pub fn message(&self) -> Option<&str> {
                    match self {
                        Self::Response(response) => response.message.as_deref(),
                        Self::Unknown(response) => response.message.as_deref(),
                        Self::Sign(_) | Self::Request(_) => None,
                    }
                }

                /// Returns the response headers of an error response.
                pub fn headers(&self) -> Option<&reqwest::header::HeaderMap> {
                    match self {
                        Self::Response(response) => Some(&response.headers),
                        Self::Unknown(response) => Some(&response.headers),
                        Self::Sign(_) | Self::Request(_) => None,
                    }
                }
            }

            /// The maximum length of an error response body that is read. The error is
            /// parsed from the body, so the limit is well above the size of an error
            /// that a server reports.
            const MAX_ERROR_BODY_LENGTH: usize = 1024 * 1024;

            /// The maximum length of the error response body text in an error message.
            const MAX_ERROR_MESSAGE_BODY_LENGTH: usize = 4096;

            /// Reads the error response body without buffering more than
            /// `MAX_ERROR_BODY_LENGTH` bytes.
            async fn read_error_body(mut response: reqwest::Response) -> Vec<u8> {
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

            /// The minimum length of a standalone secret payload eligible for scrubbing, so short
            /// substrings cannot corrupt unrelated error fields.
            const MIN_SCRUB_SECRET_LENGTH: usize = 4;

            #[derive(PartialEq, Eq)]
            struct SensitiveSecret {
                scheme: Option<String>,
                payload: String,
                require_scheme: bool,
            }

            fn base64_value(byte: u8) -> Option<u8> {
                match byte {
                    b'A'..=b'Z' => Some(byte - b'A'),
                    b'a'..=b'z' => Some(byte - b'a' + 26),
                    b'0'..=b'9' => Some(byte - b'0' + 52),
                    b'+' => Some(62),
                    b'/' => Some(63),
                    _ => None,
                }
            }

            fn decode_base64_standard(input: &str) -> Option<Vec<u8>> {
                let bytes = input.trim().as_bytes();
                if bytes.is_empty() {
                    return None;
                }
                let mut output = Vec::with_capacity((bytes.len() / 4).saturating_mul(3));
                let mut buffer: u32 = 0;
                let mut bits: u8 = 0;
                let mut padding: usize = 0;
                for &byte in bytes {
                    if byte == b'=' {
                        padding = padding.saturating_add(1);
                        continue;
                    }
                    if padding > 0 {
                        return None;
                    }
                    let value = base64_value(byte)?;
                    buffer = (buffer << 6) | u32::from(value);
                    bits = bits.saturating_add(6);
                    if bits >= 8 {
                        bits = bits.saturating_sub(8);
                        output.push(((buffer >> bits) & 0xFF) as u8);
                    }
                }
                match padding {
                    0 if bits != 6 => Some(output),
                    1 if bits == 2 => Some(output),
                    2 if bits == 4 => Some(output),
                    _ => None,
                }
            }

            fn push_basic_secrets(payload: &str, secrets: &mut Vec<SensitiveSecret>) {
                let Some(decoded) = decode_base64_standard(payload) else {
                    return;
                };
                let Ok(user_pass) = String::from_utf8(decoded) else {
                    return;
                };
                if user_pass.len() >= MIN_SCRUB_SECRET_LENGTH {
                    secrets.push(SensitiveSecret {
                        scheme: None,
                        payload: user_pass.clone(),
                        require_scheme: false,
                    });
                }
                if let Some(password) = user_pass
                    .split_once(':')
                    .map(|(_, password)| password)
                    .filter(|password| password.len() >= MIN_SCRUB_SECRET_LENGTH)
                {
                    secrets.push(SensitiveSecret {
                        scheme: None,
                        payload: password.to_string(),
                        require_scheme: false,
                    });
                }
            }

            fn collect_sensitive_secrets(
                headers: &reqwest::header::HeaderMap,
            ) -> Vec<SensitiveSecret> {
                let mut secrets = Vec::new();
                for (name, value) in headers {
                    if !(value.is_sensitive() || *name == reqwest::header::AUTHORIZATION) {
                        continue;
                    }
                    let Ok(raw) = value.to_str() else {
                        continue;
                    };
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Some(ws_idx) = trimmed.find([' ', '\t']) {
                        let scheme = trimmed.get(..ws_idx).unwrap_or("");
                        let payload = trimmed.get(ws_idx..).unwrap_or("").trim_start();
                        if !scheme.is_empty() && !payload.is_empty() {
                            secrets.push(SensitiveSecret {
                                scheme: Some(scheme.to_string()),
                                payload: payload.to_string(),
                                require_scheme: payload.len() < MIN_SCRUB_SECRET_LENGTH,
                            });
                            if scheme.eq_ignore_ascii_case("basic") {
                                push_basic_secrets(payload, &mut secrets);
                            }
                        }
                    } else if trimmed.len() >= MIN_SCRUB_SECRET_LENGTH {
                        secrets.push(SensitiveSecret {
                            scheme: None,
                            payload: trimmed.to_string(),
                            require_scheme: false,
                        });
                    }
                }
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
                secrets
            }

            fn scrub_secret_pattern(text: &str, secret: &SensitiveSecret) -> String {
                let payload = secret.payload.as_str();
                if payload.is_empty() || !text.contains(payload) {
                    return text.to_string();
                }
                let mut output = String::with_capacity(text.len());
                let mut rest = text;
                while let Some(pos) = rest.find(payload) {
                    let Some(before) = rest.get(..pos) else {
                        break;
                    };
                    let after_pos = pos.saturating_add(payload.len());
                    let Some(after) = rest.get(after_pos..) else {
                        break;
                    };
                    let scheme_start = secret.scheme.as_deref().and_then(|scheme| {
                        let trimmed_before = before.trim_end_matches([' ', '\t']);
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
                    });
                    if let Some(start) = scheme_start {
                        if let Some(keep) = before.get(..start) {
                            output.push_str(keep);
                        }
                        output.push_str("[REDACTED]");
                    } else if secret.require_scheme {
                        output.push_str(before);
                        output.push_str(payload);
                    } else {
                        output.push_str(before);
                        output.push_str("[REDACTED]");
                    }
                    rest = after;
                }
                output.push_str(rest);
                output
            }

            fn scrub_secrets(text: &str, secrets: &[SensitiveSecret]) -> String {
                let mut current = text.to_string();
                for secret in secrets {
                    current = scrub_secret_pattern(&current, secret);
                }
                current
            }

            fn scrub_json_value(value: &mut serde_json::Value, secrets: &[SensitiveSecret]) {
                match value {
                    serde_json::Value::String(text) => {
                        *text = scrub_secrets(text, secrets);
                    }
                    serde_json::Value::Array(items) => {
                        for item in items {
                            scrub_json_value(item, secrets);
                        }
                    }
                    serde_json::Value::Object(map) => {
                        let entries = std::mem::take(map);
                        for (key, mut val) in entries {
                            let scrubbed_key = scrub_secrets(&key, secrets);
                            scrub_json_value(&mut val, secrets);
                            map.insert(scrubbed_key, val);
                        }
                    }
                    serde_json::Value::Null
                    | serde_json::Value::Bool(_)
                    | serde_json::Value::Number(_) => {}
                }
            }

            fn non_empty_json_str(value: Option<&serde_json::Value>) -> Option<&str> {
                value
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            }

            fn extract_structured_error_message(value: &serde_json::Value) -> Option<&str> {
                let object = value.as_object()?;
                non_empty_json_str(object.get("error").and_then(|error| error.get("message")))
                    .or_else(|| non_empty_json_str(object.get("message")))
                    .or_else(|| non_empty_json_str(object.get("error_description")))
                    .or_else(|| non_empty_json_str(object.get("error_code")))
            }

            fn truncate_error_message(text: &str) -> String {
                if text.len() <= MAX_ERROR_MESSAGE_BODY_LENGTH {
                    return text.to_string();
                }
                let mut end = MAX_ERROR_MESSAGE_BODY_LENGTH;
                while end > 0 && !text.is_char_boundary(end) {
                    end = end.saturating_sub(1);
                }
                format!("{}...", text.get(..end).unwrap_or(text))
            }

            /// Returns the scrubbed response body text and sanitized display message to keep with
            /// an error response.
            /// Both are omitted for signed requests since the server may echo the signed request,
            /// including credentials, in the error response. For unsigned requests, outbound
            /// sensitive headers are scrubbed and only standard structured JSON error message
            /// fields are exposed in `message` and `Display`.
            fn error_body_and_message(
                body: &[u8],
                signed: bool,
                headers: &reqwest::header::HeaderMap,
            ) -> (String, Option<String>) {
                if signed {
                    return (String::new(), None);
                }
                let raw = String::from_utf8_lossy(body);
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return (String::new(), None);
                }
                let secrets = collect_sensitive_secrets(headers);
                if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(trimmed) {
                    if !secrets.is_empty() {
                        scrub_json_value(&mut value, &secrets);
                    }
                    let message =
                        extract_structured_error_message(&value).map(truncate_error_message);
                    let safe_body = if secrets.is_empty() {
                        trimmed.to_string()
                    } else {
                        serde_json::to_string(&value).unwrap_or_default()
                    };
                    return (safe_body, message);
                }
                let safe_body = if secrets.is_empty() {
                    trimmed.to_string()
                } else {
                    scrub_secrets(trimmed, &secrets)
                };
                (safe_body, None)
            }

            fn eager_percent_encode(value: impl AsRef<str>) -> String {
                percent_encoding::utf8_percent_encode(
                    value.as_ref(),
                    percent_encoding::NON_ALPHANUMERIC,
                )
                .to_string()
            }

            impl ApiClient {
                pub fn new(
                    base: impl Into<String>,
                    client: reqwest::Client,
                    headers: reqwest::header::HeaderMap,
                ) -> Self {
                    Self {
                        base: base.into(),
                        client,
                        headers,
                        signer: None,
                    }
                }

                pub fn with_signer(mut self, signer: std::sync::Arc<dyn RequestSigner>) -> Self {
                    self.signer = Some(signer);
                    self
                }

                #(#methods)*
            }

            #(#errors)*
            #(#schemas)*
        })
    }

    pub(super) fn resolve_path_item(
        &self,
        item: &'a MaybeRef<PathItem>,
    ) -> BuildResult<&'a PathItem> {
        match item {
            MaybeRef::Value(value) => Ok(value),
            MaybeRef::Ref(reference) => Err(BuildError::InvalidInput(format!(
                "path item references are not supported: {}",
                reference.reference
            ))),
        }
    }

    pub(super) fn resolve_parameter(
        &self,
        parameter: &'a MaybeRef<Parameter>,
    ) -> BuildResult<&'a Parameter> {
        match parameter {
            MaybeRef::Value(value) => Ok(value),
            MaybeRef::Ref(reference) => {
                let name = component_name(&reference.reference, "parameters")?;
                self.openapi
                    .components
                    .parameters
                    .get(name)
                    .ok_or_else(|| {
                        BuildError::InvalidInput(format!("unknown parameter reference: {name}"))
                    })
                    .and_then(|parameter| self.resolve_parameter(parameter))
            }
        }
    }

    pub(super) fn resolve_response(
        &self,
        response: &'a MaybeRef<Response>,
    ) -> BuildResult<&'a Response> {
        match response {
            MaybeRef::Value(value) => Ok(value),
            MaybeRef::Ref(reference) => {
                let name = component_name(&reference.reference, "responses")?;
                self.openapi
                    .components
                    .responses
                    .get(name)
                    .ok_or_else(|| {
                        BuildError::InvalidInput(format!("unknown response reference: {name}"))
                    })
                    .and_then(|response| self.resolve_response(response))
            }
        }
    }

    pub(super) fn resolve_request_body(
        &self,
        body: &'a MaybeRef<RequestBody>,
    ) -> BuildResult<&'a RequestBody> {
        match body {
            MaybeRef::Value(value) => Ok(value),
            MaybeRef::Ref(reference) => Err(BuildError::InvalidInput(format!(
                "request body references are not supported: {}",
                reference.reference
            ))),
        }
    }

    pub(super) fn resolve_schema(
        &self,
        schema: &'a MaybeRef<Schema, SchemaReference>,
    ) -> BuildResult<&'a Schema> {
        match schema {
            MaybeRef::Value(value) => Ok(value),
            MaybeRef::Ref(reference) => {
                let (_, schema) = self.resolve_schema_reference(&reference.reference)?;
                Ok(schema)
            }
        }
    }

    pub(super) fn resolve_schema_reference(
        &self,
        reference: &'a str,
    ) -> BuildResult<(&'a str, &'a Schema)> {
        let name = component_name(reference, "schemas")?;
        let schema =
            self.openapi.components.schemas.get(name).ok_or_else(|| {
                BuildError::InvalidInput(format!("unknown schema reference: {name}"))
            })?;
        match schema {
            MaybeRef::Value(value) => Ok((name, value)),
            MaybeRef::Ref(reference) => self.resolve_schema_reference(&reference.reference),
        }
    }
}

fn component_name<'a>(reference: &'a str, component: &str) -> BuildResult<&'a str> {
    let prefix = format!("#/components/{component}/");
    reference
        .strip_prefix(&prefix)
        .ok_or_else(|| BuildError::InvalidInput(format!("unsupported reference: {reference}")))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::openapi::spec::OpenApi;

    fn generate_minimal_client() -> String {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/items:
    get:
      operationId: getItem
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Item'
        '400':
          description: bad request
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ApiErrorBody'
components:
  schemas:
    Item:
      type: object
      properties:
        id:
          type: string
    ApiErrorBody:
      type: object
      properties:
        message:
          type: string
"#;
        let openapi: OpenApi = serde_yaml::from_str(yaml).unwrap();
        let tokens = OpenApiGenerator::new(&openapi, OpenApiConfig::default())
            .generate_client()
            .unwrap();
        prettyplease::unparse(&syn::parse2(tokens).unwrap())
    }

    #[test]
    fn generated_error_body_truncation_uses_checked_slicing() {
        let generated = generate_minimal_client();
        assert!(
            generated.contains("text.get(..end).unwrap_or(text)"),
            "expected checked string slicing in body_suffix:\n{generated}"
        );
        assert!(
            generated.contains("if let Some(slice) = chunk.get(..length)"),
            "expected checked byte slicing in read_error_body:\n{generated}"
        );
        assert!(
            !generated.contains("&text[..end]") && !generated.contains("&chunk[..length]"),
            "generated OpenAPI client must not contain unchecked slicing:\n{generated}"
        );
        assert!(generated.contains("const MAX_ERROR_BODY_LENGTH: usize = 1024 * 1024;"));
        assert!(generated.contains("const MAX_ERROR_MESSAGE_BODY_LENGTH: usize = 4096;"));
    }

    #[test]
    fn generated_client_redacts_error_and_parse_bodies_for_signed_requests() {
        let generated = generate_minimal_client();
        let compact: String = generated
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace("( ", "(")
            .replace(", )", ")")
            .replace(" )", ")");
        assert!(
            compact.contains(
                "fn error_body_and_message(body: &[u8], signed: bool, headers: &reqwest::header::HeaderMap) -> (String, Option<String>) { if signed { return (String::new(), None); }"
            ),
            "expected signed-request redaction in error_body_and_message:\n{generated}"
        );
        assert!(
            compact.contains(
                "body: \"invalid response body\".to_string(), message: Some(\"invalid response body\".to_string()),"
            ),
            "expected unconditional invalid-response-body redaction for 2xx serde_json parse errors:\n{generated}"
        );
        assert!(
            !compact.contains("invalid response body: {error}"),
            "generated OpenAPI client must never interpolate serde_json::Error:\n{generated}"
        );
        assert!(
            compact.contains("error_body_and_message(&body, self.signer.is_some(), &self.headers)"),
            "expected error_body_and_message to pass signer presence and outbound headers:\n{generated}"
        );
        assert!(
            compact.contains("impl<T> std::fmt::Debug for ErrorResponse<T>")
                && compact.contains(".field(\"body_len\", &self.body.len())")
                && compact.contains(".finish_non_exhaustive()"),
            "expected manual redacted Debug impl on ErrorResponse:\n{generated}"
        );
        assert!(
            !compact.contains("#[derive(Debug)] pub struct ErrorResponse"),
            "ErrorResponse must not derive Debug:\n{generated}"
        );
        assert!(
            compact.contains("pub fn message(&self) -> Option<&str>"),
            "expected ApiError::message accessor:\n{generated}"
        );
    }
}
