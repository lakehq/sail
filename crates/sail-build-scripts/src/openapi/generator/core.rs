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
        let runtime_path = self
            .config
            .runtime_module
            .as_deref()
            .map(|module| {
                syn::parse_str::<syn::Path>(module).map_err(|e| {
                    BuildError::InvalidInput(format!("invalid runtime_module `{module}`: {e}"))
                })
            })
            .transpose()?;
        let operations = self.operation_definitions()?;
        let methods = operations
            .iter()
            .map(|operation| operation.method_tokens(runtime_path.as_ref()))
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

        let runtime = match &runtime_path {
            Some(path) => quote! {
                pub use #path::{ApiError, ErrorResponse, RequestSigner, Response};
            },
            None => inline_runtime_tokens(),
        };

        Ok(quote! {
            #runtime

            #[derive(Debug)]
            pub struct ApiClient {
                pub base: String,
                pub client: reqwest::Client,
                pub headers: reqwest::header::HeaderMap,
                pub signer: Option<std::sync::Arc<dyn RequestSigner>>,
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

pub(super) fn component_name<'a>(reference: &'a str, component: &str) -> BuildResult<&'a str> {
    let prefix = format!("#/components/{component}/");
    reference
        .strip_prefix(&prefix)
        .ok_or_else(|| BuildError::InvalidInput(format!("unsupported reference: {reference}")))
}

fn inline_runtime_tokens() -> TokenStream {
    quote! {
        pub trait RequestSigner: std::fmt::Debug + Send + Sync {
            fn sign(
                &self,
                request: &mut reqwest::Request,
            ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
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
            pub body: String,
            pub error_type: Option<String>,
            pub message: Option<String>,
        }

        impl<T> std::fmt::Debug for ErrorResponse<T> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("ErrorResponse")
                    .field("status", &self.status)
                    .field("error_type", &self.error_type)
                    .field("message", &self.message)
                    .field("body_len", &self.body.len())
                    .finish_non_exhaustive()
            }
        }

        impl<T> ErrorResponse<T> {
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
            pub fn status(&self) -> Option<reqwest::StatusCode> {
                match self {
                    Self::Sign(_) => None,
                    Self::Request(error) => error.status(),
                    Self::Response(response) => Some(response.status),
                    Self::Unknown(response) => Some(response.status),
                }
            }

            pub fn headers(&self) -> Option<&reqwest::header::HeaderMap> {
                match self {
                    Self::Response(response) => Some(&response.headers),
                    Self::Unknown(response) => Some(&response.headers),
                    Self::Sign(_) | Self::Request(_) => None,
                }
            }

            pub fn body(&self) -> Option<&str> {
                match self {
                    Self::Response(response) => Some(response.body.as_str()),
                    Self::Unknown(response) => Some(response.body.as_str()),
                    Self::Sign(_) | Self::Request(_) => None,
                }
            }

            pub fn error_type(&self) -> Option<&str> {
                match self {
                    Self::Response(response) => response.error_type.as_deref(),
                    Self::Unknown(response) => response.error_type.as_deref(),
                    Self::Sign(_) | Self::Request(_) => None,
                }
            }

            pub fn message(&self) -> Option<&str> {
                match self {
                    Self::Response(response) => response.message.as_deref(),
                    Self::Unknown(response) => response.message.as_deref(),
                    Self::Sign(_) | Self::Request(_) => None,
                }
            }
        }

        pub struct PreparedErrorResponse {
            pub body: String,
            pub error_type: Option<String>,
            pub message: Option<String>,
            pub sanitized_json: Option<serde_json::Value>,
        }

        const MAX_ERROR_BODY_LENGTH: usize = 1024 * 1024;
        const MAX_ERROR_MESSAGE_BODY_LENGTH: usize = 4096;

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
            if strip_url {
                err.without_url()
            } else {
                err
            }
        }

        pub fn filter_response_headers(
            headers: &reqwest::header::HeaderMap,
        ) -> reqwest::header::HeaderMap {
            let mut filtered = reqwest::header::HeaderMap::new();
            for (name, value) in headers {
                if [
                    "retry-after",
                    "content-type",
                    "x-request-id",
                    "x-amzn-requestid",
                    "x-amzn-errortype",
                ]
                .iter()
                .any(|allowed| name.as_str().eq_ignore_ascii_case(allowed))
                {
                    filtered.append(name.clone(), value.clone());
                }
            }
            filtered
        }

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

        pub fn collect_request_secrets(request: &reqwest::Request) -> Vec<String> {
            let mut secrets = Vec::new();
            extend_request_secrets(request, &mut secrets);
            secrets
        }

        pub fn extend_request_secrets(request: &reqwest::Request, secrets: &mut Vec<String>) {
            for (name, value) in request.headers() {
                if value.is_sensitive()
                    || [
                        "authorization",
                        "proxy-authorization",
                        "cookie",
                        "x-amz-security-token",
                        "original-authorization",
                        "original-x-amz-security-token",
                        "x-api-key",
                    ]
                    .iter()
                    .any(|sensitive| name.as_str().eq_ignore_ascii_case(sensitive))
                    && let Ok(raw) = value.to_str()
                {
                    let trimmed = raw.trim();
                    if trimmed.len() >= 4 {
                        secrets.push(trimmed.to_string());
                    }
                }
            }
            secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
            secrets.dedup();
        }

        pub fn prepare_error_response(
            body: &[u8],
            signed: bool,
            secrets: &[String],
        ) -> PreparedErrorResponse {
            if signed {
                return PreparedErrorResponse {
                    body: String::new(),
                    error_type: None,
                    message: None,
                    sanitized_json: None,
                };
            }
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
            let mut scrubbed = trimmed.to_string();
            for secret in secrets {
                scrubbed = scrubbed.replace(secret.as_str(), "[REDACTED]");
            }
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&scrubbed) {
                let error_type = value
                    .get("error")
                    .and_then(|e| e.get("type"))
                    .or_else(|| value.get("type"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let message = value
                    .get("error")
                    .and_then(|e| e.get("message"))
                    .or_else(|| value.get("message"))
                    .or_else(|| value.get("error_description"))
                    .or_else(|| value.get("error_code"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|text| {
                        if text.len() <= MAX_ERROR_MESSAGE_BODY_LENGTH {
                            text.to_string()
                        } else {
                            let mut end = MAX_ERROR_MESSAGE_BODY_LENGTH;
                            while end > 0 && !text.is_char_boundary(end) {
                                end = end.saturating_sub(1);
                            }
                            format!("{}...", text.get(..end).unwrap_or(""))
                        }
                    });
                return PreparedErrorResponse {
                    body: serde_json::to_string(&value).unwrap_or_default(),
                    error_type,
                    message,
                    sanitized_json: Some(value),
                };
            }
            PreparedErrorResponse {
                body: scrubbed,
                error_type: None,
                message: None,
                sanitized_json: None,
            }
        }

        pub fn eager_percent_encode(value: impl AsRef<str>) -> String {
            percent_encoding::utf8_percent_encode(
                value.as_ref(),
                percent_encoding::NON_ALPHANUMERIC,
            )
            .to_string()
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::openapi::spec::OpenApi;

    fn generate(yaml: &str, config: OpenApiConfig) -> String {
        let openapi: OpenApi = serde_yaml::from_str(yaml).unwrap();
        let tokens = OpenApiGenerator::new(&openapi, config)
            .generate_client()
            .unwrap();
        prettyplease::unparse(&syn::parse2(tokens).unwrap())
    }

    #[test]
    fn runtime_module_reexports_shared_runtime_without_inline_duplicates() {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/items/{id}:
    get:
      operationId: getItem
      parameters:
        - name: id
          in: path
          required: true
          schema:
            type: string
        - name: op
          in: query
          required: true
          schema:
            type: string
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Item'
        '400':
          description: bad
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrModel'
components:
  schemas:
    Item:
      type: object
      properties:
        id:
          type: string
    ErrModel:
      type: object
      properties:
        message:
          type: string
"#;
        let generated = generate(
            yaml,
            OpenApiConfig {
                runtime_module: Some("sail_catalog::openapi".to_owned()),
                ..Default::default()
            },
        );
        let compact = generated
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace("( ", "(")
            .replace(", )", ")")
            .replace(" )", ")")
            .replace("{ ", "{")
            .replace(", }", "}")
            .replace(" }", "}");
        assert!(
            compact.contains(
                "pub use sail_catalog::openapi::{ApiError, ErrorResponse, RequestSigner, Response};"
            ),
            "{generated}"
        );
        assert!(!compact.contains("pub enum ApiError"), "{generated}");
        assert!(!compact.contains("pub struct ErrorResponse"), "{generated}");
        assert!(
            compact.contains("sail_catalog::openapi::collect_request_secrets(&request)"),
            "{generated}"
        );
        assert!(
            compact
                .contains("sail_catalog::openapi::extend_request_secrets(&request, &mut secrets)"),
            "{generated}"
        );
        assert!(
            compact
                .contains("sail_catalog::openapi::prepare_error_response(&body, signed, &secrets)"),
            "{generated}"
        );
        // Required-only scalar query parameter must NOT emit `let mut query`.
        assert!(
            compact.contains("let query: Vec<(String, String)> = vec!["),
            "{generated}"
        );
        assert!(!compact.contains("let mut query"), "{generated}");
    }

    #[test]
    fn unreachable_schema_pruning_traverses_through_excluded_schemas() {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/metrics:
    post:
      operationId: reportMetrics
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/ReportMetricsRequest'
      responses:
        '204':
          description: ok
  /v1/token:
    post:
      operationId: getToken
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/OAuthTokenResponse'
components:
  schemas:
    ReportMetricsRequest:
      anyOf:
        - $ref: '#/components/schemas/ScanReport'
        - $ref: '#/components/schemas/CommitReport'
    ScanReport:
      type: object
      properties:
        metrics:
          $ref: '#/components/schemas/Metrics'
    CommitReport:
      type: object
      properties:
        table:
          type: string
    Metrics:
      type: object
      additionalProperties:
        type: string
    OAuthTokenResponse:
      type: object
      properties:
        access_token:
          type: string
    OrphanSchema:
      type: object
      properties:
        unused:
          type: string
"#;
        let generated = generate(
            yaml,
            OpenApiConfig {
                excluded_operations: ["getToken".to_owned()].into_iter().collect(),
                excluded_schemas: ["ReportMetricsRequest".to_owned()].into_iter().collect(),
                ..Default::default()
            },
        );
        assert!(
            !generated.contains("enum ReportMetricsRequest"),
            "{generated}"
        );
        assert!(generated.contains("pub struct ScanReport"), "{generated}");
        assert!(generated.contains("pub struct CommitReport"), "{generated}");
        assert!(generated.contains("pub struct Metrics"), "{generated}");
        assert!(!generated.contains("OAuthTokenResponse"), "{generated}");
        assert!(!generated.contains("OrphanSchema"), "{generated}");
    }

    #[test]
    fn object_with_properties_and_untyped_additional_properties_flattens_json_value_map() {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/meta:
    get:
      operationId: getMeta
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/DeltaStructFieldMetadata'
components:
  schemas:
    DeltaStructFieldMetadata:
      type: object
      additionalProperties:
        description: arbitrary metadata values
      properties:
        _placeholder:
          type: object
"#;
        let generated = generate(yaml, OpenApiConfig::default());
        assert!(
            generated.contains("pub struct DeltaStructFieldMetadata"),
            "{generated}"
        );
        assert!(
            generated.contains("#[serde(default, flatten)]"),
            "{generated}"
        );
        assert!(
            generated.contains(
                "pub additional_properties: std::collections::HashMap<String, serde_json::Value>"
            ),
            "{generated}"
        );
    }

    #[test]
    fn transparent_all_of_keeps_typed_object_wrapper_as_struct() {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/scan:
    get:
      operationId: fetchScanTasks
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/FetchScanTasksResult'
components:
  schemas:
    ScanTasks:
      type: object
      properties:
        plan-tasks:
          type: array
          items:
            type: string
    FetchScanTasksResult:
      type: object
      allOf:
        - $ref: '#/components/schemas/ScanTasks'
"#;
        let generated = generate(yaml, OpenApiConfig::default());
        assert!(
            generated.contains("pub struct FetchScanTasksResult {\n"),
            "expected FetchScanTasksResult to stay a struct:\n{generated}"
        );
        assert!(generated.contains("pub plan_tasks:"), "{generated}");
    }

    #[test]
    fn open_enums_validation_rejects_unknown_excluded_unreachable_and_unknown_collision() {
        let yaml = r#"
openapi: 3.0.0
info:
  title: Test
  version: "1.0"
paths:
  /v1/status:
    get:
      operationId: getStatus
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Status'
  /v1/colliding:
    get:
      operationId: getColliding
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/CollidingStatus'
components:
  schemas:
    Status:
      type: string
      enum:
        - ACTIVE
        - INACTIVE
    CollidingStatus:
      type: string
      enum:
        - ACTIVE
        - UNKNOWN
    OrphanEnum:
      type: string
      enum:
        - FOO
"#;
        let openapi: OpenApi = serde_yaml::from_str(yaml).unwrap();

        let ok = generate(
            yaml,
            OpenApiConfig {
                open_enums: ["Status".to_owned()].into_iter().collect(),
                ..Default::default()
            },
        );
        assert!(ok.contains("#[serde(untagged)]"), "{ok}");
        assert!(ok.contains("Unknown(String)"), "{ok}");

        let assert_invalid = |config: OpenApiConfig, expected: &str| {
            let err = OpenApiGenerator::new(&openapi, config)
                .generate_client()
                .unwrap_err();
            assert!(
                matches!(err, BuildError::InvalidInput(ref msg) if msg.contains(expected)),
                "expected InvalidInput containing `{expected}`, got {err:?}"
            );
        };

        assert_invalid(
            OpenApiConfig {
                open_enums: ["DoesNotExist".to_owned()].into_iter().collect(),
                ..Default::default()
            },
            "unknown open enum schema",
        );
        assert_invalid(
            OpenApiConfig {
                excluded_schemas: ["Status".to_owned()].into_iter().collect(),
                open_enums: ["Status".to_owned()].into_iter().collect(),
                ..Default::default()
            },
            "cannot also be excluded",
        );
        assert_invalid(
            OpenApiConfig {
                open_enums: ["OrphanEnum".to_owned()].into_iter().collect(),
                ..Default::default()
            },
            "not reachable",
        );
        assert_invalid(
            OpenApiConfig {
                open_enums: ["CollidingStatus".to_owned()].into_iter().collect(),
                ..Default::default()
            },
            "already defines an `Unknown` variant",
        );
    }
}
