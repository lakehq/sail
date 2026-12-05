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

            #[derive(Debug)]
            pub struct ErrorResponse<T> {
                pub inner: T,
                pub status: reqwest::StatusCode,
                pub headers: reqwest::header::HeaderMap,
                /// The response body text, or the reason the response body is invalid.
                /// The text is cut at `MAX_ERROR_BODY_LENGTH` bytes of the response body.
                /// This does not contain the response body text for signed requests.
                pub body: String,
            }

            impl<T> ErrorResponse<T> {
                /// Returns the response body text to show in the error message, which is
                /// truncated to `MAX_ERROR_MESSAGE_BODY_LENGTH`.
                fn body_suffix(&self) -> String {
                    let text = self.body.as_str();
                    if text.is_empty() {
                        return String::new();
                    }
                    if text.len() <= MAX_ERROR_MESSAGE_BODY_LENGTH {
                        return format!(": {text}");
                    }
                    let mut end = MAX_ERROR_MESSAGE_BODY_LENGTH;
                    while end > 0 && !text.is_char_boundary(end) {
                        end = end.saturating_sub(1);
                    }
                    format!(": {}...", text.get(..end).unwrap_or(text))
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

            /// Returns the error response body text to keep with the error.
            /// The body is not kept for signed requests since the server may echo
            /// the signed request, including credentials, in the error response.
            fn error_body_text(body: &[u8], signed: bool) -> String {
                if signed {
                    return String::new();
                }
                String::from_utf8_lossy(body).trim().to_string()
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
        let compact: String = generated.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            compact.contains(
                "fn error_body_text(body: &[u8], signed: bool) -> String { if signed { return String::new(); }"
            ),
            "expected signed-request redaction in error_body_text:\n{generated}"
        );
        assert!(
            compact.contains(
                "let body = if self.signer.is_some() { \"invalid response body\".to_string() } else { format!(\"invalid response body: {error}\") };"
            ),
            "expected signed-request redaction for serde_json parse errors:\n{generated}"
        );
        assert!(
            compact.contains("error_body_text(&body, self.signer.is_some())"),
            "expected error_body_text to pass signer presence:\n{generated}"
        );
    }
}
