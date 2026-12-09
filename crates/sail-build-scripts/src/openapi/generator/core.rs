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
        let runtime_module = self
            .config
            .runtime_module
            .as_deref()
            .map(str::trim)
            .filter(|module| !module.is_empty())
            .ok_or_else(|| {
                BuildError::InvalidInput(
                    "OpenApiConfig.runtime_module must be a non-empty Rust module path".to_owned(),
                )
            })?;
        let runtime_path = syn::parse_str::<syn::Path>(runtime_module).map_err(|e| {
            BuildError::InvalidInput(format!("invalid runtime_module `{runtime_module}`: {e}"))
        })?;
        let operations = self.operation_definitions()?;
        let methods = operations
            .iter()
            .map(|operation| operation.method_tokens(&runtime_path))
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
            pub use #runtime_path::{ApiError, ErrorResponse, RequestSigner, Response};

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

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::openapi::spec::OpenApi;

    fn test_config() -> OpenApiConfig {
        OpenApiConfig {
            runtime_module: Some("sail_catalog::openapi".to_owned()),
            ..Default::default()
        }
    }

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
            .replace(" .", ".")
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
            compact.contains("sail_catalog::openapi::extend_url_secrets(&url, &mut secrets)"),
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
        assert!(
            compact.contains("sail_catalog::openapi::INVALID_RESPONSE_BODY_MESSAGE.to_string()"),
            "{generated}"
        );
        // Required-only scalar query parameter must NOT emit `let mut query`.
        assert!(
            compact.contains("let query: Vec<(String, String)> = vec!["),
            "{generated}"
        );
        assert!(!compact.contains("let mut query"), "{generated}");

        let openapi: OpenApi = serde_yaml::from_str(yaml).unwrap();
        for missing in [None, Some(String::new()), Some("   ".to_owned())] {
            let err = OpenApiGenerator::new(
                &openapi,
                OpenApiConfig {
                    runtime_module: missing,
                    ..Default::default()
                },
            )
            .generate_client()
            .unwrap_err();
            assert!(
                matches!(err, BuildError::InvalidInput(_)),
                "expected InvalidInput for missing/blank runtime_module, got {err:?}"
            );
        }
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
                ..test_config()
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
        let generated = generate(yaml, test_config());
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
        let generated = generate(yaml, test_config());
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
                ..test_config()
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
                ..test_config()
            },
            "unknown open enum schema",
        );
        assert_invalid(
            OpenApiConfig {
                excluded_schemas: ["Status".to_owned()].into_iter().collect(),
                open_enums: ["Status".to_owned()].into_iter().collect(),
                ..test_config()
            },
            "cannot also be excluded",
        );
        assert_invalid(
            OpenApiConfig {
                open_enums: ["OrphanEnum".to_owned()].into_iter().collect(),
                ..test_config()
            },
            "not reachable",
        );
        assert_invalid(
            OpenApiConfig {
                open_enums: ["CollidingStatus".to_owned()].into_iter().collect(),
                ..test_config()
            },
            "already defines an `Unknown` variant",
        );
    }
}
