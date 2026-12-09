// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;

/// Configuration for OpenAPI code generation.
#[derive(Clone, Debug, Default)]
pub struct OpenApiConfig {
    /// Schema names to omit from generated Rust type definitions.
    ///
    /// Use this when a schema needs a handwritten implementation in the crate that includes the
    /// generated code. References to excluded schemas are still emitted by name.
    pub excluded_schemas: BTreeSet<String>,
    /// Names of string enum schemas that accept values missing from the specification.
    ///
    /// Such an enum gets an `Unknown(String)` variant that holds the value as it is on the
    /// wire. Use this for enums that the server extends over time, so that a new value
    /// does not fail the deserialization of the whole response.
    pub open_enums: BTreeSet<String>,
    /// Operation IDs to omit from generated `ApiClient` methods and operation error enums.
    ///
    /// This is useful for endpoints that are not needed by the target crate or that use currently
    /// unsupported OpenAPI features.
    pub excluded_operations: BTreeSet<String>,
    /// Path parameter names inserted into the URL verbatim, without percent-encoding.
    ///
    /// Use this for parameters whose values are already-encoded path fragments supplied by the
    /// server, such as the Iceberg REST `prefix` returned by `/v1/config`.
    pub raw_path_parameters: BTreeSet<String>,
    /// Rust module path providing shared OpenAPI runtime types (`ApiError`,
    /// `ErrorResponse`, `RequestSigner`, `Response`), `INVALID_RESPONSE_BODY_MESSAGE`,
    /// and helper functions.
    ///
    /// Must be set to a non-empty valid Rust module path; generated code re-exports
    /// the runtime types from this module.
    pub runtime_module: Option<String>,
}

impl OpenApiConfig {
    pub fn new() -> Self {
        Self::default()
    }
}
