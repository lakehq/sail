// SPDX-License-Identifier: Apache-2.0

mod data_type;
mod hive;
mod iceberg;
mod lake_formation;
mod managed_table;
mod provider;
mod rename;

use aws_sdk_glue::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
pub use provider::{GlueCatalogConfig, GlueCatalogProvider};
use sail_catalog::error::{CatalogError, CatalogObject};

pub(crate) fn no_retry_config() -> aws_sdk_glue::config::Builder {
    aws_sdk_glue::config::Config::builder()
        .retry_config(aws_sdk_glue::config::retry::RetryConfig::disabled())
}

/// Classify rejections of a single mutation sent with SDK retries disabled.
/// A transport error or timeout may still result in a committed mutation.
pub(crate) fn classify_definitive_mutation_error<E>(
    error: &SdkError<E>,
    missing_object: CatalogObject,
    database: &str,
    table: &str,
    context: &str,
) -> Option<CatalogError>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let message = format!("{context}: {}", DisplayErrorContext(error));
    if matches!(error, SdkError::ConstructionFailure(_)) {
        return Some(CatalogError::External(message));
    }
    let service = error.as_service_error()?;
    match service.code() {
        Some("AlreadyExistsException") => Some(CatalogError::AlreadyExists(
            CatalogObject::Table,
            table.into(),
        )),
        Some("EntityNotFoundException") => {
            let name = if missing_object == CatalogObject::Database {
                database
            } else {
                table
            };
            Some(CatalogError::NotFound(missing_object, name.into()))
        }
        Some("AccessDeniedException" | "AccessDenied") => Some(CatalogError::Forbidden(message)),
        Some("InvalidInputException" | "ValidationException") => {
            Some(CatalogError::InvalidArgument(message))
        }
        Some("ConcurrentModificationException") => Some(CatalogError::Conflict(message)),
        Some("ResourceNumberLimitExceededException") => {
            Some(CatalogError::ResourceExhausted(message))
        }
        Some(
            "OperationTimeoutException"
            | "RequestTimeout"
            | "RequestTimeoutException"
            | "ThrottlingException"
            | "TooManyRequestsException",
        ) => None,
        _ if error.raw_response().is_some_and(|r| {
            let status = r.status().as_u16();
            (400..500).contains(&status) && status != 408 && status != 429
        }) =>
        {
            Some(CatalogError::External(message))
        }
        _ => None,
    }
}
