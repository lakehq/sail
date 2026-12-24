// SPDX-License-Identifier: Apache-2.0

use datafusion_common::DataFusionError;
use sail_catalog::error::CatalogError;
use sail_common::error::CommonError;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::error::PlanError;
use thiserror::Error;

use crate::diagnostics::{OriginMap, format_plan_error};

/// Service-level error combining core planning, backend admission, catalog, and unsupported syntax errors.
#[derive(Debug, Error)]
pub enum PlanServiceError {
    #[error("{message}")]
    Planning { error: PlanError, message: String },

    #[error(transparent)]
    Backend(#[from] PlanBackendError),

    #[error("catalog error: {0}")]
    Catalog(#[from] CatalogError),

    #[error("datafusion error: {0}")]
    DataFusion(#[from] DataFusionError),

    #[error("common error: {0}")]
    Common(#[from] CommonError),

    #[error("unsupported in unified planner: {0}")]
    Unsupported(String),

    #[error("invalid plan input: {0}")]
    InvalidInput(String),
}

impl PlanServiceError {
    pub fn from_plan_error(error: PlanError, origins: &OriginMap) -> Self {
        let message = format_plan_error(&error, origins);
        Self::Planning { error, message }
    }
}

pub type PlanServiceResult<T> = Result<T, PlanServiceError>;
