// SPDX-License-Identifier: Apache-2.0

use datafusion_common::DataFusionError;
use sail_catalog::error::CatalogError;
use sail_common::error::CommonError;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::error::PlanError;
use thiserror::Error;

use crate::diagnostics::{OriginMap, StructuredDiagnostic};

/// Service-level error combining core planning, backend admission, catalog, and unsupported syntax errors.
#[derive(Debug, Error)]
pub enum PlanServiceError {
    #[error("{message}")]
    Planning {
        error: PlanError,
        diagnostic: Box<StructuredDiagnostic>,
        message: String,
    },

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
        let diagnostic = StructuredDiagnostic::from_plan_error(error, origins);
        Self::from_structured_diagnostic(diagnostic)
    }

    pub fn from_structured_diagnostic(diagnostic: StructuredDiagnostic) -> Self {
        let error = diagnostic.error;
        let message = diagnostic.render_spark_message();
        Self::Planning {
            error,
            diagnostic: Box::new(diagnostic),
            message,
        }
    }

    pub fn diagnostic(&self) -> Option<&StructuredDiagnostic> {
        match self {
            Self::Planning { diagnostic, .. } => Some(diagnostic.as_ref()),
            _ => None,
        }
    }
}

pub type PlanServiceResult<T> = Result<T, PlanServiceError>;
