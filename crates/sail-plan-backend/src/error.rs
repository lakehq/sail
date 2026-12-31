// SPDX-License-Identifier: Apache-2.0

use arrow_schema::ArrowError;
use datafusion_common::DataFusionError;
use sail_plan_core::error::PlanError;
use thiserror::Error;

/// Error returned by the execution backend, admission checks, and kernel factories.
#[derive(Debug, Error)]
pub enum PlanBackendError {
    #[error("plan error: {0:?}")]
    Plan(PlanError),

    #[error("admission error: {0}")]
    Admission(String),

    #[error("missing resource binding: {0}")]
    MissingBinding(String),

    #[error("missing function kernel: {name} v{version}")]
    MissingKernel { name: String, version: u32 },

    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),

    #[error("unsupported backend construct: {0}")]
    Unsupported(String),

    #[error("analysis error: {0}")]
    Analysis(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("missing argument: {0}")]
    MissingArgument(String),

    #[error("internal error: {0}")]
    Internal(String),

    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),

    #[error("datafusion error: {0}")]
    DataFusion(#[from] DataFusionError),
}

impl PlanBackendError {
    pub fn admission(message: impl Into<String>) -> Self {
        Self::Admission(message.into())
    }

    pub fn missing_binding(message: impl Into<String>) -> Self {
        Self::MissingBinding(message.into())
    }

    pub fn schema_mismatch(message: impl Into<String>) -> Self {
        Self::SchemaMismatch(message.into())
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::Unsupported(message.into())
    }

    pub fn analysis(message: impl Into<String>) -> Self {
        Self::Analysis(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidArgument(message.into())
    }

    pub fn missing(message: impl Into<String>) -> Self {
        Self::MissingArgument(message.into())
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}

impl From<PlanError> for PlanBackendError {
    fn from(value: PlanError) -> Self {
        Self::Plan(value)
    }
}

pub type PlanBackendResult<T> = Result<T, PlanBackendError>;
