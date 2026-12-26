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

    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),

    #[error("datafusion error: {0}")]
    DataFusion(#[from] DataFusionError),
}

impl From<PlanError> for PlanBackendError {
    fn from(value: PlanError) -> Self {
        Self::Plan(value)
    }
}

pub type PlanBackendResult<T> = Result<T, PlanBackendError>;
