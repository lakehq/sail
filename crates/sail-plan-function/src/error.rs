// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use sail_catalog::error::CatalogError;
use sail_common::error::CommonError;
pub use sail_plan_backend::error::PlanBackendError;
use thiserror::Error;

pub type PlanResult<T> = Result<T, PlanError>;

pub trait IntoPlanResult<T> {
    fn into_plan_result(self) -> PlanResult<T>;
}

impl<T> IntoPlanResult<T> for T {
    fn into_plan_result(self) -> PlanResult<T> {
        Ok(self)
    }
}

impl<T> IntoPlanResult<T> for PlanResult<T> {
    fn into_plan_result(self) -> PlanResult<T> {
        self
    }
}

#[derive(Debug, Error)]
pub enum PlanError {
    #[error("error in DataFusion: {0}")]
    DataFusionError(#[from] DataFusionError),
    #[error("error in Arrow: {0}")]
    ArrowError(#[from] ArrowError),
    #[error("missing argument: {0}")]
    MissingArgument(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("not supported: {0}")]
    NotSupported(String),
    #[error("internal error: {0}")]
    InternalError(String),
    #[error("analysis error: {0}")]
    AnalysisError(String),
}

impl PlanError {
    pub fn todo(message: impl Into<String>) -> Self {
        PlanError::NotImplemented(message.into())
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        PlanError::NotSupported(message.into())
    }

    pub fn missing(message: impl Into<String>) -> Self {
        PlanError::MissingArgument(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        PlanError::InvalidArgument(message.into())
    }

    pub fn internal(message: impl Into<String>) -> Self {
        PlanError::InternalError(message.into())
    }

    pub fn analysis(message: impl Into<String>) -> Self {
        PlanError::AnalysisError(message.into())
    }
}

impl From<CommonError> for PlanError {
    fn from(error: CommonError) -> Self {
        match error {
            CommonError::MissingArgument(message) => PlanError::MissingArgument(message),
            CommonError::InvalidArgument(message) => PlanError::InvalidArgument(message),
            CommonError::NotSupported(message) => PlanError::NotSupported(message),
            CommonError::InternalError(message) => PlanError::InternalError(message),
        }
    }
}

impl From<CatalogError> for PlanError {
    fn from(error: CatalogError) -> Self {
        PlanError::AnalysisError(error.to_string())
    }
}

impl From<PlanError> for PlanBackendError {
    fn from(error: PlanError) -> Self {
        match error {
            PlanError::DataFusionError(e) => PlanBackendError::DataFusion(e),
            PlanError::ArrowError(e) => PlanBackendError::Arrow(e),
            PlanError::AnalysisError(m) => PlanBackendError::Analysis(m),
            PlanError::InvalidArgument(m) => PlanBackendError::InvalidArgument(m),
            PlanError::MissingArgument(m) => PlanBackendError::MissingArgument(m),
            PlanError::NotSupported(m) | PlanError::NotImplemented(m) => {
                PlanBackendError::Unsupported(m)
            }
            PlanError::InternalError(m) => PlanBackendError::Admission(m),
        }
    }
}
