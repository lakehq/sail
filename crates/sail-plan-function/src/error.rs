// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use sail_catalog::error::CatalogError;
use sail_common::error::CommonError;
use sail_plan_backend::error::PlanBackendError;
use thiserror::Error;

pub(crate) type PlanFunctionResult<T> = Result<T, PlanFunctionError>;

pub(crate) trait IntoPlanFunctionResult<T> {
    fn into_plan_function_result(self) -> PlanFunctionResult<T>;
}

impl<T> IntoPlanFunctionResult<T> for T {
    fn into_plan_function_result(self) -> PlanFunctionResult<T> {
        Ok(self)
    }
}

impl<T> IntoPlanFunctionResult<T> for PlanFunctionResult<T> {
    fn into_plan_function_result(self) -> PlanFunctionResult<T> {
        self
    }
}

#[derive(Debug, Error)]
pub(crate) enum PlanFunctionError {
    #[error("datafusion error: {0}")]
    DataFusionError(#[from] DataFusionError),
    #[error("arrow error: {0}")]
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

impl PlanFunctionError {
    pub(crate) fn todo(message: impl Into<String>) -> Self {
        PlanFunctionError::NotImplemented(message.into())
    }

    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        PlanFunctionError::NotSupported(message.into())
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        PlanFunctionError::InvalidArgument(message.into())
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        PlanFunctionError::InternalError(message.into())
    }

    pub(crate) fn analysis(message: impl Into<String>) -> Self {
        PlanFunctionError::AnalysisError(message.into())
    }
}

impl From<CommonError> for PlanFunctionError {
    fn from(error: CommonError) -> Self {
        match error {
            CommonError::MissingArgument(message) => PlanFunctionError::MissingArgument(message),
            CommonError::InvalidArgument(message) => PlanFunctionError::InvalidArgument(message),
            CommonError::NotSupported(message) => PlanFunctionError::NotSupported(message),
            CommonError::InternalError(message) => PlanFunctionError::InternalError(message),
        }
    }
}

impl From<CatalogError> for PlanFunctionError {
    fn from(error: CatalogError) -> Self {
        PlanFunctionError::AnalysisError(error.to_string())
    }
}

impl From<PlanFunctionError> for PlanBackendError {
    fn from(error: PlanFunctionError) -> Self {
        match error {
            PlanFunctionError::DataFusionError(e) => PlanBackendError::DataFusion(e),
            PlanFunctionError::ArrowError(e) => PlanBackendError::Arrow(e),
            PlanFunctionError::AnalysisError(m) => PlanBackendError::Analysis(m),
            PlanFunctionError::InvalidArgument(m) => PlanBackendError::InvalidArgument(m),
            PlanFunctionError::MissingArgument(m) => PlanBackendError::MissingArgument(m),
            PlanFunctionError::NotSupported(m) | PlanFunctionError::NotImplemented(m) => {
                PlanBackendError::Unsupported(m)
            }
            PlanFunctionError::InternalError(message) => PlanBackendError::Internal(message),
        }
    }
}
