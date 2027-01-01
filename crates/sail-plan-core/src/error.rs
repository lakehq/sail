// SPDX-License-Identifier: Apache-2.0

use crate::graph::Origin;

/// Pure, closed error type shared by the core, analyzer, optimizer, engine, and function contracts.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PlanError {
    InvalidStorage { origin: Origin },
    InvalidIndex { origin: Origin },
    CycleDetected { origin: Origin },
    ResourceLimit { origin: Origin },
    InvalidGraph { origin: Origin },
    UnsupportedSyntax { origin: Origin },
    UnresolvedColumn { origin: Origin },
    AmbiguousColumn { origin: Origin },
    UnresolvedSource { origin: Origin },
    UnresolvedSnapshot { origin: Origin },
    UnresolvedFunction { origin: Origin },
    InvalidArity { origin: Origin },
    TypeMismatch { origin: Origin },
    InvalidPredicate { origin: Origin },
    InvalidProjection { origin: Origin },
    MultiSourcesUnsupported { origin: Origin },
    InvalidResponse { origin: Origin },
    ConstraintViolation { origin: Origin },
    InvalidFragment { origin: Origin },
    NotImplemented { origin: Origin },
}

pub type PlanResult<T> = core::result::Result<T, PlanError>;

impl PlanError {
    pub const fn origin(&self) -> Origin {
        match *self {
            Self::InvalidStorage { origin }
            | Self::InvalidIndex { origin }
            | Self::CycleDetected { origin }
            | Self::ResourceLimit { origin }
            | Self::InvalidGraph { origin }
            | Self::UnsupportedSyntax { origin }
            | Self::UnresolvedColumn { origin }
            | Self::AmbiguousColumn { origin }
            | Self::UnresolvedSource { origin }
            | Self::UnresolvedSnapshot { origin }
            | Self::UnresolvedFunction { origin }
            | Self::InvalidArity { origin }
            | Self::TypeMismatch { origin }
            | Self::InvalidPredicate { origin }
            | Self::InvalidProjection { origin }
            | Self::MultiSourcesUnsupported { origin }
            | Self::InvalidResponse { origin }
            | Self::ConstraintViolation { origin }
            | Self::InvalidFragment { origin }
            | Self::NotImplemented { origin } => origin,
        }
    }

    /// Stable portable classification code independent of frontend message formatting.
    #[cfg(not(lean))]
    pub const fn code(&self) -> &'static str {
        match *self {
            Self::InvalidStorage { .. } => "INTERNAL_PLAN_STORAGE",
            Self::InvalidIndex { .. } => "INVALID_PLAN_INDEX",
            Self::CycleDetected { .. } => "PLAN_CYCLE_DETECTED",
            Self::ResourceLimit { .. } => "PLAN_RESOURCE_LIMIT",
            Self::InvalidGraph { .. } => "INVALID_PLAN_GRAPH",
            Self::UnsupportedSyntax { .. } => "UNSUPPORTED_SYNTAX",
            Self::UnresolvedColumn { .. } => "UNRESOLVED_COLUMN",
            Self::AmbiguousColumn { .. } => "AMBIGUOUS_REFERENCE",
            Self::UnresolvedSource { .. } => "TABLE_OR_VIEW_NOT_FOUND",
            Self::UnresolvedSnapshot { .. } => "UNRESOLVED_SNAPSHOT",
            Self::UnresolvedFunction { .. } => "UNRESOLVED_ROUTINE",
            Self::InvalidArity { .. } => "WRONG_NUM_ARGS",
            Self::TypeMismatch { .. } => "DATATYPE_MISMATCH",
            Self::InvalidPredicate { .. } => "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN",
            Self::InvalidProjection { .. } => "INVALID_PROJECTION",
            Self::MultiSourcesUnsupported { .. } => "MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION",
            Self::InvalidResponse { .. } => "INVALID_PLANNING_RESPONSE",
            Self::ConstraintViolation { .. } => "PLAN_CONSTRAINT_VIOLATION",
            Self::InvalidFragment { .. } => "INVALID_PLAN_FRAGMENT",
            Self::NotImplemented { .. } => "UNSUPPORTED_FEATURE",
        }
    }
}
