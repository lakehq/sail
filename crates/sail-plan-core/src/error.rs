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
            | Self::InvalidResponse { origin }
            | Self::ConstraintViolation { origin }
            | Self::InvalidFragment { origin }
            | Self::NotImplemented { origin } => origin,
        }
    }
}
