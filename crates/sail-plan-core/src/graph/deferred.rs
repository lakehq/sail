// SPDX-License-Identifier: Apache-2.0

/// Marker payload for a `Deferred` decision that carries no pending syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoSyntax;

/// A decision attached to an operator or expression that starts pending and becomes ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deferred<T, U = NoSyntax> {
    Pending(U),
    Ready(T),
}

impl<T> Deferred<T, NoSyntax> {
    pub const fn pending() -> Self {
        Self::Pending(NoSyntax)
    }
}

impl<T, U> Deferred<T, U> {
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready(_))
    }

    pub fn is_pending(&self) -> bool {
        matches!(self, Self::Pending(_))
    }

    pub fn as_ready(&self) -> Option<&T> {
        match self {
            Self::Ready(value) => Some(value),
            Self::Pending(_) => None,
        }
    }

    pub fn as_pending(&self) -> Option<&U> {
        match self {
            Self::Pending(value) => Some(value),
            Self::Ready(_) => None,
        }
    }
}
