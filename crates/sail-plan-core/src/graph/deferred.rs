// SPDX-License-Identifier: Apache-2.0

/// A decision attached to an operator or expression that starts pending and becomes ready.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Deferred<T, U = ()> {
    Pending(U),
    Ready(T),
}

impl<T> Deferred<T, ()> {
    pub const fn pending() -> Self {
        Self::Pending(())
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
