// SPDX-License-Identifier: Apache-2.0

pub mod binding;
pub mod exchanges;
pub mod fragment;
pub mod strategies;
pub mod syntax;
pub mod typing;

pub use crate::constraint::binding::ColumnSlotsBound;
pub use crate::constraint::exchanges::ExchangesValid;
pub use crate::constraint::strategies::{
    DomainsConsistent, PhysicalRequirementsMet, PhysicalStrategiesSelected, SourcesPrepared,
};
pub use crate::constraint::syntax::{
    Decorrelated, Desugared, EffectsPlanned, FunctionsResolved, InputSyntaxValid,
};
pub use crate::constraint::typing::{ColumnsResolved, WellTyped};
