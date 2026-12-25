// SPDX-License-Identifier: Apache-2.0

mod binding;
mod exchanges;
mod fragment;
mod strategies;
mod syntax;
mod typing;

pub use crate::constraint::binding::ColumnSlotsBound;
pub use crate::constraint::exchanges::ExchangesValid;
pub(crate) use crate::constraint::fragment::{are_parameters_bound, is_fragment_closed};
pub use crate::constraint::strategies::{
    DomainsConsistent, PhysicalRequirementsMet, PhysicalStrategiesSelected, SourcesPrepared,
};
pub use crate::constraint::syntax::{
    Decorrelated, Desugared, EffectsPlanned, FunctionsResolved, InputSyntaxValid,
};
pub use crate::constraint::typing::{ColumnsResolved, WellTyped};
