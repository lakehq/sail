// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::SymbolId;

/// Independent execution mutation flags declared or resolved for a command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub struct CommandEffects {
    /// Session-scoped state or resource mutation.
    pub session: bool,
    /// Catalog metadata mutation.
    pub catalog: bool,
    /// Stored data modification or publication.
    pub data: bool,
    /// Other externally observable mutations.
    pub external: bool,
}

impl CommandEffects {
    /// Returns an effect set with no execution mutations.
    pub const fn read_only() -> Self {
        Self {
            session: false,
            catalog: false,
            data: false,
            external: false,
        }
    }

    /// Returns an effect set affecting only session-scoped state.
    pub const fn session_only() -> Self {
        Self {
            session: true,
            catalog: false,
            data: false,
            external: false,
        }
    }

    /// Returns an effect set affecting only catalog metadata.
    pub const fn catalog_only() -> Self {
        Self {
            session: false,
            catalog: true,
            data: false,
            external: false,
        }
    }

    /// Returns an effect set affecting only stored data.
    pub const fn data_only() -> Self {
        Self {
            session: false,
            catalog: false,
            data: true,
            external: false,
        }
    }

    /// Returns an effect set affecting only external state.
    #[cfg(not(lean))]
    pub const fn external_only() -> Self {
        Self {
            session: false,
            catalog: false,
            data: false,
            external: true,
        }
    }

    /// Returns an effect set affecting both catalog metadata and stored data.
    pub const fn catalog_and_data() -> Self {
        Self {
            session: false,
            catalog: true,
            data: true,
            external: false,
        }
    }

    /// Returns an effect set affecting both session state and stored data.
    pub const fn session_and_data() -> Self {
        Self {
            session: true,
            catalog: false,
            data: true,
            external: false,
        }
    }

    /// Returns `true` when all four mutation flags are `false`.
    #[cfg(not(lean))]
    pub const fn is_read_only(&self) -> bool {
        !self.session && !self.catalog && !self.data && !self.external
    }

    /// Returns the union of two mutation effect sets.
    pub const fn union(self, other: Self) -> Self {
        Self {
            session: self.session || other.session,
            catalog: self.catalog || other.catalog,
            data: self.data || other.data,
            external: self.external || other.external,
        }
    }

    /// Returns `true` when every flag set in `other` is also set in `self`.
    #[cfg(not(lean))]
    pub const fn contains(self, other: Self) -> bool {
        (!other.session || self.session)
            && (!other.catalog || self.catalog)
            && (!other.data || self.data)
            && (!other.external || self.external)
    }
}

/// One portable sort key required on a write command executable input.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WriteSortRequirement {
    pub column: SymbolId,
    pub descending: bool,
    pub nulls_first: bool,
}

/// Portable input distribution required on a write command executable input.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub enum WriteDistribution {
    #[cfg_attr(not(lean), default)]
    Unspecified,
    SinglePartition,
    HashPartitioned(Vec<SymbolId>),
}

/// Portable publication contract supplied by a storage provider for a write command.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub enum WritePublication {
    #[cfg_attr(not(lean), default)]
    Direct,
    Atomic,
    Staged,
    InPlaceReplace,
}

/// Portable physical requirements supplied by a storage provider for command planning and
/// physical enforcement.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub struct CommandPhysicalRequirements {
    pub required_ordering: Vec<WriteSortRequirement>,
    pub required_distribution: WriteDistribution,
    pub publication: WritePublication,
    pub extra_effects: CommandEffects,
}

impl CommandPhysicalRequirements {
    pub fn has_symbols(&self) -> bool {
        if !self.required_ordering.is_empty() {
            return true;
        }
        matches!(self.required_distribution, WriteDistribution::HashPartitioned(ref cols) if !cols.is_empty())
    }
}
