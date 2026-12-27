// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::SymbolId;

/// Single key-value entry in field or schema metadata.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct MetadataEntry {
    pub key: SymbolId,
    pub value: SymbolId,
}

/// Ordered collection of metadata entries attached to a field, schema, or relation schema.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct Metadata {
    pub entries: Vec<MetadataEntry>,
}

impl Metadata {
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for Metadata {
    fn default() -> Self {
        Self::empty()
    }
}
