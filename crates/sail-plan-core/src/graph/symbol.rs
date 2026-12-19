// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::id::SymbolId;
use crate::graph::origin::Origin;

/// Arena of UTF-8 symbol byte slices owned by a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolTable {
    entries: Vec<Vec<u8>>,
}

impl SymbolTable {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn find_bytes(&self, bytes: &[u8]) -> Option<SymbolId> {
        let mut idx: usize = 0;
        let mut found: Option<SymbolId> = None;
        while idx < self.entries.len() && found.is_none() {
            if bytes_equal(self.entries[idx].as_slice(), bytes) {
                found = Some(SymbolId(idx as u32));
            }
            idx += 1;
        }
        found
    }

    pub fn intern_bytes(&mut self, bytes: Vec<u8>) -> PlanResult<SymbolId> {
        if let Some(existing) = self.find_bytes(bytes.as_slice()) {
            return Ok(existing);
        }
        let next = self.entries.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.entries.push(bytes);
        Ok(SymbolId(next as u32))
    }

    pub fn intern_str(&mut self, text: &str) -> PlanResult<SymbolId> {
        self.intern_bytes(text.as_bytes().to_vec())
    }

    pub fn get_bytes(&self, id: SymbolId) -> Option<&[u8]> {
        let idx = id.0 as usize;
        if idx < self.entries.len() {
            Some(self.entries[idx].as_slice())
        } else {
            None
        }
    }

    pub fn contains(&self, id: SymbolId) -> bool {
        (id.0 as usize) < self.entries.len()
    }

    pub fn matches(&self, a: SymbolId, b: SymbolId, case_sensitive: bool) -> bool {
        let Some(lhs) = self.get_bytes(a) else {
            return false;
        };
        let Some(rhs) = self.get_bytes(b) else {
            return false;
        };
        if case_sensitive {
            bytes_equal(lhs, rhs)
        } else {
            bytes_equal_ignore_ascii_case(lhs, rhs)
        }
    }
}

impl Default for SymbolTable {
    fn default() -> Self {
        Self::new()
    }
}

pub fn bytes_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    let mut eq = true;
    while i < a.len() && eq {
        if a[i] != b[i] {
            eq = false;
        }
        i += 1;
    }
    eq
}

#[expect(clippy::manual_range_contains)]
pub fn to_ascii_lower(byte: u8) -> u8 {
    if byte >= b'A' && byte <= b'Z' {
        byte + 32
    } else {
        byte
    }
}

pub fn bytes_equal_ignore_ascii_case(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    let mut eq = true;
    while i < a.len() && eq {
        if to_ascii_lower(a[i]) != to_ascii_lower(b[i]) {
            eq = false;
        }
        i += 1;
    }
    eq
}
