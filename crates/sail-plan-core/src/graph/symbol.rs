// SPDX-License-Identifier: Apache-2.0

use alloc::borrow::ToOwned;
use alloc::string::String;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::id::SymbolId;
use crate::graph::origin::Origin;

/// Arena of UTF-8 strings owned by a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SymbolTable {
    entries: Vec<String>,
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

    fn find(&self, value: &str) -> Option<SymbolId> {
        for (i, entry) in self.entries.iter().enumerate() {
            if entry.as_str() == value {
                return Some(SymbolId(i as u32));
            }
        }
        None
    }

    pub fn intern(&mut self, value: &str) -> PlanResult<SymbolId> {
        if let Some(existing) = self.find(value) {
            return Ok(existing);
        }
        let next = self.entries.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.entries.push(value.to_owned());
        Ok(SymbolId(next as u32))
    }

    pub fn intern_owned(&mut self, value: String) -> PlanResult<SymbolId> {
        if let Some(existing) = self.find(value.as_str()) {
            return Ok(existing);
        }
        let next = self.entries.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.entries.push(value);
        Ok(SymbolId(next as u32))
    }

    pub fn get(&self, id: SymbolId) -> Option<&str> {
        let entry = self.entries.get(id.0 as usize)?;
        Some(entry.as_str())
    }

    pub fn contains(&self, id: SymbolId) -> bool {
        (id.0 as usize) < self.entries.len()
    }

    pub fn matches(&self, left: SymbolId, right: SymbolId, case_sensitive: bool) -> bool {
        let Some(left_text) = self.get(left) else {
            return false;
        };
        let Some(right_text) = self.get(right) else {
            return false;
        };
        if case_sensitive {
            left_text == right_text
        } else {
            left_text.eq_ignore_ascii_case(right_text)
        }
    }
}

impl Default for SymbolTable {
    fn default() -> Self {
        Self::new()
    }
}

/// Formats a generated positional column name such as `_c0`.
pub(crate) fn format_generated_column_name(position: usize) -> String {
    if position == 0 {
        return String::from("_c0");
    }
    let mut name = String::from("_c");
    let mut digits = Vec::new();
    let mut value = position;
    while value > 0 {
        let digit = match value % 10 {
            0 => "0",
            1 => "1",
            2 => "2",
            3 => "3",
            4 => "4",
            5 => "5",
            6 => "6",
            7 => "7",
            8 => "8",
            _ => "9",
        };
        digits.push(digit);
        value /= 10;
    }
    while let Some(digit) = digits.pop() {
        name.push_str(digit);
    }
    name
}
