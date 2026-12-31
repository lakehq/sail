// SPDX-License-Identifier: Apache-2.0

/// Compact 64-bit bitset representing a subset of relations in a join graph.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct JoinSet {
    bits: u64,
}

impl JoinSet {
    pub const MAX_RELATIONS: usize = 64;

    pub const fn empty() -> Self {
        Self { bits: 0 }
    }

    pub const fn from_bits(bits: u64) -> Self {
        Self { bits }
    }

    pub const fn singleton(index: usize) -> Option<Self> {
        if index >= Self::MAX_RELATIONS {
            None
        } else {
            Some(Self {
                bits: 1u64 << (index as u32),
            })
        }
    }

    pub const fn is_empty(self) -> bool {
        self.bits == 0
    }

    pub const fn len(self) -> usize {
        self.bits.count_ones() as usize
    }

    pub const fn contains(self, index: usize) -> bool {
        if index >= Self::MAX_RELATIONS {
            false
        } else {
            (self.bits & (1u64 << (index as u32))) != 0
        }
    }

    pub const fn union(self, other: Self) -> Self {
        Self {
            bits: self.bits | other.bits,
        }
    }

    pub const fn intersect(self, other: Self) -> Self {
        Self {
            bits: self.bits & other.bits,
        }
    }

    pub const fn difference(self, other: Self) -> Self {
        Self {
            bits: self.bits & !other.bits,
        }
    }

    pub const fn is_disjoint(self, other: Self) -> bool {
        (self.bits & other.bits) == 0
    }

    pub const fn is_subset(self, other: Self) -> bool {
        (self.bits & other.bits) == self.bits
    }

    fn min_element_from(self, i: usize) -> Option<usize> {
        if i >= Self::MAX_RELATIONS {
            return None;
        }
        if (self.bits & (1u64 << (i as u32))) != 0 {
            return Some(i);
        }
        self.min_element_from(i + 1)
    }

    pub fn min_element(self) -> Option<usize> {
        if self.bits == 0 {
            return None;
        }
        self.min_element_from(0)
    }

    /// Returns a bitmask containing all bits strictly less than `index` (i.e., `0..index`).
    pub const fn prefix_mask(index: usize) -> Self {
        if index == 0 {
            Self { bits: 0 }
        } else if index >= Self::MAX_RELATIONS {
            Self { bits: u64::MAX }
        } else {
            Self {
                bits: (1u64 << (index as u32)) - 1,
            }
        }
    }
}
