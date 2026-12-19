// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::{Field, Schema};
use crate::graph::id::{DataTypeId, FunctionId, SnapshotId, SourceId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::value::TypedValue;

/// Portable identity for an external source definition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceKey {
    pub format: SymbolId,
    pub identifier: SymbolId,
}

/// Portable capabilities reported by a source provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceCapabilities {
    pub supports_projection_pushdown: bool,
    pub supports_filter_pushdown: bool,
    pub is_streaming: bool,
    pub is_reusable: bool,
}

impl SourceCapabilities {
    pub const fn batch_default() -> Self {
        Self {
            supports_projection_pushdown: true,
            supports_filter_pushdown: true,
            is_streaming: false,
            is_reusable: true,
        }
    }
}

/// Immutable source description stored in `PlanResources`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceDefinition {
    pub key: SourceKey,
    pub schema: Schema,
    pub capabilities: SourceCapabilities,
}

/// Portable identity for a pinned source snapshot.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SnapshotKey {
    pub version: SymbolId,
}

/// Portable metadata for a pinned snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotMetadata {
    pub row_count_exact: Option<u64>,
}

/// Immutable snapshot description tied to one `SourceId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotDefinition {
    pub source: SourceId,
    pub key: SnapshotKey,
    pub metadata: SnapshotMetadata,
}

/// Versioned primitive key for an internal or built-in function implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FunctionPrimitiveKey {
    pub name: SymbolId,
    pub version: u32,
}

/// Portable identity for an external or built-in function definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FunctionKey {
    pub name: SymbolId,
    pub version: u32,
}

/// Portable options retained on a resolved function definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionOptions {
    pub deterministic: bool,
    pub strict: bool,
    pub fallible: bool,
}

impl FunctionOptions {
    pub const fn pure_total() -> Self {
        Self {
            deterministic: true,
            strict: true,
            fallible: false,
        }
    }
}

/// Immutable function description stored in `PlanResources`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionDefinition {
    pub key: FunctionKey,
    pub primitive: FunctionPrimitiveKey,
    pub options: FunctionOptions,
}

/// Argument descriptor supplied to function contract resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArgumentDescriptor {
    pub field: Field,
    pub constant: Option<TypedValue>,
}

/// Coercion requested for one function argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgumentCoercion {
    Identity,
    Cast(DataTypeId),
}

/// Semantic properties returned by scalar function resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionProperties {
    pub volatile: bool,
    pub fallible: bool,
    pub strict: bool,
}

/// Result of resolving a scalar function primitive contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarFunctionResolution {
    pub coercions: Vec<ArgumentCoercion>,
    pub field: Field,
    pub properties: FunctionProperties,
}

/// Context passed to scalar function contract resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionContext {
    pub ansi_mode: bool,
    pub case_sensitive: bool,
}

enum LookupMatch<Id> {
    NotFound,
    Matched(Id),
    Conflict,
}

/// Collection of immutable external descriptions owned by a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanResources {
    pub sources: Vec<SourceDefinition>,
    pub functions: Vec<FunctionDefinition>,
    pub snapshots: Vec<SnapshotDefinition>,
}

impl PlanResources {
    pub fn new() -> Self {
        Self {
            sources: Vec::new(),
            functions: Vec::new(),
            snapshots: Vec::new(),
        }
    }

    fn match_source_entry(
        existing: &SourceDefinition,
        def: &SourceDefinition,
        idx: usize,
    ) -> LookupMatch<SourceId> {
        if existing.key == def.key {
            if existing.schema == def.schema && existing.capabilities == def.capabilities {
                LookupMatch::Matched(SourceId(idx as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_source(&self, def: &SourceDefinition) -> LookupMatch<SourceId> {
        let mut idx: usize = 0;
        let mut result = LookupMatch::NotFound;
        while idx < self.sources.len() && matches!(result, LookupMatch::NotFound) {
            result = Self::match_source_entry(&self.sources[idx], def, idx);
            idx += 1;
        }
        result
    }

    pub fn add_source(&mut self, def: SourceDefinition) -> PlanResult<SourceId> {
        match self.find_source(&def) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.sources.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.sources.push(def);
        Ok(SourceId(next as u32))
    }

    fn match_snapshot_entry(
        existing: &SnapshotDefinition,
        def: &SnapshotDefinition,
        idx: usize,
    ) -> LookupMatch<SnapshotId> {
        if existing.source == def.source && existing.key == def.key {
            if existing.metadata == def.metadata {
                LookupMatch::Matched(SnapshotId(idx as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_snapshot(&self, def: &SnapshotDefinition) -> LookupMatch<SnapshotId> {
        let mut idx: usize = 0;
        let mut result = LookupMatch::NotFound;
        while idx < self.snapshots.len() && matches!(result, LookupMatch::NotFound) {
            result = Self::match_snapshot_entry(&self.snapshots[idx], def, idx);
            idx += 1;
        }
        result
    }

    pub fn add_snapshot(&mut self, def: SnapshotDefinition) -> PlanResult<SnapshotId> {
        if (def.source.0 as usize) >= self.sources.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        match self.find_snapshot(&def) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.snapshots.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.snapshots.push(def);
        Ok(SnapshotId(next as u32))
    }

    fn match_function_entry(
        existing: &FunctionDefinition,
        def: &FunctionDefinition,
        idx: usize,
    ) -> LookupMatch<FunctionId> {
        if existing.key == def.key {
            if existing.primitive == def.primitive && existing.options == def.options {
                LookupMatch::Matched(FunctionId(idx as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_function(&self, def: &FunctionDefinition) -> LookupMatch<FunctionId> {
        let mut idx: usize = 0;
        let mut result = LookupMatch::NotFound;
        while idx < self.functions.len() && matches!(result, LookupMatch::NotFound) {
            result = Self::match_function_entry(&self.functions[idx], def, idx);
            idx += 1;
        }
        result
    }

    pub fn add_function(&mut self, def: FunctionDefinition) -> PlanResult<FunctionId> {
        match self.find_function(&def) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.functions.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.functions.push(def);
        Ok(FunctionId(next as u32))
    }

    pub fn source(&self, id: SourceId) -> Option<&SourceDefinition> {
        let idx = id.0 as usize;
        if idx < self.sources.len() {
            Some(&self.sources[idx])
        } else {
            None
        }
    }

    /// Checked lookup verifying that the snapshot belongs to the given source.
    pub fn snapshot(&self, source: SourceId, id: SnapshotId) -> Option<&SnapshotDefinition> {
        let idx = id.0 as usize;
        if idx < self.snapshots.len() {
            let def = &self.snapshots[idx];
            if def.source == source {
                Some(def)
            } else {
                None
            }
        } else {
            None
        }
    }

    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        let idx = id.0 as usize;
        if idx < self.functions.len() {
            Some(&self.functions[idx])
        } else {
            None
        }
    }
}

impl Default for PlanResources {
    fn default() -> Self {
        Self::new()
    }
}
