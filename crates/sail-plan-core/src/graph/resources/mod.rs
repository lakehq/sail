// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::{DataType, Field, Schema};
use crate::graph::expr_fragment::ExpressionFragment;
use crate::graph::expression::{ExpressionProperties, GeneratorOutputShape};
use crate::graph::id::{DataTypeId, FunctionId, SnapshotId, SourceId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, ValueStore};

/// Portable identity for an external source definition.
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct SourceKey {
    pub format: SymbolId,
    pub identifier: SymbolId,
}

/// Portable capabilities reported by a source provider.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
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
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SourceDefinition {
    pub key: SourceKey,
    pub schema: Schema,
    pub capabilities: SourceCapabilities,
}

/// Portable identity for a pinned source snapshot.
#[derive(PartialEq, Clone)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct SnapshotKey {
    pub version: SymbolId,
}

/// Portable metadata for a pinned snapshot.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct SnapshotMetadata {
    pub row_count_exact: Option<u64>,
}

/// Immutable snapshot description tied to one `SourceId`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SnapshotDefinition {
    pub source: SourceId,
    pub key: SnapshotKey,
    pub metadata: SnapshotMetadata,
}

/// Versioned primitive key for an internal or built-in function implementation.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct FunctionPrimitiveKey {
    pub name: SymbolId,
    pub version: u32,
}

/// Portable identity for an external or built-in function definition.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct FunctionKey {
    pub name: SymbolId,
    pub version: u32,
}

/// Portable options retained on a resolved function definition.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub struct FunctionOptions {
    pub deterministic: bool,
    pub strict: bool,
    pub fallible: bool,
    pub foldable: bool,
    pub generator_shape: GeneratorOutputShape,
}

impl FunctionOptions {
    pub const fn pure_total() -> Self {
        Self {
            deterministic: true,
            strict: true,
            fallible: false,
            foldable: true,
            generator_shape: GeneratorOutputShape::None,
        }
    }

    pub const fn opaque(deterministic: bool) -> Self {
        Self {
            deterministic,
            strict: false,
            fallible: true,
            foldable: false,
            generator_shape: GeneratorOutputShape::None,
        }
    }
}

/// Classification of a resolved function definition.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
    Generator,
    InlineUdf,
}

/// Immutable function description stored in `PlanResources`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionDefinition {
    pub key: FunctionKey,
    pub primitive: FunctionPrimitiveKey,
    pub kind: FunctionKind,
    pub options: FunctionOptions,
}

/// Self-contained portable function binding result returned by the host function binder.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalFunctionBinding {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    pub key_name: SymbolId,
    pub key_version: u32,
    pub primitive_name: SymbolId,
    pub primitive_version: u32,
    pub kind: FunctionKind,
    pub options: FunctionOptions,
    pub coercions: Vec<Option<DataTypeId>>,
    pub argument_constants: Vec<Option<TypedValue>>,
    pub return_field: Field,
    pub properties: ExpressionProperties,
    pub folded_literal: Option<TypedValue>,
    pub expansion: Option<Box<ExpressionFragment>>,
}

/// Argument descriptor supplied to function contract resolution.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ArgumentDescriptor {
    pub field: Field,
    pub constant: Option<TypedValue>,
}

/// Coercion requested for one function argument.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ArgumentCoercion {
    Identity,
    Cast(DataTypeId),
}

/// Semantic properties returned by scalar function binding.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionProperties {
    pub volatile: bool,
    pub fallible: bool,
    pub strict: bool,
}

/// Result of binding a scalar function primitive contract for a call site.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ScalarFunctionBinding {
    pub coercions: Vec<ArgumentCoercion>,
    pub field: Field,
    pub properties: FunctionProperties,
}

/// Context passed to scalar function contract resolution.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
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
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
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
        definition: &SourceDefinition,
        index: usize,
    ) -> LookupMatch<SourceId> {
        if existing.key == definition.key {
            if existing.schema == definition.schema
                && existing.capabilities == definition.capabilities
            {
                LookupMatch::Matched(SourceId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_source(&self, definition: &SourceDefinition) -> LookupMatch<SourceId> {
        for (i, existing) in self.sources.iter().enumerate() {
            let outcome = Self::match_source_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }

    pub fn add_source(&mut self, definition: SourceDefinition) -> PlanResult<SourceId> {
        match self.find_source(&definition) {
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
        self.sources.push(definition);
        Ok(SourceId(next as u32))
    }

    fn match_snapshot_entry(
        existing: &SnapshotDefinition,
        definition: &SnapshotDefinition,
        index: usize,
    ) -> LookupMatch<SnapshotId> {
        if existing.source == definition.source && existing.key == definition.key {
            if existing.metadata == definition.metadata {
                LookupMatch::Matched(SnapshotId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_snapshot(&self, definition: &SnapshotDefinition) -> LookupMatch<SnapshotId> {
        for (i, existing) in self.snapshots.iter().enumerate() {
            let outcome = Self::match_snapshot_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }

    pub fn add_snapshot(&mut self, definition: SnapshotDefinition) -> PlanResult<SnapshotId> {
        if (definition.source.0 as usize) >= self.sources.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        match self.find_snapshot(&definition) {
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
        self.snapshots.push(definition);
        Ok(SnapshotId(next as u32))
    }

    fn match_function_entry(
        existing: &FunctionDefinition,
        definition: &FunctionDefinition,
        index: usize,
    ) -> LookupMatch<FunctionId> {
        if existing.key == definition.key {
            if existing.primitive == definition.primitive
                && existing.kind == definition.kind
                && existing.options == definition.options
            {
                LookupMatch::Matched(FunctionId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_function(&self, definition: &FunctionDefinition) -> LookupMatch<FunctionId> {
        for (i, existing) in self.functions.iter().enumerate() {
            let outcome = Self::match_function_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }

    pub fn add_function(&mut self, definition: FunctionDefinition) -> PlanResult<FunctionId> {
        match self.find_function(&definition) {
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
        self.functions.push(definition);
        Ok(FunctionId(next as u32))
    }

    pub fn source(&self, id: SourceId) -> Option<&SourceDefinition> {
        self.sources.get(id.0 as usize)
    }

    /// Checked lookup verifying that the snapshot belongs to the given source.
    pub fn snapshot(
        &self,
        source_id: SourceId,
        snapshot_id: SnapshotId,
    ) -> Option<&SnapshotDefinition> {
        let definition = self.snapshots.get(snapshot_id.0 as usize)?;
        if definition.source == source_id {
            Some(definition)
        } else {
            None
        }
    }

    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        self.functions.get(id.0 as usize)
    }
}

impl Default for PlanResources {
    fn default() -> Self {
        Self::new()
    }
}
