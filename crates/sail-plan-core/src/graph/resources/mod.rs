// SPDX-License-Identifier: Apache-2.0

mod store;

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::graph::data_type::{DataType, Field, Schema};
use crate::graph::expression::fragment::ExpressionFragment;
use crate::graph::expression::{ExpressionProperties, GeneratorOutputShape};
use crate::graph::id::{DataTypeId, SourceId, SymbolId};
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

#[cfg(not(lean))]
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
    /// Optional primary-key column positions (0-based in `schema.fields`) relied upon for
    /// unique-key inference (for example Iceberg `identifier-fields` with `rely=true`).
    pub primary_key: Vec<u32>,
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

impl FunctionPrimitiveKey {
    /// Default version for built-in function primitives.
    pub const DEFAULT_VERSION: u32 = 1;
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

#[cfg(not(lean))]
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

/// Collection of immutable external descriptions owned by a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PlanResources {
    pub sources: Vec<SourceDefinition>,
    pub functions: Vec<FunctionDefinition>,
    pub snapshots: Vec<SnapshotDefinition>,
}
