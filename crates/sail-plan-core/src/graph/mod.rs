// SPDX-License-Identifier: Apache-2.0

mod access;
mod builder;
pub mod command;
mod compact;
pub mod context;
pub mod data_type;
pub mod deferred;
pub mod expression;
pub mod fragment;
pub mod id;
pub mod metadata;
pub mod origin;
pub mod relation;
pub mod resources;
pub mod symbol;
mod validate;
pub mod value;

use alloc::vec::Vec;

pub use crate::graph::command::{Command, CommandEffect, CommandKind};
pub use crate::graph::context::{PlanContext, PlanningOptions, SemanticOptions};
pub use crate::graph::data_type::{
    Attribute, DataType, Field, IntervalUnit, RelationSchema, Schema, TimeUnit, TimestampZone,
    UnionField, UnionMode,
};
pub use crate::graph::deferred::{Deferred, NoSyntax};
pub use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, BinaryOperator, BinaryOperatorKind, CallArgument, CastExpression,
    CastNaming, ColumnReference, Expression, ExpressionKind, ExpressionProperties, FunctionCall,
    FunctionSyntax, InputSlot, SelectItem, UnaryOperator, UnresolvedColumn,
};
pub use crate::graph::fragment::{
    ExchangeDependency, FragmentInput, FragmentOutputContract, FragmentRoot, PlanFragment,
};
pub use crate::graph::id::{
    AttributeId, CommandId, CteId, DataTypeId, ExpressionId, FieldPosition, FragmentInputId,
    FunctionId, InputIndex, LambdaId, OriginId, RelationId, SiteId, SnapshotId, SourceId,
    SubqueryId, SymbolId, ValueId,
};
pub use crate::graph::metadata::{Metadata, MetadataEntry};
pub use crate::graph::origin::Origin;
pub use crate::graph::relation::{
    Empty, ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead,
    ExchangeWrite, Filter, Project, PushedFilter, Relation, RelationKind, Scan, ScanRead,
    SnapshotSelector, SourceOption, SourceSyntax, SubqueryAlias, TaskPlacement,
};
pub use crate::graph::resources::{
    ArgumentCoercion, ArgumentDescriptor, FunctionContext, FunctionDefinition, FunctionKey,
    FunctionOptions, FunctionPrimitiveKey, FunctionProperties, PlanResources,
    ScalarFunctionResolution, SnapshotDefinition, SnapshotKey, SnapshotMetadata,
    SourceCapabilities, SourceDefinition, SourceKey,
};
pub use crate::graph::symbol::SymbolTable;
pub use crate::graph::value::{TypedValue, Value, ValueStore};

/// Root entry of a `PlanGraph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanRoot {
    Relation(RelationId),
    Command(CommandId),
}

/// Unified arena-backed query plan graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanGraph {
    root: PlanRoot,
    context: PlanContext,
    symbols: SymbolTable,
    data_types: Vec<DataType>,
    values: ValueStore,
    expressions: Vec<Expression>,
    relations: Vec<Relation>,
    commands: Vec<Command>,
    resources: PlanResources,
    next_attribute_id: u32,
    next_site_id: u32,
}
