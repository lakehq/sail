// SPDX-License-Identifier: Apache-2.0

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq)]
        #[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
        pub struct $name(pub u32);
    };
}

define_id!(
    /// Checked `u32` position within the relation arena of one graph.
    RelationId
);

define_id!(
    /// Checked `u32` position within the command arena of one graph.
    CommandId
);

define_id!(
    /// Checked `u32` position within the expression arena of one graph.
    ExpressionId
);

define_id!(
    /// Checked `u32` position within the data type arena of one graph.
    DataTypeId
);

define_id!(
    /// Checked `u32` position within the value store of one graph.
    ValueId
);

define_id!(
    /// Checked `u32` position within the symbol table of one graph.
    SymbolId
);

define_id!(
    /// Column binding identity, unique within a `RelationSchema`.
    AttributeId
);

define_id!(
    /// Plan occurrence identity tracked across rewrites.
    SiteId
);

define_id!(
    /// Lexical binding identity for a common table expression.
    CteId
);

define_id!(
    /// Lexical binding identity for a subquery result.
    SubqueryId
);

define_id!(
    /// Lexical binding identity for a lambda parameter.
    LambdaId
);

define_id!(
    /// Local index into `PlanResources.sources`.
    SourceId
);

define_id!(
    /// Local index into `PlanResources.snapshots`.
    SnapshotId
);

define_id!(
    /// Local index into `PlanResources.functions`.
    FunctionId
);

define_id!(
    /// Local index into fragment inputs.
    FragmentInputId
);

define_id!(
    /// Index of a child input of a relation operator.
    InputIndex
);

define_id!(
    /// Positional index of a field inside a schema or relation schema.
    FieldPosition
);

define_id!(
    /// Local index into an external `OriginMap`.
    OriginId
);
