// SPDX-License-Identifier: Apache-2.0

mod access;
mod builder;
mod command;
mod compact;
mod compare;
mod context;
mod data_type;
mod deferred;
mod expression;
mod fragment;
mod id;
mod metadata;
mod origin;
mod relation;
pub mod remap;
mod resources;
mod symbol;
mod validate;
mod value;

use alloc::vec::Vec;

pub use crate::graph::command::{
    AlterDatabase, AlterDatabaseOperation, AlterTable, AlterTableOperation, AlterView,
    AlterViewOperation, AnalyzeTable, AnalyzeTables, Assignment, BucketBy, CacheCommand,
    CacheTable, CallProcedure, CallTableProcedure, CatalogCommand, Checkpoint, CloneTable,
    ColumnChange, ColumnMapping, ColumnPath, ColumnPosition, Command, CommandEffects, CommandKind,
    CommandOption, CommandPhysicalRequirements, CommandResultCardinality, CommandResultContract,
    CommandResultProduction, CommandSortOrder, CommentOnCatalog, CommentOnColumn,
    CommentOnDatabase, CommentOnTable, ConvertTable, CreateCatalog, CreateDatabase, CreateTable,
    CreateTableMode, CreateTemporaryView, CreateView, DatabaseExists, Delete, DescribeCatalog,
    DescribeDatabase, DescribeFunction, DescribeQuery, DescribeTable, DisplayCommand, DropDatabase,
    DropFunction, DropTable, DropTemporaryView, DropView, DynamicExpression, DynamicExpressionRole,
    DynamicExpressionStatus, Explain, ExplainMode, ExpressionScope, ExpressionUseContext,
    FunctionExists, GetDatabase, GetFunction, GetTable, HtmlString, Insert, InsertMode, IsCached,
    ListCatalogs, ListColumns, ListDatabases, ListFunctions, ListTables, ListViews, Load,
    MaintenanceCommand, Merge, MergeActionKind, MergeClause, MergeClauseKind, ObjectName,
    OutputMode, PartitionColumn, PartitionItem, PartitionSpec, PartitionTransform, PathTarget,
    ProcedureCommand, ProcedureTarget, RecoverPartitions, RefreshByPath, RefreshFunction,
    RefreshTable, RegisterFunction, RegisterTableFunction, ReplaceOn, ReplaceUsing, ReplaceWhere,
    ResetVariable, SchemaBinding, ScopeInput, ScopedExpression, SessionCommand, SetCurrentCatalog,
    SetCurrentDatabase, SetCurrentNamespace, SetVariable, ShowCreateTable, ShowFunctions,
    ShowPartitions, ShowString, ShowTableExtended, ShowTableProperties, ShowTables, SinkTarget,
    SnapshotReferenceCreateMode, SnapshotReferenceOperation, SnapshotReferenceType, StartStream,
    StorageLevel, StreamingCommand, StreamingSink, TableColumnDefinition, TableColumnIdentity,
    TableConstraint, TableContents, TableDefinition, TableExists, TableFileFormat, TableLike,
    TableRowFormat, TableTemporal, TargetRelation, Truncate, UncacheTable, Update,
    ViewColumnDefinition, WriteCommand, WriteDistribution, WriteExistencePolicy, WriteInput,
    WriteOptions, WritePublication, WriteSaveMode, WriteSortColumn, WriteSortRequirement,
    WriteTarget,
};
pub use crate::graph::compare::{
    ExpressionComparePolicy, expression_is_deterministic_for_grouping, expression_is_safe_to_share,
    expressions_equal, expressions_equal_bound, expressions_equal_bound_display_key,
    expressions_equal_syntax,
};
pub use crate::graph::context::{
    PlanContext, PlanningOptions, SemanticOptions, StoreAssignmentPolicy,
};
pub use crate::graph::data_type::{
    Attribute, DataType, Field, IntervalUnit, RelationSchema, Schema, TimeUnit, TimestampZone,
    UnionField, UnionMode,
};
pub use crate::graph::deferred::Deferred;
pub use crate::graph::expression::fragment::{
    CompactTableBuilder, ExpressionFragment, ImportedFunctionBinding,
};
pub use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, BinaryOperator, BinaryOperatorKind, CallArgument, CaseExpression,
    CastExpression, CastNaming, ColumnReference, Expression, ExpressionKind, ExpressionProperties,
    FunctionCall, FunctionInvocationCapabilities, FunctionSyntax, GeneratorOutputShape,
    GetStructField, GroupingSetExpression, HigherOrderSignature, InListExpression, InputSlot,
    LambdaExpression, LambdaParameter, LikeExpression, MultiAliasSyntax, SelectItem,
    SortOrderExpression, SubqueryRefKind, TemporalLiteralKind, UnaryOperator, UnresolvedColumn,
    UpdateFields, WildcardOptions, WildcardReplaceColumn, WindowExpression, WindowFrame,
    WindowFrameBoundary, WindowFrameKind, WindowSpec,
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
    Aggregate, AggregateMode, AggregateOutputSlot, AggregateSlotMapping, Buffer, ColumnStatistics,
    Cooperative, Distinct, Empty, ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode,
    ExchangeRead, ExchangeWrite, Filter, Generate, Hint, Join, JoinCondition, JoinCriteriaSyntax,
    JoinDataType, JoinKeyPair, JoinKind, JoinPartitionMode, JoinStrategy, LateralJoin, Limit,
    LocalLimit, LocalRelation, MonotonicId, NamedWindows, OutputRequirement,
    OutputRequirementDistribution, PartitionedTopK, PivotSyntax, PivotValueSyntax, PlanIdScope,
    Project, PushedFilter, Range, Relation, RelationExtension, RelationKind, RelationStatistics,
    Repartition, RepartitionKind, ResolvedPivotData, ResolvedPivotValue, Sample, SampleFraction,
    Scan, ScanRead, ScanStatistics, SchemaPivot, SeededRandom, SeededRandomColumn, SetOpKind,
    SetOperation, SharedCteRef, SnapshotSelector, Sort, SourceOption, SourceSyntax,
    SparkPartitionId, StatisticPrecision, SubqueryAlias, SurfaceRelationOp, TableSampleMethod,
    Tail, TaskPlacement, UnpivotSyntax, UnpivotValueSyntax, ValueReplacement, Values, WindowItem,
    WindowRelation, WindowTopNKind, WithCtes, WithParameters, WithRelations,
};
pub use crate::graph::resources::{
    ArgumentCoercion, ArgumentDescriptor, ExternalFunctionBinding, FunctionContext,
    FunctionDefinition, FunctionKey, FunctionKind, FunctionOptions, FunctionPrimitiveKey,
    FunctionProperties, PlanResources, ScalarFunctionBinding, SnapshotDefinition, SnapshotKey,
    SnapshotMetadata, SourceCapabilities, SourceDefinition, SourceKey,
};
pub use crate::graph::symbol::SymbolTable;
pub use crate::graph::value::{TypedValue, Value, ValueStore};

/// Root entry of a `PlanGraph`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PlanRoot {
    Relation(RelationId),
    Command(CommandId),
}

/// Unified arena-backed query plan graph.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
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
