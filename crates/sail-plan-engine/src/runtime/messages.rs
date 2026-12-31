// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalFunctionBinding, ExternalPivotResolution,
    ResolvedSourcePayload,
};
use sail_plan_core::graph::{
    CommandId, DataType, ExpressionFragment, ExpressionId, Field, FunctionInvocationCapabilities,
    Origin, PlanGraph, RelationId, Schema, SiteId, SymbolTable, TypedValue, ValueStore,
};
use sail_plan_optimizer::physical::FilterPushdownStatus;

/// Monotonic identifier unique to one request within an operation.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct RequestId(pub u64);

/// Resource scope identifier for speculative attempts and cleanup.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq, PartialOrd, Ord, Hash))]
pub struct ScopeId(pub u32);

/// Classification of an external planning request.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum RequestKind {
    ResolveSource,
    DiscoverFunction,
    ResolvePivot,
    BindFunction,
    CommandAnalysis,
    PlanScanRead,
    PrepareCommand,
}

/// One external request emitted by the engine on suspension.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct Request {
    pub id: RequestId,
    pub operation_id: u64,
    pub scope: ScopeId,
    pub kind: RequestKind,
    pub payload: RequestPayload,
}

/// Request payload issued by the engine to the service.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum RequestPayload {
    ResolveSource(SourceLookupRequest),
    DiscoverFunction(FunctionDiscoverLookupRequest),
    ResolvePivot(PivotLookupRequest),
    BindFunction(FunctionBindLookupRequest),
    AnalyzeCommand(CommandAnalysisRequest),
    PlanScanRead(ScanReadLookupRequest),
    PrepareCommand(CommandPrepareRequest),
}

/// One external response delivered back to the engine on resumption.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct Response {
    pub id: RequestId,
    pub operation_id: u64,
    pub scope: ScopeId,
    pub kind: RequestKind,
    pub payload: ResponsePayload,
}

/// Typed payload returned by the service for one request.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum ResponsePayload {
    SourceResolved(ResolvedSourcePayload),
    FunctionDiscovered(FunctionDiscoveryResponse),
    PivotResolved(ExternalPivotResolution),
    FunctionBound(ExternalFunctionBinding),
    CommandAnalyzed(ExternalCommandAnalysis),
    ScanReadPlanned(ScanReadLookupResponse),
    CommandPrepared(CommandPrepareResponse),
}

/// Host discovery response for one pending function call.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionDiscoveryResponse {
    pub capabilities: FunctionInvocationCapabilities,
    pub output_field_names: Vec<String>,
}

impl FunctionDiscoveryResponse {
    pub fn from_capabilities(capabilities: FunctionInvocationCapabilities) -> Self {
        Self {
            capabilities,
            output_field_names: Vec::new(),
        }
    }
}

/// Request payload asking the service to resolve a table, view, data source, local relation,
/// extension, or command action.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct SourceLookupRequest {
    pub site: SiteId,
    pub origin: Origin,
    pub syntax: SourceLookupSyntax,
    pub selector: SnapshotLookupSelector,
    pub metadata_references: Vec<Vec<String>>,
    pub use_temp_view_schema_stub: bool,
}

/// Decoded source syntax sent to the service for asynchronous catalog or provider lookup.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum SourceLookupSyntax {
    NamedTable {
        name: Vec<String>,
        options: Vec<DecodedSourceOption>,
    },
    DataSource {
        format: Option<String>,
        schema: Option<SourceSchemaDescriptor>,
        paths: Vec<String>,
        options: Vec<DecodedSourceOption>,
        is_streaming: bool,
    },
    TableFunction {
        name: Vec<String>,
        arguments: Option<Box<ExpressionFragment>>,
        argument_names: Vec<Option<String>>,
        table_arguments: Vec<Option<Box<PlanGraph>>>,
        options: Vec<DecodedSourceOption>,
        relation: RelationId,
    },
    DynamicTable {
        name_expression: Option<Box<ExpressionFragment>>,
        options: Vec<DecodedSourceOption>,
        relation: RelationId,
    },
    LocalRelation {
        binding_id: String,
    },
    Extension {
        kind: String,
        relation: RelationId,
        payload_id: u32,
    },
    Command {
        command_fragment: Box<PlanGraph>,
    },
}

/// Decoded key-value source option sent to the service.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct DecodedSourceOption {
    pub key: String,
    pub value: String,
}

/// Self-contained portable schema descriptor carried on `SourceLookupSyntax::DataSource`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct SourceSchemaDescriptor {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub schema: Schema,
}

/// Decoded snapshot selector sent to the service.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum SnapshotLookupSelector {
    Latest,
    Version(i64),
    TimestampMicroseconds(i64),
    BranchOrTag(String),
    VersionExpression {
        expression: ExpressionId,
        fragment: ExpressionFragment,
    },
    VersionGraph {
        expression: ExpressionId,
        graph: Box<PlanGraph>,
    },
    TimestampExpression {
        expression: ExpressionId,
        fragment: ExpressionFragment,
    },
    TimestampGraph {
        expression: ExpressionId,
        graph: Box<PlanGraph>,
    },
}

/// Request payload asking the service to discover invocation capabilities for one pending call
/// before desugaring.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct FunctionDiscoverLookupRequest {
    pub site: SiteId,
    pub expression: ExpressionId,
    pub origin: Origin,
    pub name: Vec<String>,
    pub inline_id: Option<u32>,
    pub inline_is_aggregate: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
}

/// Request payload carrying a closed portable subgraph rooted at a pending `PivotSyntax` node so
/// the host can resolve input schema, pivot key types, aggregate fields, and explicit or
/// distinct pivot values in a dedicated child scope.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PivotLookupRequest {
    pub site: SiteId,
    pub relation: RelationId,
    pub origin: Origin,
    pub pivot_fragment: Box<PlanGraph>,
}

/// Request payload asking the service to bind one function call contract against `sail-plan-function`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct FunctionBindLookupRequest {
    pub site: SiteId,
    pub expression: ExpressionId,
    pub origin: Origin,
    pub name: Vec<String>,
    pub inline_id: Option<u32>,
    pub discovered_target_handle: Option<u32>,
    pub is_distinct: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub has_filter: bool,
    pub has_order_by: bool,
    pub is_window: bool,
    pub is_generator: bool,
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    pub arguments: Vec<FunctionBindArgumentDescriptor>,
    pub order_by_fields: Vec<Field>,
}

/// Self-contained descriptor for one argument in a `FunctionBindLookupRequest`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct FunctionBindArgumentDescriptor {
    pub field: Field,
    pub alias: Option<String>,
    pub is_column: bool,
    pub lambda_parameters: Option<Vec<String>>,
    pub literal_value: Option<TypedValue>,
    pub constant_fragment: Option<ExpressionFragment>,
}

/// Request payload asking the service to negotiate filter pushdown and partitioning for one scan.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ScanReadLookupRequest {
    pub site: SiteId,
    pub scan_relation: RelationId,
    pub origin: Origin,
    pub source_format: String,
    pub source_identifier: String,
    pub snapshot_version: Option<String>,
    pub candidate_indices: Vec<u32>,
    pub filter_fragment: Option<ExpressionFragment>,
}

/// Request payload asking the service to perform scheduled post-input semantic command
/// analysis (evolved schemas, provider write requirements, dynamic metadata expressions,
/// option-derived write normalization, and dynamically introduced relational inputs) before
/// optimization and physical planning.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct CommandAnalysisRequest {
    pub site: SiteId,
    pub command: CommandId,
    pub origin: Origin,
    pub round: u8,
    pub command_fragment: Box<PlanGraph>,
}

/// Request payload asking the service to prepare host execution resources for one command
/// after analysis, optimization, and column binding are complete.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct CommandPrepareRequest {
    pub site: SiteId,
    pub command: CommandId,
    pub origin: Origin,
    pub for_explain: bool,
    pub command_fragment: Box<PlanGraph>,
}

/// Provider response for a `PlanScanRead` request.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ScanReadLookupResponse {
    pub filter_statuses: Vec<FilterPushdownStatus>,
    pub partition_count: u32,
    pub statistics: sail_plan_core::graph::ScanStatistics,
    pub is_file_scan: bool,
    pub supports_limit_pushdown: bool,
}

impl ScanReadLookupResponse {
    pub fn simple(filter_statuses: Vec<FilterPushdownStatus>, partition_count: u32) -> Self {
        Self {
            filter_statuses,
            partition_count,
            statistics: sail_plan_core::graph::ScanStatistics::unknown(),
            is_file_scan: false,
            supports_limit_pushdown: false,
        }
    }
}

/// Host preparation response for a `PrepareCommand` request.
/// Host preparation pins execution builders externally and reports whether the prepared builder
/// requires a driver handle before `PlanEffects` selects `TaskPlacement`.
#[derive(Clone, Copy, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandPrepareResponse {
    pub requires_driver_handle: Option<bool>,
}
