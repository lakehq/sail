// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalFunctionBinding, ExternalPivotResolution,
    ResolvedSourcePayload,
};
use sail_plan_core::error::{PlanError, PlanResult};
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
        options: Vec<DecodedSourceOption>,
        relation: RelationId,
    },
    DynamicTable {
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
    TimestampExpression {
        expression: ExpressionId,
        fragment: ExpressionFragment,
    },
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

/// Self-contained descriptor for one argument in a `FunctionBindLookupRequest`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct FunctionBindArgumentDescriptor {
    pub field: Field,
    pub alias: Option<String>,
    pub lambda_params: Option<Vec<String>>,
    pub literal_value: Option<TypedValue>,
    pub constant_fragment: Option<ExpressionFragment>,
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

/// One external request emitted by the engine on suspension.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct Request {
    pub id: RequestId,
    pub operation_id: u64,
    pub scope: ScopeId,
    pub kind: RequestKind,
    pub payload: RequestPayload,
}

/// Provider response for a `PlanScanRead` request.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ScanReadLookupResponse {
    pub filter_statuses: Vec<FilterPushdownStatus>,
    pub partition_count: u32,
}

/// Host preparation response for a `PrepareCommand` request.
/// Host preparation pins execution builders externally and reports whether the prepared builder
/// requires a driver handle before `PlanEffects` selects `TaskPlacement`.
#[derive(Clone, Copy, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommandPrepareResponse {
    pub requires_driver_handle: Option<bool>,
}

/// Typed payload returned by the service for one request.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub enum ResponsePayload {
    SourceResolved(ResolvedSourcePayload),
    FunctionDiscovered(FunctionInvocationCapabilities),
    PivotResolved(ExternalPivotResolution),
    FunctionBound(ExternalFunctionBinding),
    CommandAnalyzed(ExternalCommandAnalysis),
    ScanReadPlanned(ScanReadLookupResponse),
    CommandPrepared(CommandPrepareResponse),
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

/// Single-use ticket connecting a suspended request to its expected response.
/// Private fields and no `Clone` or `Copy` prevent forging or reusing a slot.
pub(crate) struct RequestSlot {
    index: usize,
    id: RequestId,
    origin: Origin,
}

/// Validated, immutable batch of responses for one resume step.
pub(crate) struct ResponseBatch(Vec<Response>);

impl ResponseBatch {
    pub(crate) fn get(&self, slot: RequestSlot) -> PlanResult<&Response> {
        let Some(response) = self.0.get(slot.index) else {
            return Err(PlanError::InvalidResponse {
                origin: slot.origin,
            });
        };
        if response.id == slot.id {
            Ok(response)
        } else {
            Err(PlanError::InvalidResponse {
                origin: slot.origin,
            })
        }
    }
}

/// Expected metadata recorded by the engine for each issued request in the pending batch.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub(crate) struct RequestExpectation {
    pub(crate) id: RequestId,
    pub(crate) scope: ScopeId,
    pub(crate) kind: RequestKind,
    pub(crate) origin: Origin,
}

/// Shared planning runtime owning request sequence numbers, scopes, expectations, and pending batches.
pub(crate) struct PlanningRuntime {
    operation_id: u64,
    current_scope: ScopeId,
    next_scope_id: u32,
    next_request_id: u64,
    active_scopes: Vec<ScopeId>,
    pending_requests: Vec<Request>,
    expectations: Vec<RequestExpectation>,
    retired_scopes: Vec<ScopeId>,
}

impl PlanningRuntime {
    pub(crate) fn new(operation_id: u64) -> Self {
        let active_scopes = alloc::vec![ScopeId(0)];
        Self {
            operation_id,
            current_scope: ScopeId(0),
            next_scope_id: 1,
            next_request_id: 1,
            active_scopes,
            pending_requests: Vec::new(),
            expectations: Vec::new(),
            retired_scopes: Vec::new(),
        }
    }

    pub(crate) fn current_scope(&self) -> ScopeId {
        self.current_scope
    }

    pub(crate) fn open_child_scope(&mut self, origin: Origin) -> PlanResult<ScopeId> {
        let Some(next) = self.next_scope_id.checked_add(1) else {
            return Err(PlanError::ResourceLimit { origin });
        };
        let scope = ScopeId(self.next_scope_id);
        self.next_scope_id = next;
        self.active_scopes.push(scope);
        self.current_scope = scope;
        Ok(scope)
    }

    pub(crate) fn retire_scope(&mut self, scope: ScopeId) {
        remove_active_scope(&mut self.active_scopes, scope);
        self.retired_scopes.push(scope);
        if self.current_scope.0 == scope.0 {
            self.current_scope = if self.active_scopes.is_empty() {
                ScopeId(0)
            } else {
                self.active_scopes[self.active_scopes.len() - 1]
            };
        }
    }

    pub(crate) fn cancel(&mut self) -> Vec<ScopeId> {
        #[expect(clippy::mem_replace_with_default)]
        let mut scopes = core::mem::replace(&mut self.retired_scopes, Vec::new());
        #[expect(clippy::mem_replace_with_default)]
        let active = core::mem::replace(&mut self.active_scopes, Vec::new());
        let mut i = 0usize;
        while i < active.len() {
            scopes.push(active[i]);
            i += 1;
        }
        self.pending_requests.clear();
        self.expectations.clear();
        scopes
    }

    pub(crate) fn request(
        &mut self,
        kind: RequestKind,
        origin: Origin,
        payload: RequestPayload,
    ) -> PlanResult<RequestSlot> {
        self.request_in_scope(self.current_scope, kind, origin, payload)
    }

    pub(crate) fn request_in_scope(
        &mut self,
        scope: ScopeId,
        kind: RequestKind,
        origin: Origin,
        payload: RequestPayload,
    ) -> PlanResult<RequestSlot> {
        let Some(next_id) = self.next_request_id.checked_add(1) else {
            return Err(PlanError::ResourceLimit { origin });
        };
        let id = RequestId(self.next_request_id);
        self.next_request_id = next_id;
        let index = self.pending_requests.len();
        self.pending_requests.push(Request {
            id,
            operation_id: self.operation_id,
            scope,
            kind,
            payload,
        });
        self.expectations.push(RequestExpectation {
            id,
            scope,
            kind,
            origin,
        });
        Ok(RequestSlot { index, id, origin })
    }

    pub(crate) fn has_pending_requests(&self) -> bool {
        !self.pending_requests.is_empty()
    }

    pub(crate) fn take_pending_batch(&mut self) -> (Vec<Request>, Vec<ScopeId>) {
        #[expect(clippy::mem_replace_with_default)]
        let requests = core::mem::replace(&mut self.pending_requests, Vec::new());
        #[expect(clippy::mem_replace_with_default)]
        let retired = core::mem::replace(&mut self.retired_scopes, Vec::new());
        (requests, retired)
    }

    pub(crate) fn validate_responses(
        &mut self,
        responses: Vec<Response>,
    ) -> PlanResult<ResponseBatch> {
        #[expect(clippy::mem_replace_with_default)]
        let expectations = core::mem::replace(&mut self.expectations, Vec::new());
        if let Some(mismatch_origin) = find_response_mismatch_origin(
            expectations.as_slice(),
            responses.as_slice(),
            self.operation_id,
        ) {
            return Err(PlanError::InvalidResponse {
                origin: mismatch_origin,
            });
        }
        Ok(ResponseBatch(responses))
    }
}

fn remove_active_scope(active: &mut Vec<ScopeId>, scope: ScopeId) {
    let mut kept = Vec::with_capacity(active.len());
    let mut i = 0usize;
    while i < active.len() {
        if active[i] != scope {
            kept.push(active[i]);
        }
        i += 1;
    }
    *active = kept;
}

fn find_response_mismatch_origin(
    expectations: &[RequestExpectation],
    responses: &[Response],
    operation_id: u64,
) -> Option<Origin> {
    if responses.len() != expectations.len() {
        let origin = match expectations.first() {
            Some(e) => e.origin,
            None => Origin::none(),
        };
        return Some(origin);
    }
    for (i, expectation) in expectations.iter().enumerate() {
        if !is_matching_response(expectation, &responses[i], operation_id) {
            return Some(expectation.origin);
        }
    }
    None
}

fn is_matching_response(
    expectation: &RequestExpectation,
    response: &Response,
    operation_id: u64,
) -> bool {
    if response.id != expectation.id
        || response.operation_id != operation_id
        || response.scope != expectation.scope
        || response.kind != expectation.kind
    {
        return false;
    }
    matches!(
        (expectation.kind, &response.payload),
        (
            RequestKind::ResolveSource,
            ResponsePayload::SourceResolved(_)
        ) | (
            RequestKind::DiscoverFunction,
            ResponsePayload::FunctionDiscovered(_)
        ) | (RequestKind::ResolvePivot, ResponsePayload::PivotResolved(_))
            | (RequestKind::BindFunction, ResponsePayload::FunctionBound(_))
            | (
                RequestKind::CommandAnalysis,
                ResponsePayload::CommandAnalyzed(_)
            )
            | (
                RequestKind::PlanScanRead,
                ResponsePayload::ScanReadPlanned(_)
            )
            | (
                RequestKind::PrepareCommand,
                ResponsePayload::CommandPrepared(_)
            )
    )
}
