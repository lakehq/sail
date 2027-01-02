// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;
use core::mem::replace;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::Origin;

use crate::runtime::messages::{
    Request, RequestId, RequestKind, RequestPayload, Response, ResponsePayload, ScopeId,
};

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
        let active_scopes = vec![ScopeId(0)];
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
        let mut scopes = replace(&mut self.retired_scopes, Vec::new());
        #[expect(clippy::mem_replace_with_default)]
        let active = replace(&mut self.active_scopes, Vec::new());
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
        let requests = replace(&mut self.pending_requests, Vec::new());
        #[expect(clippy::mem_replace_with_default)]
        let retired = replace(&mut self.retired_scopes, Vec::new());
        (requests, retired)
    }

    pub(crate) fn validate_responses(
        &mut self,
        responses: Vec<Response>,
    ) -> PlanResult<ResponseBatch> {
        #[expect(clippy::mem_replace_with_default)]
        let expectations = replace(&mut self.expectations, Vec::new());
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
struct RequestExpectation {
    id: RequestId,
    scope: ScopeId,
    kind: RequestKind,
    origin: Origin,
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
            Some(expectation) => expectation.origin,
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
