// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::ExpressionKind;
use sail_plan_core::graph::id::{ExpressionId, RelationId};
use sail_plan_core::graph::relation::RelationKind;
use sail_plan_core::graph::{PlanGraph, PlanRoot};

use crate::arrow::{
    relation_schema_to_arrow, schema_to_arrow, symbol_to_str, validate_arrow_schema_match,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::{ExecutionLease, FunctionKernels, ResourceBindingKey};

/// Opaque execution-ready plan that has passed full backend admission rechecks.
/// Only `AdmittedPlan::try_new` can construct this type.
pub struct AdmittedPlan {
    graph: PlanGraph,
    lease: ExecutionLease,
    kernels: Arc<dyn FunctionKernels>,
    output_schema: Arc<ArrowSchema>,
}

impl AdmittedPlan {
    /// Rechecks graph storage, all twelve dispatch constraints, lease bindings, schemas, and
    /// reachable function kernels before allowing execution.
    pub fn try_new(
        graph: PlanGraph,
        lease: ExecutionLease,
        kernels: Arc<dyn FunctionKernels>,
    ) -> PlanBackendResult<Self> {
        if !graph.validate_storage() {
            return Err(PlanBackendError::Admission(
                "graph storage invariants failed at backend admission".to_string(),
            ));
        }
        check_dispatch_constraints(&graph)?;

        // Verify every reachable scan has a matching pinned provider in the execution lease.
        let rel_reach = graph.reachable_relations();
        for (ridx, &is_reach) in rel_reach.iter().enumerate() {
            if !is_reach {
                continue;
            }
            let Some(rel) = graph.relation(RelationId(ridx as u32)) else {
                return Err(PlanBackendError::Admission(format!(
                    "missing reachable relation {ridx}"
                )));
            };
            if let RelationKind::Scan(scan) = &rel.kind {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanBackendError::Admission(
                        "scan has unresolved source at admission".to_string(),
                    ));
                };
                let Deferred::Ready(snapshot_opt) = scan.snapshot else {
                    return Err(PlanBackendError::Admission(
                        "scan has unresolved snapshot at admission".to_string(),
                    ));
                };
                let key = build_binding_key(&graph, source_id, snapshot_opt)?;
                let pinned = lease.get_source(&key).ok_or_else(|| {
                    PlanBackendError::MissingBinding(format!(
                        "scan source {}:{} (snapshot {:?}) missing from execution lease",
                        key.format, key.identifier, key.snapshot_version
                    ))
                })?;
                let source_def = graph.resources().source(source_id).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid source id {}", source_id.0))
                })?;
                let declared_schema =
                    schema_to_arrow(graph.symbols(), graph.types(), &source_def.schema)?;
                validate_arrow_schema_match(pinned.arrow_schema.as_ref(), &declared_schema)?;
            }
        }

        // Verify every reachable function call references a primitive supported by the kernel registry.
        let expr_reach = graph.reachable_expressions();
        for (eidx, &is_reach) in expr_reach.iter().enumerate() {
            if !is_reach {
                continue;
            }
            let Some(expr) = graph.expression(ExpressionId(eidx as u32)) else {
                return Err(PlanBackendError::Admission(format!(
                    "missing reachable expression {eidx}"
                )));
            };
            if let ExpressionKind::FunctionCall(call) = &expr.kind {
                let Deferred::Ready(fid) = call.function else {
                    return Err(PlanBackendError::Admission(
                        "unresolved function call at admission".to_string(),
                    ));
                };
                let fdef = graph.resources().function(fid).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid function id {}", fid.0))
                })?;
                let prim_name = symbol_to_str(graph.symbols(), fdef.primitive.name)?;
                if !kernels.supports_primitive(&prim_name, fdef.primitive.version) {
                    return Err(PlanBackendError::MissingKernel {
                        name: prim_name,
                        version: fdef.primitive.version,
                    });
                }
            }
        }

        let output_schema = match graph.root() {
            PlanRoot::Relation(rid) => {
                let rel = graph.relation(rid).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid root relation {}", rid.0))
                })?;
                let Deferred::Ready(rel_schema) = &rel.schema else {
                    return Err(PlanBackendError::Admission(
                        "root relation schema is not ready at admission".to_string(),
                    ));
                };
                Arc::new(relation_schema_to_arrow(
                    graph.symbols(),
                    graph.types(),
                    rel_schema,
                )?)
            }
            PlanRoot::Command(_) => Arc::new(ArrowSchema::empty()),
        };

        Ok(Self {
            graph,
            lease,
            kernels,
            output_schema,
        })
    }

    pub fn graph(&self) -> &PlanGraph {
        &self.graph
    }

    pub fn lease(&self) -> &ExecutionLease {
        &self.lease
    }

    pub fn kernels(&self) -> &dyn FunctionKernels {
        self.kernels.as_ref()
    }

    pub fn output_schema(&self) -> &Arc<ArrowSchema> {
        &self.output_schema
    }
}

/// Constructs the portable `ResourceBindingKey` for a resolved source and optional snapshot.
pub fn build_binding_key(
    graph: &PlanGraph,
    source_id: sail_plan_core::graph::id::SourceId,
    snapshot_id: Option<sail_plan_core::graph::id::SnapshotId>,
) -> PlanBackendResult<ResourceBindingKey> {
    let source_def = graph
        .resources()
        .source(source_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid source id {}", source_id.0)))?;
    let format = symbol_to_str(graph.symbols(), source_def.key.format)?;
    let identifier = symbol_to_str(graph.symbols(), source_def.key.identifier)?;
    let snapshot_version = match snapshot_id {
        Some(sid) => {
            let snap_def = graph.resources().snapshot(source_id, sid).ok_or_else(|| {
                PlanBackendError::Admission(format!(
                    "invalid snapshot id {} for source {}",
                    sid.0, source_id.0
                ))
            })?;
            Some(symbol_to_str(graph.symbols(), snap_def.key.version)?)
        }
        None => None,
    };
    Ok(ResourceBindingKey {
        format,
        identifier,
        snapshot_version,
    })
}
