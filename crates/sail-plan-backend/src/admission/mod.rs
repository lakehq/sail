// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::ExpressionKind;
use sail_plan_core::graph::id::{ExpressionId, RelationId, SnapshotId, SourceId};
use sail_plan_core::graph::relation::RelationKind;
use sail_plan_core::graph::{PlanGraph, PlanRoot};

use crate::arrow::{
    relation_schema_to_arrow, resolve_symbol, schema_to_arrow, validate_arrow_schema_match,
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
        let reachable_relations = graph.reachable_relations();
        for (i, &is_reachable) in reachable_relations.iter().enumerate() {
            if !is_reachable {
                continue;
            }
            let Some(relation) = graph.relation(RelationId(i as u32)) else {
                return Err(PlanBackendError::Admission(format!(
                    "missing reachable relation {i}"
                )));
            };
            if let RelationKind::Scan(scan) = &relation.kind {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanBackendError::Admission(
                        "scan has unresolved source at admission".to_string(),
                    ));
                };
                let Deferred::Ready(snapshot_id) = scan.snapshot else {
                    return Err(PlanBackendError::Admission(
                        "scan has unresolved snapshot at admission".to_string(),
                    ));
                };
                let key = build_binding_key(&graph, source_id, snapshot_id)?;
                let pinned = lease.get_source(&key).ok_or_else(|| {
                    PlanBackendError::MissingBinding(format!(
                        "scan source {}:{} (snapshot {:?}) missing from execution lease",
                        key.format, key.identifier, key.snapshot_version
                    ))
                })?;
                let source = graph.resources().source(source_id).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid source id {}", source_id.0))
                })?;
                let declared_schema =
                    schema_to_arrow(graph.symbols(), graph.types(), &source.schema)?;
                validate_arrow_schema_match(pinned.arrow_schema.as_ref(), &declared_schema)?;
            }
        }

        // Verify every reachable function call references a primitive supported by the kernel registry.
        let reachable_expressions = graph.reachable_expressions();
        for (i, &is_reachable) in reachable_expressions.iter().enumerate() {
            if !is_reachable {
                continue;
            }
            let Some(expression) = graph.expression(ExpressionId(i as u32)) else {
                return Err(PlanBackendError::Admission(format!(
                    "missing reachable expression {i}"
                )));
            };
            if let ExpressionKind::FunctionCall(call) = &expression.kind {
                let Deferred::Ready(function_id) = call.function else {
                    return Err(PlanBackendError::Admission(
                        "unresolved function call at admission".to_string(),
                    ));
                };
                let definition = graph.resources().function(function_id).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
                })?;
                let primitive_name = resolve_symbol(graph.symbols(), definition.primitive.name)?;
                if !kernels.supports_primitive(&primitive_name, definition.primitive.version) {
                    return Err(PlanBackendError::MissingKernel {
                        name: primitive_name,
                        version: definition.primitive.version,
                    });
                }
            }
        }

        let output_schema = match graph.root() {
            PlanRoot::Relation(relation_id) => {
                let relation = graph.relation(relation_id).ok_or_else(|| {
                    PlanBackendError::Admission(format!("invalid root relation {}", relation_id.0))
                })?;
                let Deferred::Ready(relation_schema) = &relation.schema else {
                    return Err(PlanBackendError::Admission(
                        "root relation schema is not ready at admission".to_string(),
                    ));
                };
                Arc::new(relation_schema_to_arrow(
                    graph.symbols(),
                    graph.types(),
                    relation_schema,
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
    source_id: SourceId,
    snapshot_id: Option<SnapshotId>,
) -> PlanBackendResult<ResourceBindingKey> {
    let source = graph
        .resources()
        .source(source_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid source id {}", source_id.0)))?;
    let format = resolve_symbol(graph.symbols(), source.key.format)?;
    let identifier = resolve_symbol(graph.symbols(), source.key.identifier)?;
    let snapshot_version = match snapshot_id {
        Some(snapshot_id) => {
            let snapshot = graph
                .resources()
                .snapshot(source_id, snapshot_id)
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "invalid snapshot id {} for source {}",
                        snapshot_id.0, source_id.0
                    ))
                })?;
            Some(resolve_symbol(graph.symbols(), snapshot.key.version)?)
        }
        None => None,
    };
    Ok(ResourceBindingKey {
        format,
        identifier,
        snapshot_version,
    })
}
