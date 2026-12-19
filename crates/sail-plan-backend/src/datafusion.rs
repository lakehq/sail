// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::PlanRoot;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::id::RelationId;
use sail_plan_core::graph::relation::RelationKind;

use crate::admission::AdmittedPlan;
use crate::arrow::{relation_schema_to_arrow, validate_arrow_schema_match};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::empty::build_empty_exec;
use crate::kernel::filter::build_filter_exec;
use crate::kernel::project::build_project_exec;
use crate::kernel::scan::build_scan_exec;

/// Assembles a DataFusion `ExecutionPlan` bottom-up from an admitted `AdmittedPlan` and validates
/// that the resulting plan output schema matches the admitted contract.
pub async fn build_execution_plan(
    admitted: &AdmittedPlan,
    state: &SessionState,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let graph = admitted.graph();
    let PlanRoot::Relation(root_id) = graph.root() else {
        return Err(PlanBackendError::Unsupported(
            "command root execution plan assembly is not yet supported".to_string(),
        ));
    };

    let rel_count = graph.relations().len();
    let rel_reach = graph.reachable_relations();
    let mut built: Vec<Option<Arc<dyn ExecutionPlan>>> = vec![None; rel_count];

    for (ridx, &is_reach) in rel_reach.iter().enumerate() {
        if !is_reach {
            continue;
        }
        let rid = RelationId(ridx as u32);
        let rel = graph
            .relation(rid)
            .ok_or_else(|| PlanBackendError::Admission(format!("invalid relation id {ridx}")))?;
        let Deferred::Ready(rel_schema) = &rel.schema else {
            return Err(PlanBackendError::Admission(format!(
                "relation {ridx} schema is not ready"
            )));
        };
        let expected_schema = Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.types(),
            rel_schema,
        )?);

        let plan: Arc<dyn ExecutionPlan> = match &rel.kind {
            RelationKind::Scan(scan) => {
                build_scan_exec(graph, scan, admitted.lease(), state).await?
            }
            RelationKind::Filter(filter) => {
                let input = built
                    .get(filter.input.0 as usize)
                    .and_then(|p| p.clone())
                    .ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "missing built input relation {} for filter",
                            filter.input.0
                        ))
                    })?;
                build_filter_exec(graph, filter, input, admitted.kernels())?
            }
            RelationKind::Project(project) => {
                let input = built
                    .get(project.input.0 as usize)
                    .and_then(|p| p.clone())
                    .ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "missing built input relation {} for project",
                            project.input.0
                        ))
                    })?;
                build_project_exec(
                    graph,
                    project,
                    expected_schema.as_ref(),
                    input,
                    admitted.kernels(),
                )?
            }
            RelationKind::Empty(empty) => build_empty_exec(empty, Arc::clone(&expected_schema))?,
            RelationKind::SubqueryAlias(_) => {
                return Err(PlanBackendError::Admission(
                    "SubqueryAlias must be removed before physical execution".to_string(),
                ));
            }
            RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_) => {
                return Err(PlanBackendError::Unsupported(
                    "distributed exchange fragment execution is not yet supported".to_string(),
                ));
            }
        };

        built[ridx] = Some(plan);
    }

    let root_plan = built
        .get(root_id.0 as usize)
        .and_then(|p| p.clone())
        .ok_or_else(|| {
            PlanBackendError::Admission(format!("missing built root relation {}", root_id.0))
        })?;

    // Check output schema compatibility against the admitted root schema.
    // Note: DataFusion FilterExec/ProjectionExec may refine nullability from nullable -> non-nullable
    // on certain expressions, while field positions, names, types, and metadata must match.
    let actual_schema = root_plan.schema();
    if let Err(err) =
        validate_arrow_schema_match(actual_schema.as_ref(), admitted.output_schema().as_ref())
    {
        // If only nullability narrowed on a computed column while names, types, and metadata match,
        // verify structural compatibility strictly and allow exact type/name/metadata match.
        let expected = admitted.output_schema();
        if actual_schema.fields().len() != expected.fields().len()
            || actual_schema.metadata() != expected.metadata()
        {
            return Err(err);
        }
        for (act, exp) in actual_schema.fields().iter().zip(expected.fields().iter()) {
            if act.name() != exp.name()
                || act.data_type() != exp.data_type()
                || act.metadata() != exp.metadata()
                || (act.is_nullable() && !exp.is_nullable())
            {
                return Err(err);
            }
        }
    }

    Ok(root_plan)
}
