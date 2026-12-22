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
use crate::kernel::empty::build_empty_execution_plan;
use crate::kernel::filter::build_filter_execution_plan;
use crate::kernel::project::build_project_execution_plan;
use crate::kernel::scan::build_scan_execution_plan;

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

    let relation_count = graph.relations().len();
    let reachable_relations = graph.reachable_relations();
    let mut built: Vec<Option<Arc<dyn ExecutionPlan>>> = vec![None; relation_count];

    for (i, &is_reachable) in reachable_relations.iter().enumerate() {
        if !is_reachable {
            continue;
        }
        let relation_id = RelationId(i as u32);
        let relation = graph
            .relation(relation_id)
            .ok_or_else(|| PlanBackendError::Admission(format!("invalid relation id {i}")))?;
        let Deferred::Ready(relation_schema) = &relation.schema else {
            return Err(PlanBackendError::Admission(format!(
                "relation {i} schema is not ready"
            )));
        };
        let expected_schema = Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.types(),
            relation_schema,
        )?);

        let plan: Arc<dyn ExecutionPlan> = match &relation.kind {
            RelationKind::Scan(scan) => {
                build_scan_execution_plan(graph, scan, admitted.lease(), state).await?
            }
            RelationKind::Filter(filter) => {
                let input = built
                    .get(filter.input.0 as usize)
                    .and_then(|plan| plan.clone())
                    .ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "missing built input relation {} for filter",
                            filter.input.0
                        ))
                    })?;
                build_filter_execution_plan(graph, filter, input, admitted.kernels())?
            }
            RelationKind::Project(project) => {
                let input = built
                    .get(project.input.0 as usize)
                    .and_then(|plan| plan.clone())
                    .ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "missing built input relation {} for project",
                            project.input.0
                        ))
                    })?;
                build_project_execution_plan(
                    graph,
                    project,
                    expected_schema.as_ref(),
                    input,
                    admitted.kernels(),
                )?
            }
            RelationKind::Empty(empty) => {
                build_empty_execution_plan(empty, Arc::clone(&expected_schema))?
            }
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

        built[i] = Some(plan);
    }

    let root_plan = built
        .get(root_id.0 as usize)
        .and_then(|plan| plan.clone())
        .ok_or_else(|| {
            PlanBackendError::Admission(format!("missing built root relation {}", root_id.0))
        })?;

    // Check output schema compatibility against the admitted root schema.
    // Note: DataFusion FilterExec/ProjectionExec may refine nullability from nullable -> non-nullable
    // on certain expressions, while field positions, names, types, and metadata must match.
    let actual_schema = root_plan.schema();
    if let Err(error) =
        validate_arrow_schema_match(actual_schema.as_ref(), admitted.output_schema().as_ref())
    {
        // If only nullability narrowed on a computed column while names, types, and metadata match,
        // verify structural compatibility strictly and allow exact type/name/metadata match.
        let expected = admitted.output_schema();
        if actual_schema.fields().len() != expected.fields().len()
            || actual_schema.metadata() != expected.metadata()
        {
            return Err(error);
        }
        for (actual_field, expected_field) in
            actual_schema.fields().iter().zip(expected.fields().iter())
        {
            if actual_field.name() != expected_field.name()
                || actual_field.data_type() != expected_field.data_type()
                || actual_field.metadata() != expected_field.metadata()
                || (actual_field.is_nullable() && !expected_field.is_nullable())
            {
                return Err(error);
            }
        }
    }

    Ok(root_plan)
}
