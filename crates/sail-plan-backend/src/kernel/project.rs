// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::expression::SelectItem;
use sail_plan_core::graph::relation::Project;

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expr;
use crate::registry::FunctionKernels;

/// Builds a `ProjectionExec` preserving exact field order, duplicate names, nullability, and metadata.
pub fn build_project_exec(
    graph: &PlanGraph,
    project: &Project,
    expected_schema: &ArrowSchema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    if project.items.len() != expected_schema.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "projection has {} items but expected schema has {} fields",
            project.items.len(),
            expected_schema.fields().len()
        )));
    }
    let mut exprs = Vec::with_capacity(project.items.len());
    for (idx, item) in project.items.iter().enumerate() {
        let SelectItem::Expression { expr, .. } = item else {
            return Err(PlanBackendError::Admission(
                "unresolved wildcard in physical projection".to_string(),
            ));
        };
        let phys = build_physical_expr(graph, *expr, &input_schema, kernels)?;
        let out_name = expected_schema.field(idx).name().clone();
        exprs.push(ProjectionExpr::new(phys, out_name));
    }
    let exec = ProjectionExec::try_new_with_schema_metadata(exprs, input, expected_schema)?;
    Ok(Arc::new(exec))
}
