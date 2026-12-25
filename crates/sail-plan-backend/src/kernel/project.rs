// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use sail_plan_core::graph::{PlanGraph, Project, SelectItem};

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::registry::FunctionKernels;

/// Builds a `ProjectionExec` preserving exact field order, duplicate names, nullability, and metadata.
pub fn build_project_execution_plan(
    graph: &PlanGraph,
    project: &Project,
    expected_schema: &arrow_schema::Schema,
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
    let mut raw_exprs = Vec::with_capacity(project.items.len());
    let mut names = Vec::with_capacity(project.items.len());
    for (i, item) in project.items.iter().enumerate() {
        let SelectItem::Expression { expression, .. } = item else {
            return Err(PlanBackendError::Admission(
                "unresolved wildcard in physical projection".to_string(),
            ));
        };
        let physical = build_physical_expression(graph, *expression, &input_schema, kernels)?;
        raw_exprs.push(physical);
        names.push(expected_schema.field(i).name().clone());
    }
    let (input, rewritten_exprs) = extract_async_exprs(input, raw_exprs)?;
    let expressions: Vec<ProjectionExpr> = rewritten_exprs
        .into_iter()
        .zip(names)
        .map(|(expr, name)| ProjectionExpr::new(expr, name))
        .collect();
    let plan = ProjectionExec::try_new_with_schema_metadata(expressions, input, expected_schema)?;
    Ok(Arc::new(plan))
}
