// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{CastExpr, Column};
use sail_plan_core::graph::{PlanGraph, Project, SelectItem};

use crate::arrow::is_timestamp_relabel_only;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::seeded_random::stage_seeded_random_expressions;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `ProjectionExec` preserving exact field order, duplicate names, nullability, and metadata.
pub fn build_project_execution_plan(
    graph: &PlanGraph,
    project: &Project,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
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
        let physical =
            build_physical_expression(graph, *expression, &input_schema, kernels, bound_functions)?;
        raw_exprs.push(physical);
        names.push(expected_schema.field(i).name().clone());
    }
    let (input, rewritten_exprs) = extract_async_exprs(input, raw_exprs)?;
    let (input, rewritten_exprs) = stage_seeded_random_expressions(input, rewritten_exprs)?;
    let expressions: Vec<ProjectionExpr> = rewritten_exprs
        .into_iter()
        .zip(names)
        .map(|(expr, name)| ProjectionExpr::new(expr, name))
        .collect();
    let final_input_schema = input.schema();
    let merged_fields: Vec<Arc<arrow_schema::Field>> = expected_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let Ok(expr_field) = expressions[i].expr.return_field(&final_input_schema) else {
                return Arc::clone(field);
            };
            let mut metadata = field.metadata().clone();
            let mut updated = false;
            for key in [
                sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY,
                sail_common::metadata::SAIL_SPARK_UDT_METADATA_KEY,
            ] {
                if !metadata.contains_key(key)
                    && let Some(val) = expr_field.metadata().get(key)
                {
                    metadata.insert(key.to_string(), val.clone());
                    updated = true;
                }
            }
            if updated {
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    let merged_schema =
        arrow_schema::Schema::new_with_metadata(merged_fields, expected_schema.metadata().clone());
    let plan = ProjectionExec::try_new_with_schema_metadata(expressions, input, &merged_schema)?;
    Ok(Arc::new(plan))
}

/// Projects `plan` positionally so its top-level field names and schema/field metadata match
/// `target_schema`. Returns `plan` unchanged if field names and metadata already match.
pub(crate) fn project_to_schema(
    plan: Arc<dyn ExecutionPlan>,
    target_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let actual = plan.schema();
    if actual.fields().len() != target_schema.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields, got {}",
            target_schema.fields().len(),
            actual.fields().len()
        )));
    }
    let already_matches = actual.metadata() == target_schema.metadata()
        && actual
            .fields()
            .iter()
            .zip(target_schema.fields().iter())
            .all(|(a, e)| {
                a.name() == e.name()
                    && a.metadata() == e.metadata()
                    && !is_timestamp_relabel_only(a.data_type(), e.data_type())
                    && !needs_list_view_cast(a.data_type(), e.data_type())
            });
    if already_matches {
        return Ok(plan);
    }
    let exprs: Vec<ProjectionExpr> = actual
        .fields()
        .iter()
        .zip(target_schema.fields().iter())
        .enumerate()
        .map(|(i, (a, e))| {
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(a.name(), i));
            let expr = if is_timestamp_relabel_only(a.data_type(), e.data_type())
                || needs_list_view_cast(a.data_type(), e.data_type())
            {
                Arc::new(CastExpr::new(col, e.data_type().clone(), None)) as Arc<dyn PhysicalExpr>
            } else {
                col
            };
            ProjectionExpr::new(expr, e.name().clone())
        })
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(exprs, plan, target_schema)?;
    Ok(Arc::new(proj))
}

fn needs_list_view_cast(actual: &arrow_schema::DataType, target: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType;
    match (actual, target) {
        (DataType::ListView(_), DataType::List(_))
        | (DataType::LargeListView(_), DataType::LargeList(_))
        | (DataType::ListView(_), DataType::LargeList(_))
        | (DataType::LargeListView(_), DataType::List(_)) => true,
        (DataType::List(a), DataType::List(t))
        | (DataType::LargeList(a), DataType::LargeList(t))
        | (DataType::FixedSizeList(a, _), DataType::FixedSizeList(t, _)) => {
            needs_list_view_cast(a.data_type(), t.data_type())
        }
        (DataType::Struct(af), DataType::Struct(tf)) if af.len() == tf.len() => af
            .iter()
            .zip(tf.iter())
            .any(|(a, t)| needs_list_view_cast(a.data_type(), t.data_type())),
        (DataType::Map(a, _), DataType::Map(t, _)) => {
            needs_list_view_cast(a.data_type(), t.data_type())
        }
        _ => false,
    }
}

/// Renames top-level fields of `plan` positionally to `new_names` while preserving the plan
/// data types, nullability, and metadata. Returns `plan` unchanged if names already match.
pub(crate) fn rename_plan_fields(
    plan: Arc<dyn ExecutionPlan>,
    new_names: &[String],
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let actual = plan.schema();
    if actual.fields().len() != new_names.len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields for rename, got {}",
            new_names.len(),
            actual.fields().len()
        )));
    }
    let already_matches = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .all(|(a, name)| a.name() == name);
    if already_matches {
        return Ok(plan);
    }
    let renamed_fields: Vec<Arc<arrow_schema::Field>> = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name.clone())))
        .collect();
    let target_schema =
        arrow_schema::Schema::new_with_metadata(renamed_fields, actual.metadata().clone());
    let exprs: Vec<ProjectionExpr> = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .enumerate()
        .map(|(i, (a, name))| ProjectionExpr::new(Arc::new(Column::new(a.name(), i)), name.clone()))
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(exprs, plan, &target_schema)?;
    Ok(Arc::new(proj))
}
