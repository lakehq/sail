// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::union::UnionExec;
use datafusion_common::{JoinType, NullEquality};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::Column;
use sail_plan_core::graph::{Distinct, PlanGraph, SetOpKind, SetOperation};

use crate::error::PlanBackendResult;
use crate::kernel::expression::build_physical_expression;
use crate::registry::FunctionKernels;

/// Builds a physical plan for `Distinct` (full distinct or `DISTINCT ON`).
pub fn build_distinct_execution_plan(
    graph: &PlanGraph,
    distinct: &Distinct,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    match &distinct.on_exprs {
        None => build_full_distinct(input, expected_schema),
        Some(on_exprs) => {
            let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = on_exprs
                .iter()
                .enumerate()
                .map(|(i, &id)| {
                    let phys = build_physical_expression(graph, id, &input_schema, kernels)?;
                    Ok((phys, format!("__distinct_key_{i}")))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let key_count = group_exprs.len();
            let group_by = PhysicalGroupBy::new_single(group_exprs);

            let first_udf = datafusion::functions_aggregate::first_last::first_value_udaf();
            let aggr_exprs = input_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
                    let agg = AggregateExprBuilder::new(Arc::clone(&first_udf), vec![col])
                        .schema(Arc::clone(&input_schema))
                        .alias(field.name())
                        .build()?;
                    Ok(Arc::new(agg))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let filter_exprs = vec![None; aggr_exprs.len()];
            let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                aggr_exprs,
                filter_exprs,
                input,
                input_schema,
            )?);
            let agg_schema = agg_exec.schema();
            let proj_exprs: Vec<ProjectionExpr> = expected_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    let src_idx = key_count + i;
                    let col = Arc::new(Column::new(agg_schema.field(src_idx).name(), src_idx));
                    ProjectionExpr::new(col, field.name().clone())
                })
                .collect();
            let proj = ProjectionExec::try_new_with_schema_metadata(
                proj_exprs,
                agg_exec,
                expected_schema,
            )?;
            Ok(Arc::new(proj))
        }
    }
}

fn build_full_distinct(
    input: Arc<dyn ExecutionPlan>,
    expected_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = input_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
            (col, expected_schema.field(i).name().clone())
        })
        .collect();
    let group_by = PhysicalGroupBy::new_single(group_exprs);
    let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        group_by,
        Vec::new(),
        Vec::new(),
        input,
        input_schema,
    )?);
    Ok(agg_exec)
}

/// Builds a physical plan for `SetOperation` (`Union`, `Intersect`, `Except`).
pub fn build_set_op_execution_plan(
    op: &SetOperation,
    expected_schema: &arrow_schema::Schema,
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    // Ensure both sides have identical field names matching `expected_schema`.
    let left = align_plan_names(left, expected_schema)?;
    let right = align_plan_names(right, expected_schema)?;

    match op.kind {
        SetOpKind::Union => {
            let union = UnionExec::try_new(vec![left, right])?;
            if op.is_all {
                Ok(union)
            } else {
                build_full_distinct(union, expected_schema)
            }
        }
        SetOpKind::Intersect => {
            let left_schema = left.schema();
            let right_schema = right.schema();
            let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = left_schema
                .fields()
                .iter()
                .zip(right_schema.fields().iter())
                .enumerate()
                .map(|(i, (lf, rf))| {
                    (
                        Arc::new(Column::new(lf.name(), i)) as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new(rf.name(), i)) as Arc<dyn PhysicalExpr>,
                    )
                })
                .collect();
            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::LeftSemi,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )?);
            if op.is_all {
                Ok(join)
            } else {
                build_full_distinct(join, expected_schema)
            }
        }
        SetOpKind::Except => {
            let left_schema = left.schema();
            let right_schema = right.schema();
            let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = left_schema
                .fields()
                .iter()
                .zip(right_schema.fields().iter())
                .enumerate()
                .map(|(i, (lf, rf))| {
                    (
                        Arc::new(Column::new(lf.name(), i)) as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new(rf.name(), i)) as Arc<dyn PhysicalExpr>,
                    )
                })
                .collect();
            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::LeftAnti,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )?);
            if op.is_all {
                Ok(join)
            } else {
                build_full_distinct(join, expected_schema)
            }
        }
    }
}

fn align_plan_names(
    plan: Arc<dyn ExecutionPlan>,
    expected_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let actual = plan.schema();
    let needs_rename = actual
        .fields()
        .iter()
        .zip(expected_schema.fields().iter())
        .any(|(a, e)| a.name() != e.name());
    if !needs_rename {
        return Ok(plan);
    }
    let exprs: Vec<ProjectionExpr> = actual
        .fields()
        .iter()
        .zip(expected_schema.fields().iter())
        .enumerate()
        .map(|(i, (a, e))| {
            ProjectionExpr::new(Arc::new(Column::new(a.name(), i)), e.name().clone())
        })
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(exprs, plan, expected_schema)?;
    Ok(Arc::new(proj))
}
