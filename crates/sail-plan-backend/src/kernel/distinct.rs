// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::arrow::compute::SortOptions;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::windows::{WindowAggExec, create_window_expr};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion_common::{JoinType, NullEquality};
use datafusion_expr::{WindowFrame, WindowFunctionDefinition};
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use sail_plan_core::graph::{Distinct, PlanGraph, SetOpKind, SetOperation};

use crate::error::PlanBackendResult;
use crate::kernel::expression::build_physical_expression;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a physical plan for `Distinct` (full distinct or `DISTINCT ON`).
pub fn build_distinct_execution_plan(
    graph: &PlanGraph,
    distinct: &Distinct,
    expected_schema: &Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    match &distinct.on_expressions {
        None => build_full_distinct(input, expected_schema),
        Some(on_expressions) => {
            let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = on_expressions
                .iter()
                .enumerate()
                .map(|(i, &id)| {
                    let phys = build_physical_expression(
                        graph,
                        id,
                        &input_schema,
                        kernels,
                        bound_functions,
                    )?;
                    Ok((phys, format!("__distinct_key_{i}")))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let key_count = group_exprs.len();
            let group_by = PhysicalGroupBy::new_single(group_exprs);

            let first_udf = first_value_udaf();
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
            let single_input: Arc<dyn ExecutionPlan> =
                if input.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(input))
                } else {
                    input
                };
            let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                aggr_exprs,
                filter_exprs,
                single_input,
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
    expected_schema: &Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    if input_schema.fields().is_empty() {
        let single_part: Arc<dyn ExecutionPlan> =
            if input.output_partitioning().partition_count() > 1 {
                Arc::new(CoalescePartitionsExec::new(input))
            } else {
                input
            };
        return Ok(Arc::new(GlobalLimitExec::new(single_part, 0, Some(1))));
    }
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
    if input.output_partitioning().partition_count() > 1 {
        let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            Vec::new(),
            Vec::new(),
            input,
            Arc::clone(&input_schema),
        )?);
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(partial));
        let final_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            Vec::new(),
            Vec::new(),
            coalesced,
            input_schema,
        )?);
        return Ok(final_agg);
    }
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

fn build_set_op_hash_join(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
    join_type: JoinType,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let left_parts = left.output_partitioning().partition_count();
    let right_parts = right.output_partitioning().partition_count();
    if left_parts <= 1 && right_parts <= 1 {
        return Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &join_type,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNull,
            false,
        )?));
    }
    let partitions = left_parts.max(right_parts).max(2);
    let left_keys: Vec<Arc<dyn PhysicalExpr>> = on.iter().map(|(l, _)| Arc::clone(l)).collect();
    let right_keys: Vec<Arc<dyn PhysicalExpr>> = on.iter().map(|(_, r)| Arc::clone(r)).collect();
    let left_part: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        left,
        Partitioning::Hash(left_keys, partitions),
    )?);
    let right_part: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        right,
        Partitioning::Hash(right_keys, partitions),
    )?);
    Ok(Arc::new(HashJoinExec::try_new(
        left_part,
        right_part,
        on,
        None,
        &join_type,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNull,
        false,
    )?))
}

/// Builds a physical plan for `SetOperation` (`Union`, `Intersect`, `Except`).
pub fn build_set_op_execution_plan(
    op: &SetOperation,
    expected_schema: &Schema,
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
            if op.is_all {
                build_multiset_set_op(left, right, expected_schema, JoinType::LeftSemi)
            } else {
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
                let join = build_set_op_hash_join(left, right, on, JoinType::LeftSemi)?;
                build_full_distinct(join, expected_schema)
            }
        }
        SetOpKind::Except => {
            if op.is_all {
                build_multiset_set_op(left, right, expected_schema, JoinType::LeftAnti)
            } else {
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
                let join = build_set_op_hash_join(left, right, on, JoinType::LeftAnti)?;
                build_full_distinct(join, expected_schema)
            }
        }
    }
}

/// Implements exact multiset `INTERSECT ALL` (`JoinType::LeftSemi`) and `EXCEPT ALL`
/// (`JoinType::LeftAnti`) by tagging each row with `ROW_NUMBER() OVER (PARTITION BY all_cols)`
/// on both sides, joining on `(all_cols, __sail_multiset_rn)` with `NullEqualsNull`, and
/// projecting away the row-number helper column.
fn build_multiset_set_op(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    expected_schema: &Schema,
    join_type: JoinType,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let left_tagged = attach_multiset_row_number(left, "__sail_multiset_rn_l")?;
    let right_tagged = attach_multiset_row_number(right, "__sail_multiset_rn_r")?;
    let left_schema = left_tagged.schema();
    let right_schema = right_tagged.schema();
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
    let join = build_set_op_hash_join(left_tagged, right_tagged, on, join_type)?;
    let join_schema = join.schema();
    let proj_exprs: Vec<ProjectionExpr> = expected_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            ProjectionExpr::new(
                Arc::new(Column::new(join_schema.field(i).name(), i)),
                field.name().clone(),
            )
        })
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(proj_exprs, join, expected_schema)?;
    Ok(Arc::new(proj))
}

fn attach_multiset_row_number(
    plan: Arc<dyn ExecutionPlan>,
    rn_col_name: &str,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let plan: Arc<dyn ExecutionPlan> = if plan.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(plan))
    } else {
        plan
    };
    let schema = plan.schema();
    let partition_by: Vec<Arc<dyn PhysicalExpr>> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>)
        .collect();
    let sort_exprs: Vec<PhysicalSortExpr> = partition_by
        .iter()
        .map(|expr| PhysicalSortExpr {
            expr: Arc::clone(expr),
            options: SortOptions::default(),
        })
        .collect();
    let sorted: Arc<dyn ExecutionPlan> = match LexOrdering::new(sort_exprs) {
        Some(lex) => Arc::new(SortExec::new(lex, plan)),
        None => plan,
    };
    let sorted_schema = sorted.schema();
    let rn_udf = row_number_udwf();
    let win_expr = create_window_expr(
        &WindowFunctionDefinition::WindowUDF(rn_udf),
        rn_col_name.to_string(),
        &[],
        &partition_by,
        &[],
        Arc::new(WindowFrame::new(None)),
        sorted_schema,
        false,
        false,
        None,
    )?;
    Ok(Arc::new(WindowAggExec::try_new(
        vec![win_expr],
        sorted,
        false,
    )?))
}

fn align_plan_names(
    plan: Arc<dyn ExecutionPlan>,
    expected_schema: &Schema,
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
