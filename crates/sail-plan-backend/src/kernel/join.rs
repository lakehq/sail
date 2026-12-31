// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{JoinSide, JoinType, NullEquality, ScalarValue};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, CaseExpr, Column, IsNullExpr, Literal};
use sail_plan_core::graph::{Deferred, Join, JoinKind, JoinStrategy, PlanGraph};

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{
    MultiInputColumnMap, build_physical_expression, build_physical_expression_with_map,
    contains_async_udf, contains_scalar_pandas_iter_udf, extract_async_exprs,
};
use crate::kernel::project::{project_to_schema, rename_plan_fields};
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a physical join execution plan (`CrossJoinExec`, `HashJoinExec`, or `NestedLoopJoinExec`).
pub fn build_join_execution_plan(
    graph: &PlanGraph,
    join: &Join,
    expected_schema: &Schema,
    mut left: Arc<dyn ExecutionPlan>,
    mut right: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let Deferred::Ready(condition) = &join.condition else {
        return Err(PlanBackendError::Admission(
            "unresolved join condition in join kernel".to_string(),
        ));
    };
    let Deferred::Ready(strategy) = &join.strategy else {
        return Err(PlanBackendError::Admission(
            "unresolved join strategy in join kernel".to_string(),
        ));
    };

    let left_len = left.schema().fields().len();
    let right_len = right.schema().fields().len();
    let outputs_both_sides = matches!(
        join.kind,
        JoinKind::Inner
            | JoinKind::Cross
            | JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
    );
    let has_projection = matches!(
        strategy,
        JoinStrategy::Hash {
            projection: Some(_),
            ..
        } | JoinStrategy::NestedLoop {
            projection: Some(_)
        }
    );
    if outputs_both_sides
        && !has_projection
        && expected_schema.fields().len() == left_len + right_len
    {
        let left_names: Vec<String> = expected_schema
            .fields()
            .iter()
            .take(left_len)
            .map(|f| f.name().clone())
            .collect();
        let right_names: Vec<String> = expected_schema
            .fields()
            .iter()
            .skip(left_len)
            .map(|f| f.name().clone())
            .collect();
        left = rename_plan_fields(left, &left_names)?;
        right = rename_plan_fields(right, &right_names)?;
    } else {
        let left_name_set: HashSet<String> = left
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let has_collision = right
            .schema()
            .fields()
            .iter()
            .any(|f| left_name_set.contains(f.name()));
        if has_collision {
            let right_names: Vec<String> = right
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    if left_name_set.contains(f.name()) {
                        format!("{}__rhs_{i}", f.name())
                    } else {
                        f.name().clone()
                    }
                })
                .collect();
            right = rename_plan_fields(right, &right_names)?;
        }
    }

    let left_schema = left.schema();
    let right_schema = right.schema();

    if matches!(
        strategy,
        JoinStrategy::Cross | JoinStrategy::NestedLoop { .. }
    ) && join.kind == JoinKind::Cross
        && condition.equi_keys.is_empty()
        && condition.filter.is_none()
    {
        let cross_left: Arc<dyn ExecutionPlan> = if left.output_partitioning().partition_count() > 1
        {
            Arc::new(CoalescePartitionsExec::new(left))
        } else {
            left
        };
        let mut exec: Arc<dyn ExecutionPlan> = Arc::new(CrossJoinExec::new(cross_left, right));
        if let JoinStrategy::NestedLoop {
            projection: Some(proj),
        } = strategy
        {
            use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
            let exec_schema = exec.schema();
            let proj_exprs: Vec<ProjectionExpr> = proj
                .iter()
                .map(|&idx| {
                    let i = idx as usize;
                    let name = exec_schema.field(i).name().clone();
                    ProjectionExpr::new(
                        Arc::new(datafusion_physical_expr::expressions::Column::new(&name, i)),
                        name,
                    )
                })
                .collect();
            exec = Arc::new(ProjectionExec::try_new(proj_exprs, exec)?);
        }
        return align_join_output(exec, expected_schema);
    }

    let join_type = to_datafusion_join_type(join.kind);
    let combined_fields: Vec<Arc<Field>> = left_schema
        .fields()
        .iter()
        .chain(right_schema.fields().iter())
        .cloned()
        .collect();
    let combined_schema = Arc::new(Schema::new(combined_fields));
    let column_indices =
        build_combined_column_indices(left_schema.fields().len(), right_schema.fields().len());
    let multi_map = MultiInputColumnMap {
        schema: &combined_schema,
        left_count: left_schema.fields().len(),
    };

    let mut filter_expr = condition
        .filter
        .map(|f| {
            build_physical_expression_with_map(
                graph,
                f,
                &combined_schema,
                Some(&multi_map),
                kernels,
                bound_functions,
            )
        })
        .transpose()?;

    let mut post_async_filter: Option<Arc<dyn PhysicalExpr>> = None;
    if matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
        && let Some(ref f) = filter_expr
        && (contains_async_udf(f) || contains_scalar_pandas_iter_udf(f))
    {
        post_async_filter = filter_expr.take();
    }

    if matches!(strategy, JoinStrategy::SortMerge) && !condition.equi_keys.is_empty() {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_plan::joins::SortMergeJoinExec;

        let mut left_keys = Vec::with_capacity(condition.equi_keys.len());
        let mut right_keys = Vec::with_capacity(condition.equi_keys.len());
        for pair in &condition.equi_keys {
            left_keys.push(build_physical_expression(
                graph,
                pair.left,
                &left_schema,
                kernels,
                bound_functions,
            )?);
            right_keys.push(build_physical_expression(
                graph,
                pair.right,
                &right_schema,
                kernels,
                bound_functions,
            )?);
        }
        let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> =
            left_keys.into_iter().zip(right_keys).collect();
        let any_null_safe = condition.equi_keys.iter().any(|k| k.null_safe);
        let all_null_safe = condition.equi_keys.iter().all(|k| k.null_safe);
        let null_equality = if any_null_safe {
            NullEquality::NullEqualsNull
        } else {
            NullEquality::NullEqualsNothing
        };
        if any_null_safe && !all_null_safe {
            let left_len = left_schema.fields().len();
            for (pair, (l, r)) in condition.equi_keys.iter().zip(on.iter()) {
                if !pair.null_safe {
                    let r_shifted = Arc::clone(r)
                        .transform_up(|node| {
                            if let Some(col) = node.downcast_ref::<Column>() {
                                return Ok(Transformed::yes(Arc::new(Column::new(
                                    col.name(),
                                    col.index() + left_len,
                                ))
                                    as Arc<dyn PhysicalExpr>));
                            }
                            Ok(Transformed::no(node))
                        })?
                        .data;
                    let eq: Arc<dyn PhysicalExpr> =
                        Arc::new(BinaryExpr::new(Arc::clone(l), Operator::Eq, r_shifted));
                    filter_expr = Some(match filter_expr {
                        Some(prev) => Arc::new(BinaryExpr::new(prev, Operator::And, eq)),
                        None => eq,
                    });
                }
            }
        }
        let sort_options = vec![
            SortOptions {
                descending: false,
                nulls_first: false,
            };
            on.len()
        ];
        let join_filter = filter_expr.map(|expr| {
            JoinFilter::new(expr, column_indices.clone(), Arc::clone(&combined_schema))
        });
        let exec: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left,
            right,
            on,
            join_filter,
            join_type,
            sort_options,
            null_equality,
        )?);
        let exec: Arc<dyn ExecutionPlan> = if let Some(post_filter) = post_async_filter {
            let (exec, rewritten) = extract_async_exprs(exec, vec![post_filter])?;
            let predicate = rewritten.into_iter().next().ok_or_else(|| {
                PlanBackendError::DataFusion(datafusion_common::DataFusionError::Internal(
                    "missing rewritten post-join filter".to_string(),
                ))
            })?;
            Arc::new(FilterExec::try_new(predicate, exec)?)
        } else {
            exec
        };
        return align_join_output(exec, expected_schema);
    }

    if let JoinStrategy::Hash { mode, projection } = strategy
        && !condition.equi_keys.is_empty()
    {
        let orig_left_len = left_schema.fields().len();
        let orig_right_len = right_schema.fields().len();
        let mut left_keys = Vec::with_capacity(condition.equi_keys.len());
        let mut right_keys = Vec::with_capacity(condition.equi_keys.len());
        for pair in &condition.equi_keys {
            left_keys.push(build_physical_expression(
                graph,
                pair.left,
                &left_schema,
                kernels,
                bound_functions,
            )?);
            right_keys.push(build_physical_expression(
                graph,
                pair.right,
                &right_schema,
                kernels,
                bound_functions,
            )?);
        }
        let orig_left_keys = left_keys.clone();
        let orig_right_keys = right_keys.clone();
        let (left, left_keys) = extract_async_exprs(left, left_keys)?;
        let (right, right_keys) = extract_async_exprs(right, right_keys)?;
        let left_extra = left.schema().fields().len() - orig_left_len;
        let right_extra = right.schema().fields().len() - orig_right_len;
        let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> =
            left_keys.into_iter().zip(right_keys).collect();
        let any_null_safe = condition.equi_keys.iter().any(|k| k.null_safe);
        let all_null_safe = condition.equi_keys.iter().all(|k| k.null_safe);
        let null_equality = if any_null_safe {
            NullEquality::NullEqualsNull
        } else {
            NullEquality::NullEqualsNothing
        };
        if any_null_safe && !all_null_safe {
            for (pair, (l, r)) in condition
                .equi_keys
                .iter()
                .zip(orig_left_keys.iter().zip(orig_right_keys.iter()))
            {
                if !pair.null_safe {
                    let r_shifted = Arc::clone(r)
                        .transform_up(|node| {
                            if let Some(col) = node.downcast_ref::<Column>() {
                                return Ok(Transformed::yes(Arc::new(Column::new(
                                    col.name(),
                                    col.index() + orig_left_len,
                                ))
                                    as Arc<dyn PhysicalExpr>));
                            }
                            Ok(Transformed::no(node))
                        })?
                        .data;
                    let eq: Arc<dyn PhysicalExpr> =
                        Arc::new(BinaryExpr::new(Arc::clone(l), Operator::Eq, r_shifted));
                    filter_expr = Some(match filter_expr {
                        Some(prev) => Arc::new(BinaryExpr::new(prev, Operator::And, eq)),
                        None => eq,
                    });
                }
            }
        }
        let join_filter = filter_expr.map(|expr| {
            JoinFilter::new(expr, column_indices.clone(), Arc::clone(&combined_schema))
        });
        let partition_mode = match mode {
            sail_plan_core::graph::JoinPartitionMode::Auto => PartitionMode::Auto,
            sail_plan_core::graph::JoinPartitionMode::CollectLeft => PartitionMode::CollectLeft,
            sail_plan_core::graph::JoinPartitionMode::Partitioned => PartitionMode::Partitioned,
        };
        let left: Arc<dyn ExecutionPlan> = if partition_mode == PartitionMode::CollectLeft
            && left.output_partitioning().partition_count() > 1
        {
            Arc::new(CoalescePartitionsExec::new(left))
        } else {
            left
        };
        let projection_indices = if left_extra > 0 || right_extra > 0 {
            match projection {
                Some(p) => Some(
                    p.iter()
                        .map(|&idx| {
                            let idx = idx as usize;
                            if idx < orig_left_len {
                                idx
                            } else {
                                idx + left_extra
                            }
                        })
                        .collect::<Vec<_>>(),
                ),
                None => match join.kind {
                    JoinKind::Inner
                    | JoinKind::Cross
                    | JoinKind::LeftOuter
                    | JoinKind::RightOuter
                    | JoinKind::FullOuter => {
                        let mut cols = Vec::with_capacity(orig_left_len + orig_right_len);
                        cols.extend(0..orig_left_len);
                        let right_start = orig_left_len + left_extra;
                        cols.extend(right_start..(right_start + orig_right_len));
                        Some(cols)
                    }
                    JoinKind::LeftSemi | JoinKind::LeftAnti => Some((0..orig_left_len).collect()),
                    JoinKind::RightSemi | JoinKind::RightAnti => {
                        Some((0..orig_right_len).collect())
                    }
                    JoinKind::LeftMark => {
                        let mut cols: Vec<usize> = (0..orig_left_len).collect();
                        cols.push(orig_left_len + left_extra);
                        Some(cols)
                    }
                    JoinKind::RightMark => {
                        let mut cols: Vec<usize> = (0..orig_right_len).collect();
                        cols.push(orig_right_len + right_extra);
                        Some(cols)
                    }
                },
            }
        } else {
            projection
                .as_ref()
                .map(|p| p.iter().map(|&idx| idx as usize).collect::<Vec<_>>())
        };
        let deferred_post_projection = if post_async_filter.is_some() {
            projection
                .as_ref()
                .map(|p| p.iter().map(|&idx| idx as usize).collect::<Vec<_>>())
        } else {
            None
        };
        let hash_projection = if post_async_filter.is_some() {
            if left_extra > 0 || right_extra > 0 {
                let mut cols = Vec::with_capacity(orig_left_len + orig_right_len);
                cols.extend(0..orig_left_len);
                cols.extend(
                    (orig_left_len + left_extra)..(orig_left_len + left_extra + orig_right_len),
                );
                Some(cols)
            } else {
                None
            }
        } else {
            projection_indices
        };
        let exec: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            join_filter,
            &join_type,
            hash_projection,
            partition_mode,
            null_equality,
            condition.null_aware,
        )?);
        let exec = apply_post_async_filter(
            exec,
            post_async_filter,
            deferred_post_projection.as_deref(),
            expected_schema,
        )?;
        return align_join_output(exec, expected_schema);
    }

    // NestedLoopJoin fallback (also used for cross/non-equi/null-aware joins).
    let left_len = left_schema.fields().len();
    let last_equi_idx = condition.equi_keys.len().saturating_sub(1);
    let is_null_aware_mark_outer = condition.null_aware
        && matches!(join_type, JoinType::Left)
        && !right_schema.fields().is_empty();
    let swap_mark_to_right = is_null_aware_mark_outer;
    let left: Arc<dyn ExecutionPlan> =
        if !swap_mark_to_right && left.output_partitioning().partition_count() > 1 {
            Arc::new(CoalescePartitionsExec::new(left))
        } else {
            left
        };
    let right: Arc<dyn ExecutionPlan> =
        if swap_mark_to_right && right.output_partitioning().partition_count() > 1 {
            Arc::new(CoalescePartitionsExec::new(right))
        } else {
            right
        };
    let is_null_aware_in =
        condition.null_aware && matches!(join_type, JoinType::LeftAnti | JoinType::Left);
    for (idx, pair) in condition.equi_keys.iter().enumerate() {
        let l =
            build_physical_expression(graph, pair.left, &left_schema, kernels, bound_functions)?;
        let r_raw =
            build_physical_expression(graph, pair.right, &right_schema, kernels, bound_functions)?;
        let r = r_raw
            .transform_up(|node| {
                if let Some(col) = node.downcast_ref::<Column>() {
                    return Ok(Transformed::yes(Arc::new(Column::new(
                        col.name(),
                        col.index() + left_len,
                    ))
                        as Arc<dyn PhysicalExpr>));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        let op = if pair.null_safe {
            Operator::IsNotDistinctFrom
        } else {
            Operator::Eq
        };
        let eq: Arc<dyn PhysicalExpr> =
            if is_null_aware_in && !pair.null_safe && idx == last_equi_idx {
                let eq_expr: Arc<dyn PhysicalExpr> =
                    Arc::new(BinaryExpr::new(Arc::clone(&l), op, Arc::clone(&r)));
                let l_null: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(l));
                let r_null: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(r));
                let or_l: Arc<dyn PhysicalExpr> =
                    Arc::new(BinaryExpr::new(eq_expr, Operator::Or, l_null));
                Arc::new(BinaryExpr::new(or_l, Operator::Or, r_null))
            } else {
                Arc::new(BinaryExpr::new(l, op, r))
            };
        filter_expr = Some(match filter_expr {
            Some(prev) => Arc::new(BinaryExpr::new(prev, Operator::And, eq)),
            None => eq,
        });
    }
    let join_filter = filter_expr.map(|expr| {
        let effective_indices = if swap_mark_to_right {
            column_indices
                .into_iter()
                .map(|ci| ColumnIndex {
                    index: ci.index,
                    side: match ci.side {
                        JoinSide::Left => JoinSide::Right,
                        JoinSide::Right => JoinSide::Left,
                        JoinSide::None => JoinSide::None,
                    },
                })
                .collect()
        } else {
            column_indices
        };
        JoinFilter::new(expr, effective_indices, Arc::clone(&combined_schema))
    });
    if is_null_aware_mark_outer {
        let mark_exec: Arc<dyn ExecutionPlan> = if swap_mark_to_right {
            Arc::new(NestedLoopJoinExec::try_new(
                right,
                left,
                join_filter,
                &JoinType::RightMark,
                None,
            )?)
        } else {
            Arc::new(NestedLoopJoinExec::try_new(
                left,
                right,
                join_filter,
                &JoinType::LeftMark,
                None,
            )?)
        };
        let mark_schema = mark_exec.schema();
        let mark_col_idx = mark_schema.fields().len() - 1;
        let mark_col_name = mark_schema.field(mark_col_idx).name().clone();
        let right_len = right_schema.fields().len();
        let mut proj_exprs = Vec::with_capacity(left_len + right_len);
        for i in 0..left_len {
            let f = mark_schema.field(i);
            proj_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(f.name(), i)),
                f.name().clone(),
            ));
        }
        for i in 0..right_len.saturating_sub(1) {
            let f = right_schema.field(i);
            let null_lit = ScalarValue::try_from(f.data_type())?;
            proj_exprs.push(ProjectionExpr::new(
                Arc::new(Literal::new(null_lit)),
                f.name().clone(),
            ));
        }
        let last_right = right_schema.field(right_len - 1);
        let mark_to_nullable_true: Arc<dyn PhysicalExpr> = Arc::new(CaseExpr::try_new(
            None,
            vec![(
                Arc::new(Column::new(&mark_col_name, mark_col_idx)),
                Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
            )],
            Some(Arc::new(Literal::new(ScalarValue::Boolean(None)))),
        )?);
        proj_exprs.push(ProjectionExpr::new(
            mark_to_nullable_true,
            last_right.name().clone(),
        ));
        let exec: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(proj_exprs, mark_exec)?);
        let exec = apply_post_async_filter(exec, post_async_filter, None, expected_schema)?;
        return align_join_output(exec, expected_schema);
    }
    let nested_projection = match strategy {
        JoinStrategy::NestedLoop {
            projection: Some(p),
        } => Some(p.iter().map(|&idx| idx as usize).collect::<Vec<_>>()),
        _ => None,
    };
    let (join_projection, deferred_projection) = if post_async_filter.is_some() {
        (None, nested_projection)
    } else {
        (nested_projection, None)
    };
    let exec: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
        left,
        right,
        join_filter,
        &join_type,
        join_projection,
    )?);
    let exec = apply_post_async_filter(
        exec,
        post_async_filter,
        deferred_projection.as_deref(),
        expected_schema,
    )?;
    align_join_output(exec, expected_schema)
}

fn apply_post_async_filter(
    exec: Arc<dyn ExecutionPlan>,
    post_filter: Option<Arc<dyn PhysicalExpr>>,
    deferred_projection: Option<&[usize]>,
    expected_schema: &Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let Some(predicate) = post_filter else {
        return Ok(exec);
    };
    let original_cols = exec.schema().fields().len();
    let (async_input, mut rewritten) = extract_async_exprs(exec, vec![predicate])?;
    let pred = rewritten.remove(0);
    let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(pred, async_input)?);
    let need_project =
        filtered.schema().fields().len() > original_cols || deferred_projection.is_some();
    if need_project {
        let filtered_schema = filtered.schema();
        let indices: Vec<usize> = match deferred_projection {
            Some(p) => p.to_vec(),
            None => (0..original_cols).collect(),
        };
        let proj_exprs: Vec<ProjectionExpr> = indices
            .into_iter()
            .enumerate()
            .map(|(out_idx, src_idx)| {
                let field = filtered_schema.field(src_idx);
                let out_name = expected_schema
                    .fields()
                    .get(out_idx)
                    .map(|f| f.name().clone())
                    .unwrap_or_else(|| field.name().clone());
                ProjectionExpr::new(Arc::new(Column::new(field.name(), src_idx)), out_name)
            })
            .collect();
        return Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            proj_exprs,
            filtered,
            expected_schema,
        )?));
    }
    Ok(filtered)
}

fn align_join_output(
    exec: Arc<dyn ExecutionPlan>,
    expected_schema: &Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if exec.schema().fields().len() == expected_schema.fields().len() {
        project_to_schema(exec, expected_schema)
    } else {
        Ok(exec)
    }
}

fn build_combined_column_indices(left_len: usize, right_len: usize) -> Vec<ColumnIndex> {
    let mut indices = Vec::with_capacity(left_len + right_len);
    for i in 0..left_len {
        indices.push(ColumnIndex {
            index: i,
            side: JoinSide::Left,
        });
    }
    for i in 0..right_len {
        indices.push(ColumnIndex {
            index: i,
            side: JoinSide::Right,
        });
    }
    indices
}

fn to_datafusion_join_type(kind: JoinKind) -> JoinType {
    match kind {
        JoinKind::Inner | JoinKind::Cross => JoinType::Inner,
        JoinKind::LeftOuter => JoinType::Left,
        JoinKind::RightOuter => JoinType::Right,
        JoinKind::FullOuter => JoinType::Full,
        JoinKind::LeftSemi => JoinType::LeftSemi,
        JoinKind::LeftAnti => JoinType::LeftAnti,
        JoinKind::RightSemi => JoinType::RightSemi,
        JoinKind::RightAnti => JoinType::RightAnti,
        JoinKind::LeftMark => JoinType::LeftMark,
        JoinKind::RightMark => JoinType::RightMark,
    }
}
