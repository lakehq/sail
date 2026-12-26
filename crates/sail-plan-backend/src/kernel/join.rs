// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion_common::{JoinSide, JoinType, NullEquality};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, IsNullExpr};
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
    expected_schema: &arrow_schema::Schema,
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
    let Deferred::Ready(strategy) = join.strategy else {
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
    if outputs_both_sides && expected_schema.fields().len() == left_len + right_len {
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

    if matches!(join.kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
        left = crate::kernel::sort::pin_input_sort(left)?;
    }
    let left_schema = left.schema();
    let right_schema = right.schema();

    if strategy == JoinStrategy::Cross
        && join.kind == JoinKind::Cross
        && condition.equi_keys.is_empty()
        && condition.filter.is_none()
    {
        let exec: Arc<dyn ExecutionPlan> = Arc::new(CrossJoinExec::new(left, right));
        return align_join_output(exec, expected_schema);
    }

    let join_type = to_datafusion_join_type(join.kind);
    let combined_fields: Vec<Arc<arrow_schema::Field>> = left_schema
        .fields()
        .iter()
        .chain(right_schema.fields().iter())
        .cloned()
        .collect();
    let combined_schema = Arc::new(arrow_schema::Schema::new(combined_fields));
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

    if strategy == JoinStrategy::Hash && !condition.equi_keys.is_empty() {
        let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = condition
            .equi_keys
            .iter()
            .map(|pair| {
                let l = build_physical_expression(
                    graph,
                    pair.left,
                    &left_schema,
                    kernels,
                    bound_functions,
                )?;
                let r = build_physical_expression(
                    graph,
                    pair.right,
                    &right_schema,
                    kernels,
                    bound_functions,
                )?;
                Ok((l, r))
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;
        let any_null_safe = condition.equi_keys.iter().any(|k| k.null_safe);
        let null_equality = if any_null_safe {
            NullEquality::NullEqualsNull
        } else {
            NullEquality::NullEqualsNothing
        };
        let join_filter = filter_expr.map(|expr| {
            JoinFilter::new(expr, column_indices.clone(), Arc::clone(&combined_schema))
        });
        let exec: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            join_filter,
            &join_type,
            None,
            PartitionMode::Auto,
            null_equality,
            condition.null_aware,
        )?);
        let exec = apply_post_async_filter(exec, post_async_filter, expected_schema)?;
        return align_join_output(exec, expected_schema);
    }

    // NestedLoopJoin fallback (also used for cross/non-equi/null-aware joins).
    let left_len = left_schema.fields().len();
    let last_equi_idx = condition.equi_keys.len().saturating_sub(1);
    let is_null_aware_mark_outer = condition.null_aware
        && matches!(join_type, JoinType::Left)
        && !right_schema.fields().is_empty();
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
    let join_filter =
        filter_expr.map(|expr| JoinFilter::new(expr, column_indices, Arc::clone(&combined_schema)));
    if is_null_aware_mark_outer {
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
        use datafusion_common::ScalarValue;
        use datafusion_physical_expr::expressions::{CaseExpr, Literal};

        let mark_exec: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
            left,
            right,
            join_filter,
            &JoinType::LeftMark,
            None,
        )?);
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
        let exec = apply_post_async_filter(exec, post_async_filter, expected_schema)?;
        return align_join_output(exec, expected_schema);
    }
    let exec: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
        left,
        right,
        join_filter,
        &join_type,
        None,
    )?);
    let exec = apply_post_async_filter(exec, post_async_filter, expected_schema)?;
    align_join_output(exec, expected_schema)
}

fn apply_post_async_filter(
    exec: Arc<dyn ExecutionPlan>,
    post_filter: Option<Arc<dyn PhysicalExpr>>,
    expected_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let Some(predicate) = post_filter else {
        return Ok(exec);
    };
    let original_cols = exec.schema().fields().len();
    let (async_input, mut rewritten) = extract_async_exprs(exec, vec![predicate])?;
    let pred = rewritten.remove(0);
    let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(pred, async_input)?);
    if filtered.schema().fields().len() > original_cols {
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
        use datafusion_physical_expr::expressions::Column;
        let filtered_schema = filtered.schema();
        let proj_exprs: Vec<ProjectionExpr> = (0..original_cols)
            .map(|i| {
                let field = filtered_schema.field(i);
                let out_name = expected_schema
                    .fields()
                    .get(i)
                    .map(|f| f.name().clone())
                    .unwrap_or_else(|| field.name().clone());
                ProjectionExpr::new(Arc::new(Column::new(field.name(), i)), out_name)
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
    expected_schema: &arrow_schema::Schema,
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
