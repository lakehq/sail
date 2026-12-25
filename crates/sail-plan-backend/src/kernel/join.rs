// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::{JoinSide, JoinType, NullEquality};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::BinaryExpr;
use sail_plan_core::graph::{Deferred, Join, JoinKind, JoinStrategy, PlanGraph};

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{
    MultiInputColumnMap, build_physical_expression, build_physical_expression_with_map,
};
use crate::registry::FunctionKernels;

/// Builds a physical join execution plan (`CrossJoinExec`, `HashJoinExec`, or `NestedLoopJoinExec`).
pub fn build_join_execution_plan(
    graph: &PlanGraph,
    join: &Join,
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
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
    let left_schema = left.schema();
    let right_schema = right.schema();

    if strategy == JoinStrategy::Cross
        && join.kind == JoinKind::Cross
        && condition.equi_keys.is_empty()
        && condition.filter.is_none()
    {
        let left = ensure_single_partition(left);
        return Ok(Arc::new(CrossJoinExec::new(left, right)));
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
            )
        })
        .transpose()?;

    if strategy == JoinStrategy::Hash && !condition.equi_keys.is_empty() {
        let on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = condition
            .equi_keys
            .iter()
            .map(|pair| {
                let l = build_physical_expression(graph, pair.left, &left_schema, kernels)?;
                let r = build_physical_expression(graph, pair.right, &right_schema, kernels)?;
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
        let left = ensure_single_partition(left);
        let exec = HashJoinExec::try_new(
            left,
            right,
            on,
            join_filter,
            &join_type,
            None,
            PartitionMode::CollectLeft,
            null_equality,
            condition.null_aware,
        )?;
        return Ok(Arc::new(exec));
    }

    // NestedLoopJoin fallback (also used for cross/non-equi/null-aware joins).
    for pair in &condition.equi_keys {
        let l = build_physical_expression_with_map(
            graph,
            pair.left,
            &combined_schema,
            Some(&multi_map),
            kernels,
        )?;
        let r = build_physical_expression_with_map(
            graph,
            pair.right,
            &combined_schema,
            Some(&multi_map),
            kernels,
        )?;
        let op = if pair.null_safe {
            Operator::IsNotDistinctFrom
        } else {
            Operator::Eq
        };
        let eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(l, op, r));
        filter_expr = Some(match filter_expr {
            Some(prev) => Arc::new(BinaryExpr::new(prev, Operator::And, eq)),
            None => eq,
        });
    }
    let join_filter =
        filter_expr.map(|expr| JoinFilter::new(expr, column_indices, Arc::clone(&combined_schema)));
    let left = ensure_single_partition(left);
    let exec = NestedLoopJoinExec::try_new(left, right, join_filter, &join_type, None)?;
    Ok(Arc::new(exec))
}

fn ensure_single_partition(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.output_partitioning().partition_count() <= 1 {
        plan
    } else {
        Arc::new(CoalescePartitionsExec::new(plan))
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
