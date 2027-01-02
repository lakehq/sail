// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion_common::{JoinSide, JoinType, NullEquality};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;

use crate::error::PlanBackendResult;

/// Eliminates avoidable `CrossJoinExec` nodes inside inner join trees (for example comma-joined
/// `FROM a, b, c, d WHERE ...` queries like TPC-DS Q18 and Q64) before physical optimization so
/// `JoinReorder` sees a connected tree of `HashJoinExec` nodes instead of opaque Cartesian leaves.
pub(crate) fn eliminate_cross_joins_in_plan(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    // Flatten maximal inner/cross join trees TOP-DOWN first so predicates on outer joins
    // (such as `c_first_sales_date_sk = d2.d_date_sk` in TPC-DS Q64) pull inner cross-joined
    // leaves into hash joins before recursing into subtrees.
    let plan = if plan.is::<HashJoinExec>() && subtree_has_inner_cross_join(plan.as_ref()) {
        if let Some(rebuilt) = try_reorder_inner_cross_join_tree(&plan)? {
            rebuilt
        } else {
            plan
        }
    } else {
        plan
    };

    let children = plan.children();
    if children.is_empty() {
        return Ok(plan);
    }
    let children: Vec<Arc<dyn ExecutionPlan>> = children
        .into_iter()
        .map(|child| eliminate_cross_joins_in_plan(Arc::clone(child)))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?)
}

fn is_column_passthrough_projection(proj: &ProjectionExec) -> bool {
    proj.expr().iter().all(|pe| {
        pe.expr
            .downcast_ref::<Column>()
            .is_some_and(|col| col.name() == pe.alias)
    })
}

fn subtree_has_inner_cross_join(plan: &dyn ExecutionPlan) -> bool {
    if plan.is::<CrossJoinExec>() {
        return true;
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>()
        && is_column_passthrough_projection(proj)
    {
        return subtree_has_inner_cross_join(proj.input().as_ref());
    }
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>()
        && hj.join_type() == &JoinType::Inner
        && hj.projection.is_none()
    {
        return subtree_has_inner_cross_join(hj.left().as_ref())
            || subtree_has_inner_cross_join(hj.right().as_ref());
    }
    false
}

struct FlattenedInnerJoinTree {
    leaves: Vec<Arc<dyn ExecutionPlan>>,
    equi_edges: Vec<(String, String)>,
    extra_filters: Vec<Arc<dyn PhysicalExpr>>,
    valid: bool,
}

fn flatten_inner_join_tree(plan: &Arc<dyn ExecutionPlan>, out: &mut FlattenedInnerJoinTree) {
    if !out.valid {
        return;
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>()
        && is_column_passthrough_projection(proj)
    {
        flatten_inner_join_tree(proj.input(), out);
        return;
    }
    if let Some(cj) = plan.downcast_ref::<CrossJoinExec>() {
        flatten_inner_join_tree(cj.left(), out);
        flatten_inner_join_tree(cj.right(), out);
        return;
    }
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>()
        && hj.join_type() == &JoinType::Inner
        && hj.projection.is_none()
        && hj.null_equality() == NullEquality::NullEqualsNothing
    {
        let left_schema = hj.left().schema();
        let right_schema = hj.right().schema();
        for (l_expr, r_expr) in hj.on() {
            let (Some(l_col), Some(r_col)) = (
                l_expr.downcast_ref::<Column>(),
                r_expr.downcast_ref::<Column>(),
            ) else {
                out.valid = false;
                return;
            };
            let Some(l_field) = left_schema.fields().get(l_col.index()) else {
                out.valid = false;
                return;
            };
            let Some(r_field) = right_schema.fields().get(r_col.index()) else {
                out.valid = false;
                return;
            };
            out.equi_edges
                .push((l_field.name().clone(), r_field.name().clone()));
        }
        if let Some(filter) = hj.filter() {
            let indices = filter.column_indices();
            let rewritten = Arc::clone(filter.expression()).transform_up(|expr| {
                if let Some(col) = expr.downcast_ref::<Column>() {
                    let Some(ci) = indices.get(col.index()) else {
                        return Ok(Transformed::no(expr));
                    };
                    let field = match ci.side {
                        JoinSide::Left => left_schema.fields().get(ci.index),
                        JoinSide::Right => right_schema.fields().get(ci.index),
                        JoinSide::None => None,
                    };
                    if let Some(field) = field {
                        return Ok(Transformed::yes(Arc::new(Column::new(field.name(), 0))));
                    }
                }
                Ok(Transformed::no(expr))
            });
            match rewritten {
                Ok(res) => split_physical_and(res.data, &mut out.extra_filters),
                Err(_) => {
                    out.valid = false;
                    return;
                }
            }
        }
        flatten_inner_join_tree(hj.left(), out);
        flatten_inner_join_tree(hj.right(), out);
        return;
    }
    out.leaves.push(Arc::clone(plan));
}

fn split_physical_and(expr: Arc<dyn PhysicalExpr>, out: &mut Vec<Arc<dyn PhysicalExpr>>) {
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && *bin.op() == Operator::And
    {
        split_physical_and(Arc::clone(bin.left()), out);
        split_physical_and(Arc::clone(bin.right()), out);
    } else {
        out.push(expr);
    }
}

fn try_reorder_inner_cross_join_tree(
    root: &Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut flat = FlattenedInnerJoinTree {
        leaves: Vec::new(),
        equi_edges: Vec::new(),
        extra_filters: Vec::new(),
        valid: true,
    };
    flatten_inner_join_tree(root, &mut flat);
    if !flat.valid || flat.leaves.len() < 3 || flat.equi_edges.is_empty() {
        return Ok(None);
    }
    // Require unique column names across all leaves (guaranteed by `#<attribute_id>` naming).
    let mut all_cols = HashSet::new();
    let mut leaf_cols: Vec<HashSet<String>> = Vec::with_capacity(flat.leaves.len());
    for leaf in &flat.leaves {
        let mut cols = HashSet::new();
        for f in leaf.schema().fields() {
            if !all_cols.insert(f.name().clone()) {
                return Ok(None);
            }
            cols.insert(f.name().clone());
        }
        leaf_cols.push(cols);
    }

    let mut remaining: Vec<(Arc<dyn ExecutionPlan>, HashSet<String>)> =
        flat.leaves.into_iter().zip(leaf_cols).collect();
    let mut remaining_edges = flat.equi_edges;
    let mut remaining_filters = flat.extra_filters;

    let (mut current_plan, mut joined_cols) = remaining.remove(0);

    while !remaining.is_empty() {
        let next_idx = remaining
            .iter()
            .position(|(_, cols)| {
                remaining_edges.iter().any(|(a, b)| {
                    (joined_cols.contains(a) && cols.contains(b))
                        || (joined_cols.contains(b) && cols.contains(a))
                })
            })
            .or_else(|| {
                remaining.iter().position(|(_, cols)| {
                    remaining_filters.iter().any(|f| {
                        let referenced = collect_columns(f);
                        let touches_right = referenced.iter().any(|c| cols.contains(c.name()));
                        let touches_left =
                            referenced.iter().any(|c| joined_cols.contains(c.name()));
                        let all_covered = referenced
                            .iter()
                            .all(|c| joined_cols.contains(c.name()) || cols.contains(c.name()));
                        touches_right && touches_left && all_covered
                    })
                })
            })
            .unwrap_or(0);

        let (right_plan, right_cols) = remaining.remove(next_idx);
        let left_schema = current_plan.schema();
        let right_schema = right_plan.schema();
        let left_index: HashMap<&str, usize> = left_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();
        let right_index: HashMap<&str, usize> = right_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();

        let mut on_pairs: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = Vec::new();
        let mut next_edges = Vec::with_capacity(remaining_edges.len());
        for (a, b) in remaining_edges {
            if let (Some(&li), Some(&ri)) =
                (left_index.get(a.as_str()), right_index.get(b.as_str()))
            {
                on_pairs.push((Arc::new(Column::new(&a, li)), Arc::new(Column::new(&b, ri))));
            } else if let (Some(&li), Some(&ri)) =
                (left_index.get(b.as_str()), right_index.get(a.as_str()))
            {
                on_pairs.push((Arc::new(Column::new(&b, li)), Arc::new(Column::new(&a, ri))));
            } else {
                next_edges.push((a, b));
            }
        }
        remaining_edges = next_edges;

        let mut applicable_filters = Vec::new();
        let mut next_filters = Vec::with_capacity(remaining_filters.len());
        for f in remaining_filters {
            let referenced = collect_columns(&f);
            if referenced
                .iter()
                .all(|c| left_index.contains_key(c.name()) || right_index.contains_key(c.name()))
            {
                applicable_filters.push(f);
            } else {
                next_filters.push(f);
            }
        }
        remaining_filters = next_filters;

        let join_filter = if let Some(combined) = applicable_filters
            .into_iter()
            .reduce(|acc, e| Arc::new(BinaryExpr::new(acc, Operator::And, e)))
        {
            let mut column_indices = Vec::new();
            let mut filter_fields = Vec::new();
            let mut seen_filter_cols: HashMap<String, usize> = HashMap::new();
            let rewritten = combined
                .transform_up(|expr| {
                    if let Some(col) = expr.downcast_ref::<Column>() {
                        let pos = if let Some(&existing) = seen_filter_cols.get(col.name()) {
                            existing
                        } else {
                            let idx = column_indices.len();
                            if let Some(&li) = left_index.get(col.name()) {
                                column_indices.push(ColumnIndex {
                                    index: li,
                                    side: JoinSide::Left,
                                });
                                filter_fields.push(Arc::clone(&left_schema.fields()[li]));
                            } else if let Some(&ri) = right_index.get(col.name()) {
                                column_indices.push(ColumnIndex {
                                    index: ri,
                                    side: JoinSide::Right,
                                });
                                filter_fields.push(Arc::clone(&right_schema.fields()[ri]));
                            } else {
                                return Ok(Transformed::no(expr));
                            }
                            seen_filter_cols.insert(col.name().to_string(), idx);
                            idx
                        };
                        return Ok(Transformed::yes(Arc::new(Column::new(col.name(), pos))));
                    }
                    Ok(Transformed::no(expr))
                })?
                .data;
            let filter_schema = Arc::new(Schema::new(filter_fields));
            Some(JoinFilter::new(rewritten, column_indices, filter_schema))
        } else {
            None
        };

        current_plan = if !on_pairs.is_empty() {
            Arc::new(HashJoinExec::try_new(
                current_plan,
                right_plan,
                on_pairs,
                join_filter,
                &JoinType::Inner,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?)
        } else if let Some(filter) = join_filter {
            Arc::new(NestedLoopJoinExec::try_new(
                current_plan,
                right_plan,
                Some(filter),
                &JoinType::Inner,
                None,
            )?)
        } else {
            Arc::new(CrossJoinExec::new(current_plan, right_plan))
        };
        joined_cols.extend(right_cols);
    }

    if !remaining_edges.is_empty() || !remaining_filters.is_empty() {
        return Ok(None);
    }

    // Restore original column ordering of `root`.
    let target_schema = root.schema();
    let current_schema = current_plan.schema();
    let mut proj_exprs = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        let Ok(idx) = current_schema.index_of(field.name()) else {
            return Ok(None);
        };
        proj_exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(field.name(), idx)),
            field.name().clone(),
        ));
    }
    Ok(Some(Arc::new(ProjectionExec::try_new(
        proj_exprs,
        current_plan,
    )?)))
}
