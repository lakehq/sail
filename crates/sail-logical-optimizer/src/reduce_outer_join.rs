// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, NullEquality, Result, ScalarValue};
use datafusion_expr::logical_plan::{Distinct, Filter, Projection, build_join_schema};
use datafusion_expr::{Expr, JoinType, LogicalPlan, Operator};

/// Reduces outer joins (`Left`, `Right`, `Full`) to narrower join types (`Inner`, `Left`, `Right`)
/// when an ancestor `Filter` or `Join` (`on` with `NullEqualsNothing` or `filter`) rejects `NULL`
/// values on at least one column from the null-supplying side.
///
/// DataFusion's built-in `EliminateOuterJoin` only inspects `Filter` predicates directly above a
/// join. This rule also propagates null-rejecting equi-join keys and join filters from ancestor
/// `Inner`, `Left`, `Right`, `LeftSemi`, and `RightSemi` joins through projections, filters,
/// subquery aliases, sorts, repartitions, and distincts.
#[derive(Debug, Default)]
pub struct ReduceOuterJoin;

impl OptimizerRule for ReduceOuterJoin {
    fn name(&self) -> &str {
        "reduce_outer_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        rewrite_with_rejected(plan, &HashSet::new())
    }
}

fn rewrite_with_rejected(
    plan: LogicalPlan,
    rejected: &HashSet<Column>,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(mut filter) => {
            let child_rejected = if filter.predicate.is_volatile() {
                HashSet::new()
            } else {
                let mut next = rejected.clone();
                next.extend(collect_null_rejected_columns(&filter.predicate));
                next
            };
            let input = rewrite_with_rejected(Arc::unwrap_or_clone(filter.input), &child_rejected)?;
            let transformed = input.transformed;
            filter.input = Arc::new(input.data);
            Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                transformed,
            ))
        }
        LogicalPlan::Projection(mut proj) => {
            let mut child_rejected = HashSet::new();
            if !rejected.is_empty() && !proj.expr.iter().any(Expr::is_volatile) {
                for col in rejected {
                    if let Ok(idx) = proj.schema.index_of_column(col)
                        && let Some(expr) = proj.expr.get(idx)
                    {
                        child_rejected.extend(collect_columns_that_make_expr_null(expr));
                    }
                }
            }
            let input = rewrite_with_rejected(Arc::unwrap_or_clone(proj.input), &child_rejected)?;
            let transformed = input.transformed;
            proj.input = Arc::new(input.data);
            Ok(Transformed::new_transformed(
                LogicalPlan::Projection(proj),
                transformed,
            ))
        }
        LogicalPlan::SubqueryAlias(mut alias) => {
            let mut child_rejected = HashSet::new();
            if !rejected.is_empty() {
                let input_schema = alias.input.schema();
                for col in rejected {
                    if let Ok(idx) = alias.schema.index_of_column(col)
                        && idx < input_schema.fields().len()
                    {
                        let (qualifier, field) = input_schema.qualified_field(idx);
                        child_rejected.insert(Column::new(qualifier.cloned(), field.name()));
                    }
                }
            }
            let input = rewrite_with_rejected(Arc::unwrap_or_clone(alias.input), &child_rejected)?;
            let transformed = input.transformed;
            alias.input = Arc::new(input.data);
            Ok(Transformed::new_transformed(
                LogicalPlan::SubqueryAlias(alias),
                transformed,
            ))
        }
        LogicalPlan::Sort(ref sort)
            if sort.fetch.is_none() && !sort.expr.iter().any(|s| s.expr.is_volatile()) =>
        {
            plan.map_children(|child| rewrite_with_rejected(child, rejected))
        }
        LogicalPlan::Repartition(ref repart)
            if !match &repart.partitioning_scheme {
                datafusion_expr::Partitioning::Hash(exprs, _) => {
                    exprs.iter().any(Expr::is_volatile)
                }
                _ => false,
            } =>
        {
            plan.map_children(|child| rewrite_with_rejected(child, rejected))
        }
        LogicalPlan::Distinct(Distinct::All(_)) => {
            plan.map_children(|child| rewrite_with_rejected(child, rejected))
        }
        LogicalPlan::Join(mut join) => {
            let mut transformed = false;

            let left_rejected_from_above = has_any_column(join.left.schema(), rejected);
            let right_rejected_from_above = has_any_column(join.right.schema(), rejected);

            let new_join_type = match (
                join.join_type,
                left_rejected_from_above,
                right_rejected_from_above,
            ) {
                (JoinType::Left, _, true) | (JoinType::Right, true, _) => JoinType::Inner,
                (JoinType::Full, true, true) => JoinType::Inner,
                (JoinType::Full, true, false) => JoinType::Left,
                (JoinType::Full, false, true) => JoinType::Right,
                (jt, _, _) => jt,
            };

            if new_join_type != join.join_type {
                join.join_type = new_join_type;
                join.schema = Arc::new(build_join_schema(
                    join.left.schema(),
                    join.right.schema(),
                    &join.join_type,
                )?);
                transformed = true;
            }

            let mut left_child_rejected = HashSet::new();
            let mut right_child_rejected = HashSet::new();

            let join_is_volatile = join
                .on
                .iter()
                .any(|(l, r)| l.is_volatile() || r.is_volatile())
                || join.filter.as_ref().is_some_and(Expr::is_volatile);

            if !join_is_volatile {
                // Propagate null-rejections from ancestors to sides whose nullability is preserved.
                match join.join_type {
                    JoinType::Inner => {
                        insert_matching_columns(
                            join.left.schema(),
                            rejected,
                            &mut left_child_rejected,
                        );
                        insert_matching_columns(
                            join.right.schema(),
                            rejected,
                            &mut right_child_rejected,
                        );
                    }
                    JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                        insert_matching_columns(
                            join.left.schema(),
                            rejected,
                            &mut left_child_rejected,
                        );
                    }
                    JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => {
                        insert_matching_columns(
                            join.right.schema(),
                            rejected,
                            &mut right_child_rejected,
                        );
                    }
                    JoinType::Full | JoinType::LeftMark | JoinType::RightMark => {}
                }

                // Collect null-rejections from this join's `on` conditions.
                if join.null_equality == NullEquality::NullEqualsNothing {
                    let (reject_left_on, reject_right_on) = match join.join_type {
                        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => (true, true),
                        JoinType::Left => (false, true),
                        JoinType::Right => (true, false),
                        JoinType::Full
                        | JoinType::LeftAnti
                        | JoinType::RightAnti
                        | JoinType::LeftMark
                        | JoinType::RightMark => (false, false),
                    };
                    if reject_left_on || reject_right_on {
                        for (left_on, right_on) in &join.on {
                            if reject_left_on {
                                left_child_rejected
                                    .extend(collect_columns_that_make_expr_null(left_on));
                            }
                            if reject_right_on {
                                right_child_rejected
                                    .extend(collect_columns_that_make_expr_null(right_on));
                            }
                        }
                    }
                }

                // Collect null-rejections from this join's non-equi `filter`.
                if let Some(filter_expr) = &join.filter {
                    let (reject_left_filter, reject_right_filter) = match join.join_type {
                        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => (true, true),
                        JoinType::Left => (false, true),
                        JoinType::Right => (true, false),
                        JoinType::Full
                        | JoinType::LeftAnti
                        | JoinType::RightAnti
                        | JoinType::LeftMark
                        | JoinType::RightMark => (false, false),
                    };
                    if reject_left_filter || reject_right_filter {
                        let filter_rejected = collect_null_rejected_columns(filter_expr);
                        if reject_left_filter {
                            insert_matching_columns(
                                join.left.schema(),
                                &filter_rejected,
                                &mut left_child_rejected,
                            );
                        }
                        if reject_right_filter {
                            insert_matching_columns(
                                join.right.schema(),
                                &filter_rejected,
                                &mut right_child_rejected,
                            );
                        }
                    }
                }
            }

            let left =
                rewrite_with_rejected(Arc::unwrap_or_clone(join.left), &left_child_rejected)?;
            let right =
                rewrite_with_rejected(Arc::unwrap_or_clone(join.right), &right_child_rejected)?;

            transformed |= left.transformed || right.transformed;
            join.left = Arc::new(left.data);
            join.right = Arc::new(right.data);

            if transformed {
                join.schema = Arc::new(build_join_schema(
                    join.left.schema(),
                    join.right.schema(),
                    &join.join_type,
                )?);
            }

            Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                transformed,
            ))
        }
        other => {
            let empty = HashSet::new();
            other.map_children(|child| rewrite_with_rejected(child, &empty))
        }
    }
}

/// Rewrites `Filter(null_supplying_col IS NULL [AND rest]) -> LeftJoin/RightJoin` into
/// `LeftAnti` / `RightAnti` when `null_supplying_col` is guaranteed to be non-null on every
/// matched row (either non-nullable in the null-supplying input schema, or null-rejected by the
/// join's `on` / `filter` condition under `NullEqualsNothing`).
///
/// The anti join is wrapped in a `Projection` that supplies typed `NULL` literals for the dropped
/// side's columns so the output schema is preserved; `OptimizeProjections` then prunes any unused
/// `NULL` columns.
#[derive(Debug, Default)]
pub struct RewriteOuterJoinToAnti;

impl OptimizerRule for RewriteOuterJoinToAnti {
    fn name(&self) -> &str {
        "rewrite_outer_join_to_anti"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = plan else {
            return Ok(Transformed::no(plan));
        };

        let LogicalPlan::Join(join) = filter.input.as_ref() else {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        };

        if !matches!(join.join_type, JoinType::Left | JoinType::Right)
            || join.null_equality != NullEquality::NullEqualsNothing
            || join.null_aware
            || filter.predicate.is_volatile()
            || join
                .on
                .iter()
                .any(|(l, r)| l.is_volatile() || r.is_volatile())
            || join.filter.as_ref().is_some_and(Expr::is_volatile)
        {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        }

        let is_left = join.join_type == JoinType::Left;
        let null_side_schema = if is_left {
            join.right.schema()
        } else {
            join.left.schema()
        };

        let mut guaranteed_non_null = HashSet::new();
        for (left_on, right_on) in &join.on {
            let expr = if is_left { right_on } else { left_on };
            guaranteed_non_null.extend(collect_columns_that_make_expr_null(expr));
        }
        if let Some(join_filter) = &join.filter {
            for col in collect_null_rejected_columns(join_filter) {
                if null_side_schema.has_column(&col) {
                    guaranteed_non_null.insert(col);
                }
            }
        }

        let conjuncts = split_conjuncts(&filter.predicate);
        let mut matched_is_null_idx: Option<usize> = None;
        for (idx, conjunct) in conjuncts.iter().enumerate() {
            if let Some(col) = extract_is_null_column(conjunct)
                && null_side_schema.has_column(col)
                && is_guaranteed_non_null_on_match(null_side_schema, col, &guaranteed_non_null)
            {
                matched_is_null_idx = Some(idx);
                break;
            }
        }

        let Some(matched_idx) = matched_is_null_idx else {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        };

        // Build typed NULL literals for every column on the null-supplying side so the rewritten
        // subtree keeps the exact schema of the original outer join.
        let null_exprs: Option<Vec<Expr>> = null_side_schema
            .iter()
            .map(|(qualifier, field)| {
                let null_scalar = ScalarValue::try_from(field.data_type()).ok()?;
                Some(
                    Expr::Literal(null_scalar, None)
                        .alias_qualified(qualifier.cloned(), field.name()),
                )
            })
            .collect();
        let Some(null_exprs) = null_exprs else {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        };

        let anti_join_type = if is_left {
            JoinType::LeftAnti
        } else {
            JoinType::RightAnti
        };
        let anti_schema = if is_left {
            join.left.schema().clone()
        } else {
            join.right.schema().clone()
        };

        let mut anti = join.clone();
        anti.join_type = anti_join_type;
        anti.schema = anti_schema;
        anti.null_aware = false;
        let anti_join = LogicalPlan::Join(anti);

        let preserved_schema = if is_left {
            join.left.schema()
        } else {
            join.right.schema()
        };
        let preserved_exprs: Vec<Expr> = preserved_schema
            .iter()
            .map(|(qualifier, field)| Expr::Column(Column::new(qualifier.cloned(), field.name())))
            .collect();

        let proj_exprs = if is_left {
            preserved_exprs.into_iter().chain(null_exprs).collect()
        } else {
            null_exprs.into_iter().chain(preserved_exprs).collect()
        };

        let projected =
            LogicalPlan::Projection(Projection::try_new(proj_exprs, Arc::new(anti_join))?);

        let remaining: Vec<Expr> = conjuncts
            .into_iter()
            .enumerate()
            .filter_map(|(i, e)| (i != matched_idx).then_some(e))
            .collect();

        let result = if let Some(rest_predicate) = remaining.into_iter().reduce(Expr::and) {
            LogicalPlan::Filter(Filter::try_new(rest_predicate, Arc::new(projected))?)
        } else {
            projected
        };

        Ok(Transformed::yes(result))
    }
}

fn has_any_column(schema: &DFSchema, cols: &HashSet<Column>) -> bool {
    cols.iter().any(|c| schema.has_column(c))
}

fn insert_matching_columns(schema: &DFSchema, cols: &HashSet<Column>, out: &mut HashSet<Column>) {
    for c in cols {
        if schema.has_column(c) {
            out.insert(c.clone());
        }
    }
}

fn is_guaranteed_non_null_on_match(
    null_side_schema: &DFSchema,
    col: &Column,
    guaranteed_non_null: &HashSet<Column>,
) -> bool {
    if let Ok((_, field)) = null_side_schema.qualified_field_from_column(col)
        && !field.is_nullable()
    {
        return true;
    }
    if guaranteed_non_null.contains(col) {
        return true;
    }
    // Also match by resolved column index in case one side is qualified and the other is not.
    let Ok(target_idx) = null_side_schema.index_of_column(col) else {
        return false;
    };
    guaranteed_non_null
        .iter()
        .any(|c| null_side_schema.index_of_column(c).ok() == Some(target_idx))
}

fn split_conjuncts(expr: &Expr) -> Vec<Expr> {
    let mut out = Vec::new();
    let mut stack = vec![expr.clone()];
    while let Some(e) = stack.pop() {
        match e {
            Expr::BinaryExpr(bin) if bin.op == Operator::And => {
                stack.push(*bin.right);
                stack.push(*bin.left);
            }
            other => out.push(other),
        }
    }
    out
}

fn extract_is_null_column(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Alias(alias) => extract_is_null_column(&alias.expr),
        Expr::IsNull(inner) => match inner.as_ref() {
            Expr::Column(col) => Some(col),
            Expr::Alias(alias) => match alias.expr.as_ref() {
                Expr::Column(col) => Some(col),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// Returns columns `c` such that if `c` is `NULL`, `expr` is guaranteed to evaluate to `NULL`.
fn collect_columns_that_make_expr_null(expr: &Expr) -> HashSet<Column> {
    let mut cols = HashSet::new();
    collect_columns_that_make_expr_null_inner(expr, &mut cols);
    cols
}

fn collect_columns_that_make_expr_null_inner(expr: &Expr, out: &mut HashSet<Column>) {
    match expr {
        Expr::Column(col) => {
            out.insert(col.clone());
        }
        Expr::Alias(alias) => collect_columns_that_make_expr_null_inner(&alias.expr, out),
        Expr::Cast(cast) => collect_columns_that_make_expr_null_inner(&cast.expr, out),
        Expr::TryCast(cast) => collect_columns_that_make_expr_null_inner(&cast.expr, out),
        Expr::Negative(inner) | Expr::Not(inner) => {
            collect_columns_that_make_expr_null_inner(inner, out);
        }
        Expr::BinaryExpr(bin)
            if matches!(
                bin.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::Plus
                    | Operator::Minus
                    | Operator::Multiply
                    | Operator::Divide
                    | Operator::Modulo
            ) =>
        {
            collect_columns_that_make_expr_null_inner(&bin.left, out);
            collect_columns_that_make_expr_null_inner(&bin.right, out);
        }
        _ => {}
    }
}

/// Returns columns `c` such that if `c` is `NULL`, `predicate` is guaranteed to evaluate to
/// `false` or `NULL` (i.e. cannot evaluate to `true`).
fn collect_null_rejected_columns(predicate: &Expr) -> HashSet<Column> {
    match predicate {
        Expr::Alias(alias) => collect_null_rejected_columns(&alias.expr),
        Expr::BinaryExpr(bin) => match bin.op {
            Operator::And => {
                let mut cols = collect_null_rejected_columns(&bin.left);
                cols.extend(collect_null_rejected_columns(&bin.right));
                cols
            }
            Operator::Or => {
                let left = collect_null_rejected_columns(&bin.left);
                let right = collect_null_rejected_columns(&bin.right);
                left.intersection(&right).cloned().collect()
            }
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq => {
                let mut cols = collect_columns_that_make_expr_null(&bin.left);
                cols.extend(collect_columns_that_make_expr_null(&bin.right));
                cols
            }
            _ => HashSet::new(),
        },
        Expr::IsNotNull(inner) => collect_columns_that_make_expr_null(inner),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::IsNull(col_expr) => collect_columns_that_make_expr_null(col_expr),
            _ => HashSet::new(),
        },
        Expr::InList(in_list) if !in_list.list.is_empty() => {
            collect_columns_that_make_expr_null(&in_list.expr)
        }
        Expr::Between(between) if !between.negated => {
            let mut cols = collect_columns_that_make_expr_null(&between.expr);
            cols.extend(collect_columns_that_make_expr_null(&between.low));
            cols.extend(collect_columns_that_make_expr_null(&between.high));
            cols
        }
        Expr::Like(like) => {
            let mut cols = collect_columns_that_make_expr_null(&like.expr);
            cols.extend(collect_columns_that_make_expr_null(&like.pattern));
            cols
        }
        _ => HashSet::new(),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_expr::{LogicalPlanBuilder, col, lit, table_scan};

    use super::*;

    fn test_scan(name: &str, fields: Vec<Field>) -> LogicalPlan {
        table_scan(Some(name), &Schema::new(fields), None)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn reduce_left_join_from_upper_inner_join_on_key() -> Result<()> {
        let sales = test_scan(
            "store_sales",
            vec![
                Field::new("ss_item_sk", DataType::Int32, true),
                Field::new("ss_ticket_number", DataType::Int32, true),
            ],
        );
        let returns = test_scan(
            "store_returns",
            vec![
                Field::new("sr_item_sk", DataType::Int32, true),
                Field::new("sr_ticket_number", DataType::Int32, true),
                Field::new("sr_reason_sk", DataType::Int32, true),
            ],
        );
        let reason = test_scan(
            "reason",
            vec![Field::new("r_reason_sk", DataType::Int32, true)],
        );

        let left_join = LogicalPlanBuilder::from(sales)
            .join(
                returns,
                JoinType::Left,
                (
                    vec!["store_sales.ss_item_sk", "store_sales.ss_ticket_number"],
                    vec!["store_returns.sr_item_sk", "store_returns.sr_ticket_number"],
                ),
                None,
            )?
            .build()?;

        let plan = LogicalPlanBuilder::from(left_join)
            .join(
                reason,
                JoinType::Inner,
                (
                    vec!["store_returns.sr_reason_sk"],
                    vec!["reason.r_reason_sk"],
                ),
                None,
            )?
            .build()?;

        let result = ReduceOuterJoin.rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);

        let LogicalPlan::Join(top_join) = result.data else {
            panic!("expected top Join");
        };
        assert_eq!(top_join.join_type, JoinType::Inner);
        let LogicalPlan::Join(lower_join) = top_join.left.as_ref() else {
            panic!("expected lower Join");
        };
        assert_eq!(lower_join.join_type, JoinType::Inner);
        Ok(())
    }

    #[test]
    fn do_not_reduce_left_join_when_upper_join_uses_null_equals_null() -> Result<()> {
        let sales = test_scan("s", vec![Field::new("k", DataType::Int32, true)]);
        let returns = test_scan(
            "r",
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("reason_sk", DataType::Int32, true),
            ],
        );
        let reason = test_scan("d", vec![Field::new("reason_sk", DataType::Int32, true)]);

        let left_join = LogicalPlanBuilder::from(sales)
            .join(returns, JoinType::Left, (vec!["s.k"], vec!["r.k"]), None)?
            .build()?;
        let plan = LogicalPlanBuilder::from(left_join)
            .join_detailed(
                reason,
                JoinType::Inner,
                (vec!["r.reason_sk"], vec!["d.reason_sk"]),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;

        let result = ReduceOuterJoin.rewrite(plan, &OptimizerContext::new())?;
        assert!(!result.transformed);
        Ok(())
    }

    #[test]
    fn reduce_left_join_through_projection_and_left_semi() -> Result<()> {
        let s = test_scan("s", vec![Field::new("k", DataType::Int32, true)]);
        let r = test_scan(
            "r",
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("v", DataType::Int32, true),
            ],
        );
        let d = test_scan("d", vec![Field::new("v", DataType::Int32, true)]);

        let left_join = LogicalPlanBuilder::from(s)
            .join(r, JoinType::Left, (vec!["s.k"], vec!["r.k"]), None)?
            .project(vec![col("s.k"), col("r.v").alias("rv")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left_join)
            .join(d, JoinType::LeftSemi, (vec!["rv"], vec!["d.v"]), None)?
            .build()?;

        let result = ReduceOuterJoin.rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        let LogicalPlan::Join(top) = result.data else {
            panic!("expected Join");
        };
        let LogicalPlan::Projection(proj) = top.left.as_ref() else {
            panic!("expected Projection");
        };
        let LogicalPlan::Join(lower) = proj.input.as_ref() else {
            panic!("expected lower Join");
        };
        assert_eq!(lower.join_type, JoinType::Inner);
        Ok(())
    }

    #[test]
    fn rewrite_left_join_with_right_key_is_null_to_left_anti() -> Result<()> {
        let sales = test_scan(
            "ws",
            vec![
                Field::new("ws_order_number", DataType::Int32, true),
                Field::new("ws_item_sk", DataType::Int32, true),
            ],
        );
        let returns = test_scan(
            "wr",
            vec![
                Field::new("wr_order_number", DataType::Int32, true),
                Field::new("wr_item_sk", DataType::Int32, true),
            ],
        );

        let plan = LogicalPlanBuilder::from(sales)
            .join(
                returns,
                JoinType::Left,
                (
                    vec!["ws.ws_order_number", "ws.ws_item_sk"],
                    vec!["wr.wr_order_number", "wr.wr_item_sk"],
                ),
                None,
            )?
            .filter(col("wr.wr_order_number").is_null())?
            .build()?;

        let result = RewriteOuterJoinToAnti.rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        let LogicalPlan::Projection(proj) = result.data else {
            panic!("expected Projection");
        };
        let LogicalPlan::Join(anti) = proj.input.as_ref() else {
            panic!("expected Join");
        };
        assert_eq!(anti.join_type, JoinType::LeftAnti);
        assert_eq!(proj.schema.fields().len(), 4);
        Ok(())
    }

    #[test]
    fn do_not_rewrite_left_join_when_nullable_non_key_column_is_null() -> Result<()> {
        let sales = test_scan("ws", vec![Field::new("k", DataType::Int32, true)]);
        let returns = test_scan(
            "wr",
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("nullable_val", DataType::Int32, true),
            ],
        );

        let plan = LogicalPlanBuilder::from(sales)
            .join(returns, JoinType::Left, (vec!["ws.k"], vec!["wr.k"]), None)?
            .filter(col("wr.nullable_val").is_null())?
            .build()?;

        let result = RewriteOuterJoinToAnti.rewrite(plan, &OptimizerContext::new())?;
        assert!(!result.transformed);
        Ok(())
    }

    #[test]
    fn rewrite_left_join_preserves_remaining_conjuncts() -> Result<()> {
        let sales = test_scan(
            "ws",
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("x", DataType::Int32, true),
            ],
        );
        let returns = test_scan("wr", vec![Field::new("k", DataType::Int32, true)]);

        let plan = LogicalPlanBuilder::from(sales)
            .join(returns, JoinType::Left, (vec!["ws.k"], vec!["wr.k"]), None)?
            .filter(col("wr.k").is_null().and(col("ws.x").gt(lit(10))))?
            .build()?;

        let result = RewriteOuterJoinToAnti.rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        let LogicalPlan::Filter(filter) = result.data else {
            panic!("expected Filter for remaining predicate");
        };
        let LogicalPlan::Projection(proj) = filter.input.as_ref() else {
            panic!("expected Projection");
        };
        let LogicalPlan::Join(anti) = proj.input.as_ref() else {
            panic!("expected Join");
        };
        assert_eq!(anti.join_type, JoinType::LeftAnti);
        Ok(())
    }

    #[test]
    fn do_not_reduce_outer_join_through_bounded_sort() -> Result<()> {
        use datafusion_expr::logical_plan::Sort;

        let s = test_scan("s", vec![Field::new("k", DataType::Int32, true)]);
        let r = test_scan("r", vec![Field::new("k", DataType::Int32, true)]);
        let d = test_scan("d", vec![Field::new("k", DataType::Int32, true)]);

        let left_join = LogicalPlanBuilder::from(s)
            .join(r, JoinType::Left, (vec!["s.k"], vec!["r.k"]), None)?
            .build()?;
        let bounded_sort = LogicalPlan::Sort(Sort {
            expr: vec![col("s.k").sort(true, true)],
            input: Arc::new(left_join),
            fetch: Some(1),
        });
        let plan = LogicalPlanBuilder::from(bounded_sort)
            .join(d, JoinType::Inner, (vec!["r.k"], vec!["d.k"]), None)?
            .build()?;

        let result = ReduceOuterJoin.rewrite(plan, &OptimizerContext::new())?;
        assert!(
            !result.transformed,
            "bounded Sort (with fetch) must act as a null-rejection barrier"
        );
        Ok(())
    }

    #[test]
    fn do_not_reduce_outer_join_through_volatile_projection_or_filter() -> Result<()> {
        use datafusion_expr::{ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct VolatileIntUdf {
            signature: Signature,
        }

        impl ScalarUDFImpl for VolatileIntUdf {
            fn name(&self) -> &str {
                "test_volatile_int"
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Int32)
            }
            fn invoke_with_args(
                &self,
                _args: datafusion_expr::ScalarFunctionArgs,
            ) -> Result<ColumnarValue> {
                Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(1))))
            }
        }

        let udf = ScalarUDF::new_from_impl(VolatileIntUdf {
            signature: Signature::exact(vec![DataType::Int32], Volatility::Volatile),
        });

        let s = test_scan("s", vec![Field::new("k", DataType::Int32, true)]);
        let r = test_scan(
            "r",
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("v", DataType::Int32, true),
            ],
        );
        let d = test_scan("d", vec![Field::new("v", DataType::Int32, true)]);

        // Volatile Projection above LEFT JOIN must block null-rejection from upper INNER JOIN.
        let left_join = LogicalPlanBuilder::from(s.clone())
            .join(r.clone(), JoinType::Left, (vec!["s.k"], vec!["r.k"]), None)?
            .project(vec![
                col("s.k"),
                col("r.v"),
                udf.call(vec![col("s.k")]).alias("vol"),
            ])?
            .build()?;
        let proj_plan = LogicalPlanBuilder::from(left_join)
            .join(d.clone(), JoinType::Inner, (vec!["r.v"], vec!["d.v"]), None)?
            .build()?;
        assert!(
            !ReduceOuterJoin
                .rewrite(proj_plan, &OptimizerContext::new())?
                .transformed,
            "volatile Projection must act as a null-rejection barrier"
        );

        // Volatile Filter above LEFT JOIN must also block null-rejection.
        let filter_plan = LogicalPlanBuilder::from(s)
            .join(r, JoinType::Left, (vec!["s.k"], vec!["r.k"]), None)?
            .filter(
                col("r.v")
                    .is_not_null()
                    .and(udf.call(vec![col("s.k")]).gt(lit(0))),
            )?
            .build()?;
        assert!(
            !ReduceOuterJoin
                .rewrite(filter_plan, &OptimizerContext::new())?
                .transformed,
            "volatile Filter must act as a null-rejection barrier"
        );
        Ok(())
    }
}
