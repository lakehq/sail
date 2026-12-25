// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result};
use datafusion_expr::logical_plan::{Join, build_join_schema};
use datafusion_expr::{JoinType, LogicalPlan};

/// Pushes `LeftSemi` and `LeftAnti` joins down through `Inner`, `Left`, and `Right` joins when
/// all left-side columns referenced by the semi/anti join belong strictly to one child of the
/// underlying join (mirroring Spark Catalyst's `PushLeftSemiLeftAntiThroughJoin`).
///
/// Only matches a `Join` directly under the semi/anti join (intervening `Projection`, `Filter`, or
/// `SubqueryAlias` nodes are left untouched). For example, in TPC-H Q18
/// (`(customer ⋈ orders ⋈ lineitem) ⋉ sub(o_orderkey)`), pushing the semi-join down onto `orders`
/// shrinks `orders` dramatically before joining with `customer` and `lineitem`, turning both
/// downstream joins into tiny broadcasts and eliminating massive shuffles.
#[derive(Debug, Default)]
pub struct PushLeftSemiLeftAntiThroughJoin;

impl OptimizerRule for PushLeftSemiLeftAntiThroughJoin {
    fn name(&self) -> &str {
        "push_left_semi_left_anti_through_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(outer) = plan else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(outer.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }
        // Only push joins with explicit join keys/filters and deterministic expressions.
        if outer.on.is_empty() && outer.filter.is_none() {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }
        if !is_join_deterministic(&outer) {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }

        let LogicalPlan::Join(inner) = outer.left.as_ref() else {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        };
        if !matches!(
            inner.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right
        ) || !is_join_deterministic(inner)
        {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }

        // Collect all columns referenced from `outer.left` (i.e. from `inner`).
        let mut left_refs: HashSet<Column> = HashSet::new();
        for (l_expr, _) in &outer.on {
            left_refs.extend(l_expr.column_refs().into_iter().cloned());
        }
        if let Some(filter) = &outer.filter {
            let right_schema = outer.right.schema();
            for col in filter.column_refs() {
                let in_left = outer.left.schema().has_column(col);
                let in_right = right_schema.has_column(col);
                if in_left == in_right {
                    // Ambiguous reference between outer.left and outer.right, or unresolved
                    // outer correlated reference; skip conservatively.
                    return Ok(Transformed::no(LogicalPlan::Join(outer)));
                }
                if in_left {
                    left_refs.insert(col.clone());
                }
            }
        }
        if left_refs.is_empty() {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }

        let inner_left_schema = inner.left.schema();
        let inner_right_schema = inner.right.schema();
        let all_in_inner_left = left_refs
            .iter()
            .all(|c| inner_left_schema.has_column(c) && !inner_right_schema.has_column(c));
        let all_in_inner_right = !all_in_inner_left
            && left_refs
                .iter()
                .all(|c| inner_right_schema.has_column(c) && !inner_left_schema.has_column(c));

        let push_to_left =
            matches!(inner.join_type, JoinType::Inner | JoinType::Left) && all_in_inner_left;
        let push_to_right =
            matches!(inner.join_type, JoinType::Inner | JoinType::Right) && all_in_inner_right;

        if !push_to_left && !push_to_right {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }

        // Selectivity heuristic: do NOT push an unaggregated/unbounded semi/anti join (e.g. a
        // large fact-table self-join such as `lineitem l1 ⋉ lineitem l2` in TPC-H Q21 or
        // `catalog_sales cs1 ⋉ cs2` in TPC-DS Q16/Q94/Q95) underneath a filtered sibling join
        // (e.g. `supplier ⋈ nation('ARGENTINA')` or `date_dim`). Letting the filtered sibling
        // shrink the target table first avoids running a massive unfiltered self-semi-join.
        let sibling = if push_to_left {
            inner.right.as_ref()
        } else {
            inner.left.as_ref()
        };
        if !subtree_has_aggregate_or_limit(outer.right.as_ref()) && subtree_has_filter(sibling) {
            return Ok(Transformed::no(LogicalPlan::Join(outer)));
        }

        let mut new_inner = inner.clone();
        let target_slot = if push_to_left {
            &mut new_inner.left
        } else {
            &mut new_inner.right
        };
        let new_semi_schema = Arc::new(build_join_schema(
            target_slot.schema(),
            outer.right.schema(),
            &outer.join_type,
        )?);
        let new_semi = LogicalPlan::Join(Join {
            left: Arc::clone(target_slot),
            right: outer.right,
            on: outer.on,
            filter: outer.filter,
            join_type: outer.join_type,
            join_constraint: outer.join_constraint,
            schema: new_semi_schema,
            null_equality: outer.null_equality,
            null_aware: outer.null_aware,
            null_aware_value_keys: outer.null_aware_value_keys,
        });
        *target_slot = Arc::new(new_semi);

        Ok(Transformed::yes(LogicalPlan::Join(new_inner)))
    }
}

fn is_join_deterministic(join: &Join) -> bool {
    join.on
        .iter()
        .all(|(l, r)| !l.is_volatile() && !r.is_volatile())
        && join.filter.as_ref().is_none_or(|f| !f.is_volatile())
}

fn subtree_has_aggregate_or_limit(plan: &LogicalPlan) -> bool {
    plan.exists(|node| {
        Ok(matches!(
            node,
            LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_) | LogicalPlan::Limit(_)
        ))
    })
    .unwrap_or(false)
}

fn subtree_has_filter(plan: &LogicalPlan) -> bool {
    plan.exists(|node| {
        Ok(match node {
            LogicalPlan::Filter(_) => true,
            LogicalPlan::TableScan(scan) => !scan.filters.is_empty(),
            _ => false,
        })
    })
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use datafusion::functions::math::random;
    use datafusion::optimizer::OptimizerContext;
    use datafusion_common::arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{JoinConstraint, NullEquality};
    use datafusion_expr::{LogicalPlanBuilder, col, lit, table_scan};

    use super::*;

    fn scan(name: &str, cols: &[&str]) -> Result<LogicalPlan> {
        let fields: Vec<Field> = cols
            .iter()
            .map(|c| Field::new(*c, DataType::Int64, false))
            .collect();
        let schema = Schema::new(fields);
        table_scan(Some(name), &schema, None)?.build()
    }

    fn apply_rule(plan: LogicalPlan) -> Result<LogicalPlan> {
        let rule = PushLeftSemiLeftAntiThroughJoin;
        let config = OptimizerContext::new();
        // Run fixed-point top-down like DataFusion's Optimizer does.
        let mut current = plan;
        let mut converged = false;
        for _ in 0..4 {
            let mut changed = false;
            let transformed =
                datafusion_common::tree_node::TreeNode::transform_down(current, |node| {
                    let res = rule.rewrite(node, &config)?;
                    changed |= res.transformed;
                    Ok(res)
                })?;
            current = transformed.data;
            if !changed {
                converged = true;
                break;
            }
        }
        assert!(
            converged,
            "PushLeftSemiLeftAntiThroughJoin did not converge"
        );
        Ok(current)
    }

    fn as_join(plan: &LogicalPlan) -> Result<&Join> {
        match plan {
            LogicalPlan::Join(j) => Ok(j),
            other => datafusion_common::internal_err!("expected Join, got {}", other.display()),
        }
    }

    #[test]
    fn pushes_left_semi_through_nested_inner_joins_onto_target_table() -> Result<()> {
        // Simulates TPC-H Q18: ((customer ⋈ orders) ⋈ lineitem) ⋉ sub(o_orderkey)
        let customer = scan("customer", &["c_custkey", "c_name"])?;
        let orders = scan("orders", &["o_orderkey", "o_custkey"])?;
        let lineitem = scan("lineitem", &["l_orderkey", "l_quantity"])?;
        let sub = scan("sub", &["s_orderkey"])?;

        let c_o = LogicalPlanBuilder::from(customer)
            .join(
                orders,
                JoinType::Inner,
                (vec!["c_custkey"], vec!["o_custkey"]),
                None,
            )?
            .build()?;
        let c_o_l = LogicalPlanBuilder::from(c_o)
            .join(
                lineitem,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(c_o_l)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("o_orderkey")], vec![col("s_orderkey")]),
                None,
            )?
            .build()?;

        let optimized = apply_rule(plan)?;
        // Top join must now be InnerJoin(..., lineitem), with LeftSemi pushed all the way down
        // onto `orders`!
        let top = as_join(&optimized)?;
        assert_eq!(top.join_type, JoinType::Inner);
        let mid = as_join(top.left.as_ref())?;
        assert_eq!(mid.join_type, JoinType::Inner);
        let pushed_semi = as_join(mid.right.as_ref())?;
        assert_eq!(pushed_semi.join_type, JoinType::LeftSemi);
        assert!(
            pushed_semi
                .left
                .schema()
                .has_column(&Column::from_name("o_orderkey"))
        );
        Ok(())
    }

    #[test]
    fn respects_outer_join_semantics() -> Result<()> {
        let a = scan("a", &["a_id"])?;
        let b = scan("b", &["b_id"])?;
        let s = scan("s", &["s_id"])?;

        // LeftOuter(a, b) ⋉ s(b_id): MUST NOT push into right side of LeftOuter!
        let ab = LogicalPlanBuilder::from(a.clone())
            .join(
                b.clone(),
                JoinType::Left,
                (vec!["a_id"], vec!["b_id"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(ab)
            .join_with_expr_keys(
                s.clone(),
                JoinType::LeftSemi,
                (vec![col("b_id")], vec![col("s_id")]),
                None,
            )?
            .build()?;
        let optimized = apply_rule(plan)?;
        let top = as_join(&optimized)?;
        assert_eq!(
            top.join_type,
            JoinType::LeftSemi,
            "must NOT push LeftSemi into right side of LeftOuterJoin"
        );

        // LeftOuter(a, b) ⋉ s(a_id): SAFE to push into left side of LeftOuter!
        let ab2 = LogicalPlanBuilder::from(a)
            .join(b, JoinType::Left, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let plan2 = LogicalPlanBuilder::from(ab2)
            .join_with_expr_keys(
                s,
                JoinType::LeftAnti,
                (vec![col("a_id")], vec![col("s_id")]),
                None,
            )?
            .build()?;
        let optimized2 = apply_rule(plan2)?;
        let top2 = as_join(&optimized2)?;
        assert_eq!(top2.join_type, JoinType::Left);
        let pushed = as_join(top2.left.as_ref())?;
        assert_eq!(pushed.join_type, JoinType::LeftAnti);

        // RightOuter(a, b) ⋉ s(a_id): MUST NOT push into left side of RightOuter!
        let a2 = scan("a", &["a_id"])?;
        let b2 = scan("b", &["b_id"])?;
        let s2 = scan("s", &["s_id"])?;
        let ab_right = LogicalPlanBuilder::from(a2.clone())
            .join(
                b2.clone(),
                JoinType::Right,
                (vec!["a_id"], vec!["b_id"]),
                None,
            )?
            .build()?;
        let plan_right_blocked = LogicalPlanBuilder::from(ab_right)
            .join_with_expr_keys(
                s2.clone(),
                JoinType::LeftSemi,
                (vec![col("a_id")], vec![col("s_id")]),
                None,
            )?
            .build()?;
        let opt_right_blocked = apply_rule(plan_right_blocked)?;
        let top_rb = as_join(&opt_right_blocked)?;
        assert_eq!(
            top_rb.join_type,
            JoinType::LeftSemi,
            "must NOT push LeftSemi into left side of RightOuterJoin"
        );

        // RightOuter(a, b) ⋉ s(b_id): SAFE to push into right side of RightOuter!
        let ab_right2 = LogicalPlanBuilder::from(a2)
            .join(b2, JoinType::Right, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let plan_right_ok = LogicalPlanBuilder::from(ab_right2)
            .join_with_expr_keys(
                s2,
                JoinType::LeftSemi,
                (vec![col("b_id")], vec![col("s_id")]),
                None,
            )?
            .build()?;
        let opt_right_ok = apply_rule(plan_right_ok)?;
        let top_ro = as_join(&opt_right_ok)?;
        assert_eq!(top_ro.join_type, JoinType::Right);
        let pushed_right = as_join(top_ro.right.as_ref())?;
        assert_eq!(pushed_right.join_type, JoinType::LeftSemi);

        // FullOuter(a, b) ⋉ s(a_id): MUST NOT push into either side of FullOuter!
        let a3 = scan("a", &["a_id"])?;
        let b3 = scan("b", &["b_id"])?;
        let s3 = scan("s", &["s_id"])?;
        let ab_full = LogicalPlanBuilder::from(a3)
            .join(b3, JoinType::Full, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let plan_full = LogicalPlanBuilder::from(ab_full)
            .join_with_expr_keys(
                s3,
                JoinType::LeftSemi,
                (vec![col("a_id")], vec![col("s_id")]),
                None,
            )?
            .build()?;
        let opt_full = apply_rule(plan_full)?;
        let top_full = as_join(&opt_full)?;
        assert_eq!(top_full.join_type, JoinType::LeftSemi);
        Ok(())
    }

    #[test]
    fn skips_cross_child_filter_ambiguous_columns_and_volatile_filter() -> Result<()> {
        // 1. Filter referencing columns from both inner children -> must NOT push.
        let a = scan("a", &["a_id", "a_val"])?;
        let b = scan("b", &["b_id", "b_val"])?;
        let s = scan("s", &["s_id", "s_val"])?;
        let ab = LogicalPlanBuilder::from(a)
            .join(b, JoinType::Inner, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let plan_both = LogicalPlanBuilder::from(ab)
            .join_with_expr_keys(
                s,
                JoinType::LeftSemi,
                (vec![col("a_id")], vec![col("s_id")]),
                Some(col("b_val").gt(col("s_val"))),
            )?
            .build()?;
        let opt_both = apply_rule(plan_both)?;
        let top_both = as_join(&opt_both)?;
        assert_eq!(
            top_both.join_type,
            JoinType::LeftSemi,
            "must NOT push when filter references the other inner child"
        );

        // 2. Ambiguous unqualified column name present in both inner.left and inner.right -> must NOT push.
        // Construct Join directly to bypass LogicalPlanBuilder's own ambiguity check and exercise
        // the rule's defensive guard.
        let x = scan("x", &["id", "k1"])?;
        let y = scan("y", &["id", "k2"])?;
        let z = scan("z", &["s_id"])?;
        let xy = LogicalPlanBuilder::from(x)
            .join(y, JoinType::Inner, (vec!["k1"], vec!["k2"]), None)?
            .build()?;
        let ambig_schema = Arc::new(build_join_schema(
            xy.schema(),
            z.schema(),
            &JoinType::LeftSemi,
        )?);
        let plan_ambig = LogicalPlan::Join(Join {
            left: Arc::new(xy),
            right: Arc::new(z),
            on: vec![(col("id"), col("s_id"))],
            filter: None,
            join_type: JoinType::LeftSemi,
            join_constraint: JoinConstraint::On,
            schema: ambig_schema,
            null_equality: NullEquality::NullEqualsNothing,
            null_aware: false,
            null_aware_value_keys: 0,
        });
        let opt_ambig = apply_rule(plan_ambig)?;
        let top_ambig = as_join(&opt_ambig)?;
        assert_eq!(
            top_ambig.join_type,
            JoinType::LeftSemi,
            "must NOT push when referenced column is ambiguous across inner children"
        );

        // 3. Non-deterministic (volatile) filter -> must NOT push.
        let a2 = scan("a", &["a_id"])?;
        let b2 = scan("b", &["b_id"])?;
        let s2 = scan("s", &["s_id"])?;
        let ab2 = LogicalPlanBuilder::from(a2)
            .join(b2, JoinType::Inner, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let volatile_filter = random().call(vec![]).gt(lit(0.5_f64));
        let plan_volatile = LogicalPlanBuilder::from(ab2)
            .join_with_expr_keys(
                s2,
                JoinType::LeftSemi,
                (vec![col("a_id")], vec![col("s_id")]),
                Some(volatile_filter),
            )?
            .build()?;
        let opt_volatile = apply_rule(plan_volatile)?;
        let top_volatile = as_join(&opt_volatile)?;
        assert_eq!(
            top_volatile.join_type,
            JoinType::LeftSemi,
            "must NOT push when filter is volatile/non-deterministic"
        );

        // 4. Empty `on` with `filter: None` -> must NOT push.
        let a3 = scan("a", &["a_id"])?;
        let b3 = scan("b", &["b_id"])?;
        let s3 = scan("s", &["s_id"])?;
        let ab3 = LogicalPlanBuilder::from(a3)
            .join(b3, JoinType::Inner, (vec!["a_id"], vec!["b_id"]), None)?
            .build()?;
        let empty_schema = Arc::new(build_join_schema(
            ab3.schema(),
            s3.schema(),
            &JoinType::LeftSemi,
        )?);
        let plan_empty = LogicalPlan::Join(Join {
            left: Arc::new(ab3),
            right: Arc::new(s3),
            on: vec![],
            filter: None,
            join_type: JoinType::LeftSemi,
            join_constraint: JoinConstraint::On,
            schema: empty_schema,
            null_equality: NullEquality::NullEqualsNothing,
            null_aware: false,
            null_aware_value_keys: 0,
        });
        let opt_empty = apply_rule(plan_empty)?;
        let top_empty = as_join(&opt_empty)?;
        assert_eq!(
            top_empty.join_type,
            JoinType::LeftSemi,
            "must NOT push when both `on` and `filter` are empty"
        );

        Ok(())
    }

    #[test]
    fn full_default_optimizer_pipeline_preserves_schema_and_pushes_semi_join() -> Result<()> {
        use datafusion::optimizer::Optimizer;

        let customer = scan("customer", &["c_custkey", "c_name"])?;
        let orders = scan("orders", &["o_orderkey", "o_custkey"])?;
        let lineitem = scan("lineitem", &["l_orderkey", "l_quantity"])?;
        let sub = scan("sub", &["s_orderkey"])?;

        let c_o = LogicalPlanBuilder::from(customer)
            .join(
                orders,
                JoinType::Inner,
                (vec!["c_custkey"], vec!["o_custkey"]),
                None,
            )?
            .build()?;
        let c_o_l = LogicalPlanBuilder::from(c_o)
            .join(
                lineitem,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(c_o_l)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("o_orderkey")], vec![col("s_orderkey")]),
                None,
            )?
            .build()?;

        let optimizer = Optimizer::with_rules(crate::default_optimizer_rules());
        let config = OptimizerContext::new();
        let original_schema = Arc::clone(plan.schema());
        let optimized = optimizer.optimize(plan, &config, |_, _| {})?;
        assert_eq!(optimized.schema().fields(), original_schema.fields());
        let top = as_join(&optimized)?;
        assert_eq!(top.join_type, JoinType::Inner);
        Ok(())
    }

    #[test]
    fn skips_unaggregated_semi_join_pushdown_below_filtered_sibling() -> Result<()> {
        // Simulates TPC-H Q21 / TPC-DS Q94: (filtered_dim ⋈ fact1) ⋉ unaggregated_fact2
        // Must NOT push the unaggregated self-semi-join below the selective dimension filter.
        let dim = LogicalPlanBuilder::from(scan("dim", &["d_key", "d_name"])?)
            .filter(col("d_key").eq(lit(1_i64)))?
            .build()?;
        let fact1 = scan("fact1", &["f1_key", "f1_dkey"])?;
        let fact2 = scan("fact2", &["f2_key"])?;

        let dim_fact = LogicalPlanBuilder::from(dim)
            .join(
                fact1,
                JoinType::Inner,
                (vec!["d_key"], vec!["f1_dkey"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(dim_fact)
            .join_with_expr_keys(
                fact2,
                JoinType::LeftSemi,
                (vec![col("f1_key")], vec![col("f2_key")]),
                None,
            )?
            .build()?;

        let optimized = apply_rule(plan)?;
        let top = as_join(&optimized)?;
        assert_eq!(
            top.join_type,
            JoinType::LeftSemi,
            "must NOT push unaggregated semi-join below a filtered sibling"
        );

        // Positive case: an aggregated right side (e.g. TPC-H Q18 HAVING subquery) MUST still
        // push down even when a sibling has a filter.
        let dim2 = LogicalPlanBuilder::from(scan("dim", &["d_key", "d_name"])?)
            .filter(col("d_key").eq(lit(1_i64)))?
            .build()?;
        let fact1_b = scan("fact1", &["f1_key", "f1_dkey"])?;
        let sub_agg = LogicalPlanBuilder::from(scan("sub", &["s_key"])?)
            .aggregate(vec![col("s_key")], Vec::<datafusion_expr::Expr>::new())?
            .build()?;
        let dim_fact2 = LogicalPlanBuilder::from(dim2)
            .join(
                fact1_b,
                JoinType::Inner,
                (vec!["d_key"], vec!["f1_dkey"]),
                None,
            )?
            .build()?;
        let plan_agg = LogicalPlanBuilder::from(dim_fact2)
            .join_with_expr_keys(
                sub_agg,
                JoinType::LeftSemi,
                (vec![col("f1_key")], vec![col("s_key")]),
                None,
            )?
            .build()?;
        let opt_agg = apply_rule(plan_agg)?;
        let top_agg = as_join(&opt_agg)?;
        assert_eq!(
            top_agg.join_type,
            JoinType::Inner,
            "aggregated semi-join MUST still push below a filtered sibling"
        );
        let pushed_agg = as_join(top_agg.right.as_ref())?;
        assert_eq!(pushed_agg.join_type, JoinType::LeftSemi);
        Ok(())
    }

    #[test]
    fn full_pipeline_pushes_filter_before_semi_join_pushdown_check() -> Result<()> {
        let nation = scan("nation", &["n_key", "n_name"])?;
        let supplier = scan("supplier", &["s_key", "s_nkey"])?;
        let fact1 = scan("fact1", &["f1_key", "f1_skey"])?;
        let fact2 = scan("fact2", &["f2_key"])?;

        let plan = LogicalPlanBuilder::from(nation)
            .join(
                supplier,
                JoinType::Inner,
                (vec!["n_key"], vec!["s_nkey"]),
                None,
            )?
            .join(
                fact1,
                JoinType::Inner,
                (vec!["s_key"], vec!["f1_skey"]),
                None,
            )?
            .join_with_expr_keys(
                fact2,
                JoinType::LeftSemi,
                (vec![col("f1_key")], vec![col("f2_key")]),
                None,
            )?
            .filter(col("n_name").eq(lit(1_i64)))?
            .build()?;

        let optimizer =
            datafusion::optimizer::Optimizer::with_rules(crate::default_optimizer_rules());
        let optimized = optimizer.optimize(
            plan,
            &datafusion::optimizer::OptimizerContext::new(),
            |_, _| {},
        )?;
        let top = as_join(&optimized)?;
        assert_eq!(
            top.join_type,
            JoinType::LeftSemi,
            "PushDownFilter must run before PushLeftSemiLeftAntiThroughJoin so the filtered sibling blocks unaggregated semi-join pushdown"
        );
        let rendered = optimized.display_indent().to_string();
        assert!(
            rendered.contains("TableScan: nation")
                && rendered.contains("full_filters=[nation.n_name = Int64(1)]"),
            "expected selective filter pushed down onto nation scan, got:\n{rendered}"
        );
        Ok(())
    }
}
