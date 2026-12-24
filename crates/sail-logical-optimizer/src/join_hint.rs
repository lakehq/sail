// SPDX-License-Identifier: Apache-2.0

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::optimizer::eliminate_join::EliminateJoin as DataFusionEliminateJoin;
use datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation as DataFusionPropagateEmptyRelation;
use datafusion::optimizer::unions_to_filter::UnionsToFilter as DataFusionUnionsToFilter;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, JoinType, Result, plan_err};
use datafusion_expr::{Distinct, Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use sail_logical_plan::join_hint::{JoinHintNode, JoinStrategy};

/// Internal sentinel used within `EliminateJoin` to prevent DataFusion from
/// narrowing an `Inner` join into a `LeftSemi`/`RightSemi` whose surviving side
/// carries a `Broadcast` hint (which `ApplyJoinHints` cannot build on that side).
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
struct PreserveInnerJoinNode {
    input: Arc<LogicalPlan>,
}

impl PreserveInnerJoinNode {
    fn from_plan(plan: &LogicalPlan) -> Option<&Self> {
        let LogicalPlan::Extension(ext) = plan else {
            return None;
        };
        ext.node.as_any().downcast_ref()
    }

    fn wrap(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                input: Arc::new(input),
            }),
        })
    }
}

impl UserDefinedLogicalNodeCore for PreserveInnerJoinNode {
    fn name(&self) -> &str {
        "PreserveInnerJoin"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "PreserveInnerJoin")
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true, true) = (inputs.pop(), inputs.is_empty(), exprs.is_empty()) else {
            return plan_err!("PreserveInnerJoin expects one input and no expressions");
        };
        Ok(Self {
            input: Arc::new(input),
        })
    }
}

/// Wraps DataFusion's `EliminateJoin` so that:
/// - eliminating a hinted join strips output `JoinHintNode`s from the surviving
///   branch rather than leaking them onto an enclosing outer join, and
/// - an `Inner` join whose surviving side carries a `Broadcast` hint is not
///   narrowed to `LeftSemi`/`RightSemi` (where that side cannot be broadcast).
#[derive(Debug, Default)]
pub struct EliminateJoin;

impl EliminateJoin {
    pub fn new() -> Self {
        Self
    }
}

impl OptimizerRule for EliminateJoin {
    fn name(&self) -> &str {
        "eliminate_join"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let inner = DataFusionEliminateJoin::new();
        if !has_join_hint(&plan)? {
            return inner.rewrite(plan, config);
        }
        let mut candidate = plan;
        loop {
            let before = candidate.clone();
            let result = inner.rewrite(candidate, config)?;
            if !result.transformed {
                let data = unwrap_preserve_inner_joins(result.data)?;
                return Ok(Transformed::no(data));
            }
            let (next_candidate, marked) =
                mark_forbidden_semi_rewrites(before.clone(), &result.data, false)?;
            if marked {
                candidate = next_candidate;
                continue;
            }
            let data = strip_eliminated_join_hints(&before, result.data)?;
            let data = unwrap_preserve_inner_joins(data)?;
            return Ok(Transformed::yes(data));
        }
    }
}

/// Wraps DataFusion's `PropagateEmptyRelation` so that:
/// - an empty relation propagates through `JoinHintNode`, and
/// - collapsing a `Join` or `Union` to a surviving branch strips output
///   `JoinHintNode`s from that branch instead of leaking them outward.
#[derive(Debug, Default)]
pub struct PropagateEmptyRelation;

impl PropagateEmptyRelation {
    pub fn new() -> Self {
        Self
    }
}

impl OptimizerRule for PropagateEmptyRelation {
    fn name(&self) -> &str {
        "propagate_empty_relation"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let Some(hint) = JoinHintNode::from_plan(&plan)
            && matches!(
                hint.input.as_ref(),
                LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row
            )
        {
            return Ok(Transformed::yes(hint.input.as_ref().clone()));
        }
        let was_join_or_union = matches!(plan, LogicalPlan::Join(_) | LogicalPlan::Union(_));
        let result = DataFusionPropagateEmptyRelation::new().rewrite(plan, config)?;
        if was_join_or_union
            && result.transformed
            && !matches!(result.data, LogicalPlan::Join(_) | LogicalPlan::Union(_))
        {
            let (data, _) = JoinHintNode::take_from_input(result.data)?;
            return Ok(Transformed::yes(data));
        }
        Ok(result)
    }
}

/// Wraps DataFusion's `UnionsToFilter` so that collapsing a `DISTINCT UNION`
/// into a single filtered branch strips output `JoinHintNode`s from the
/// surviving branch rather than leaking them onto an enclosing join.
#[derive(Debug, Default)]
pub struct UnionsToFilter;

impl UnionsToFilter {
    pub fn new() -> Self {
        Self
    }
}

impl OptimizerRule for UnionsToFilter {
    fn name(&self) -> &str {
        "unions_to_filter"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let inner = DataFusionUnionsToFilter::new();
        if !has_join_hint(&plan)? {
            return inner.rewrite(plan, config);
        }
        let before = plan.clone();
        let result = inner.rewrite(plan, config)?;
        if !result.transformed {
            return Ok(result);
        }
        let data = strip_collapsed_union_hints(&before, result.data)?;
        Ok(Transformed::yes(data))
    }
}

fn has_join_hint(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if JoinHintNode::from_plan(node).is_some() {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    Ok(found)
}

fn mark_forbidden_semi_rewrites(
    before: LogicalPlan,
    after: &LogicalPlan,
    inside_preserve: bool,
) -> Result<(LogicalPlan, bool)> {
    if PreserveInnerJoinNode::from_plan(&before).is_some()
        && let Some(after_preserve) = PreserveInnerJoinNode::from_plan(after)
    {
        let mut marked = false;
        let updated = before
            .map_children(|child| {
                let (updated, child_marked) =
                    mark_forbidden_semi_rewrites(child, after_preserve.input.as_ref(), true)?;
                marked |= child_marked;
                Ok(Transformed::new(
                    updated,
                    child_marked,
                    TreeNodeRecursion::Continue,
                ))
            })?
            .data;
        return Ok((updated, marked));
    }

    if let LogicalPlan::Join(mut before_join) = before {
        if let LogicalPlan::Join(after_join) = after {
            let forbidden = !inside_preserve
                && before_join.join_type == JoinType::Inner
                && ((after_join.join_type == JoinType::LeftSemi
                    && JoinHintNode::output_strategy(&before_join.left)
                        == Some(JoinStrategy::Broadcast))
                    || (after_join.join_type == JoinType::RightSemi
                        && JoinHintNode::output_strategy(&before_join.right)
                            == Some(JoinStrategy::Broadcast)));
            let (left, left_marked) = mark_forbidden_semi_rewrites(
                Arc::unwrap_or_clone(before_join.left),
                after_join.left.as_ref(),
                false,
            )?;
            let (right, right_marked) = mark_forbidden_semi_rewrites(
                Arc::unwrap_or_clone(before_join.right),
                after_join.right.as_ref(),
                false,
            )?;
            before_join.left = Arc::new(left);
            before_join.right = Arc::new(right);
            let mut marked = forbidden || left_marked || right_marked;
            let mut after_subqueries = Vec::new();
            after.apply_subqueries(|sq| {
                after_subqueries.push(sq.clone());
                Ok(TreeNodeRecursion::Continue)
            })?;
            let mut sq_iter = after_subqueries.into_iter();
            let updated = LogicalPlan::Join(before_join)
                .map_subqueries(|sq| match sq_iter.next() {
                    Some(after_sq) => {
                        let (updated, sq_marked) =
                            mark_forbidden_semi_rewrites(sq, &after_sq, false)?;
                        marked |= sq_marked;
                        Ok(Transformed::new(
                            updated,
                            sq_marked,
                            TreeNodeRecursion::Continue,
                        ))
                    }
                    None => Ok(Transformed::no(sq)),
                })?
                .data;
            let updated = if forbidden {
                PreserveInnerJoinNode::wrap(updated)
            } else {
                updated
            };
            return Ok((updated, marked));
        }
        return match before_join.join_type {
            JoinType::Left => {
                let (left, marked) = mark_forbidden_semi_rewrites(
                    Arc::unwrap_or_clone(before_join.left),
                    after,
                    false,
                )?;
                before_join.left = Arc::new(left);
                Ok((LogicalPlan::Join(before_join), marked))
            }
            JoinType::Right => {
                let (right, marked) = mark_forbidden_semi_rewrites(
                    Arc::unwrap_or_clone(before_join.right),
                    after,
                    false,
                )?;
                before_join.right = Arc::new(right);
                Ok((LogicalPlan::Join(before_join), marked))
            }
            _ => Ok((LogicalPlan::Join(before_join), false)),
        };
    }

    let mut marked = false;
    let after_inputs = after.inputs();
    let mut after_iter = after_inputs.into_iter();
    let updated = before
        .map_children(|child| match after_iter.next() {
            Some(after_child) => {
                let (updated, child_marked) =
                    mark_forbidden_semi_rewrites(child, after_child, false)?;
                marked |= child_marked;
                Ok(Transformed::new(
                    updated,
                    child_marked,
                    TreeNodeRecursion::Continue,
                ))
            }
            None => Ok(Transformed::no(child)),
        })?
        .data;
    let mut after_subqueries = Vec::new();
    after.apply_subqueries(|sq| {
        after_subqueries.push(sq.clone());
        Ok(TreeNodeRecursion::Continue)
    })?;
    if after_subqueries.is_empty() {
        return Ok((updated, marked));
    }
    let mut sq_iter = after_subqueries.into_iter();
    let updated = updated
        .map_subqueries(|sq| match sq_iter.next() {
            Some(after_sq) => {
                let (updated, sq_marked) = mark_forbidden_semi_rewrites(sq, &after_sq, false)?;
                marked |= sq_marked;
                Ok(Transformed::new(
                    updated,
                    sq_marked,
                    TreeNodeRecursion::Continue,
                ))
            }
            None => Ok(Transformed::no(sq)),
        })?
        .data;
    Ok((updated, marked))
}

fn unwrap_preserve_inner_joins(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = match PreserveInnerJoinNode::from_plan(&plan) {
        Some(node) => unwrap_preserve_inner_joins(node.input.as_ref().clone())?,
        None => plan
            .map_children(|child| Ok(Transformed::yes(unwrap_preserve_inner_joins(child)?)))?
            .data,
    };
    plan.map_subqueries(|sq| Ok(Transformed::yes(unwrap_preserve_inner_joins(sq)?)))
        .data()
}

/// Walks `before` and `after` (produced by DataFusion's `EliminateJoin`) in
/// lockstep. Whenever a `Join` in `before` was replaced by a non-`Join` in
/// `after`, strips output `JoinHintNode`s from the surviving branch while
/// preserving hints above the eliminated join and hints for deeper joins.
fn strip_eliminated_join_hints(before: &LogicalPlan, after: LogicalPlan) -> Result<LogicalPlan> {
    if let LogicalPlan::Join(join) = before
        && !matches!(after, LogicalPlan::Join(_))
    {
        let survived = match join.join_type {
            JoinType::Left => strip_eliminated_join_hints(&join.left, after)?,
            JoinType::Right => strip_eliminated_join_hints(&join.right, after)?,
            _ => after,
        };
        let (stripped, _) = JoinHintNode::take_from_input(survived)?;
        return Ok(stripped);
    }
    let before_inputs = before.inputs();
    let mut before_iter = before_inputs.into_iter();
    let after = after
        .map_children(|child| match before_iter.next() {
            Some(before_child) => {
                let updated = strip_eliminated_join_hints(before_child, child)?;
                Ok(Transformed::yes(updated))
            }
            None => Ok(Transformed::no(child)),
        })?
        .data;
    let mut before_subqueries = Vec::new();
    before.apply_subqueries(|sq| {
        before_subqueries.push(sq.clone());
        Ok(TreeNodeRecursion::Continue)
    })?;
    if before_subqueries.is_empty() {
        return Ok(after);
    }
    let mut sq_iter = before_subqueries.into_iter();
    after
        .map_subqueries(|sq| match sq_iter.next() {
            Some(before_sq) => Ok(Transformed::yes(strip_eliminated_join_hints(
                &before_sq, sq,
            )?)),
            None => Ok(Transformed::no(sq)),
        })
        .data()
}

/// Walks `before` and `after` (produced by DataFusion's `UnionsToFilter`) in
/// lockstep. Whenever a `Distinct::All(Union(...))` in `before` collapsed its
/// union into a non-`Union`, strips output `JoinHintNode`s from the collapsed
/// input so branch hints cannot leak outward.
fn strip_collapsed_union_hints(before: &LogicalPlan, after: LogicalPlan) -> Result<LogicalPlan> {
    if let LogicalPlan::Distinct(Distinct::All(before_inner)) = before
        && matches!(before_inner.as_ref(), LogicalPlan::Union(_))
        && let LogicalPlan::Distinct(Distinct::All(after_inner)) = &after
        && !matches!(after_inner.as_ref(), LogicalPlan::Union(_))
    {
        let (stripped, _) = JoinHintNode::take_from_input(after)?;
        return Ok(stripped);
    }
    let before_inputs = before.inputs();
    let mut before_iter = before_inputs.into_iter();
    let after = after
        .map_children(|child| match before_iter.next() {
            Some(before_child) => {
                let updated = strip_collapsed_union_hints(before_child, child)?;
                Ok(Transformed::yes(updated))
            }
            None => Ok(Transformed::no(child)),
        })?
        .data;
    let mut before_subqueries = Vec::new();
    before.apply_subqueries(|sq| {
        before_subqueries.push(sq.clone());
        Ok(TreeNodeRecursion::Continue)
    })?;
    if before_subqueries.is_empty() {
        return Ok(after);
    }
    let mut sq_iter = before_subqueries.into_iter();
    after
        .map_subqueries(|sq| match sq_iter.next() {
            Some(before_sq) => Ok(Transformed::yes(strip_collapsed_union_hints(
                &before_sq, sq,
            )?)),
            None => Ok(Transformed::no(sq)),
        })
        .data()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_expr::{LogicalPlanBuilder, col, table_scan};

    use super::*;

    fn scan(name: &str) -> Result<LogicalPlan> {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]);
        table_scan(Some(name), &schema, None)?.build()
    }

    #[test]
    fn eliminate_join_preserves_inner_when_broadcast_is_on_surviving_side() -> Result<()> {
        let left = JoinHintNode::wrap(scan("a")?, JoinStrategy::Broadcast);
        let right = scan("b")?;
        let plan = LogicalPlanBuilder::from(left)
            .join(right, JoinType::Inner, (vec!["a.k"], vec!["b.k"]), None)?
            .project(vec![col("a.v")])?
            .distinct()?
            .build()?;

        let result = EliminateJoin::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(!result.transformed);
        let mut saw_inner = false;
        let mut saw_sentinel = false;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                assert_eq!(join.join_type, JoinType::Inner);
                saw_inner = true;
            }
            if PreserveInnerJoinNode::from_plan(node).is_some() {
                saw_sentinel = true;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(saw_inner);
        assert!(!saw_sentinel);
        Ok(())
    }

    #[test]
    fn eliminate_join_allows_semi_when_broadcast_is_on_eliminated_side() -> Result<()> {
        let left = scan("a")?;
        let right = JoinHintNode::wrap(scan("b")?, JoinStrategy::Broadcast);
        let plan = LogicalPlanBuilder::from(left)
            .join(right, JoinType::Inner, (vec!["a.k"], vec!["b.k"]), None)?
            .project(vec![col("a.v")])?
            .distinct()?
            .build()?;

        let result = EliminateJoin::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        let mut saw_left_semi = false;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                assert_eq!(join.join_type, JoinType::LeftSemi);
                saw_left_semi = true;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(saw_left_semi);
        Ok(())
    }
}
