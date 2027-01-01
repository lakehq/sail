// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::optimizer::eliminate_join::EliminateJoin as DataFusionEliminateJoin;
use datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation as DataFusionPropagateEmptyRelation;
use datafusion::optimizer::unions_to_filter::UnionsToFilter as DataFusionUnionsToFilter;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion_common::{DFSchemaRef, JoinType, Result, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Distinct, Expr, Extension, Filter, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, UserDefinedLogicalNodeCore, Volatility,
};
use sail_logical_plan::join_hint::{JoinHintNode, JoinStrategy};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum JoinSide {
    Left,
    Right,
}

#[derive(Clone, Copy, Debug)]
struct JoinMeta {
    join_type: JoinType,
    left_strategy: Option<JoinStrategy>,
    right_strategy: Option<JoinStrategy>,
}

/// Internal filter marker temporarily attached to each join's direct inputs while
/// `DataFusionEliminateJoin` runs. `EliminateJoin` threads `live` and
/// `duplicate_insensitive` through `Filter` unchanged when the predicate is
/// immutable and column-free, so surviving joins retain both matching child tags
/// while eliminated joins leave an orphaned tag on their surviving branch.
#[derive(Debug, PartialEq, Eq, Hash)]
struct JoinEliminationTagUdf {
    join_id: u64,
    side: JoinSide,
    signature: Signature,
}

impl JoinEliminationTagUdf {
    fn expr(join_id: u64, side: JoinSide) -> Expr {
        ScalarUDF::from(Self {
            join_id,
            side,
            signature: Signature::nullary(Volatility::Immutable),
        })
        .call(vec![])
    }

    fn from_expr(expr: &Expr) -> Option<&Self> {
        let Expr::ScalarFunction(func) = expr else {
            return None;
        };
        func.func.inner().downcast_ref()
    }
}

impl ScalarUDFImpl for JoinEliminationTagUdf {
    fn name(&self) -> &str {
        "__sail_join_elimination_tag"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("__sail_join_elimination_tag is an internal optimizer marker")
    }
}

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
        let original = plan;
        let mut preserved_ids = HashSet::new();
        loop {
            let mut next_id = 0;
            let mut metas = HashMap::new();
            let tagged = tag_joins(original.clone(), &preserved_ids, &mut next_id, &mut metas)?;
            let result = inner.rewrite(tagged, config)?;
            if !result.transformed {
                return Ok(Transformed::no(original));
            }
            let mut forbidden_ids = HashSet::new();
            let cleaned =
                finalize_tagged_plan(result.data, &metas, &preserved_ids, &mut forbidden_ids)?;
            if forbidden_ids.is_empty() {
                return Ok(Transformed::yes(cleaned));
            }
            preserved_ids.extend(forbidden_ids);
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

struct UnionsToFilterJoinHintRewriter<'a> {
    config: &'a dyn OptimizerConfig,
}

impl TreeNodeRewriter for UnionsToFilterJoinHintRewriter<'_> {
    type Node = LogicalPlan;

    fn f_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let is_distinct_union = matches!(
            &plan,
            LogicalPlan::Distinct(Distinct::All(inner))
                if matches!(inner.as_ref(), LogicalPlan::Union(_))
        );
        if !is_distinct_union {
            return Ok(Transformed::no(plan));
        }
        let result = DataFusionUnionsToFilter::new().rewrite(plan, self.config)?;
        if result.transformed
            && !matches!(
                &result.data,
                LogicalPlan::Distinct(Distinct::All(inner))
                    if matches!(inner.as_ref(), LogicalPlan::Union(_))
            )
        {
            let (data, _) = JoinHintNode::take_from_input(result.data)?;
            return Ok(Transformed::yes(data));
        }
        Ok(result)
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
        if !config.options().optimizer.enable_unions_to_filter {
            return Ok(Transformed::no(plan));
        }
        let mut has_distinct_all = false;
        plan.apply_with_subqueries(|node| {
            if matches!(node, LogicalPlan::Distinct(Distinct::All(_))) {
                has_distinct_all = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        if !has_distinct_all {
            return Ok(Transformed::no(plan));
        }
        let mut rewriter = UnionsToFilterJoinHintRewriter { config };
        plan.rewrite_with_subqueries(&mut rewriter)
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

fn tag_joins(
    plan: LogicalPlan,
    preserved_ids: &HashSet<u64>,
    next_id: &mut u64,
    metas: &mut HashMap<u64, JoinMeta>,
) -> Result<LogicalPlan> {
    if let LogicalPlan::Join(mut join) = plan {
        let join_id = *next_id;
        *next_id += 1;
        metas.insert(
            join_id,
            JoinMeta {
                join_type: join.join_type,
                left_strategy: JoinHintNode::output_strategy(&join.left),
                right_strategy: JoinHintNode::output_strategy(&join.right),
            },
        );
        let left = tag_joins(
            Arc::unwrap_or_clone(join.left),
            preserved_ids,
            next_id,
            metas,
        )?;
        let right = tag_joins(
            Arc::unwrap_or_clone(join.right),
            preserved_ids,
            next_id,
            metas,
        )?;
        join.left = Arc::new(LogicalPlan::Filter(Filter::try_new(
            JoinEliminationTagUdf::expr(join_id, JoinSide::Left),
            Arc::new(left),
        )?));
        join.right = Arc::new(LogicalPlan::Filter(Filter::try_new(
            JoinEliminationTagUdf::expr(join_id, JoinSide::Right),
            Arc::new(right),
        )?));
        let plan = LogicalPlan::Join(join)
            .map_subqueries(|sq| {
                Ok(Transformed::yes(tag_joins(
                    sq,
                    preserved_ids,
                    next_id,
                    metas,
                )?))
            })?
            .data;
        return Ok(if preserved_ids.contains(&join_id) {
            PreserveInnerJoinNode::wrap(plan)
        } else {
            plan
        });
    }
    let plan = plan
        .map_children(|child| {
            Ok(Transformed::yes(tag_joins(
                child,
                preserved_ids,
                next_id,
                metas,
            )?))
        })?
        .data;
    plan.map_subqueries(|sq| {
        Ok(Transformed::yes(tag_joins(
            sq,
            preserved_ids,
            next_id,
            metas,
        )?))
    })
    .data()
}

fn take_join_tag(plan: &LogicalPlan, expected_side: JoinSide) -> Option<(u64, LogicalPlan)> {
    let LogicalPlan::Filter(filter) = plan else {
        return None;
    };
    let tag = JoinEliminationTagUdf::from_expr(&filter.predicate)?;
    (tag.side == expected_side).then(|| (tag.join_id, filter.input.as_ref().clone()))
}

fn finalize_tagged_plan(
    plan: LogicalPlan,
    metas: &HashMap<u64, JoinMeta>,
    preserved_ids: &HashSet<u64>,
    forbidden_ids: &mut HashSet<u64>,
) -> Result<LogicalPlan> {
    if let Some(node) = PreserveInnerJoinNode::from_plan(&plan) {
        return finalize_tagged_plan(
            node.input.as_ref().clone(),
            metas,
            preserved_ids,
            forbidden_ids,
        );
    }
    if let LogicalPlan::Filter(filter) = &plan
        && JoinEliminationTagUdf::from_expr(&filter.predicate).is_some()
    {
        // An orphaned join tag means its parent join was eliminated to this branch.
        let child = finalize_tagged_plan(
            filter.input.as_ref().clone(),
            metas,
            preserved_ids,
            forbidden_ids,
        )?;
        let (stripped, _) = JoinHintNode::take_from_input(child)?;
        return Ok(stripped);
    }
    if let LogicalPlan::Join(mut join) = plan {
        if let Some((left_id, left_inner)) = take_join_tag(join.left.as_ref(), JoinSide::Left)
            && let Some((right_id, right_inner)) =
                take_join_tag(join.right.as_ref(), JoinSide::Right)
            && left_id == right_id
        {
            if let Some(meta) = metas.get(&left_id)
                && !preserved_ids.contains(&left_id)
                && meta.join_type == JoinType::Inner
                && ((join.join_type == JoinType::LeftSemi
                    && meta.left_strategy == Some(JoinStrategy::Broadcast))
                    || (join.join_type == JoinType::RightSemi
                        && meta.right_strategy == Some(JoinStrategy::Broadcast)))
            {
                forbidden_ids.insert(left_id);
            }
            let left = finalize_tagged_plan(left_inner, metas, preserved_ids, forbidden_ids)?;
            let right = finalize_tagged_plan(right_inner, metas, preserved_ids, forbidden_ids)?;
            join.left = Arc::new(left);
            join.right = Arc::new(right);
            return LogicalPlan::Join(join)
                .map_subqueries(|sq| {
                    Ok(Transformed::yes(finalize_tagged_plan(
                        sq,
                        metas,
                        preserved_ids,
                        forbidden_ids,
                    )?))
                })
                .data();
        }
        let left = finalize_tagged_plan(
            Arc::unwrap_or_clone(join.left),
            metas,
            preserved_ids,
            forbidden_ids,
        )?;
        let right = finalize_tagged_plan(
            Arc::unwrap_or_clone(join.right),
            metas,
            preserved_ids,
            forbidden_ids,
        )?;
        join.left = Arc::new(left);
        join.right = Arc::new(right);
        return LogicalPlan::Join(join)
            .map_subqueries(|sq| {
                Ok(Transformed::yes(finalize_tagged_plan(
                    sq,
                    metas,
                    preserved_ids,
                    forbidden_ids,
                )?))
            })
            .data();
    }
    let plan = plan
        .map_children(|child| {
            Ok(Transformed::yes(finalize_tagged_plan(
                child,
                metas,
                preserved_ids,
                forbidden_ids,
            )?))
        })?
        .data;
    plan.map_subqueries(|sq| {
        Ok(Transformed::yes(finalize_tagged_plan(
            sq,
            metas,
            preserved_ids,
            forbidden_ids,
        )?))
    })
    .data()
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_common::{Constraint, Constraints};
    use datafusion_expr::builder::table_source_with_constraints;
    use datafusion_expr::{LogicalPlanBuilder, col, table_scan};

    use super::*;

    fn scan(name: &str) -> Result<LogicalPlan> {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]);
        table_scan(Some(name), &schema, None)?.build()
    }

    fn unique_scan(name: &str) -> Result<LogicalPlan> {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]);
        let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        LogicalPlanBuilder::scan(
            name,
            table_source_with_constraints(&schema, constraints),
            None,
        )?
        .build()
    }

    fn assert_no_internal_markers(plan: &LogicalPlan) -> Result<()> {
        plan.apply_with_subqueries(|node| {
            assert!(PreserveInnerJoinNode::from_plan(node).is_none());
            if let LogicalPlan::Filter(filter) = node {
                assert!(JoinEliminationTagUdf::from_expr(&filter.predicate).is_none());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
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
        assert_no_internal_markers(&result.data)?;
        let mut saw_inner = false;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                assert_eq!(join.join_type, JoinType::Inner);
                saw_inner = true;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(saw_inner);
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
        assert_no_internal_markers(&result.data)?;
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

    #[test]
    fn eliminate_outer_join_above_surviving_join_preserves_inner_hints() -> Result<()> {
        let inner = LogicalPlanBuilder::from(JoinHintNode::wrap(scan("a")?, JoinStrategy::Merge))
            .join(
                scan("b")?,
                JoinType::Inner,
                (vec!["a.k"], vec!["b.k"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(inner)
            .join(
                unique_scan("c")?,
                JoinType::Left,
                (vec!["a.k"], vec!["c.k"]),
                None,
            )?
            .project(vec![col("a.v"), col("b.v")])?
            .build()?;

        let result = EliminateJoin::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        assert_no_internal_markers(&result.data)?;
        let mut join_count = 0;
        let mut inner_left_strategy = None;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                join_count += 1;
                assert_eq!(join.join_type, JoinType::Inner);
                inner_left_strategy = JoinHintNode::output_strategy(&join.left);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(join_count, 1);
        assert_eq!(inner_left_strategy, Some(JoinStrategy::Merge));
        Ok(())
    }

    #[test]
    fn eliminate_outer_join_preserves_inner_broadcast_against_semi_narrowing() -> Result<()> {
        let inner =
            LogicalPlanBuilder::from(JoinHintNode::wrap(scan("a")?, JoinStrategy::Broadcast))
                .join(
                    JoinHintNode::wrap(scan("b")?, JoinStrategy::Merge),
                    JoinType::Inner,
                    (vec!["a.k"], vec!["b.k"]),
                    None,
                )?
                .build()?;
        let plan = LogicalPlanBuilder::from(inner)
            .join(scan("c")?, JoinType::Left, (vec!["a.k"], vec!["c.k"]), None)?
            .project(vec![col("a.v")])?
            .distinct()?
            .build()?;

        let result = EliminateJoin::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        assert_no_internal_markers(&result.data)?;
        let mut join_count = 0;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                join_count += 1;
                assert_eq!(join.join_type, JoinType::Inner);
                assert_eq!(
                    JoinHintNode::output_strategy(&join.left),
                    Some(JoinStrategy::Broadcast)
                );
                assert_eq!(
                    JoinHintNode::output_strategy(&join.right),
                    Some(JoinStrategy::Merge)
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(join_count, 1);
        Ok(())
    }

    #[test]
    fn eliminate_nested_and_outer_left_joins_strips_nested_hint() -> Result<()> {
        let nested_left =
            LogicalPlanBuilder::from(JoinHintNode::wrap(scan("a")?, JoinStrategy::Merge))
                .join(
                    scan("c1")?,
                    JoinType::Left,
                    (vec!["a.k"], vec!["c1.k"]),
                    None,
                )?
                .build()?;
        let inner = LogicalPlanBuilder::from(scan("b")?)
            .join(
                nested_left,
                JoinType::Inner,
                (vec!["b.k"], vec!["a.k"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(inner)
            .join(
                scan("c2")?,
                JoinType::Left,
                (vec!["b.k"], vec!["c2.k"]),
                None,
            )?
            .project(vec![col("b.v"), col("a.v")])?
            .distinct()?
            .build()?;

        let result = EliminateJoin::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(result.transformed);
        assert_no_internal_markers(&result.data)?;
        assert!(!has_join_hint(&result.data)?);
        let mut join_count = 0;
        result.data.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                join_count += 1;
                assert_eq!(join.join_type, JoinType::Inner);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(join_count, 1);
        Ok(())
    }
}
