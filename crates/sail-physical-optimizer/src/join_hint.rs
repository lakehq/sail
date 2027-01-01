// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::eliminate_constant_join::EliminateConstantJoin as DataFusionEliminateConstantJoin;
use datafusion::physical_plan::joins::utils::{JoinFilter, JoinOn};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, PiecewiseMergeJoinExec,
    SortMergeJoinExec,
};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use log::warn;
use sail_physical_plan::join_hint::{JoinHintExec, JoinStrategy};

/// Wraps DataFusion's `EliminateConstantJoin` so that eliminating a hinted inner join
/// drops its input join hints rather than leaking them onto an enclosing outer join.
#[derive(Debug)]
pub struct EliminateConstantJoin;

impl PhysicalOptimizerRule for EliminateConstantJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let inner = DataFusionEliminateConstantJoin::new();
        if !plan.exists(|node| Ok(node.is::<JoinHintExec>()))? {
            return inner.optimize(plan, config);
        }
        plan.transform_up(|node| {
            let is_candidate = node.is::<NestedLoopJoinExec>() || node.is::<CrossJoinExec>();
            if !is_candidate {
                return Ok(Transformed::no(node));
            }
            let rewritten = inner.optimize(Arc::clone(&node), config)?;
            if rewritten.is::<NestedLoopJoinExec>() || rewritten.is::<CrossJoinExec>() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(strip_output_join_hints(rewritten)?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "EliminateConstantJoin"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn strip_output_join_hints(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_down(|mut node| {
        let mut changed = false;
        while let Some(hint) = node.downcast_ref::<JoinHintExec>() {
            node = Arc::clone(&hint.input);
            changed = true;
        }
        let recurse = if node.children().len() == 1 {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Jump
        };
        Ok(Transformed::new(node, changed, recurse))
    })
    .data()
}

#[derive(Debug)]
pub struct ApplyJoinHints;

impl PhysicalOptimizerRule for ApplyJoinHints {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !plan.exists(|node| Ok(node.is::<JoinHintExec>()))? {
            return Ok(plan);
        }
        let (plan, unused) = resolve(plan)?;
        if let Some(strategy) = unused {
            warn!("Join hint {strategy:?} has no enclosing join");
        }
        Ok(plan)
    }

    fn name(&self) -> &str {
        "ApplyJoinHints"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

fn resolve(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, Option<JoinStrategy>)> {
    if let Some(hint) = plan.downcast_ref::<JoinHintExec>() {
        let (input, _) = resolve(Arc::clone(&hint.input))?;
        return Ok((input, Some(hint.strategy)));
    }
    if plan.children().is_empty() {
        return Ok((plan, None));
    }
    let (children, hints): (Vec<_>, Vec<_>) = plan
        .children()
        .into_iter()
        .map(|child| resolve(Arc::clone(child)))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let plan = replace_children_if_necessary(plan, children)?;
    if hints.iter().all(Option::is_none) {
        return Ok((plan, None));
    }
    if let Some(join) = JoinInput::from_plan(&plan)? {
        return Ok((join.apply(plan, hints[0], hints[1])?, None));
    }
    if let [hint] = hints.as_slice() {
        return Ok((plan, *hint));
    }
    for strategy in hints.into_iter().flatten() {
        warn!("Join hint {strategy:?} has no enclosing join in this input");
    }
    Ok((plan, None))
}

/// Whether an equi-join strategy can build its left input.
fn supports_build(strategy: JoinStrategy, join_type: JoinType) -> bool {
    strategy != JoinStrategy::Broadcast
        || matches!(
            join_type,
            JoinType::Inner
                | JoinType::Right
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark
        )
}

/// Look through unary operators just as `resolve` does, stopping at the first
/// hint or a branch whose inputs belong to a different join.
pub(crate) fn has_applicable_hint(join: &HashJoinExec) -> bool {
    let applies = |input: &Arc<dyn ExecutionPlan>, join_type| {
        std::iter::successors(Some(input), |node| match node.children().as_slice() {
            [child] => Some(*child),
            _ => None,
        })
        .find_map(|node| node.downcast_ref::<JoinHintExec>())
        .is_some_and(|hint| supports_build(hint.strategy, join_type))
    };
    applies(join.left(), join.join_type) || applies(join.right(), join.join_type.swap())
}

struct JoinInput {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    filter: Option<JoinFilter>,
    join_type: JoinType,
    null_equality: NullEquality,
    null_aware: bool,
    projection: Option<Vec<usize>>,
}

impl JoinInput {
    fn from_plan(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Self>> {
        if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            return Ok(Some(Self {
                left: Arc::clone(&join.left),
                right: Arc::clone(&join.right),
                on: join.on.clone(),
                filter: join.filter.clone(),
                join_type: join.join_type,
                null_equality: join.null_equality,
                null_aware: join.null_aware,
                projection: join.projection.as_ref().map(|p| p.to_vec()),
            }));
        }
        if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
            return Ok(Some(Self {
                left: Arc::clone(&join.left),
                right: Arc::clone(&join.right),
                on: join.on.clone(),
                filter: join.filter.clone(),
                join_type: join.join_type,
                null_equality: join.null_equality,
                null_aware: false,
                projection: join.projection.clone(),
            }));
        }
        if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
            return Ok(Some(Self {
                left: Arc::clone(join.left()),
                right: Arc::clone(join.right()),
                on: vec![],
                filter: join.filter().cloned(),
                join_type: *join.join_type(),
                null_equality: NullEquality::NullEqualsNothing,
                null_aware: false,
                projection: join.projection().as_ref().map(|p| p.to_vec()),
            }));
        }
        if let Some(join) = plan.downcast_ref::<CrossJoinExec>() {
            return Ok(Some(Self {
                left: Arc::clone(join.left()),
                right: Arc::clone(join.right()),
                on: vec![],
                filter: None,
                join_type: JoinType::Inner,
                null_equality: NullEquality::NullEqualsNothing,
                null_aware: false,
                projection: None,
            }));
        }
        if let Some(join) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
            let mut input = Self {
                left: Arc::clone(&join.buffered),
                right: Arc::clone(&join.streamed),
                on: vec![],
                filter: None,
                join_type: join.join_type,
                null_equality: NullEquality::NullEqualsNothing,
                null_aware: false,
                projection: None,
            };
            let expr = Arc::new(BinaryExpr::new(
                Arc::clone(&join.on.0),
                join.operator,
                offset_columns(Arc::clone(&join.on.1), input.left.schema().fields().len())?,
            ));
            input.filter = Some(input.full_filter(expr));
            return Ok(Some(input));
        }
        Ok(None)
    }

    fn apply(
        &self,
        original: Arc<dyn ExecutionPlan>,
        left: Option<JoinStrategy>,
        right: Option<JoinStrategy>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.null_aware {
            return Ok(original);
        }
        let mut strategies = [left, right].into_iter().flatten().collect::<Vec<_>>();
        strategies.sort();
        strategies.dedup();
        for strategy in strategies {
            let hinted_left = left == Some(strategy);
            let hinted_right = right == Some(strategy);
            match strategy {
                JoinStrategy::Broadcast | JoinStrategy::ShuffleHash if !self.on.is_empty() => {
                    let broadcast = strategy == JoinStrategy::Broadcast;
                    let build_left = hinted_left && supports_build(strategy, self.join_type);
                    let build_right =
                        hinted_right && supports_build(strategy, self.join_type.swap());
                    if !build_left && !build_right {
                        warn!(
                            "Join hint {strategy:?} does not support the requested build side for {:?}",
                            self.join_type
                        );
                        continue;
                    }
                    let swap = build_right && (!build_left || self.right_is_smaller()?);
                    let mode = if broadcast {
                        PartitionMode::CollectLeft
                    } else {
                        PartitionMode::Partitioned
                    };
                    let join = HashJoinExec::try_new(
                        Arc::clone(&self.left),
                        Arc::clone(&self.right),
                        self.on.clone(),
                        self.filter.clone(),
                        &self.join_type,
                        self.projection.clone(),
                        mode,
                        self.null_equality,
                        false,
                    )?;
                    return if swap {
                        join.swap_inputs(mode)
                    } else {
                        Ok(Arc::new(join))
                    };
                }
                JoinStrategy::Merge if !self.on.is_empty() => {
                    let join = SortMergeJoinExec::try_new(
                        Arc::clone(&self.left),
                        Arc::clone(&self.right),
                        self.on.clone(),
                        self.filter.as_ref().map(sort_merge_filter).transpose()?,
                        self.join_type,
                        vec![SortOptions::default(); self.on.len()],
                        self.null_equality,
                    )?;
                    let join = if self.projection.is_some() {
                        join.with_projection(self.projection.clone())?
                    } else {
                        join
                    };
                    return Ok(Arc::new(join));
                }
                JoinStrategy::Broadcast => {
                    let swap = match (hinted_left, hinted_right) {
                        (true, true) => match self.join_type {
                            JoinType::Left
                            | JoinType::LeftSemi
                            | JoinType::LeftAnti
                            | JoinType::LeftMark => true,
                            JoinType::Right
                            | JoinType::RightSemi
                            | JoinType::RightAnti
                            | JoinType::RightMark => false,
                            JoinType::Inner | JoinType::Full => self.right_is_smaller()?,
                        },
                        (_, right) => right,
                    };
                    let join = NestedLoopJoinExec::try_new(
                        Arc::clone(&self.left),
                        Arc::clone(&self.right),
                        self.filter.clone(),
                        &self.join_type,
                        self.projection.clone(),
                    )?;
                    return if swap {
                        join.swap_inputs()
                    } else {
                        Ok(Arc::new(join))
                    };
                }
                _ => warn!("Join hint {strategy:?} requires equi-join keys"),
            }
        }
        Ok(original)
    }

    fn right_is_smaller(&self) -> Result<bool> {
        let context = StatisticsContext::new_with_registry(crate::sail_statistics_registry());
        let left = context.compute(self.left.as_ref(), &StatisticsArgs::new())?;
        let right = context.compute(self.right.as_ref(), &StatisticsArgs::new())?;
        Ok(
            match (
                left.total_byte_size.get_value(),
                right.total_byte_size.get_value(),
            ) {
                (Some(l), Some(r)) => r < l,
                _ => match (left.num_rows.get_value(), right.num_rows.get_value()) {
                    (Some(l), Some(r)) => r < l,
                    _ => false,
                },
            },
        )
    }

    fn full_filter(&self, expression: Arc<dyn PhysicalExpr>) -> JoinFilter {
        let left = self.left.schema();
        let right = self.right.schema();
        let fields = left
            .fields()
            .iter()
            .chain(right.fields().iter())
            .cloned()
            .collect::<Vec<_>>();
        JoinFilter::new(
            expression,
            JoinFilter::build_column_indices(
                (0..left.fields().len()).collect(),
                (0..right.fields().len()).collect(),
            ),
            Arc::new(Schema::new(fields)),
        )
    }
}

fn offset_columns(
    expression: Arc<dyn PhysicalExpr>,
    offset: usize,
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(expression
        .transform_up(|expr| {
            if let Some(column) = expr.downcast_ref::<Column>() {
                Ok(Transformed::yes(
                    Arc::new(Column::new(column.name(), column.index() + offset))
                        as Arc<dyn PhysicalExpr>,
                ))
            } else {
                Ok(Transformed::no(expr))
            }
        })?
        .data)
}

/// SortMergeJoin evaluates filter columns with all left fields before right fields.
/// HashJoin input swapping can leave the intermediate filter schema in the opposite order.
fn sort_merge_filter(filter: &JoinFilter) -> Result<JoinFilter> {
    use datafusion::common::JoinSide;

    let positions = [JoinSide::Left, JoinSide::Right]
        .into_iter()
        .flat_map(|side| {
            filter
                .column_indices()
                .iter()
                .enumerate()
                .filter_map(move |(i, col)| (col.side == side).then_some(i))
        })
        .collect::<Vec<_>>();
    let mut mapping = vec![0; positions.len()];
    for (new, &old) in positions.iter().enumerate() {
        mapping[old] = new;
    }
    let expression = Arc::clone(filter.expression())
        .transform_up(|expr| {
            if let Some(column) = expr.downcast_ref::<Column>() {
                Ok(Transformed::yes(
                    Arc::new(Column::new(column.name(), mapping[column.index()]))
                        as Arc<dyn PhysicalExpr>,
                ))
            } else {
                Ok(Transformed::no(expr))
            }
        })?
        .data;
    let fields = positions
        .iter()
        .map(|&i| Arc::clone(&filter.schema().fields()[i]))
        .collect::<Vec<_>>();
    let indices = positions
        .into_iter()
        .map(|i| filter.column_indices()[i].clone())
        .collect();
    Ok(JoinFilter::new(
        expression,
        indices,
        Arc::new(Schema::new_with_metadata(
            fields,
            filter.schema().metadata().clone(),
        )),
    ))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;

    use super::*;

    #[test]
    fn broadcast_hint_rewrites_piecewise_merge_join() {
        let left_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let right_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

        for hint_right in [false, true] {
            let left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&left_schema)));
            let right: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&right_schema)));
            let (left, right) = if hint_right {
                (
                    left,
                    Arc::new(JoinHintExec {
                        input: right,
                        strategy: JoinStrategy::Broadcast,
                    }) as Arc<dyn ExecutionPlan>,
                )
            } else {
                (
                    Arc::new(JoinHintExec {
                        input: left,
                        strategy: JoinStrategy::Broadcast,
                    }) as Arc<dyn ExecutionPlan>,
                    right,
                )
            };
            let join: Arc<dyn ExecutionPlan> = Arc::new(
                PiecewiseMergeJoinExec::try_new(
                    left,
                    right,
                    (Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 0))),
                    Operator::Lt,
                    JoinType::Inner,
                    1,
                )
                .unwrap(),
            );

            let optimized = ApplyJoinHints
                .optimize(join, &ConfigOptions::default())
                .unwrap();
            assert_eq!(optimized.schema().fields().len(), 2);
            assert_eq!(optimized.schema().field(0).name(), "a");
            assert_eq!(optimized.schema().field(1).name(), "b");
            if hint_right {
                let projection = optimized.downcast_ref::<ProjectionExec>().unwrap();
                let nlj = projection
                    .input()
                    .downcast_ref::<NestedLoopJoinExec>()
                    .unwrap();
                assert_eq!(nlj.left().schema().field(0).name(), "b");
                assert_eq!(nlj.right().schema().field(0).name(), "a");
            } else {
                let nlj = optimized.downcast_ref::<NestedLoopJoinExec>().unwrap();
                assert_eq!(nlj.left().schema().field(0).name(), "a");
                assert_eq!(nlj.right().schema().field(0).name(), "b");
            }
        }
    }
}
