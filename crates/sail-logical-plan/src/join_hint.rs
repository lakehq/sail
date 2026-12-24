// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, Result, plan_err};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// Ordered by Spark's precedence when opposite join inputs request different strategies.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub enum JoinStrategy {
    Broadcast,
    Merge,
    ShuffleHash,
}

impl JoinStrategy {
    pub fn from_hint(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "BROADCAST" | "BROADCASTJOIN" | "MAPJOIN" => Some(Self::Broadcast),
            "MERGE" | "MERGEJOIN" | "SHUFFLE_MERGE" => Some(Self::Merge),
            "SHUFFLE_HASH" => Some(Self::ShuffleHash),
            _ => None,
        }
    }
}

/// A strategy attached to a relation, consumed by its first enclosing join.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct JoinHintNode {
    pub input: Arc<LogicalPlan>,
    pub strategy: JoinStrategy,
}

impl JoinHintNode {
    pub fn from_plan(plan: &LogicalPlan) -> Option<&Self> {
        let LogicalPlan::Extension(ext) = plan else {
            return None;
        };
        ext.node.as_any().downcast_ref()
    }

    pub fn wrap(input: LogicalPlan, strategy: JoinStrategy) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(Self {
                input: Arc::new(input),
                strategy,
            }),
        })
    }

    pub fn output_strategy(plan: &LogicalPlan) -> Option<JoinStrategy> {
        std::iter::successors(Some(plan), |p| match p.inputs().as_slice() {
            [child] => Some(*child),
            _ => None,
        })
        .find_map(|p| Self::from_plan(p).map(|hint| hint.strategy))
    }

    /// Take the strategy for the enclosing join, leaving hints for joins inside the input in place.
    pub fn take_from_input(plan: LogicalPlan) -> Result<(LogicalPlan, Option<JoinStrategy>)> {
        let Some(strategy) = Self::output_strategy(&plan) else {
            return Ok((plan, None));
        };
        let plan = plan
            .transform_down(|mut plan| {
                let mut changed = false;
                while let Some(hint) = Self::from_plan(&plan) {
                    plan = hint.input.as_ref().clone();
                    changed = true;
                }
                let recurse = if plan.inputs().len() == 1 {
                    TreeNodeRecursion::Continue
                } else {
                    TreeNodeRecursion::Jump
                };
                Ok(Transformed::new(plan, changed, recurse))
            })?
            .data;
        Ok((plan, Some(strategy)))
    }

    /// Remove every join hint marker in `plan`, used when cloning an outer input
    /// to build a synthetic domain relation that must not inherit outer join hints.
    pub fn strip_all(plan: LogicalPlan) -> Result<LogicalPlan> {
        if !plan.exists(|p| Ok(Self::from_plan(p).is_some()))? {
            return Ok(plan);
        }
        Ok(plan
            .transform_down(|mut node| {
                let mut changed = false;
                while let Some(hint) = Self::from_plan(&node) {
                    node = hint.input.as_ref().clone();
                    changed = true;
                }
                Ok(Transformed::new(node, changed, TreeNodeRecursion::Continue))
            })?
            .data)
    }

    /// Preserve the identity of untouched CTE definitions: references are recognized by
    /// their aliased input Arc during resolution.
    pub fn prepare_scalar_subquery(plan: LogicalPlan) -> Result<LogicalPlan> {
        if !plan.exists(|p| Ok(Self::from_plan(p).is_some()))? {
            return Ok(plan);
        }
        Ok(plan
            .transform_down_up(
                |p| {
                    let recurse = if p.exists(|node| Ok(node.contains_outer_reference()))? {
                        TreeNodeRecursion::Continue
                    } else {
                        TreeNodeRecursion::Jump
                    };
                    Ok(Transformed::new(p, false, recurse))
                },
                Self::unblock_correlation,
            )?
            .data)
    }

    /// DataFusion cannot pull a correlated predicate through an extension. Keep the marker
    /// on the same join input below the correlation when DataFusion builds the join itself.
    pub fn unblock_correlation(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let Some(hint) = Self::from_plan(&plan) else {
            return Ok(Transformed::no(plan));
        };
        if !hint.input.exists(|p| Ok(p.contains_outer_reference()))? {
            return Ok(Transformed::no(plan));
        }
        /// Place the hint below any unary `Aggregate` prefix so scalar subquery
        /// decorrelation still sees `Aggregate` directly under a correlated `HAVING`.
        fn wrap_preserving_aggregate(
            plan: LogicalPlan,
            strategy: JoinStrategy,
        ) -> Result<LogicalPlan> {
            let mut current = &plan;
            let mut has_unary_aggregate = false;
            loop {
                match current {
                    LogicalPlan::Aggregate(_) => {
                        has_unary_aggregate = true;
                        break;
                    }
                    LogicalPlan::Projection(p) => current = &p.input,
                    LogicalPlan::Filter(f) => current = &f.input,
                    LogicalPlan::SubqueryAlias(a) => current = &a.input,
                    _ => break,
                }
            }
            if !has_unary_aggregate {
                return Ok(JoinHintNode::wrap(plan, strategy));
            }
            fn descend(plan: LogicalPlan, strategy: JoinStrategy) -> Result<LogicalPlan> {
                match plan {
                    LogicalPlan::Aggregate(_) => Ok(plan
                        .map_children(|child| {
                            Ok(Transformed::yes(JoinHintNode::wrap(child, strategy)))
                        })?
                        .data),
                    LogicalPlan::Projection(_)
                    | LogicalPlan::Filter(_)
                    | LogicalPlan::SubqueryAlias(_) => Ok(plan
                        .map_children(|child| Ok(Transformed::yes(descend(child, strategy)?)))?
                        .data),
                    other => Ok(JoinHintNode::wrap(other, strategy)),
                }
            }
            descend(plan, strategy)
        }
        fn place(input: LogicalPlan, strategy: JoinStrategy) -> Result<LogicalPlan> {
            // Crossing a branch or a subquery expression would hint a different join.
            if input.inputs().len() == 1
                && input.apply_subqueries(|_| Ok(TreeNodeRecursion::Stop))?
                    != TreeNodeRecursion::Stop
            {
                let has_outer = input.contains_outer_reference();
                return Ok(input
                    .map_children(|child| {
                        let plan =
                            if !has_outer || child.exists(|p| Ok(p.contains_outer_reference()))? {
                                place(child, strategy)?
                            } else {
                                wrap_preserving_aggregate(child, strategy)?
                            };
                        Ok(Transformed::yes(plan))
                    })?
                    .data);
            }
            log::warn!("Cannot apply {strategy:?} to a correlated input across another join");
            Ok(input)
        }
        Ok(Transformed::yes(place(
            hint.input.as_ref().clone(),
            hint.strategy,
        )?))
    }
}

impl UserDefinedLogicalNodeCore for JoinHintNode {
    fn name(&self) -> &str {
        "JoinHint"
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

    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        HashSet::new()
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "JoinHint: {:?}", self.strategy)
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true, true) = (inputs.pop(), inputs.is_empty(), exprs.is_empty()) else {
            return plan_err!("JoinHint expects one input and no expressions");
        };
        Ok(Self {
            input: Arc::new(input),
            strategy: self.strategy,
        })
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![output_columns.to_vec()])
    }
}
