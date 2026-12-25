// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, JoinType, Result, plan_err};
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
                // Keep the input Arc of untouched CTE aliases intact.
                let recurse = if plan.inputs().len() == 1
                    && (!changed || Self::output_strategy(&plan).is_some())
                {
                    TreeNodeRecursion::Continue
                } else {
                    TreeNodeRecursion::Jump
                };
                Ok(Transformed::new(plan, changed, recurse))
            })?
            .data;
        Ok((plan, Some(strategy)))
    }

    /// A hint on the outer input of a subquery belongs to its next user join.
    /// Lift it past a projected predicate's mark join, or past the expression
    /// that DataFusion will decorrelate into a join. Keep RHS hints in place.
    pub fn lift_over_subqueries(plan: LogicalPlan) -> Result<LogicalPlan> {
        if !plan.exists(|node| Ok(Self::from_plan(node).is_some()))?
            || !plan.exists(Self::needs_lift)?
        {
            return Ok(plan);
        }
        Ok(plan
            .transform_down_up(
                |node| {
                    // A CTE's first reference is identified by the aliased input Arc.
                    let recurse = if matches!(node, LogicalPlan::SubqueryAlias(_))
                        && !node.exists(Self::needs_lift)?
                    {
                        TreeNodeRecursion::Jump
                    } else {
                        TreeNodeRecursion::Continue
                    };
                    Ok(Transformed::new(node, false, recurse))
                },
                Self::lift_over_subquery,
            )?
            .data)
    }

    fn needs_lift(node: &LogicalPlan) -> Result<bool> {
        if let LogicalPlan::Join(join) = node {
            return Ok(join.join_type == JoinType::LeftMark
                && JoinHintNode::output_strategy(&join.left).is_some());
        }
        Ok(
            node.apply_subqueries(|_| Ok(TreeNodeRecursion::Stop))? == TreeNodeRecursion::Stop
                && matches!(node.inputs().as_slice(), [input] if JoinHintNode::output_strategy(input).is_some()),
        )
    }

    /// Move an outer strategy past a subquery expression or its generated mark join.
    pub fn lift_over_subquery(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        if !Self::needs_lift(&node)? {
            return Ok(Transformed::no(node));
        }
        let mut strategy = None;
        let node = node
            .map_children(|child| {
                if strategy.is_some() {
                    return Ok(Transformed::no(child));
                }
                let (child, hint) = Self::take_from_input(child)?;
                strategy = hint;
                Ok(Transformed::yes(child))
            })?
            .data;
        Ok(match strategy {
            Some(strategy) => Transformed::yes(Self::wrap(node, strategy)),
            None => Transformed::no(node),
        })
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
