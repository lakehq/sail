// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{Expr, Extension, LogicalPlan};
use log::warn;
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_logical_plan::join_hint::{JoinHintNode, JoinStrategy};
use sail_logical_plan::repartition::{ExplicitRepartitionKind, ExplicitRepartitionNode};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::{HintBoundary, PlanResolverState};
use crate::streaming::rewriter::is_streaming_plan;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_hint(
        &self,
        input: spec::QueryPlan,
        name: String,
        parameters: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;

        if self.config.disable_hints {
            return Ok(input);
        }
        if let Some(strategy) = JoinStrategy::from_hint(&name) {
            return self.resolve_join_hint(input, strategy, parameters, state);
        }
        let range = name.eq_ignore_ascii_case("REPARTITION_BY_RANGE");
        let rebalance = name.eq_ignore_ascii_case("REBALANCE");
        if rebalance && !self.config.adaptive_enabled {
            return Ok(input);
        }
        if name.eq_ignore_ascii_case("REPARTITION") || range || rebalance {
            let mut parameters = parameters.into_iter().peekable();
            let num_partitions = if parameters.peek().is_some_and(is_partition_count_literal) {
                let parameter = parameters
                    .next()
                    .ok_or_else(|| PlanError::internal("missing hint parameter"))?;
                Some(
                    self.resolve_hint_partition_count(&name, &[parameter], input.schema(), state)
                        .await?,
                )
            } else {
                None
            };
            let columns = parameters
                .map(|parameter| match parameter {
                    spec::Expr::UnresolvedAttribute { .. } => Ok(parameter),
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(name) }) => {
                        let name = sail_sql_analyzer::expression::from_ast_object_name(
                            sail_sql_analyzer::parser::parse_object_name(&name)
                                .map_err(|e| PlanError::analysis(e.to_string()))?,
                        )?;
                        Ok(spec::Expr::UnresolvedAttribute {
                            name,
                            plan_id: None,
                            is_metadata_column: false,
                        })
                    }
                    _ => Err(PlanError::analysis(format!(
                        "{} hint parameters must be column names after the optional partition count",
                        name.to_ascii_uppercase()
                    ))),
                })
                .collect::<PlanResult<Vec<_>>>()?;
            if rebalance && is_streaming_plan(&input)? {
                // Spark validates the columns before disabling adaptive execution for streams.
                self.resolve_expressions(columns, input.schema(), state)
                    .await?;
                return Ok(input);
            }
            // The range hint sorts each column ascending, like Spark.
            let columns = if range {
                columns
                    .into_iter()
                    .map(|column| {
                        spec::Expr::SortOrder(spec::SortOrder {
                            child: Box::new(column),
                            direction: spec::SortDirection::Ascending,
                            null_ordering: spec::NullOrdering::Unspecified,
                        })
                    })
                    .collect()
            } else {
                columns
            };
            let num_partitions = Some(num_partitions.unwrap_or(self.config.shuffle_partitions));
            if !columns.is_empty() {
                return self
                    .resolve_repartition_by_expression(
                        input,
                        columns,
                        num_partitions,
                        !rebalance,
                        state,
                    )
                    .await;
            }
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    num_partitions,
                    ExplicitRepartitionKind::RoundRobin,
                )),
            }));
        }

        let repartition_kind = if name.eq_ignore_ascii_case("COALESCE") {
            Some(ExplicitRepartitionKind::Coalesce)
        } else {
            None
        };

        if let Some(repartition_kind) = repartition_kind {
            let num_partitions = self
                .resolve_hint_partition_count(&name, &parameters, input.schema(), state)
                .await?;
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(ExplicitRepartitionNode::new(
                    Arc::new(input),
                    Some(num_partitions),
                    repartition_kind,
                )),
            }));
        }

        warn!("Unrecognized hint: {name}");
        Ok(input)
    }

    fn resolve_join_hint(
        &self,
        input: LogicalPlan,
        strategy: JoinStrategy,
        parameters: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        fn wrap(input: LogicalPlan, strategy: JoinStrategy) -> LogicalPlan {
            // The outer (leftmost SQL) hint overrides a previous hint on the same relation.
            let input = if let LogicalPlan::Extension(extension) = &input
                && let Some(hint) = extension.node.as_any().downcast_ref::<JoinHintNode>()
            {
                warn!(
                    "Join hint {:?} is overridden by {strategy:?}",
                    hint.strategy
                );
                Arc::clone(&hint.input)
            } else {
                Arc::new(input)
            };
            LogicalPlan::Extension(Extension {
                node: Arc::new(JoinHintNode { input, strategy }),
            })
        }
        if parameters.is_empty() {
            let inner = JoinHintNode::from_plan(&input)
                .map(|hint| hint.input.as_ref())
                .unwrap_or(&input);
            if let Some(join) = output_join(inner) {
                state.block_join_hints(join);
            }
            return Ok(wrap(input, strategy));
        }
        let names = parameters
            .into_iter()
            .map(|parameter| match parameter {
                spec::Expr::UnresolvedAttribute { name, .. } => Ok(name),
                spec::Expr::Literal(spec::Literal::Utf8 { value: Some(name) }) => {
                    parse_hint_attribute_name(&name)
                }
                _ => Err(PlanError::analysis(
                    "join hint parameters must be relation names",
                )),
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let match_reference = |state: &PlanResolverState,
                               reference: &datafusion_common::TableReference,
                               matched: &mut [bool]|
         -> bool {
            let parts = state.relation_name(reference);
            let mut found = false;
            for (name, matched) in names.iter().zip(matched.iter_mut()) {
                if name.parts().len() <= parts.len()
                    && name
                        .parts()
                        .iter()
                        .rev()
                        .zip(parts.iter().rev())
                        .all(|(a, b)| {
                            if self.config.case_sensitive {
                                a.as_ref() == *b
                            } else {
                                spark_case_insensitive_name_eq(a.as_ref(), b)
                            }
                        })
                {
                    *matched = true;
                    found = true;
                }
            }
            found
        };
        fn apply_join_hint(
            plan: LogicalPlan,
            strategy: JoinStrategy,
            state: &mut PlanResolverState,
            match_reference: &impl Fn(
                &PlanResolverState,
                &datafusion_common::TableReference,
                &mut [bool],
            ) -> bool,
            matched: &mut [bool],
        ) -> datafusion_common::Result<LogicalPlan> {
            Ok(plan
                .transform_down(|plan| {
                    let outer_hint = JoinHintNode::from_plan(&plan);
                    let target = outer_hint.map(|hint| hint.input.as_ref()).unwrap_or(&plan);
                    // Spark propagates only the left input's strategy past set operations
                    // and lateral joins. A lateral subquery resolves its own hints.
                    if let LogicalPlan::Join(join) = target
                        && let Some(barrier) = state.join_hint_barrier(join)
                    {
                        if barrier.left && barrier.right {
                            return Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump));
                        }
                        let existing_strategy = outer_hint.map(|hint| hint.strategy);
                        let inner = match JoinHintNode::from_plan(&plan) {
                            Some(hint) => hint.input.as_ref().clone(),
                            None => plan,
                        };
                        let LogicalPlan::Join(mut join) = inner else {
                            unreachable!();
                        };
                        let (left, left_hint) = if barrier.left {
                            (Arc::unwrap_or_clone(join.left), None)
                        } else {
                            let left = apply_join_hint(
                                Arc::unwrap_or_clone(join.left),
                                strategy,
                                state,
                                match_reference,
                                matched,
                            )?;
                            JoinHintNode::take_from_input(left)?
                        };
                        join.left = Arc::new(left);
                        if !barrier.right {
                            let right = apply_join_hint(
                                Arc::unwrap_or_clone(join.right),
                                strategy,
                                state,
                                match_reference,
                                matched,
                            )?;
                            let (right, right_hint) = JoinHintNode::take_from_input(right)?;
                            if let Some(discarded) = right_hint {
                                warn!(
                                    "Join hint {discarded:?} has no enclosing join in set operation input"
                                );
                            }
                            join.right = Arc::new(right);
                        }
                        let plan = LogicalPlan::Join(join);
                        let plan = match existing_strategy {
                            Some(existing) => JoinHintNode::wrap(plan, existing),
                            None => plan,
                        };
                        let plan = match left_hint {
                            Some(new_strategy) => wrap(plan, new_strategy),
                            None => plan,
                        };
                        return Ok(Transformed::new(plan, true, TreeNodeRecursion::Jump));
                    }
                    if let Some(boundary) = state.hint_boundary(target) {
                        let found = match boundary {
                            HintBoundary::With => false,
                            HintBoundary::Relation(name) => match_reference(state, &name, matched),
                        };
                        return Ok(Transformed::new(
                            if found { wrap(plan, strategy) } else { plan },
                            found,
                            TreeNodeRecursion::Jump,
                        ));
                    }
                    if JoinHintNode::from_plan(&plan).is_some() {
                        return Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump));
                    }
                    Ok(Transformed::no(plan))
                })?
                .data)
        }
        let mut matched = vec![false; names.len()];
        let input = apply_join_hint(input, strategy, state, &match_reference, &mut matched)?;
        for (name, matched) in names.iter().zip(matched) {
            if !matched {
                warn!("Relation {name:?} was not found for join hint {strategy:?}");
            }
        }
        Ok(input)
    }

    async fn resolve_hint_partition_count(
        &self,
        hint_name: &str,
        parameters: &[spec::Expr],
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<usize> {
        let hint_name = hint_name.to_uppercase();
        let [parameter] = parameters else {
            return Err(PlanError::analysis(format!(
                "{hint_name} hint requires exactly one partition count"
            )));
        };

        let expr = self
            .resolve_expression(parameter.clone(), schema, state)
            .await?;
        let value = literal_partition_count(&hint_name, &expr)?;
        if value < 1 {
            return Err(PlanError::invalid(format!(
                "{hint_name} hint requires at least one partition"
            )));
        }
        Ok(value)
    }
}

fn parse_hint_attribute_name(name: &str) -> PlanResult<spec::ObjectName> {
    if name.is_empty() {
        return Ok(spec::ObjectName::from(vec![String::new()]));
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_backtick = false;
    let mut was_quoted = false;
    let mut chars = name.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '`' => {
                if in_backtick {
                    if chars.peek() == Some(&'`') {
                        chars.next();
                        current.push('`');
                    } else {
                        in_backtick = false;
                        was_quoted = true;
                        if let Some(&next) = chars.peek()
                            && next != '.'
                        {
                            return Err(PlanError::analysis(format!(
                                "syntax error in hint attribute name: {name}"
                            )));
                        }
                    }
                } else {
                    if !current.is_empty() || was_quoted {
                        return Err(PlanError::analysis(format!(
                            "syntax error in hint attribute name: {name}"
                        )));
                    }
                    in_backtick = true;
                }
            }
            '.' if !in_backtick => {
                if current.is_empty() && !was_quoted {
                    return Err(PlanError::analysis(format!(
                        "syntax error in hint attribute name: {name}"
                    )));
                }
                parts.push(std::mem::take(&mut current));
                was_quoted = false;
            }
            _ => current.push(c),
        }
    }
    if in_backtick || (current.is_empty() && !was_quoted) {
        return Err(PlanError::analysis(format!(
            "syntax error in hint attribute name: {name}"
        )));
    }
    parts.push(current);
    Ok(spec::ObjectName::from(parts))
}

fn is_partition_count_literal(expr: &spec::Expr) -> bool {
    // SQL signs are represented as unary functions before expression resolution.
    let expr = if let spec::Expr::UnresolvedFunction(function) = expr
        && matches!(function.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
        && let [argument] = function.arguments.as_slice()
    {
        argument
    } else {
        expr
    };
    // Sail also recognizes Int64 counts; Spark only recognizes Int8/Int16/Int32.
    matches!(
        expr,
        spec::Expr::Literal(
            spec::Literal::Int8 { .. }
                | spec::Literal::Int16 { .. }
                | spec::Literal::Int32 { .. }
                | spec::Literal::Int64 { .. }
        )
    )
}

// Int64 hint counts are a Sail extension: plans use usize and worker messages use u64.
// Accepting the type does not guarantee that an arbitrarily large count is executable.
fn literal_partition_count(hint_name: &str, expr: &Expr) -> PlanResult<usize> {
    match expr {
        Expr::Literal(ScalarValue::Int8(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int16(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int32(Some(value)), _metadata) => {
            usize::try_from(i64::from(*value)).map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint requires at least one partition"))
            })
        }
        Expr::Literal(ScalarValue::Int64(Some(value)), _metadata) => usize::try_from(*value)
            .map_err(|_| {
                PlanError::invalid(format!("{hint_name} hint partition count is out of range"))
            }),
        _ => Err(PlanError::analysis(format!(
            "{hint_name} hint partition count must be an integer"
        ))),
    }
}

/// INTERSECT ALL, EXCEPT ALL and correlated lateral joins project their
/// visible columns above the join that carries the hint.
fn output_join(plan: &LogicalPlan) -> Option<&datafusion_expr::Join> {
    let plan = if let LogicalPlan::Projection(projection) = plan {
        JoinHintNode::from_plan(&projection.input)
            .map(|hint| hint.input.as_ref())
            .unwrap_or(&projection.input)
    } else {
        plan
    };
    match plan {
        LogicalPlan::Join(join) => Some(join),
        _ => None,
    }
}

/// Spark cannot pull a hint through WithCTE. After lowering WITH, hide only
/// the relation whose hint would reach the output. A DataFrame hint can
/// still target either side of a join inside the WITH body.
pub(super) fn register_with_hint_boundary(mut plan: &LogicalPlan, state: &mut PlanResolverState) {
    loop {
        if state.hint_boundary(plan).is_some() {
            state.register_hint_boundary(plan, HintBoundary::With);
            return;
        }
        if let LogicalPlan::Join(join) = plan
            && (join.join_type == datafusion_common::JoinType::LeftMark
                || state.join_hint_barrier(join).is_some())
        {
            plan = &join.left;
            continue;
        }
        match plan.inputs().as_slice() {
            [child] => plan = child,
            _ => return,
        }
    }
}

/// A hint on a relation can be overridden by name. A hint on an intervening
/// operator (e.g. a filter) hides the relation below it from outer hints.
pub(super) fn blocks_left_hint(plan: &LogicalPlan, state: &PlanResolverState) -> bool {
    let mut current = plan;
    loop {
        if let Some(hint) = JoinHintNode::from_plan(current) {
            let inner = hint.input.as_ref();
            if matches!(state.hint_boundary(inner), Some(HintBoundary::Relation(_))) {
                return false;
            }
            return output_join(inner)
                .and_then(|join| state.join_hint_barrier(join))
                .is_none();
        }
        match current.inputs().as_slice() {
            [child] => current = child,
            _ => return false,
        }
    }
}
