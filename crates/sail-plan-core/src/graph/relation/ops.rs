// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::deferred::Deferred;
use crate::graph::expression::{SelectItem, push_window_spec_children};
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::relation::{
    Aggregate, Distinct, Empty, ExchangeDistribution, Filter, Join, JoinCriteriaSyntax, Project,
    RelationKind, RepartitionKind, Scan, SnapshotSelector, SourceSyntax, SubqueryAlias, Values,
};

impl RelationKind {
    pub fn is_exchange_write(&self) -> bool {
        matches!(self, Self::ExchangeWrite(_))
    }

    pub fn is_lateral_join(&self) -> bool {
        matches!(self, Self::LateralJoin(_))
    }

    pub fn as_subquery_alias(&self) -> Option<&SubqueryAlias> {
        match self {
            Self::SubqueryAlias(alias) => Some(alias),
            _ => None,
        }
    }

    pub fn as_distinct(&self) -> Option<&Distinct> {
        match self {
            Self::Distinct(distinct) => Some(distinct),
            _ => None,
        }
    }

    pub fn as_aggregate(&self) -> Option<&Aggregate> {
        match self {
            Self::Aggregate(aggregate) => Some(aggregate),
            _ => None,
        }
    }

    pub fn as_values(&self) -> Option<&Values> {
        match self {
            Self::Values(values) => Some(values),
            _ => None,
        }
    }

    pub fn as_scan(&self) -> Option<&Scan> {
        match self {
            Self::Scan(scan) => Some(scan),
            _ => None,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "returns the unmatched enum by value to avoid cloning"
    )]
    pub fn into_scan(self) -> Result<Scan, Self> {
        match self {
            Self::Scan(scan) => Ok(scan),
            other => Err(other),
        }
    }

    pub fn as_filter(&self) -> Option<&Filter> {
        match self {
            Self::Filter(filter) => Some(filter),
            _ => None,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "returns the unmatched enum by value to avoid cloning"
    )]
    pub fn into_filter(self) -> Result<Filter, Self> {
        match self {
            Self::Filter(filter) => Ok(filter),
            other => Err(other),
        }
    }

    pub fn as_project(&self) -> Option<&Project> {
        match self {
            Self::Project(project) => Some(project),
            _ => None,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "returns the unmatched enum by value to avoid cloning"
    )]
    pub fn into_project(self) -> Result<Project, Self> {
        match self {
            Self::Project(project) => Ok(project),
            other => Err(other),
        }
    }

    pub fn as_join(&self) -> Option<&Join> {
        match self {
            Self::Join(join) => Some(join),
            _ => None,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "returns the unmatched enum by value to avoid cloning"
    )]
    pub fn into_join(self) -> Result<Join, Self> {
        match self {
            Self::Join(join) => Ok(join),
            other => Err(other),
        }
    }

    pub fn as_empty(&self) -> Option<&Empty> {
        match self {
            Self::Empty(empty) => Some(empty),
            _ => None,
        }
    }

    /// Returns whether this relation is surface syntax that must be removed before `Desugared` holds.
    pub fn is_surface_syntax(&self) -> bool {
        matches!(
            self,
            Self::SubqueryAlias(_)
                | Self::WithCtes(_)
                | Self::WithRelations(_)
                | Self::WithParameters(_)
                | Self::NamedWindows(_)
                | Self::PlanIdScope(_)
                | Self::Hint(_)
                | Self::SurfaceOp(_)
        )
    }

    /// Returns the single child relation for unary relational operators, if any.
    pub fn single_input(&self) -> Option<RelationId> {
        match self {
            Self::Project(project) => Some(project.input),
            Self::Filter(filter) => Some(filter.input),
            Self::Aggregate(aggregate) => Some(aggregate.input),
            Self::Window(window) => Some(window.input),
            Self::PartitionedTopK(top_k) => Some(top_k.input),
            Self::Sort(sort) => Some(sort.input),
            Self::Limit(limit) => Some(limit.input),
            Self::LocalLimit(limit) => Some(limit.input),
            Self::Distinct(distinct) => Some(distinct.input),
            Self::Generate(generate) => Some(generate.input),
            Self::Repartition(repartition) => Some(repartition.input),
            Self::Buffer(buffer) => Some(buffer.input),
            Self::Cooperative(coop) => Some(coop.input),
            Self::OutputRequirement(req) => Some(req.input),
            Self::Sample(sample) => Some(sample.input),
            Self::Tail(tail) => Some(tail.input),
            Self::MonotonicId(node) => Some(node.input),
            Self::SparkPartitionId(node) => Some(node.input),
            Self::SeededRandom(node) => Some(node.input),
            Self::SchemaPivot(node) => Some(node.input),
            Self::SubqueryAlias(alias) => Some(alias.input),
            Self::WithParameters(parameters) => Some(parameters.input),
            Self::NamedWindows(windows) => Some(windows.input),
            Self::PlanIdScope(scope) => Some(scope.input),
            Self::Hint(hint) => Some(hint.input),
            Self::ExchangeWrite(write) => Some(write.input),
            Self::ExchangeRead(read) => Some(read.producer),
            Self::SurfaceOp(op) => op.single_input(),
            Self::Scan(_)
            | Self::Join(_)
            | Self::LateralJoin(_)
            | Self::SetOperation(_)
            | Self::Values(_)
            | Self::Range(_)
            | Self::LocalRelation(_)
            | Self::Empty(_)
            | Self::Extension(_)
            | Self::SharedCteRef(_)
            | Self::FragmentInput(_)
            | Self::WithCtes(_)
            | Self::WithRelations(_) => None,
        }
    }

    /// Pushes all direct child relation IDs onto `stack`.
    pub fn push_inputs(&self, stack: &mut Vec<RelationId>) {
        match self {
            Self::Scan(_)
            | Self::Values(_)
            | Self::Range(_)
            | Self::LocalRelation(_)
            | Self::Empty(_)
            | Self::FragmentInput(_) => {}
            Self::Join(join) => {
                stack.push(join.left);
                stack.push(join.right);
            }
            Self::LateralJoin(join) => {
                stack.push(join.left);
                stack.push(join.right);
            }
            Self::SetOperation(op) => {
                stack.push(op.left);
                stack.push(op.right);
            }
            Self::Extension(extension) => {
                for &input in &extension.inputs {
                    stack.push(input);
                }
            }
            Self::SharedCteRef(cte) => {
                stack.push(cte.body);
            }
            Self::WithCtes(with_ctes) => {
                for &(_, cte_relation) in &with_ctes.ctes {
                    stack.push(cte_relation);
                }
                stack.push(with_ctes.input);
            }
            Self::WithRelations(with_relations) => {
                for &(_, reference) in &with_relations.references {
                    stack.push(reference);
                }
                stack.push(with_relations.root);
            }
            _ => {
                if let Some(input) = self.single_input() {
                    stack.push(input);
                }
            }
        }
    }

    /// Pushes all direct root expression IDs owned by this relation onto `stack`.
    pub fn push_root_expressions(&self, stack: &mut Vec<ExpressionId>) {
        match self {
            Self::Scan(scan) => {
                if let Deferred::Pending(syntax) = &scan.source {
                    match syntax {
                        SourceSyntax::DataSource { predicates, .. } => {
                            for &predicate in predicates {
                                stack.push(predicate);
                            }
                        }
                        SourceSyntax::TableFunction { arguments, .. } => {
                            for argument in arguments {
                                stack.push(argument.expression);
                            }
                        }
                        SourceSyntax::DynamicTable {
                            name_expression, ..
                        } => stack.push(*name_expression),
                        SourceSyntax::NamedTable { .. } => {}
                    }
                }
                if let Deferred::Pending(
                    SnapshotSelector::VersionExpression(id)
                    | SnapshotSelector::TimestampExpression(id),
                ) = &scan.snapshot
                {
                    stack.push(*id);
                }
                if let Deferred::Ready(read) = &scan.read {
                    for filter in &read.pushed_filters {
                        stack.push(filter.expression);
                    }
                    for order in &read.output_ordering {
                        stack.push(order.expression);
                    }
                }
            }
            Self::Project(project) => {
                for item in &project.items {
                    match item {
                        SelectItem::Expression { expression, .. } => stack.push(*expression),
                        SelectItem::Wildcard { options, .. } => {
                            if let Some(replaces) = &options.replace_columns {
                                for replace in replaces {
                                    stack.push(replace.expression);
                                }
                            }
                        }
                        SelectItem::Regex { .. } => {}
                    }
                }
            }
            Self::Filter(filter) => stack.push(filter.predicate),
            Self::Join(join) => match &join.condition {
                Deferred::Pending(JoinCriteriaSyntax::On(expression)) => stack.push(*expression),
                Deferred::Pending(_) => {}
                Deferred::Ready(condition) => {
                    for pair in &condition.equi_keys {
                        stack.push(pair.left);
                        stack.push(pair.right);
                    }
                    if let Some(filter) = condition.filter {
                        stack.push(filter);
                    }
                }
            },
            Self::LateralJoin(join) => {
                if let Some(condition) = join.condition {
                    stack.push(condition);
                }
            }
            Self::Aggregate(aggregate) => {
                for &expression in &aggregate.grouping {
                    stack.push(expression);
                }
                for &expression in &aggregate.aggregates {
                    stack.push(expression);
                }
                if let Some(having) = aggregate.having {
                    stack.push(having);
                }
                if let Some(mapping) = &aggregate.slot_mapping {
                    for &expression in &mapping.flat_group_expressions {
                        stack.push(expression);
                    }
                }
            }
            Self::Window(window) => {
                for item in &window.items {
                    stack.push(item.expression);
                }
            }
            Self::PartitionedTopK(top_k) => {
                for &expression in &top_k.partition_by {
                    stack.push(expression);
                }
                for order in &top_k.order_by {
                    stack.push(order.expression);
                }
            }
            Self::Sort(sort) => {
                for order in &sort.order {
                    stack.push(order.expression);
                }
            }
            Self::Limit(limit) => {
                if let Some(skip) = limit.skip {
                    stack.push(skip);
                }
                if let Some(fetch) = limit.fetch {
                    stack.push(fetch);
                }
            }
            Self::LocalLimit(_) | Self::Buffer(_) | Self::Cooperative(_) => {}
            Self::OutputRequirement(req) => {
                for order in &req.ordering {
                    stack.push(order.expression);
                }
            }
            Self::Distinct(distinct) => {
                if let Some(on_expressions) = &distinct.on_expressions {
                    for &expression in on_expressions {
                        stack.push(expression);
                    }
                }
            }
            Self::Values(values) => {
                for row in &values.rows {
                    for &expression in row {
                        stack.push(expression);
                    }
                }
            }
            Self::Generate(generate) => stack.push(generate.generator),
            Self::SeededRandom(node) => {
                for column in &node.columns {
                    stack.push(column.expression);
                }
            }
            Self::Repartition(repartition) => match &repartition.kind {
                RepartitionKind::Hash(expressions)
                | RepartitionKind::OptimizerHash {
                    keys: expressions, ..
                }
                | RepartitionKind::KeyDistribution(expressions) => {
                    for &expression in expressions {
                        stack.push(expression);
                    }
                }
                RepartitionKind::Range { order }
                | RepartitionKind::SortPreservingMerge { order, .. } => {
                    for item in order {
                        stack.push(item.expression);
                    }
                }
                RepartitionKind::RoundRobin
                | RepartitionKind::Coalesce
                | RepartitionKind::OptimizerRoundRobin
                | RepartitionKind::LoweredCoalesce
                | RepartitionKind::Single { .. } => {}
            },
            Self::Tail(tail) => stack.push(tail.limit),
            Self::ExchangeWrite(write) => {
                if let ExchangeDistribution::Hash { keys, .. } = &write.distribution {
                    for &key in keys {
                        stack.push(key);
                    }
                }
            }
            Self::WithParameters(parameters) => {
                for &expression in &parameters.positional {
                    stack.push(expression);
                }
                for &(_, expression) in &parameters.named {
                    stack.push(expression);
                }
            }
            Self::NamedWindows(windows) => {
                for (_, spec) in &windows.windows {
                    push_window_spec_children(spec, stack);
                }
            }
            Self::Hint(hint) => {
                for &parameter in &hint.parameters {
                    stack.push(parameter);
                }
            }
            Self::SurfaceOp(op) => op.push_root_expressions(stack),
            Self::SetOperation(_)
            | Self::Range(_)
            | Self::LocalRelation(_)
            | Self::Empty(_)
            | Self::Sample(_)
            | Self::MonotonicId(_)
            | Self::SparkPartitionId(_)
            | Self::SchemaPivot(_)
            | Self::Extension(_)
            | Self::SharedCteRef(_)
            | Self::ExchangeRead(_)
            | Self::FragmentInput(_)
            | Self::SubqueryAlias(_)
            | Self::WithCtes(_)
            | Self::WithRelations(_)
            | Self::PlanIdScope(_) => {}
        }
    }
}
