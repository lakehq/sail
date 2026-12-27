// SPDX-License-Identifier: Apache-2.0

mod aggregate;
mod exchange;
mod filter;
mod join;
mod misc;
mod project;
mod scan;
mod set_op;
mod sort;
mod surface;
mod window;

use alloc::vec::Vec;

use crate::graph::data_type::RelationSchema;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{SelectItem, push_window_spec_children};
use crate::graph::id::{ExpressionId, FragmentInputId, RelationId, SymbolId};
use crate::graph::origin::Origin;
pub use crate::graph::relation::aggregate::{
    Aggregate, AggregateMode, AggregateOutputSlot, AggregateSlotMapping, Distinct,
};
pub use crate::graph::relation::exchange::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, ExchangeRead, ExchangeWrite,
    TaskPlacement,
};
pub use crate::graph::relation::filter::Filter;
pub use crate::graph::relation::join::{
    Join, JoinCondition, JoinCriteriaSyntax, JoinDataType, JoinKeyPair, JoinKind, JoinStrategy,
    LateralJoin,
};
pub use crate::graph::relation::misc::{
    Generate, LocalRelation, MonotonicId, Range, RelationExtension, Repartition, RepartitionKind,
    Sample, SchemaPivot, SeededRandom, SparkPartitionId, Values,
};
pub use crate::graph::relation::project::Project;
pub use crate::graph::relation::scan::{
    PushedFilter, Scan, ScanRead, SnapshotSelector, SourceOption, SourceSyntax,
};
pub use crate::graph::relation::set_op::{SetOpKind, SetOperation};
pub use crate::graph::relation::sort::{Limit, Sort, Tail};
pub use crate::graph::relation::surface::{
    Hint, NamedWindows, PivotSyntax, PivotValueSyntax, PlanIdScope, ResolvedPivotData,
    ResolvedPivotValue, SampleFraction, SurfaceRelationOp, TableSampleMethod, UnpivotSyntax,
    UnpivotValueSyntax, ValueReplacement, WithCtes, WithParameters, WithRelations,
};
pub use crate::graph::relation::window::{WindowItem, WindowRelation};

/// Empty leaf relation producing either zero rows or one zero-column row.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Empty {
    pub produce_one_row: bool,
}

/// Subquery or table alias introducing a qualifier scope and optional column aliases.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SubqueryAlias {
    pub input: RelationId,
    pub alias: SymbolId,
    pub qualifier: Vec<SymbolId>,
    pub columns: Vec<SymbolId>,
}

/// Closed set of relational operators in a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum RelationKind {
    // Core relational operators.
    Scan(Scan),
    Project(Project),
    Filter(Filter),
    Join(Join),
    Aggregate(Aggregate),
    Window(WindowRelation),
    Sort(Sort),
    Limit(Limit),
    Distinct(Distinct),
    SetOperation(SetOperation),
    Values(Values),
    Range(Range),
    LocalRelation(LocalRelation),
    Empty(Empty),
    Generate(Generate),
    LateralJoin(LateralJoin),
    Repartition(Repartition),
    Sample(Sample),
    Tail(Tail),
    MonotonicId(MonotonicId),
    SparkPartitionId(SparkPartitionId),
    SeededRandom(SeededRandom),
    SchemaPivot(SchemaPivot),
    Extension(RelationExtension),
    // Exchange and fragment operators.
    ExchangeWrite(ExchangeWrite),
    ExchangeRead(ExchangeRead),
    FragmentInput(FragmentInputId),
    // Surface syntax operators lowered during analysis.
    SubqueryAlias(SubqueryAlias),
    WithCtes(WithCtes),
    WithRelations(WithRelations),
    WithParameters(WithParameters),
    NamedWindows(NamedWindows),
    PlanIdScope(PlanIdScope),
    Hint(Hint),
    SurfaceOp(SurfaceRelationOp),
}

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
            Self::Aggregate(agg) => Some(agg),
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

    pub fn as_filter(&self) -> Option<&Filter> {
        match self {
            Self::Filter(filter) => Some(filter),
            _ => None,
        }
    }

    pub fn as_project(&self) -> Option<&Project> {
        match self {
            Self::Project(project) => Some(project),
            _ => None,
        }
    }

    pub fn as_join(&self) -> Option<&Join> {
        match self {
            Self::Join(join) => Some(join),
            _ => None,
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
            Self::Sort(sort) => Some(sort.input),
            Self::Limit(limit) => Some(limit.input),
            Self::Distinct(distinct) => Some(distinct.input),
            Self::Generate(generate) => Some(generate.input),
            Self::Repartition(repartition) => Some(repartition.input),
            Self::Sample(sample) => Some(sample.input),
            Self::Tail(tail) => Some(tail.input),
            Self::MonotonicId(node) => Some(node.input),
            Self::SparkPartitionId(node) => Some(node.input),
            Self::SeededRandom(node) => Some(node.input),
            Self::SchemaPivot(node) => Some(node.input),
            Self::SubqueryAlias(alias) => Some(alias.input),
            Self::WithParameters(params) => Some(params.input),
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
            Self::Extension(ext) => {
                for &input in &ext.inputs {
                    stack.push(input);
                }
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
                            for &pred in predicates {
                                stack.push(pred);
                            }
                        }
                        SourceSyntax::TableFunction { arguments, .. } => {
                            for arg in arguments {
                                stack.push(arg.expression);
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
                Deferred::Pending(JoinCriteriaSyntax::On(expr)) => stack.push(*expr),
                Deferred::Pending(_) => {}
                Deferred::Ready(cond) => {
                    for pair in &cond.equi_keys {
                        stack.push(pair.left);
                        stack.push(pair.right);
                    }
                    if let Some(filter) = cond.filter {
                        stack.push(filter);
                    }
                }
            },
            Self::LateralJoin(join) => {
                if let Some(cond) = join.condition {
                    stack.push(cond);
                }
            }
            Self::Aggregate(agg) => {
                for &expr in &agg.grouping {
                    stack.push(expr);
                }
                for &expr in &agg.aggregates {
                    stack.push(expr);
                }
                if let Some(having) = agg.having {
                    stack.push(having);
                }
                if let Some(mapping) = &agg.slot_mapping {
                    for &expr in &mapping.flat_group_exprs {
                        stack.push(expr);
                    }
                }
            }
            Self::Window(window) => {
                for item in &window.items {
                    stack.push(item.expression);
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
            Self::Distinct(distinct) => {
                if let Some(on_exprs) = &distinct.on_exprs {
                    for &expr in on_exprs {
                        stack.push(expr);
                    }
                }
            }
            Self::Values(values) => {
                for row in &values.rows {
                    for &expr in row {
                        stack.push(expr);
                    }
                }
            }
            Self::Generate(generate) => stack.push(generate.generator),
            Self::Repartition(repartition) => {
                if let RepartitionKind::Hash(exprs) = &repartition.kind {
                    for &expr in exprs {
                        stack.push(expr);
                    }
                }
            }
            Self::Tail(tail) => stack.push(tail.limit),
            Self::ExchangeWrite(write) => {
                if let ExchangeDistribution::Hash { keys, .. } = &write.distribution {
                    for &key in keys {
                        stack.push(key);
                    }
                }
            }
            Self::WithParameters(params) => {
                for &expr in &params.positional {
                    stack.push(expr);
                }
                for &(_, expr) in &params.named {
                    stack.push(expr);
                }
            }
            Self::NamedWindows(windows) => {
                for (_, spec) in &windows.windows {
                    push_window_spec_children(spec, stack);
                }
            }
            Self::Hint(hint) => {
                for &param in &hint.parameters {
                    stack.push(param);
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
            | Self::SeededRandom(_)
            | Self::SchemaPivot(_)
            | Self::Extension(_)
            | Self::ExchangeRead(_)
            | Self::FragmentInput(_)
            | Self::SubqueryAlias(_)
            | Self::WithCtes(_)
            | Self::WithRelations(_)
            | Self::PlanIdScope(_) => {}
        }
    }
}

impl SurfaceRelationOp {
    pub fn single_input(&self) -> Option<RelationId> {
        match self {
            Self::ToDf { input, .. }
            | Self::WithColumnsRenamed { input, .. }
            | Self::Drop { input, .. }
            | Self::WithColumns { input, .. }
            | Self::ToSchema { input, .. }
            | Self::FillNa { input, .. }
            | Self::DropNa { input, .. }
            | Self::Replace { input, .. }
            | Self::TableSample { input, .. }
            | Self::StatSummary { input, .. }
            | Self::StatDescribe { input, .. }
            | Self::StatCrosstab { input, .. }
            | Self::StatCov { input, .. }
            | Self::StatCorr { input, .. }
            | Self::StatSampleBy { input, .. }
            | Self::Deduplicate { input, .. } => Some(*input),
            Self::Pivot(pivot) => Some(pivot.input),
            Self::Unpivot(unpivot) => Some(unpivot.input),
            Self::LateralView { input, .. } => *input,
        }
    }

    pub fn push_root_expressions(&self, stack: &mut Vec<ExpressionId>) {
        match self {
            Self::Drop { columns, .. } => {
                for &col in columns {
                    stack.push(col);
                }
            }
            Self::WithColumns { aliases, .. } => {
                for &alias in aliases {
                    stack.push(alias);
                }
            }
            Self::FillNa { values, .. } => {
                for &value in values {
                    stack.push(value);
                }
            }
            Self::Pivot(pivot) => {
                if let Some(grouping) = &pivot.grouping {
                    for &expr in grouping {
                        stack.push(expr);
                    }
                }
                for &expr in &pivot.aggregate {
                    stack.push(expr);
                }
                for &expr in &pivot.columns {
                    stack.push(expr);
                }
                for value in &pivot.values {
                    for &expr in &value.values {
                        stack.push(expr);
                    }
                }
            }
            Self::Unpivot(unpivot) => {
                if let Some(ids) = &unpivot.ids {
                    for &expr in ids {
                        stack.push(expr);
                    }
                }
                if let Some(values) = &unpivot.values {
                    for value in values {
                        for &expr in &value.columns {
                            stack.push(expr);
                        }
                    }
                }
            }
            Self::TableSample { method, .. } => match method {
                TableSampleMethod::Percent(expr) | TableSampleMethod::Rows(expr) => {
                    stack.push(*expr);
                }
                TableSampleMethod::Bucket { .. } => {}
            },
            Self::StatSampleBy { column, .. } => stack.push(*column),
            Self::LateralView { arguments, .. } => {
                for arg in arguments {
                    stack.push(arg.expression);
                }
            }
            Self::ToDf { .. }
            | Self::WithColumnsRenamed { .. }
            | Self::ToSchema { .. }
            | Self::DropNa { .. }
            | Self::Replace { .. }
            | Self::StatSummary { .. }
            | Self::StatDescribe { .. }
            | Self::StatCrosstab { .. }
            | Self::StatCov { .. }
            | Self::StatCorr { .. }
            | Self::Deduplicate { .. } => {}
        }
    }
}

/// Relation arena entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Relation {
    pub kind: RelationKind,
    pub schema: Deferred<RelationSchema>,
    pub origin: Origin,
}

impl Relation {
    pub fn new(kind: RelationKind, origin: Origin) -> Self {
        Self {
            kind,
            schema: Deferred::pending(),
            origin,
        }
    }
}
