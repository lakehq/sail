// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, CaseExpression, CastExpression,
    ColumnReference, DataType, DataTypeId, Deferred, Distinct, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, Filter, Generate, GroupingSetExpression, Join,
    JoinKind, MonotonicId, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, Repartition, SeededRandom, SelectItem, Sort, SparkPartitionId, SubqueryAlias,
    TypedValue, UnaryOperator, Value, WindowRelation, expression_is_safe_to_share,
    expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    RelationVisitor, WalkControl, combine_conjuncts, split_conjuncts, walk_relations_unique,
};

use crate::logical::rewrite_subqueries::exists::rewrite_exists_subquery;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, append_attrs_to_vec, append_passthrough_select_items,
    append_tail_schema_attrs, build_join_schema, collect_resolved_column_attrs,
    combine_optional_filters, convert_outer_refs_list, expr_uses_only_schema,
    expression_has_outer_ref, relation_contains_outer_ref, relation_schema_len,
    remap_subquery_relation, stage_input_file_metadata_in_exprs,
};
use crate::logical::rewrite_subqueries::in_subquery::{
    rewrite_in_subquery, unwrap_boolean_in_subquery_filter,
};
use crate::logical::rewrite_subqueries::scalar::rewrite_scalar_subqueries_in_expr;
use crate::logical::rewrite_subqueries::window::rebuild_window_wrapper_with_corr;

pub(crate) enum OuterFilterWrapper {
    Project(Project, RelationSchema, Origin),
    Aggregate(Aggregate, RelationSchema, Origin),
    SubqueryAlias(SubqueryAlias, RelationSchema, Origin),
    Distinct(Distinct, RelationSchema, Origin),
    NonCorrFilter(Filter, RelationSchema, Origin),
    JoinLeft(Join, RelationSchema, Origin),
    JoinRight(Join, RelationSchema, Origin),
    Window(WindowRelation, RelationSchema, Origin),
    Generate(Generate, RelationSchema, usize, Origin),
    Sort(Sort, RelationSchema, Origin),
    Repartition(Repartition, RelationSchema, Origin),
    MonotonicId(MonotonicId, RelationSchema, Origin),
    SparkPartitionId(SparkPartitionId, RelationSchema, Origin),
    SeededRandom(SeededRandom, RelationSchema, Origin),
    SharedCteRef(RelationSchema, Origin),
}

pub(crate) enum FoundCorrSite {
    Filter(Filter, RelationSchema, Origin),
    JoinCondition(Join, RelationSchema, Origin),
    JoinBoth(Join, RelationSchema, Origin),
}

pub(crate) type UnwrappedSubqueryFilter = (Vec<OuterFilterWrapper>, Option<FoundCorrSite>);

pub(crate) fn rewrite_filter_conjuncts(
    graph: &mut PlanGraph,
    mut current: RelationId,
    conjuncts: &[ExpressionId],
    mapped: &[Option<RelationId>],
    residuals: &mut Vec<ExpressionId>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let (staged_input, staged_conjuncts) =
        stage_input_file_metadata_in_exprs(graph, current, conjuncts, ctx.origin)?;
    current = staged_input;
    for conjunct in staged_conjuncts {
        current = rewrite_single_filter_conjunct(graph, current, conjunct, mapped, residuals, ctx)?;
    }
    Ok(current)
}

pub(crate) fn unwrap_subquery_to_filter(
    graph: &PlanGraph,
    subquery: RelationId,
    origin: Origin,
) -> PlanResult<UnwrappedSubqueryFilter> {
    let mut wrappers = Vec::new();
    let mut current = subquery;
    let mut visited = vec![false; graph.relations().len()];
    let mut found_site = None;
    let mut keep_going = true;
    while keep_going {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
            continue;
        }
        visited[idx] = true;
        let relation = graph.require_relation(current, origin)?.clone();
        match relation.schema {
            Deferred::Ready(relation_schema) => match relation.kind {
                RelationKind::Filter(filter) => {
                    if expression_has_outer_ref(graph, filter.predicate) {
                        found_site = Some(FoundCorrSite::Filter(
                            filter,
                            relation_schema,
                            relation.origin,
                        ));
                        keep_going = false;
                    } else {
                        current = filter.input;
                        wrappers.push(OuterFilterWrapper::NonCorrFilter(
                            filter,
                            relation_schema,
                            relation.origin,
                        ));
                    }
                }
                RelationKind::Project(proj) => {
                    current = proj.input;
                    wrappers.push(OuterFilterWrapper::Project(
                        proj,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Aggregate(agg) => {
                    current = agg.input;
                    wrappers.push(OuterFilterWrapper::Aggregate(
                        agg,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::SubqueryAlias(alias) => {
                    current = alias.input;
                    wrappers.push(OuterFilterWrapper::SubqueryAlias(
                        alias,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Distinct(distinct) => {
                    current = distinct.input;
                    wrappers.push(OuterFilterWrapper::Distinct(
                        distinct,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Window(win) => {
                    current = win.input;
                    wrappers.push(OuterFilterWrapper::Window(
                        win,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Generate(gen_node) => {
                    let orig_input_len = relation_schema_len(graph, gen_node.input);
                    current = gen_node.input;
                    wrappers.push(OuterFilterWrapper::Generate(
                        gen_node,
                        relation_schema,
                        orig_input_len,
                        relation.origin,
                    ));
                }
                RelationKind::Sort(sort) => {
                    current = sort.input;
                    wrappers.push(OuterFilterWrapper::Sort(
                        sort,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Repartition(rep) => {
                    current = rep.input;
                    wrappers.push(OuterFilterWrapper::Repartition(
                        rep,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::MonotonicId(mono) => {
                    current = mono.input;
                    wrappers.push(OuterFilterWrapper::MonotonicId(
                        mono,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::SparkPartitionId(sp) => {
                    current = sp.input;
                    wrappers.push(OuterFilterWrapper::SparkPartitionId(
                        sp,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::SeededRandom(sr) => {
                    current = sr.input;
                    wrappers.push(OuterFilterWrapper::SeededRandom(
                        sr,
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::SharedCteRef(cte) => {
                    current = cte.body;
                    wrappers.push(OuterFilterWrapper::SharedCteRef(
                        relation_schema,
                        relation.origin,
                    ));
                }
                RelationKind::Join(join) => match classify_unwrap_join_step(graph, &join) {
                    UnwrapJoinStep::Condition => {
                        found_site = Some(FoundCorrSite::JoinCondition(
                            join,
                            relation_schema,
                            relation.origin,
                        ));
                        keep_going = false;
                    }
                    UnwrapJoinStep::Left => {
                        current = join.left;
                        wrappers.push(OuterFilterWrapper::JoinLeft(
                            join,
                            relation_schema,
                            relation.origin,
                        ));
                    }
                    UnwrapJoinStep::Right => {
                        current = join.right;
                        wrappers.push(OuterFilterWrapper::JoinRight(
                            join,
                            relation_schema,
                            relation.origin,
                        ));
                    }
                    UnwrapJoinStep::Both => {
                        found_site = Some(FoundCorrSite::JoinBoth(
                            join,
                            relation_schema,
                            relation.origin,
                        ));
                        keep_going = false;
                    }
                    UnwrapJoinStep::None => {
                        keep_going = false;
                    }
                },
                _ => {
                    keep_going = false;
                }
            },
            Deferred::Pending(_) => {
                keep_going = false;
            }
        }
    }
    Ok((wrappers, found_site))
}

/// Strips all `OuterReference` predicates from a subquery relation across stacked filters,
/// joins with correlations on one or both sides, aggregates, windows, generators, and
/// projections, promoting correlated non-column inner equality keys (such as
/// `Cast(i.k, Long) == outer`) into materialized grouping/partitioning columns when an
/// `Aggregate` or `Window` sits above the correlated filter.
pub(crate) fn strip_outer_filter(
    graph: &mut PlanGraph,
    subquery: RelationId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let mut current = subquery;
    let mut combined_outer = None;
    let mut remaining_sites = count_correlated_sites(graph, current);
    while remaining_sites > 0 {
        let (next_relation, pass_outer) = strip_outer_filter_once(graph, current, ctx)?;
        match pass_outer {
            Some(pred) => {
                current = next_relation;
                combined_outer = combine_optional_filters(
                    graph,
                    combined_outer,
                    Some(pred),
                    ctx.boolean_type,
                    ctx.and_name,
                    ctx.origin,
                )?;
                let next_sites = count_correlated_sites(graph, current);
                if next_sites >= remaining_sites {
                    break;
                }
                remaining_sites = next_sites;
            }
            None => {
                return Ok((current, combined_outer));
            }
        }
    }
    Ok((current, combined_outer))
}

pub(crate) fn split_inner_outer_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
) -> (Vec<ExpressionId>, Vec<ExpressionId>) {
    let mut inner = Vec::new();
    let mut outer = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        if expression_has_outer_ref(graph, c) {
            outer.push(c);
        } else {
            inner.push(c);
        }
        i += 1;
    }
    (inner, outer)
}

pub(crate) fn rebuild_outer_filter_wrappers(
    graph: &mut PlanGraph,
    mut wrappers: Vec<OuterFilterWrapper>,
    mut rebuilt: RelationId,
    mut current_schema: RelationSchema,
    inner_corr_attrs: &[AttributeId],
) -> PlanResult<RelationId> {
    while let Some(wrapper) = wrappers.pop() {
        let (next_relation, next_schema) = match wrapper {
            OuterFilterWrapper::Aggregate(agg, agg_schema, wrapper_origin) => {
                rebuild_agg_wrapper_with_corr(
                    graph,
                    agg,
                    agg_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    wrapper_origin,
                )?
            }
            OuterFilterWrapper::Project(proj, proj_schema, wrapper_origin) => {
                rebuild_proj_wrapper_with_corr(
                    graph,
                    proj,
                    proj_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    wrapper_origin,
                )?
            }
            OuterFilterWrapper::SubqueryAlias(mut alias, _alias_schema, wrapper_origin) => {
                alias.input = rebuilt;
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SubqueryAlias(alias),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, current_schema)
            }
            OuterFilterWrapper::SharedCteRef(ref_schema, wrapper_origin) => {
                rebuild_shared_cte_wrapper_with_corr(
                    graph,
                    ref_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    wrapper_origin,
                )?
            }
            OuterFilterWrapper::Distinct(mut distinct, _dist_schema, wrapper_origin) => {
                distinct.input = rebuilt;
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Distinct(distinct),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, current_schema)
            }
            OuterFilterWrapper::NonCorrFilter(mut filter, _filter_schema, wrapper_origin) => {
                filter.input = rebuilt;
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(filter),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, current_schema)
            }
            OuterFilterWrapper::JoinLeft(mut join, _join_schema, wrapper_origin) => {
                join.left = rebuilt;
                let right_schema = graph
                    .require_relation_schema(join.right, wrapper_origin)?
                    .clone();
                let next_schema = build_join_schema(join.kind, &current_schema, &right_schema);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
            OuterFilterWrapper::JoinRight(mut join, _join_schema, wrapper_origin) => {
                join.right = rebuilt;
                let left_schema = graph
                    .require_relation_schema(join.left, wrapper_origin)?
                    .clone();
                let next_schema = build_join_schema(join.kind, &left_schema, &current_schema);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
            OuterFilterWrapper::Window(win, win_schema, wrapper_origin) => {
                rebuild_window_wrapper_with_corr(
                    graph,
                    win,
                    win_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    wrapper_origin,
                )?
            }
            OuterFilterWrapper::Generate(
                mut gen_node,
                gen_schema,
                orig_input_len,
                wrapper_origin,
            ) => {
                gen_node.input = rebuilt;
                let tail_count = gen_schema.attributes.len().saturating_sub(orig_input_len);
                let next_schema =
                    append_tail_schema_attrs(&current_schema, &gen_schema, tail_count);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(gen_node),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
            OuterFilterWrapper::Sort(mut sort, _sort_schema, wrapper_origin) => {
                sort.input = rebuilt;
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(sort),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, current_schema)
            }
            OuterFilterWrapper::Repartition(mut rep, _rep_schema, wrapper_origin) => {
                rep.input = rebuilt;
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(rep),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, current_schema)
            }
            OuterFilterWrapper::MonotonicId(mut mono, mono_schema, wrapper_origin) => {
                mono.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &mono_schema, 1);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::MonotonicId(mono),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
            OuterFilterWrapper::SparkPartitionId(mut sp, sp_schema, wrapper_origin) => {
                sp.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &sp_schema, 1);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SparkPartitionId(sp),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
            OuterFilterWrapper::SeededRandom(mut sr, sr_schema, wrapper_origin) => {
                sr.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &sr_schema, 1);
                let relation_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SeededRandom(sr),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: wrapper_origin,
                })?;
                (relation_id, next_schema)
            }
        };
        rebuilt = next_relation;
        current_schema = next_schema;
    }
    Ok(rebuilt)
}

pub(crate) fn rebuild_agg_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut agg: Aggregate,
    mut agg_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    agg.input = rebuilt;
    add_corr_attrs_to_agg(
        graph,
        &mut agg,
        &mut agg_schema,
        current_schema,
        inner_corr_attrs,
        wrapper_origin,
    )?;
    let relation_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(agg),
        schema: Deferred::Ready(agg_schema.clone()),
        origin: wrapper_origin,
    })?;
    Ok((relation_id, agg_schema))
}

pub(crate) fn agg_grouping_set_clone(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<GroupingSetExpression> {
    match graph.expression(id) {
        Some(e) => match &e.kind {
            ExpressionKind::GroupingSet(gs) => Some(gs.clone()),
            _ => None,
        },
        None => None,
    }
}

pub(crate) fn flatten_agg_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<(ExpressionId, bool)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < grouping.len() {
        let g = grouping[i];
        match agg_grouping_set_clone(graph, g) {
            Some(gs) => {
                append_agg_grouping_set_exprs(graph, &gs, &mut out);
            }
            None => {
                out.push((g, false));
            }
        }
        i += 1;
    }
    out
}

enum FilterConjunctKind {
    Exists {
        subquery: RelationId,
        negated: bool,
    },
    InSubquery {
        expression: ExpressionId,
        subquery: RelationId,
        negated: bool,
    },
    Other,
}

fn rewrite_single_filter_conjunct(
    graph: &mut PlanGraph,
    current: RelationId,
    conjunct: ExpressionId,
    mapped: &[Option<RelationId>],
    residuals: &mut Vec<ExpressionId>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    if let Some((expression, subquery, negated)) =
        unwrap_boolean_in_subquery_filter(graph, conjunct)
    {
        let (current, expression) =
            rewrite_scalar_subqueries_in_expr(graph, current, expression, mapped, ctx)?;
        let subquery = remap_subquery_relation(mapped, subquery);
        return rewrite_in_subquery(graph, current, expression, subquery, negated, ctx);
    }
    let expr = graph.require_expression(conjunct, ctx.origin)?;
    match classify_filter_conjunct(graph, &expr.kind, ctx.origin)? {
        FilterConjunctKind::Exists { subquery, negated } => {
            let subquery = remap_subquery_relation(mapped, subquery);
            rewrite_exists_subquery(graph, current, subquery, negated, ctx)
        }
        FilterConjunctKind::InSubquery {
            expression,
            subquery,
            negated,
        } => {
            let (current, expression) =
                rewrite_scalar_subqueries_in_expr(graph, current, expression, mapped, ctx)?;
            let subquery = remap_subquery_relation(mapped, subquery);
            rewrite_in_subquery(graph, current, expression, subquery, negated, ctx)
        }
        FilterConjunctKind::Other => {
            let (next_input, rewritten_expr) =
                rewrite_scalar_subqueries_in_expr(graph, current, conjunct, mapped, ctx)?;
            residuals.push(rewritten_expr);
            Ok(next_input)
        }
    }
}

fn classify_negated_filter_conjunct(kind: &ExpressionKind) -> FilterConjunctKind {
    match kind {
        ExpressionKind::Exists { subquery, negated } => FilterConjunctKind::Exists {
            subquery: *subquery,
            negated: !*negated,
        },
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => FilterConjunctKind::InSubquery {
            expression: *expression,
            subquery: *subquery,
            negated: !*negated,
        },
        _ => FilterConjunctKind::Other,
    }
}

fn classify_filter_conjunct(
    graph: &PlanGraph,
    kind: &ExpressionKind,
    origin: Origin,
) -> PlanResult<FilterConjunctKind> {
    match kind {
        ExpressionKind::Exists { subquery, negated } => Ok(FilterConjunctKind::Exists {
            subquery: *subquery,
            negated: *negated,
        }),
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => Ok(FilterConjunctKind::InSubquery {
            expression: *expression,
            subquery: *subquery,
            negated: *negated,
        }),
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: inner_id,
        } => {
            let inner = graph.require_expression(*inner_id, origin)?;
            Ok(classify_negated_filter_conjunct(&inner.kind))
        }
        _ => Ok(FilterConjunctKind::Other),
    }
}

enum JoinUnwrapDir {
    Left,
    Right,
    Both,
    None,
}

enum UnwrapJoinStep {
    Condition,
    Left,
    Right,
    Both,
    None,
}

fn classify_join_for_unwrap(graph: &PlanGraph, join: &Join) -> JoinUnwrapDir {
    let left_corr = relation_contains_outer_ref(graph, join.left);
    let right_corr = relation_contains_outer_ref(graph, join.right);
    match join.kind {
        JoinKind::Inner | JoinKind::Cross => {
            if left_corr && right_corr {
                JoinUnwrapDir::Both
            } else if left_corr {
                JoinUnwrapDir::Left
            } else if right_corr {
                JoinUnwrapDir::Right
            } else {
                JoinUnwrapDir::None
            }
        }
        JoinKind::LeftOuter | JoinKind::LeftSemi | JoinKind::LeftAnti => {
            if left_corr && !right_corr {
                JoinUnwrapDir::Left
            } else {
                JoinUnwrapDir::None
            }
        }
        JoinKind::RightOuter => {
            if right_corr && !left_corr {
                JoinUnwrapDir::Right
            } else {
                JoinUnwrapDir::None
            }
        }
        _ => JoinUnwrapDir::None,
    }
}

fn classify_unwrap_join_step(graph: &PlanGraph, join: &Join) -> UnwrapJoinStep {
    if join_condition_has_outer_ref(graph, join) {
        match join.kind {
            JoinKind::Inner | JoinKind::Cross => return UnwrapJoinStep::Condition,
            _ => {}
        }
    }
    match classify_join_for_unwrap(graph, join) {
        JoinUnwrapDir::Left => UnwrapJoinStep::Left,
        JoinUnwrapDir::Right => UnwrapJoinStep::Right,
        JoinUnwrapDir::Both => UnwrapJoinStep::Both,
        JoinUnwrapDir::None => UnwrapJoinStep::None,
    }
}

fn join_condition_has_outer_ref(graph: &PlanGraph, join: &Join) -> bool {
    match &join.condition {
        Deferred::Ready(cond) => match cond.filter {
            Some(f) => expression_has_outer_ref(graph, f),
            None => false,
        },
        Deferred::Pending(_) => false,
    }
}

struct CorrelatedSiteCounter {
    sites: usize,
}

impl RelationVisitor for CorrelatedSiteCounter {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        relation: &Relation,
    ) -> PlanResult<WalkControl> {
        let mut exprs = Vec::new();
        relation.kind.push_root_expressions(&mut exprs);
        let mut i = 0usize;
        while i < exprs.len() {
            if expression_has_outer_ref(graph, exprs[i]) {
                self.sites += 1;
            }
            i += 1;
        }
        Ok(WalkControl::Continue)
    }
}

fn count_correlated_sites(graph: &PlanGraph, root: RelationId) -> usize {
    let mut counter = CorrelatedSiteCounter { sites: 0 };
    let _ = walk_relations_unique(graph, &[root], &mut counter);
    counter.sites
}

fn strip_outer_filter_leaf(
    graph: &mut PlanGraph,
    subquery: RelationId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let mut current = subquery;
    let mut combined_outer = None;
    let mut remaining_sites = count_correlated_sites(graph, current);
    while remaining_sites > 0 {
        let (next_relation, outer_opt) = strip_outer_filter_single_site(graph, current, true, ctx)?;
        match outer_opt {
            Some(pred) => {
                current = next_relation;
                combined_outer = combine_optional_filters(
                    graph,
                    combined_outer,
                    Some(pred),
                    ctx.boolean_type,
                    ctx.and_name,
                    ctx.origin,
                )?;
                let next_sites = count_correlated_sites(graph, current);
                if next_sites >= remaining_sites {
                    break;
                }
                remaining_sites = next_sites;
            }
            None => {
                return Ok((current, combined_outer));
            }
        }
    }
    Ok((current, combined_outer))
}

fn strip_found_join_cond_site(
    graph: &mut PlanGraph,
    subquery: RelationId,
    wrappers: Vec<OuterFilterWrapper>,
    mut join: Join,
    join_schema: RelationSchema,
    join_origin: Origin,
    preserve_outer: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let Deferred::Ready(mut cond) = join.condition else {
        return Ok((subquery, None));
    };
    let Some(pred) = cond.filter else {
        return Ok((subquery, None));
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let (inner, outer) = split_inner_outer_conjuncts(graph, conjuncts.as_slice());
    if outer.is_empty() {
        return Ok((subquery, None));
    }
    cond.filter = combine_conjuncts(
        graph,
        inner.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        ctx.origin,
    )?;
    join.condition = Deferred::Ready(cond);
    let inner_join = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(join),
        schema: Deferred::Ready(join_schema.clone()),
        origin: join_origin,
    })?;
    rebuild_from_outer_conjuncts(
        graph,
        wrappers,
        inner_join,
        join_schema,
        outer.as_slice(),
        preserve_outer,
        ctx,
    )
}

fn strip_outer_filter_single_site(
    graph: &mut PlanGraph,
    subquery: RelationId,
    preserve_outer: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, ctx.origin)?;
    let Some(site) = found_site else {
        return Ok((subquery, None));
    };
    match site {
        FoundCorrSite::Filter(filter, filter_schema, filter_origin) => strip_found_filter_site(
            graph,
            wrappers,
            filter,
            filter_schema,
            filter_origin,
            preserve_outer,
            ctx,
        ),
        FoundCorrSite::JoinCondition(join, join_schema, join_origin) => strip_found_join_cond_site(
            graph,
            subquery,
            wrappers,
            join,
            join_schema,
            join_origin,
            preserve_outer,
            ctx,
        ),
        FoundCorrSite::JoinBoth(_, _, _) => Ok((subquery, None)),
    }
}

fn strip_outer_filter_once(
    graph: &mut PlanGraph,
    subquery: RelationId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, ctx.origin)?;
    let Some(site) = found_site else {
        return Ok((subquery, None));
    };
    match site {
        FoundCorrSite::Filter(filter, filter_schema, filter_origin) => strip_found_filter_site(
            graph,
            wrappers,
            filter,
            filter_schema,
            filter_origin,
            false,
            ctx,
        ),
        FoundCorrSite::JoinCondition(join, join_schema, join_origin) => strip_found_join_cond_site(
            graph,
            subquery,
            wrappers,
            join,
            join_schema,
            join_origin,
            false,
            ctx,
        ),
        FoundCorrSite::JoinBoth(mut join, _join_schema, join_origin) => {
            let (clean_left, left_outer) = strip_outer_filter_leaf(graph, join.left, ctx)?;
            let (clean_right, right_outer) = strip_outer_filter_leaf(graph, join.right, ctx)?;
            join.left = clean_left;
            join.right = clean_right;
            let left_schema = graph
                .require_relation_schema(clean_left, join_origin)?
                .clone();
            let right_schema = graph
                .require_relation_schema(clean_right, join_origin)?
                .clone();
            let next_join_schema = build_join_schema(join.kind, &left_schema, &right_schema);
            let inner_join = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(join),
                schema: Deferred::Ready(next_join_schema.clone()),
                origin: join_origin,
            })?;
            let combined_outer = combine_optional_filters(
                graph,
                left_outer,
                right_outer,
                ctx.boolean_type,
                ctx.and_name,
                ctx.origin,
            )?;
            let Some(outer_pred) = combined_outer else {
                return Ok((subquery, None));
            };
            let outer_conjuncts = split_conjuncts(graph, outer_pred)?;
            rebuild_from_outer_conjuncts(
                graph,
                wrappers,
                inner_join,
                next_join_schema,
                outer_conjuncts.as_slice(),
                false,
                ctx,
            )
        }
    }
}

fn strip_found_filter_site(
    graph: &mut PlanGraph,
    wrappers: Vec<OuterFilterWrapper>,
    filter: Filter,
    filter_schema: RelationSchema,
    filter_origin: Origin,
    preserve_outer: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let conjuncts = split_conjuncts(graph, filter.predicate)?;
    let (inner, outer) = split_inner_outer_conjuncts(graph, conjuncts.as_slice());
    if outer.is_empty() {
        return Ok((filter.input, None));
    }
    let inner_pred = combine_conjuncts(
        graph,
        inner.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        ctx.origin,
    )?;
    let base_relation = match inner_pred {
        Some(pred) => graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: filter.input,
                predicate: pred,
            }),
            schema: Deferred::Ready(filter_schema.clone()),
            origin: filter_origin,
        })?,
        None => filter.input,
    };
    rebuild_from_outer_conjuncts(
        graph,
        wrappers,
        base_relation,
        filter_schema,
        outer.as_slice(),
        preserve_outer,
        ctx,
    )
}

fn wrappers_have_agg_or_window(wrappers: &[OuterFilterWrapper]) -> bool {
    let mut i = 0usize;
    while i < wrappers.len() {
        if matches!(
            wrappers[i],
            OuterFilterWrapper::Aggregate(_, _, _) | OuterFilterWrapper::Window(_, _, _)
        ) {
            return true;
        }
        i += 1;
    }
    false
}

/// Checks if a correlated equality conjunct compares a non-column inner expression (such as
/// `Cast(i.k, Long)`) against an outer-only expression. If so, returns `(inner_expr, outer_expr,
/// operator, inner_on_left)`.
fn match_complex_inner_corr_eq(
    graph: &PlanGraph,
    conjunct: ExpressionId,
) -> Option<(ExpressionId, ExpressionId, BinaryOperator, bool)> {
    let expr = graph.expression(conjunct)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    if !matches!(
        operator,
        BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom
    ) {
        return None;
    }
    let left_has_outer = expression_has_outer_ref(graph, left);
    let right_has_outer = expression_has_outer_ref(graph, right);
    if !left_has_outer && right_has_outer && !is_bare_resolved_column(graph, left) {
        Some((left, right, operator, true))
    } else if left_has_outer && !right_has_outer && !is_bare_resolved_column(graph, right) {
        Some((right, left, operator, false))
    } else {
        None
    }
}

fn is_bare_resolved_column(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(e) => matches!(e.kind, ExpressionKind::Column(ColumnReference::Resolved(_))),
        None => false,
    }
}

fn is_utf8_cast_target(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn float_zero_literal_value(data_type: &DataType) -> Option<Value> {
    match data_type {
        DataType::Float32 => Some(Value::Float32Bits(0)),
        DataType::Float64 => Some(Value::Float64Bits(0)),
        _ => None,
    }
}

fn normalize_float_to_string_cast_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let ExpressionKind::Cast(cast) = expr.kind else {
        return Ok(expr_id);
    };
    let Some(target_dt) = graph.data_type(cast.target_type) else {
        return Ok(expr_id);
    };
    if !is_utf8_cast_target(target_dt) {
        return Ok(expr_id);
    }
    let Some(src_field) = graph.expression_field(cast.expression).cloned() else {
        return Ok(expr_id);
    };
    let Some(src_dt) = graph.data_type(src_field.data_type) else {
        return Ok(expr_id);
    };
    let Some(zero_val) = float_zero_literal_value(src_dt) else {
        return Ok(expr_id);
    };
    let zero_sym = graph.intern_symbol("__sail_zero")?;
    let zero_val_id = graph.add_value(zero_val)?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: src_field.data_type,
            value: Some(zero_val_id),
        }),
        field: Deferred::Ready(Field::new(zero_sym, src_field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let is_zero = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: cast.expression,
            right: zero_lit,
        },
        field: Deferred::Ready(Field::new(zero_sym, boolean_type, src_field.nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let normalized = graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(is_zero, zero_lit)],
            else_expression: Some(cast.expression),
        }),
        field: Deferred::Ready(src_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: normalized,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })
}

fn materialize_complex_corr_keys(
    graph: &mut PlanGraph,
    mut base_relation: RelationId,
    mut base_schema: RelationSchema,
    outer_conjuncts: &[ExpressionId],
    windowed: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Vec<ExpressionId>)> {
    let mut extra_exprs = Vec::new();
    let mut rewritten_conjuncts = Vec::with_capacity(outer_conjuncts.len());
    let mut i = 0usize;
    while i < outer_conjuncts.len() {
        let c = outer_conjuncts[i];
        if let Some((inner_expr, outer_expr, operator, inner_on_left)) =
            match_complex_inner_corr_eq(graph, c)
            && !is_injective_cast_on_bare_column(graph, inner_expr)
            && expr_uses_only_schema(graph, inner_expr, &base_schema)
            && let Some(inner_field) = graph.expression_field(inner_expr).cloned()
            && let Some(orig_expr) = graph.expression(c).cloned()
        {
            let materialized_expr =
                normalize_float_to_string_cast_expr(graph, inner_expr, boolean_type, origin)?;
            let attr_id = graph.allocate_attribute_id()?;
            let key_name = graph.intern_symbol("__sail_correlation_key")?;
            let key_field = Field {
                name: key_name,
                data_type: inner_field.data_type,
                nullable: inner_field.nullable,
                metadata: inner_field.metadata,
            };
            let key_attr = Attribute {
                id: attr_id,
                field: key_field.clone(),
            };
            extra_exprs.push((materialized_expr, key_attr));
            let key_col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: Deferred::Ready(key_field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            let (materialized_left, materialized_right) = if inner_on_left {
                (key_col, outer_expr)
            } else {
                (outer_expr, key_col)
            };
            let materialized_eq = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator,
                    left: materialized_left,
                    right: materialized_right,
                },
                field: orig_expr.field,
                properties: orig_expr.properties,
                origin: orig_expr.origin,
            })?;
            rewritten_conjuncts.push(materialized_eq);
        } else if windowed
            && let Some((inner_expr, outer_expr, operator, inner_on_left)) =
                match_bare_float_corr_eq(graph, c)
            && expr_uses_only_schema(graph, inner_expr, &base_schema)
            && let Some(inner_field) = graph.expression_field(inner_expr).cloned()
            && let Some(orig_expr) = graph.expression(c).cloned()
        {
            let norm_inner =
                canonicalize_float_nan_and_zero_expr(graph, inner_expr, boolean_type, origin)?;
            let norm_outer =
                canonicalize_float_nan_and_zero_expr(graph, outer_expr, boolean_type, origin)?;
            let attr_id = graph.allocate_attribute_id()?;
            let key_name = graph.intern_symbol("__sail_correlation_key")?;
            let key_field = Field {
                name: key_name,
                data_type: inner_field.data_type,
                nullable: inner_field.nullable,
                metadata: inner_field.metadata,
            };
            let key_attr = Attribute {
                id: attr_id,
                field: key_field.clone(),
            };
            extra_exprs.push((norm_inner, key_attr));
            let key_col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: Deferred::Ready(key_field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            let (new_left, new_right) = if inner_on_left {
                (key_col, norm_outer)
            } else {
                (norm_outer, key_col)
            };
            let new_eq = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator,
                    left: new_left,
                    right: new_right,
                },
                field: orig_expr.field,
                properties: orig_expr.properties,
                origin: orig_expr.origin,
            })?;
            rewritten_conjuncts.push(new_eq);
        } else {
            rewritten_conjuncts.push(c);
        }
        i += 1;
    }
    if !extra_exprs.is_empty() {
        let mut items = Vec::with_capacity(base_schema.attributes.len() + extra_exprs.len());
        let mut attrs = Vec::with_capacity(base_schema.attributes.len() + extra_exprs.len());
        append_passthrough_select_items(
            graph,
            base_schema.attributes.as_slice(),
            origin,
            &mut items,
            &mut attrs,
        )?;
        let mut k = 0usize;
        while k < extra_exprs.len() {
            let (expr_id, attr) = &extra_exprs[k];
            items.push(SelectItem::Expression {
                expression: *expr_id,
                alias: Some(attr.field.name),
                metadata: None,
            });
            attrs.push(attr.clone());
            k += 1;
        }
        base_schema = RelationSchema::new(attrs);
        base_relation = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: base_relation,
                items,
            }),
            schema: Deferred::Ready(base_schema.clone()),
            origin,
        })?;
    }
    Ok((base_relation, base_schema, rewritten_conjuncts))
}

fn can_defer_corr_materialization_across(wrapper: &OuterFilterWrapper) -> bool {
    match wrapper {
        OuterFilterWrapper::SubqueryAlias(_, _, _)
        | OuterFilterWrapper::SharedCteRef(_, _)
        | OuterFilterWrapper::NonCorrFilter(_, _, _)
        | OuterFilterWrapper::Project(_, _, _)
        | OuterFilterWrapper::Generate(_, _, _, _) => true,
        OuterFilterWrapper::JoinLeft(join, _, _) => matches!(
            join.kind,
            JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi | JoinKind::LeftAnti
        ),
        OuterFilterWrapper::JoinRight(join, _, _) => {
            matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
        }
        _ => false,
    }
}

fn split_wrappers_before_first_agg_or_window(
    wrappers: Vec<OuterFilterWrapper>,
) -> (Vec<OuterFilterWrapper>, Vec<OuterFilterWrapper>) {
    let mut cut = wrappers.len();
    while cut > 0 && can_defer_corr_materialization_across(&wrappers[cut - 1]) {
        cut -= 1;
    }
    let mut above = Vec::with_capacity(cut);
    let mut below = Vec::with_capacity(wrappers.len() - cut);
    for (idx, w) in wrappers.into_iter().enumerate() {
        if idx < cut {
            above.push(w);
        } else {
            below.push(w);
        }
    }
    (above, below)
}

fn rebuild_from_outer_conjuncts(
    graph: &mut PlanGraph,
    wrappers: Vec<OuterFilterWrapper>,
    base_relation: RelationId,
    base_schema: RelationSchema,
    outer: &[ExpressionId],
    preserve_outer: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    if !wrappers_have_agg_or_window(wrappers.as_slice()) {
        let inner_corr_attrs = collect_resolved_column_attrs(graph, outer);
        let final_outer = if preserve_outer {
            outer.to_vec()
        } else {
            convert_outer_refs_list(graph, outer)?
        };
        let outer_pred = combine_conjuncts(
            graph,
            final_outer.as_slice(),
            ctx.boolean_type,
            ctx.and_name,
            ctx.origin,
        )?;
        let rebuilt = rebuild_outer_filter_wrappers(
            graph,
            wrappers,
            base_relation,
            base_schema,
            inner_corr_attrs.as_slice(),
        )?;
        return Ok((rebuilt, outer_pred));
    }
    let (above_wrappers, below_wrappers) = split_wrappers_before_first_agg_or_window(wrappers);
    let (mid_relation, mid_schema) = if below_wrappers.is_empty() {
        (base_relation, base_schema)
    } else {
        let raw_attrs = collect_resolved_column_attrs(graph, outer);
        let mid_relation = rebuild_outer_filter_wrappers(
            graph,
            below_wrappers,
            base_relation,
            base_schema,
            raw_attrs.as_slice(),
        )?;
        let mid_schema = graph
            .require_relation_schema(mid_relation, ctx.origin)?
            .clone();
        (mid_relation, mid_schema)
    };
    let windowed = wrappers_have_window(above_wrappers.as_slice());
    let (mat_relation, mat_schema, effective_outer) = materialize_complex_corr_keys(
        graph,
        mid_relation,
        mid_schema,
        outer,
        windowed,
        ctx.boolean_type,
        ctx.origin,
    )?;
    let inner_corr_attrs = collect_resolved_column_attrs(graph, effective_outer.as_slice());
    let final_outer = if preserve_outer {
        effective_outer
    } else {
        convert_outer_refs_list(graph, effective_outer.as_slice())?
    };
    let outer_pred = combine_conjuncts(
        graph,
        final_outer.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        ctx.origin,
    )?;
    let rebuilt = rebuild_outer_filter_wrappers(
        graph,
        above_wrappers,
        mat_relation,
        mat_schema,
        inner_corr_attrs.as_slice(),
    )?;
    Ok((rebuilt, outer_pred))
}

fn agg_grouping_contains_expr(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
) -> bool {
    if !expression_is_safe_to_share(graph, target) {
        return false;
    }
    let mut i = 0usize;
    while i < existing.len() {
        if expression_is_safe_to_share(graph, existing[i].0)
            && expressions_equal_bound(graph, existing[i].0, target)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn append_agg_grouping_set_exprs(
    graph: &PlanGraph,
    gs: &GroupingSetExpression,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    match gs {
        GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
            let mut j = 0usize;
            while j < items.len() {
                out.push((items[j], true));
                j += 1;
            }
        }
        GroupingSetExpression::GroupingSets(sets) => {
            let mut s = 0usize;
            while s < sets.len() {
                let set = sets[s].as_slice();
                let mut j = 0usize;
                while j < set.len() {
                    let candidate = set[j];
                    if !agg_grouping_contains_expr(graph, out.as_slice(), candidate) {
                        out.push((candidate, true));
                    }
                    j += 1;
                }
                s += 1;
            }
        }
    }
}

fn collect_missing_corr_attrs(
    agg_schema: &RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
) -> Vec<Attribute> {
    let mut to_add = Vec::new();
    let mut i = 0usize;
    while i < inner_corr_attrs.len() {
        let attr_id = inner_corr_attrs[i];
        if agg_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            to_add.push(src_attr);
        }
        i += 1;
    }
    to_add
}

fn build_existing_grouping_prefix_attrs(
    graph: &mut PlanGraph,
    existing_flat: &[(ExpressionId, bool)],
) -> PlanResult<Vec<Attribute>> {
    let mut prefix_attrs = Vec::with_capacity(existing_flat.len());
    let mut i = 0usize;
    while i < existing_flat.len() {
        let (expr_id, force_nullable) = existing_flat[i];
        let field = match graph.expression_field(expr_id).cloned() {
            Some(mut f) => {
                if force_nullable {
                    f.nullable = true;
                }
                f
            }
            None => {
                let sym = graph.intern_symbol("__grouping_key")?;
                let dt = graph.add_data_type(DataType::Null)?;
                Field::new(sym, dt, true)
            }
        };
        let fresh_id = graph.allocate_attribute_id()?;
        prefix_attrs.push(Attribute {
            id: fresh_id,
            field,
        });
        i += 1;
    }
    Ok(prefix_attrs)
}

fn prepend_corr_attrs_into_agg(
    graph: &mut PlanGraph,
    agg: &mut Aggregate,
    agg_schema: &mut RelationSchema,
    to_add: &[Attribute],
    wrapper_origin: Origin,
) -> PlanResult<()> {
    // Prepend correlated grouping keys at slot 0 so their grouping-set mask bit is always 0
    // in the most significant position, preserving 0-arg `grouping_id()` bit values and keeping
    // `agg_schema.attributes` aligned with `flatten_agg_grouping`.
    // When `agg.grouping` has a `GroupingSet` and a correlated column also appears inside the
    // grouping sets, copy it to a fresh private attribute below the aggregate so prepending it
    // does not merge with the user grouping column and corrupt `grouping_id()` on sets that
    // omit that column.
    let has_gs = has_grouping_set_expr(graph, agg.grouping.as_slice());
    let mut idx = to_add.len();
    while idx > 0 {
        idx -= 1;
        let src_attr = to_add[idx].clone();
        let group_attr_id = if has_gs
            && grouping_exprs_reference_attr(graph, agg.grouping.as_slice(), src_attr.id)
        {
            let (proj_input, priv_id) =
                append_private_corr_key_to_agg_input(graph, agg.input, &src_attr, wrapper_origin)?;
            agg.input = proj_input;
            priv_id
        } else {
            src_attr.id
        };
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(group_attr_id)),
            field: Deferred::Ready(src_attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: wrapper_origin,
        })?;
        agg.grouping.insert(0, col_expr);
        agg_schema.attributes.insert(0, src_attr);
    }
    Ok(())
}

fn add_corr_attrs_to_agg(
    graph: &mut PlanGraph,
    agg: &mut Aggregate,
    agg_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<()> {
    let to_add = collect_missing_corr_attrs(agg_schema, current_schema, inner_corr_attrs);
    if !to_add.is_empty() {
        if !agg.with_grouping_expressions {
            let existing_flat = flatten_agg_grouping(graph, agg.grouping.as_slice());
            let mut prefix_attrs =
                build_existing_grouping_prefix_attrs(graph, existing_flat.as_slice())?;
            append_attrs_to_vec(&mut prefix_attrs, agg_schema.attributes.as_slice());
            agg_schema.attributes = prefix_attrs;
            agg.with_grouping_expressions = true;
        }
        prepend_corr_attrs_into_agg(graph, agg, agg_schema, to_add.as_slice(), wrapper_origin)?;
    }
    Ok(())
}

fn rebuild_proj_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut proj: Project,
    mut proj_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    proj.input = rebuilt;
    add_corr_attrs_to_proj(
        graph,
        &mut proj,
        &mut proj_schema,
        current_schema,
        inner_corr_attrs,
        wrapper_origin,
    )?;
    let relation_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(proj),
        schema: Deferred::Ready(proj_schema.clone()),
        origin: wrapper_origin,
    })?;
    Ok((relation_id, proj_schema))
}

fn add_corr_attrs_to_proj(
    graph: &mut PlanGraph,
    proj: &mut Project,
    proj_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<()> {
    for &attr_id in inner_corr_attrs {
        if proj_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: wrapper_origin,
            })?;
            proj.items.push(SelectItem::Expression {
                expression: col_expr,
                alias: Some(src_attr.field.name),
                metadata: None,
            });
            proj_schema.attributes.push(src_attr);
        }
    }
    Ok(())
}

fn grouping_exprs_reference_attr(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    target: AttributeId,
) -> bool {
    let refs = collect_resolved_column_attrs(graph, grouping);
    let mut i = 0usize;
    while i < refs.len() {
        if refs[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn append_private_corr_key_to_agg_input(
    graph: &mut PlanGraph,
    agg_input: RelationId,
    src_attr: &Attribute,
    origin: Origin,
) -> PlanResult<(RelationId, AttributeId)> {
    let input_schema = graph.require_relation_schema(agg_input, origin)?.clone();
    let mut proj_items = Vec::with_capacity(input_schema.attributes.len() + 1);
    let mut out_attrs = Vec::with_capacity(input_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        input_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let priv_sym = graph.intern_symbol("__sail_corr_gs_key")?;
    let mut priv_field = src_attr.field.clone();
    priv_field.name = priv_sym;
    let priv_id = graph.allocate_attribute_id()?;
    let src_col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
        field: Deferred::Ready(src_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    proj_items.push(SelectItem::Expression {
        expression: src_col_expr,
        alias: Some(priv_sym),
        metadata: Some(priv_field.metadata.clone()),
    });
    out_attrs.push(Attribute {
        id: priv_id,
        field: priv_field,
    });
    let proj_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: agg_input,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema {
            attributes: out_attrs,
            metadata: input_schema.metadata,
        }),
        origin,
    })?;
    Ok((proj_rel, priv_id))
}

fn build_shared_cte_remap_items(
    graph: &mut PlanGraph,
    ref_attrs: &[Attribute],
    current_attrs: &[Attribute],
    w_origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let ref_len = ref_attrs.len();
    let mut items = Vec::with_capacity(ref_len);
    let mut out_attrs = Vec::with_capacity(ref_len);
    let mut i = 0usize;
    while i < ref_len {
        let src_attr = &current_attrs[i];
        let dst_attr = ref_attrs[i].clone();
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
            field: Deferred::Ready(src_attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: w_origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(dst_attr.field.name),
            metadata: Some(dst_attr.field.metadata.clone()),
        });
        out_attrs.push(dst_attr);
        i += 1;
    }
    Ok((items, out_attrs))
}

fn rebuild_shared_cte_wrapper_with_corr(
    graph: &mut PlanGraph,
    ref_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    let ref_len = ref_schema.attributes.len();
    if current_schema.attributes.len() < ref_len {
        return Err(PlanError::ConstraintViolation { origin: w_origin });
    }
    let (items, out_attrs) = build_shared_cte_remap_items(
        graph,
        ref_schema.attributes.as_slice(),
        current_schema.attributes.as_slice(),
        w_origin,
    )?;
    let mut proj = Project {
        input: rebuilt,
        items,
    };
    let mut proj_schema = RelationSchema {
        attributes: out_attrs,
        metadata: ref_schema.metadata,
    };
    add_corr_attrs_to_proj(
        graph,
        &mut proj,
        &mut proj_schema,
        current_schema,
        inner_corr_attrs,
        w_origin,
    )?;
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(proj),
        schema: Deferred::Ready(proj_schema.clone()),
        origin: w_origin,
    })?;
    Ok((rel_id, proj_schema))
}

fn is_injective_cast_on_bare_column(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::Cast(cast) = &expr.kind else {
        return false;
    };
    if cast.is_try || !is_bare_resolved_column(graph, cast.expression) {
        return false;
    }
    let Some(src_field) = graph.expression_field(cast.expression) else {
        return false;
    };
    let Some(src_dt) = graph.data_type(src_field.data_type) else {
        return false;
    };
    let Some(dst_dt) = graph.data_type(cast.target_type) else {
        return false;
    };
    is_injective_cast_types(src_dt, dst_dt)
}

fn is_injective_cast_types(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    match to {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => matches!(
            from,
            DataType::Null
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Decimal128 { .. }
                | DataType::Decimal256 { .. }
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32 { .. }
                | DataType::Timestamp { .. }
                | DataType::Interval { .. }
        ),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            matches!(from, DataType::Null | DataType::Boolean)
        }
        _ => matches!(from, DataType::Null),
    }
}

fn match_bare_float_corr_eq(
    graph: &PlanGraph,
    conjunct: ExpressionId,
) -> Option<(ExpressionId, ExpressionId, BinaryOperator, bool)> {
    let expr = graph.expression(conjunct)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    if !matches!(
        operator,
        BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom
    ) {
        return None;
    }
    let left_has_outer = expression_has_outer_ref(graph, left);
    let right_has_outer = expression_has_outer_ref(graph, right);
    let (inner, outer, inner_on_left) =
        if !left_has_outer && right_has_outer && is_bare_resolved_column(graph, left) {
            (left, right, true)
        } else if left_has_outer && !right_has_outer && is_bare_resolved_column(graph, right) {
            (right, left, false)
        } else {
            return None;
        };
    let inner_field = graph.expression_field(inner)?;
    let outer_field = graph.expression_field(outer)?;
    if inner_field.data_type.0 != outer_field.data_type.0 {
        return None;
    }
    let dt = graph.data_type(inner_field.data_type)?;
    if matches!(dt, DataType::Float32 | DataType::Float64) {
        Some((inner, outer, operator, inner_on_left))
    } else {
        None
    }
}

fn canonicalize_float_nan_and_zero_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let Some(field) = expr.field.as_ready().cloned() else {
        return Ok(expr_id);
    };
    let Some(dt) = graph.data_type(field.data_type).cloned() else {
        return Ok(expr_id);
    };
    let (nan_val, zero_val, neg_inf_val, pos_inf_val) = match dt {
        DataType::Float32 => (
            Value::Float32Bits(0x7fc0_0000),
            Value::Float32Bits(0),
            Value::Float32Bits(0xff80_0000),
            Value::Float32Bits(0x7f80_0000),
        ),
        DataType::Float64 => (
            Value::Float64Bits(0x7ff8_0000_0000_0000),
            Value::Float64Bits(0),
            Value::Float64Bits(0xfff0_0000_0000_0000),
            Value::Float64Bits(0x7ff0_0000_0000_0000),
        ),
        _ => return Ok(expr_id),
    };
    let sym = graph.intern_symbol("__sail_norm_float")?;
    let nan_val_id = graph.add_value(nan_val)?;
    let nan_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: Some(nan_val_id),
        }),
        field: Deferred::Ready(Field::new(sym, field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let zero_val_id = graph.add_value(zero_val)?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: Some(zero_val_id),
        }),
        field: Deferred::Ready(Field::new(sym, field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let neg_inf_val_id = graph.add_value(neg_inf_val)?;
    let neg_inf_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: Some(neg_inf_val_id),
        }),
        field: Deferred::Ready(Field::new(sym, field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let pos_inf_val_id = graph.add_value(pos_inf_val)?;
    let pos_inf_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: Some(pos_inf_val_id),
        }),
        field: Deferred::Ready(Field::new(sym, field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let is_neg_nan = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::LessThan,
            left: expr_id,
            right: neg_inf_lit,
        },
        field: Deferred::Ready(Field::new(sym, boolean_type, field.nullable)),
        properties: expr.properties,
        origin,
    })?;
    let is_pos_nan = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: expr_id,
            right: pos_inf_lit,
        },
        field: Deferred::Ready(Field::new(sym, boolean_type, field.nullable)),
        properties: expr.properties,
        origin,
    })?;
    let is_zero = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: expr_id,
            right: zero_lit,
        },
        field: Deferred::Ready(Field::new(sym, boolean_type, field.nullable)),
        properties: expr.properties,
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![
                (is_neg_nan, nan_lit),
                (is_pos_nan, nan_lit),
                (is_zero, zero_lit),
            ],
            else_expression: Some(expr_id),
        }),
        field: Deferred::Ready(field),
        properties: expr.properties,
        origin,
    })
}

fn wrappers_have_window(wrappers: &[OuterFilterWrapper]) -> bool {
    let mut i = 0usize;
    while i < wrappers.len() {
        if matches!(wrappers[i], OuterFilterWrapper::Window(_, _, _)) {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn has_grouping_set_expr(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut g = 0usize;
    while g < exprs.len() {
        if let Some(expr) = graph.expression(exprs[g])
            && matches!(expr.kind, ExpressionKind::GroupingSet(_))
        {
            found = true;
        }
        g += 1;
    }
    found
}
