// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind, Join,
    JoinCondition, JoinKeyPair, JoinKind, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, RelationSchema, SelectItem, Sort,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_relation, rewrite_expression,
    rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_subquery_or_outer, expr_is_volatile, integer_literal_value,
    is_aggregate_order_irrelevant, rebuild_analyzed_expression, remap_relation_children,
};

/// Removes sorts whose ordering cannot affect query results, pushes left semi/anti joins below
/// left-side sorts to preserve sort order, and removes top-level sorts inside subqueries.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(Decorrelated, SourcesPrepared, EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateSorts;

impl EliminateSorts {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateSortsRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateSorts {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateSortsRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateSortsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let join = Join {
                    left,
                    right,
                    kind: join.kind,
                    condition: join.condition,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                };
                if is_join_deterministic(graph, &join) {
                    if let Some(pushed) = self.try_push_down_left_semi_anti_join(
                        graph,
                        &join,
                        relation.schema.clone(),
                        origin,
                    )? {
                        self.changed = true;
                        return Ok(pushed);
                    }
                    let (strip_left, strip_right) = match join.kind {
                        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => {
                            (false, true)
                        }
                        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => {
                            (true, false)
                        }
                        JoinKind::Inner
                        | JoinKind::Cross
                        | JoinKind::LeftOuter
                        | JoinKind::RightOuter
                        | JoinKind::FullOuter => (true, true),
                    };
                    let mut new_left = join.left;
                    let mut new_right = join.right;
                    if strip_left {
                        let (stripped, changed) = remove_sorts_below(graph, new_left)?;
                        if changed {
                            self.changed = true;
                            new_left = stripped;
                        }
                    }
                    if strip_right {
                        let (stripped, changed) = remove_sorts_below(graph, new_right)?;
                        if changed {
                            self.changed = true;
                            new_right = stripped;
                        }
                    }
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left: new_left,
                            right: new_right,
                            kind: join.kind,
                            condition: join.condition,
                            join_data_type: join.join_data_type,
                            strategy: join.strategy,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Aggregate(agg) => {
                let mut input = require_mapped_relation(mapped, agg.input, origin)?;
                if is_aggregate_order_irrelevant(graph, &agg) {
                    let (stripped, changed) = remove_sorts_below(graph, input)?;
                    if changed {
                        self.changed = true;
                        input = stripped;
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(sail_plan_core::graph::Aggregate {
                        input,
                        grouping: agg.grouping,
                        aggregates: agg.aggregates,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: agg.having,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                        limit: agg.limit,
                        slot_mapping: None,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Distinct(distinct) => {
                let mut input = require_mapped_relation(mapped, distinct.input, origin)?;
                if distinct.on_expressions.is_none() {
                    let (stripped, changed) = remove_sorts_below(graph, input)?;
                    if changed {
                        self.changed = true;
                        input = stripped;
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Distinct(sail_plan_core::graph::Distinct {
                        input,
                        on_expressions: distinct.on_expressions,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Repartition(rep) => {
                let mut input = require_mapped_relation(mapped, rep.input, origin)?;
                let destroys_order = match &rep.kind {
                    sail_plan_core::graph::RepartitionKind::RoundRobin => {
                        rep.num_partitions != Some(1)
                    }
                    sail_plan_core::graph::RepartitionKind::Hash(keys) => {
                        !expr_slice_is_volatile(graph, keys.as_slice())
                    }
                    _ => false,
                };
                if destroys_order {
                    let (stripped, changed) = remove_sorts_below(graph, input)?;
                    if changed {
                        self.changed = true;
                        input = stripped;
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(sail_plan_core::graph::Repartition {
                        input,
                        kind: rep.kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let input = require_mapped_relation(mapped, filter.input, origin)?;
                let (predicate, sub_changed) =
                    strip_subquery_top_sorts_in_expr(graph, filter.predicate)?;
                if sub_changed {
                    self.changed = true;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(sail_plan_core::graph::Filter { input, predicate }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let input = require_mapped_relation(mapped, project.input, origin)?;
                let mut items = Vec::with_capacity(project.items.len());
                for item in project.items {
                    match item {
                        SelectItem::Expression {
                            expression,
                            alias,
                            metadata,
                        } => {
                            let (expression, sub_changed) =
                                strip_subquery_top_sorts_in_expr(graph, expression)?;
                            if sub_changed {
                                self.changed = true;
                            }
                            items.push(SelectItem::Expression {
                                expression,
                                alias,
                                metadata,
                            });
                        }
                        other => items.push(other),
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project { input, items }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn rewrite_join_condition_through_path(
    graph: &mut PlanGraph,
    path: &[RelationId],
    mut equi_keys: Vec<JoinKeyPair>,
    mut filter: Option<ExpressionId>,
) -> PlanResult<Option<(Vec<JoinKeyPair>, Option<ExpressionId>)>> {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < path.len() {
        match graph.relation(path[i]).cloned() {
            Some(node) => {
                if let RelationKind::Project(project) = &node.kind {
                    match &node.schema {
                        Deferred::Ready(proj_schema) => {
                            match rewrite_join_keys_through_project(
                                graph,
                                equi_keys.as_slice(),
                                project,
                                proj_schema,
                            )? {
                                Some(rewritten_keys) => {
                                    equi_keys = rewritten_keys;
                                    if let Some(f) = filter {
                                        match rewrite_expr_through_project(
                                            graph,
                                            f,
                                            project,
                                            proj_schema,
                                        )? {
                                            Some(rf) => filter = Some(rf),
                                            None => ok = false,
                                        }
                                    }
                                }
                                None => ok = false,
                            }
                        }
                        Deferred::Pending(_) => ok = false,
                    }
                }
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok {
        Ok(Some((equi_keys, filter)))
    } else {
        Ok(None)
    }
}

fn rewrap_sort_path(
    graph: &mut PlanGraph,
    mut rebuilt: RelationId,
    path: &[RelationId],
    join_schema: &Deferred<RelationSchema>,
) -> PlanResult<Option<RelationId>> {
    let mut ok = true;
    let mut rev = path.len();
    while ok && rev > 0 {
        rev -= 1;
        match graph.relation(path[rev]).cloned() {
            Some(node) => {
                let node_origin = node.origin;
                let node_schema = node.schema;
                let schema = if rev == 0 {
                    join_schema.clone()
                } else {
                    node_schema
                };
                rebuilt = rebuild_unary_with_input(graph, node.kind, rebuilt, schema, node_origin)?;
            }
            None => ok = false,
        }
    }
    if ok { Ok(Some(rebuilt)) } else { Ok(None) }
}

impl EliminateSortsRewriter {
    /// Moves a deterministic `LeftSemi`/`LeftAnti` join below the lowest fetch-less `Sort` on its
    /// left input so the semi/anti join preserves the sort order.
    fn try_push_down_left_semi_anti_join(
        &self,
        graph: &mut PlanGraph,
        join: &Join,
        join_schema: Deferred<RelationSchema>,
        join_origin: Origin,
    ) -> PlanResult<Option<RelationId>> {
        if !matches!(join.kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
            return Ok(None);
        }
        let Deferred::Ready(condition) = &join.condition else {
            return Ok(None);
        };
        let mut path: Vec<RelationId> = Vec::new();
        let mut last_sort_len = 0usize;
        let mut current = join.left;
        let mut keep_going = true;
        while keep_going {
            match semi_join_pass_through(graph, current) {
                Some(is_sort) => {
                    path.push(current);
                    if is_sort {
                        last_sort_len = path.len();
                    }
                    match relation_single_input(graph, current) {
                        Some(next) => current = next,
                        None => keep_going = false,
                    }
                }
                None => keep_going = false,
            }
        }
        path.truncate(last_sort_len);
        let Some(&lowest_id) = path.last() else {
            return Ok(None);
        };
        let Some(base_input) = relation_single_input(graph, lowest_id) else {
            return Ok(None);
        };

        let Some((equi_keys, filter)) = rewrite_join_condition_through_path(
            graph,
            path.as_slice(),
            condition.equi_keys.clone(),
            condition.filter,
        )?
        else {
            return Ok(None);
        };

        let base_schema = graph
            .require_relation_schema(base_input, join_origin)?
            .clone();
        let (stripped_right, _) = remove_sorts_below(graph, join.right)?;
        let rebuilt = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: base_input,
                right: stripped_right,
                kind: join.kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter,
                    null_aware: condition.null_aware,
                }),
                join_data_type: join.join_data_type,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(base_schema),
            origin: join_origin,
        })?;

        rewrap_sort_path(graph, rebuilt, path.as_slice(), &join_schema)
    }
}

fn equi_keys_deterministic(graph: &PlanGraph, keys: &[JoinKeyPair]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < keys.len() {
        let pair = keys[i];
        let lv = expr_is_volatile(graph, pair.left);
        let rv = expr_is_volatile(graph, pair.right);
        ok = !(lv | rv);
        i += 1;
    }
    ok
}

fn is_join_deterministic(graph: &PlanGraph, join: &Join) -> bool {
    let Deferred::Ready(cond) = &join.condition else {
        return false;
    };
    if !equi_keys_deterministic(graph, cond.equi_keys.as_slice()) {
        return false;
    }
    if let Some(filter) = cond.filter
        && expr_is_volatile(graph, filter)
    {
        return false;
    }
    true
}

fn sort_order_is_deterministic(graph: &PlanGraph, sort: &Sort) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < sort.order.len() {
        ok = !expr_is_volatile(graph, sort.order[i].expression);
        i += 1;
    }
    ok
}

fn select_item_expr(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn project_items_pass_through(graph: &PlanGraph, items: &[SelectItem]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < items.len() {
        match select_item_expr(&items[i]) {
            Some(expr_id) => {
                let v = expr_is_volatile(graph, expr_id);
                let s = expr_contains_subquery_or_outer(graph, expr_id);
                ok = !(v | s);
            }
            None => ok = false,
        }
        i += 1;
    }
    ok
}

fn relation_single_input(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let r = graph.relation(id)?;
    r.kind.single_input()
}

fn semi_join_pass_through(graph: &PlanGraph, id: RelationId) -> Option<bool> {
    let relation = graph.relation(id)?;
    match &relation.kind {
        RelationKind::Sort(sort) => {
            if sort.fetch.is_none() && sort_order_is_deterministic(graph, sort) {
                Some(true)
            } else {
                None
            }
        }
        RelationKind::Project(project) => {
            if project_items_pass_through(graph, project.items.as_slice()) {
                Some(false)
            } else {
                None
            }
        }
        RelationKind::Repartition(_) => Some(false),
        _ => None,
    }
}

fn rewrite_join_keys_through_project(
    graph: &mut PlanGraph,
    keys: &[JoinKeyPair],
    project: &Project,
    proj_schema: &RelationSchema,
) -> PlanResult<Option<Vec<JoinKeyPair>>> {
    let mut out = Vec::with_capacity(keys.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < keys.len() {
        match rewrite_expr_through_project(graph, keys[i].left, project, proj_schema)? {
            Some(new_left) => {
                out.push(JoinKeyPair {
                    left: new_left,
                    right: keys[i].right,
                    null_safe: keys[i].null_safe,
                });
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok { Ok(Some(out)) } else { Ok(None) }
}

struct ProjectPassthroughRewriter<'a> {
    project: &'a Project,
    proj_schema: &'a RelationSchema,
    failed: bool,
}

impl ExpressionRewriter for ProjectPassthroughRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if self.failed {
            return Ok(id);
        }
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                if let Some(pos) = self.proj_schema.find_position(attr_id) {
                    if let Some(SelectItem::Expression { expression: e, .. }) =
                        self.project.items.get(pos as usize)
                        && let Some(replacement) = column_or_literal_expr(graph, *e)
                    {
                        return Ok(replacement);
                    }
                    self.failed = true;
                    return Ok(id);
                }
                Ok(id)
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn rewrite_expr_through_project(
    graph: &mut PlanGraph,
    root: ExpressionId,
    project: &Project,
    proj_schema: &RelationSchema,
) -> PlanResult<Option<ExpressionId>> {
    let mut rewriter = ProjectPassthroughRewriter {
        project,
        proj_schema,
        failed: false,
    };
    let rewritten = rewrite_expression(graph, root, false, &mut rewriter)?;
    if rewriter.failed {
        Ok(None)
    } else {
        Ok(Some(rewritten))
    }
}

fn column_or_literal_expr(graph: &PlanGraph, id: ExpressionId) -> Option<ExpressionId> {
    let expr = graph.expression(id)?;
    match expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(_)) | ExpressionKind::Literal(_) => {
            Some(id)
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Add,
            left,
            right,
        } => {
            if integer_literal_value(graph, left) == Some(0) {
                column_or_literal_expr(graph, right)
            } else if integer_literal_value(graph, right) == Some(0) {
                column_or_literal_expr(graph, left)
            } else {
                None
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Multiply,
            left,
            right,
        } => {
            if integer_literal_value(graph, left) == Some(1) {
                column_or_literal_expr(graph, right)
            } else if integer_literal_value(graph, right) == Some(1) {
                column_or_literal_expr(graph, left)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn rebuild_unary_with_input(
    graph: &mut PlanGraph,
    kind: RelationKind,
    input: RelationId,
    schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let new_kind = match kind {
        RelationKind::Sort(sort) => RelationKind::Sort(Sort {
            input,
            order: sort.order,
            is_global: sort.is_global,
            fetch: sort.fetch,
        }),
        RelationKind::Project(project) => RelationKind::Project(Project {
            input,
            items: project.items,
        }),
        RelationKind::Filter(filter) => RelationKind::Filter(sail_plan_core::graph::Filter {
            input,
            predicate: filter.predicate,
        }),
        RelationKind::Repartition(rep) => {
            RelationKind::Repartition(sail_plan_core::graph::Repartition {
                input,
                kind: rep.kind,
                num_partitions: rep.num_partitions,
            })
        }
        _ => return Err(PlanError::ConstraintViolation { origin }),
    };
    graph.add_relation_detached(Relation {
        kind: new_kind,
        schema,
        origin,
    })
}

fn expr_slice_is_volatile(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < exprs.len() {
        if expr_is_volatile(graph, exprs[i]) {
            return true;
        }
        i += 1;
    }
    false
}

fn project_is_non_volatile(graph: &PlanGraph, project: &Project) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < project.items.len() {
        match select_item_expr(&project.items[i]) {
            Some(expr_id) => {
                ok = !expr_is_volatile(graph, expr_id);
            }
            None => ok = false,
        }
        i += 1;
    }
    ok
}

/// Removes fetch-less `Sort` nodes through deterministic `Project`, `Filter`, and `Repartition`.
pub(crate) fn remove_sorts_below(
    graph: &mut PlanGraph,
    id: RelationId,
) -> PlanResult<(RelationId, bool)> {
    let mut chain: Vec<RelationId> = Vec::new();
    let mut current = id;
    let mut found_sort = false;
    while let Some(relation) = graph.relation(current) {
        match &relation.kind {
            RelationKind::Sort(sort) if sort.fetch.is_none() => {
                found_sort = true;
                current = sort.input;
            }
            RelationKind::Project(project) => {
                if !project_is_non_volatile(graph, project) {
                    break;
                }
                chain.push(current);
                current = project.input;
            }
            RelationKind::Filter(filter) => {
                if expr_is_volatile(graph, filter.predicate) {
                    break;
                }
                chain.push(current);
                current = filter.input;
            }
            RelationKind::Repartition(rep) => {
                chain.push(current);
                current = rep.input;
            }
            _ => break,
        }
    }
    if !found_sort {
        return Ok((id, false));
    }
    let mut rebuilt = current;
    let mut i = chain.len();
    while i > 0 {
        i -= 1;
        let Some(node) = graph.relation(chain[i]).cloned() else {
            break;
        };
        rebuilt = rebuild_unary_with_input(graph, node.kind, rebuilt, node.schema, node.origin)?;
    }
    Ok((rebuilt, true))
}

struct StripSubquerySortRewriter {
    changed: bool,
}

impl ExpressionRewriter for StripSubquerySortRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let (stripped, changed) = remove_top_level_sort_only(graph, subquery)?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::ScalarSubquery { subquery: stripped },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::Exists { subquery, negated } => {
                let (stripped, changed) = remove_top_level_sort_only(graph, subquery)?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Exists {
                        subquery: stripped,
                        negated,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let mapped_lhs =
                    sail_plan_core::rewrite::require_mapped_expression(mapped, lhs, origin)?;
                let (stripped, changed) = remove_top_level_sort_only(graph, subquery)?;
                if !changed && mapped_lhs == lhs {
                    return Ok(id);
                }
                if changed {
                    self.changed = true;
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression: mapped_lhs,
                        subquery: stripped,
                        negated,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn strip_subquery_top_sorts_in_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
) -> PlanResult<(ExpressionId, bool)> {
    let mut rewriter = StripSubquerySortRewriter { changed: false };
    let out = rewrite_expression(graph, root, false, &mut rewriter)?;
    Ok((out, rewriter.changed))
}

fn remove_top_level_sort_only(
    graph: &mut PlanGraph,
    id: RelationId,
) -> PlanResult<(RelationId, bool)> {
    let mut chain: Vec<RelationId> = Vec::new();
    let mut current = id;
    let mut found_sort = false;
    while let Some(relation) = graph.relation(current) {
        match &relation.kind {
            RelationKind::Sort(sort) if sort.fetch.is_none() => {
                found_sort = true;
                current = sort.input;
            }
            RelationKind::Project(project) => {
                if !project_is_non_volatile(graph, project) {
                    break;
                }
                chain.push(current);
                current = project.input;
            }
            RelationKind::SubqueryAlias(alias) => {
                chain.push(current);
                current = alias.input;
            }
            _ => break,
        }
    }
    if !found_sort {
        return Ok((id, false));
    }
    let mut rebuilt = current;
    let mut i = chain.len();
    while i > 0 {
        i -= 1;
        let Some(node) = graph.relation(chain[i]).cloned() else {
            break;
        };
        rebuilt = match node.kind {
            RelationKind::Project(project) => graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: rebuilt,
                    items: project.items,
                }),
                schema: node.schema,
                origin: node.origin,
            })?,
            RelationKind::SubqueryAlias(alias) => graph.add_relation_detached(Relation {
                kind: RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
                    input: rebuilt,
                    alias: alias.alias,
                    qualifier: alias.qualifier,
                    columns: alias.columns,
                }),
                schema: node.schema,
                origin: node.origin,
            })?,
            _ => rebuilt,
        };
    }
    Ok((rebuilt, true))
}
