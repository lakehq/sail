// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId,
    ExpressionKind, Filter, MonotonicId, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, SeededRandom, SelectItem, SparkPartitionId, SymbolId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, RelationRewriter, WalkControl, combine_conjuncts,
    require_mapped_expression, require_mapped_relation, rewrite_expression, rewrite_relations,
    split_conjuncts, walk_expression_unique,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Pulls correlated filter predicates above partition-sensitive operators (`MonotonicId`,
/// `SparkPartitionId`, `SeededRandom`) inside subqueries so decorrelation can proceed.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(Decorrelated, SourcesPrepared, EffectsPlanned, DomainsConsistent),
)]
pub struct PullUpCorrelatedFiltersAbovePartitionSensitiveNodes;

impl PullUpCorrelatedFiltersAbovePartitionSensitiveNodes {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        if !has_any_blocked_partition_sensitive(&graph) {
            return Ok((graph, false));
        }
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let mut rewriter = PullUpPartitionSensitiveRelationRewriter {
            boolean_type,
            and_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for PullUpCorrelatedFiltersAbovePartitionSensitiveNodes {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct PullUpPartitionSensitiveRelationRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for PullUpPartitionSensitiveRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Filter(filter) => {
                let input = require_mapped_relation(mapped, filter.input, origin)?;
                let (predicate, changed) =
                    self.rewrite_subqueries_in_expr(graph, filter.predicate)?;
                if changed {
                    self.changed = true;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter { input, predicate }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let input = require_mapped_relation(mapped, project.input, origin)?;
                let items = self.rewrite_project_items(graph, project.items)?;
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

impl PullUpPartitionSensitiveRelationRewriter {
    fn rewrite_project_items(
        &mut self,
        graph: &mut PlanGraph,
        project_items: Vec<SelectItem>,
    ) -> PlanResult<Vec<SelectItem>> {
        let mut items = Vec::with_capacity(project_items.len());
        for item in project_items {
            match item {
                SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                } => {
                    let (expression, changed) =
                        self.rewrite_subqueries_in_expr(graph, expression)?;
                    if changed {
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
        Ok(items)
    }

    fn rewrite_subqueries_in_expr(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
    ) -> PlanResult<(ExpressionId, bool)> {
        let mut expr_rewriter = SubqueryPullUpExprRewriter {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            changed: false,
        };
        let out = rewrite_expression(graph, root, false, &mut expr_rewriter)?;
        Ok((out, expr_rewriter.changed))
    }
}

struct SubqueryPullUpExprRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    changed: bool,
}

impl ExpressionRewriter for SubqueryPullUpExprRewriter {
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
                let (next, changed) = unblock_subquery_plan(
                    graph,
                    subquery,
                    false,
                    self.boolean_type,
                    self.and_name,
                )?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::ScalarSubquery { subquery: next },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            ExpressionKind::Exists { subquery, negated } => {
                let (next, changed) = unblock_subquery_plan(
                    graph,
                    subquery,
                    false,
                    self.boolean_type,
                    self.and_name,
                )?;
                if !changed {
                    return Ok(id);
                }
                self.changed = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Exists {
                        subquery: next,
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
                let mapped_lhs = require_mapped_expression(mapped, lhs, origin)?;
                let (next, changed) = unblock_subquery_plan(
                    graph,
                    subquery,
                    false,
                    self.boolean_type,
                    self.and_name,
                )?;
                if !changed && mapped_lhs == lhs {
                    return Ok(id);
                }
                if changed {
                    self.changed = true;
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression: mapped_lhs,
                        subquery: next,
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

fn is_partition_sensitive_kind(kind: &RelationKind) -> bool {
    matches!(
        kind,
        RelationKind::MonotonicId(_)
            | RelationKind::SparkPartitionId(_)
            | RelationKind::SeededRandom(_)
    )
}

struct OuterRefFinder {
    found: bool,
}

impl ExpressionVisitor for OuterRefFinder {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        if matches!(expression.kind, ExpressionKind::OuterReference { .. }) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn expr_has_outer_ref(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut finder = OuterRefFinder { found: false };
    let _ = walk_expression_unique(graph, root, &mut finder);
    finder.found
}

fn exprs_have_outer_ref(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < exprs.len() {
        if expr_has_outer_ref(graph, exprs[i]) {
            found = true;
        }
        i += 1;
    }
    found
}

fn relation_subtree_has_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.relations().len()];
    let mut found = false;
    while !found {
        let Some(rel_id) = stack.pop() else {
            break;
        };
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(rel_id) else {
            continue;
        };
        let mut exprs = Vec::new();
        relation.kind.push_root_expressions(&mut exprs);
        if exprs_have_outer_ref(graph, exprs.as_slice()) {
            found = true;
        } else {
            relation.kind.push_inputs(&mut stack);
        }
    }
    found
}

fn relation_is_blocked_partition_sensitive(graph: &PlanGraph, idx: usize) -> bool {
    let relation = &graph.relations()[idx];
    if !is_partition_sensitive_kind(&relation.kind) {
        return false;
    }
    let Some(input) = relation.kind.single_input() else {
        return false;
    };
    relation_subtree_has_outer_ref(graph, input)
}

fn has_any_blocked_partition_sensitive(graph: &PlanGraph) -> bool {
    let len = graph.relations().len();
    let mut found = false;
    let mut i = 0usize;
    while !found && i < len {
        found = relation_is_blocked_partition_sensitive(graph, i);
        i += 1;
    }
    found
}

fn is_correlated_equality_predicate(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::Binary {
        operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
        left,
        right,
    } = expr.kind
    else {
        return false;
    };
    let left_outer = expr_has_outer_ref(graph, left);
    let right_outer = expr_has_outer_ref(graph, right);
    (left_outer && !right_outer && is_bare_inner_column(graph, right))
        || (right_outer && !left_outer && is_bare_inner_column(graph, left))
}

fn is_bare_inner_column(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(expr) => matches!(
            expr.kind,
            ExpressionKind::Column(ColumnReference::Resolved(_))
        ),
        None => false,
    }
}

fn unblock_subquery_plan(
    graph: &mut PlanGraph,
    root: RelationId,
    aggregated: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
) -> PlanResult<(RelationId, bool)> {
    let Some(relation) = graph.relation(root).cloned() else {
        return Ok((root, false));
    };
    let next_aggregated = aggregated
        || matches!(
            relation.kind,
            RelationKind::Aggregate(_) | RelationKind::Window(_)
        );
    let mut changed = false;
    let current_id = if let Some(child) = relation.kind.single_input() {
        let (new_child, child_changed) =
            unblock_subquery_plan(graph, child, next_aggregated, boolean_type, and_name)?;
        if child_changed {
            changed = true;
            let mut mapped = vec![None; graph.relations().len()];
            if (child.0 as usize) < mapped.len() {
                mapped[child.0 as usize] = Some(new_child);
            }
            remap_relation_children(graph, root, relation.clone(), mapped.as_slice())?
        } else {
            root
        }
    } else {
        root
    };

    let Some(current) = graph.relation(current_id).cloned() else {
        return Ok((current_id, changed));
    };
    if !is_partition_sensitive_kind(&current.kind) {
        return Ok((current_id, changed));
    }
    let Some(input_id) = current.kind.single_input() else {
        return Ok((current_id, changed));
    };
    if !relation_subtree_has_outer_ref(graph, input_id) {
        return Ok((current_id, changed));
    }

    if let Some(pulled) = try_pull_up_filters(
        graph,
        &current,
        input_id,
        aggregated,
        boolean_type,
        and_name,
    )? {
        return Ok((pulled, true));
    }

    Ok((current_id, changed))
}

fn split_layer_predicates(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    aggregated: bool,
    pulled: &mut Vec<ExpressionId>,
) -> Option<Vec<ExpressionId>> {
    let mut layer_kept = Vec::new();
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < conjuncts.len() {
        let c = conjuncts[i];
        if expr_has_outer_ref(graph, c) {
            if aggregated && !is_correlated_equality_predicate(graph, c) {
                ok = false;
            } else {
                pulled.push(c);
            }
        } else {
            layer_kept.push(c);
        }
        i += 1;
    }
    if ok { Some(layer_kept) } else { None }
}

#[expect(clippy::type_complexity)]
fn collect_pulled_and_kept_layers(
    graph: &mut PlanGraph,
    filter_preds: &[(ExpressionId, Origin)],
    aggregated: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
) -> PlanResult<Option<(Vec<ExpressionId>, Vec<(Option<ExpressionId>, Origin)>)>> {
    let mut pulled: Vec<ExpressionId> = Vec::new();
    let mut kept_layers: Vec<(Option<ExpressionId>, Origin)> = Vec::new();
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < filter_preds.len() {
        let (pred, f_origin) = filter_preds[i];
        let conjuncts = split_conjuncts(graph, pred)?;
        match split_layer_predicates(graph, conjuncts.as_slice(), aggregated, &mut pulled) {
            Some(layer_kept) => {
                let combined_kept = combine_conjuncts(
                    graph,
                    layer_kept.as_slice(),
                    boolean_type,
                    and_name,
                    f_origin,
                )?;
                kept_layers.push((combined_kept, f_origin));
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok {
        Ok(Some((pulled, kept_layers)))
    } else {
        Ok(None)
    }
}

fn wrap_kept_filter_layers(
    graph: &mut PlanGraph,
    mut below: RelationId,
    kept_layers: &[(Option<ExpressionId>, Origin)],
    base_schema: &sail_plan_core::graph::RelationSchema,
) -> PlanResult<RelationId> {
    let mut i = kept_layers.len();
    while i > 0 {
        i -= 1;
        let (pred_opt, layer_origin) = kept_layers[i];
        if let Some(kept_pred) = pred_opt {
            below = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: below,
                    predicate: kept_pred,
                }),
                schema: Deferred::Ready(base_schema.clone()),
                origin: layer_origin,
            })?;
        }
    }
    Ok(below)
}

fn try_pull_up_filters(
    graph: &mut PlanGraph,
    op_rel: &Relation,
    mut input: RelationId,
    aggregated: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
) -> PlanResult<Option<RelationId>> {
    let mut filter_preds: Vec<(ExpressionId, Origin)> = Vec::new();
    while let Some(rel) = graph.relation(input) {
        if let RelationKind::Filter(filter) = &rel.kind {
            filter_preds.push((filter.predicate, rel.origin));
            input = filter.input;
        } else {
            break;
        }
    }
    if filter_preds.is_empty() || relation_subtree_has_outer_ref(graph, input) {
        return Ok(None);
    }

    let Some((pulled, kept_layers)) = collect_pulled_and_kept_layers(
        graph,
        filter_preds.as_slice(),
        aggregated,
        boolean_type,
        and_name,
    )?
    else {
        return Ok(None);
    };

    let Some(pulled_pred) = combine_conjuncts(
        graph,
        pulled.as_slice(),
        boolean_type,
        and_name,
        op_rel.origin,
    )?
    else {
        return Ok(None);
    };

    let base_schema = graph.require_relation_schema(input, op_rel.origin)?.clone();
    let below = wrap_kept_filter_layers(graph, input, kept_layers.as_slice(), &base_schema)?;

    let new_op_kind = match &op_rel.kind {
        RelationKind::MonotonicId(node) => RelationKind::MonotonicId(MonotonicId {
            input: below,
            column_name: node.column_name,
        }),
        RelationKind::SparkPartitionId(node) => RelationKind::SparkPartitionId(SparkPartitionId {
            input: below,
            column_name: node.column_name,
        }),
        RelationKind::SeededRandom(node) => RelationKind::SeededRandom(SeededRandom {
            input: below,
            columns: node.columns.clone(),
        }),
        _ => return Ok(None),
    };
    let op_id = graph.add_relation_detached(Relation {
        kind: new_op_kind,
        schema: op_rel.schema.clone(),
        origin: op_rel.origin,
    })?;
    let wrapped = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: op_id,
            predicate: pulled_pred,
        }),
        schema: op_rel.schema.clone(),
        origin: op_rel.origin,
    })?;
    Ok(Some(wrapped))
}
