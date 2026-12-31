// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, Filter, Join, JoinCondition, JoinKeyPair, JoinKind, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem, SymbolId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, collect_referenced_attributes, combine_and,
    combine_conjuncts, is_pure_total_expression, require_mapped_relation, rewrite_expression,
    rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Combines adjacent filters and pushes pure, total filters below projections when all referenced
/// attributes map directly to pass-through input columns.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PushDownFilter;

impl PushDownFilter {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let default_name = graph.intern_symbol("and")?;
        let mut round = 0usize;
        let mut any_changed = false;
        while round < 8 {
            round += 1;
            let mut rewriter = PushDownFilterRelationRewriter {
                boolean_type,
                default_name,
                changed: false,
            };
            graph = rewrite_relations(graph, &mut rewriter)?;
            if !rewriter.changed {
                break;
            }
            any_changed = true;
        }
        Ok((graph, any_changed))
    }
}

impl TrackedRule for PushDownFilter {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct PushDownFilterRelationRewriter {
    boolean_type: DataTypeId,
    default_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for PushDownFilterRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, relation.origin)?;
                let Some(child) = graph.relation(mapped_input) else {
                    return Err(PlanError::InvalidIndex {
                        origin: relation.origin,
                    });
                };
                let child = child.clone();
                match child.kind {
                    RelationKind::Filter(inner_filter) => {
                        self.changed = true;
                        let combined = combine_and(
                            graph,
                            inner_filter.predicate,
                            filter.predicate,
                            self.boolean_type,
                            self.default_name,
                            relation.origin,
                        )?;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Filter(Filter {
                                input: inner_filter.input,
                                predicate: combined,
                            }),
                            schema: child.schema,
                            origin: relation.origin,
                        })
                    }
                    RelationKind::Project(project) => {
                        let substitution = if is_pure_total_expression(graph, filter.predicate)
                            && !project_has_volatile_expression(graph, &project)
                        {
                            build_passthrough_substitution(
                                graph,
                                &project,
                                child.schema.as_ready(),
                                filter.predicate,
                            )?
                        } else {
                            None
                        };
                        if let Some(substitution) = substitution {
                            self.changed = true;
                            let predicate = substitute_attributes(
                                graph,
                                filter.predicate,
                                substitution.as_slice(),
                            )?;
                            let grandchild_schema = graph
                                .require_relation_schema(project.input, relation.origin)?
                                .clone();
                            let pushed_filter_id = graph.add_relation_detached(Relation {
                                kind: RelationKind::Filter(Filter {
                                    input: project.input,
                                    predicate,
                                }),
                                schema: Deferred::Ready(grandchild_schema),
                                origin: relation.origin,
                            })?;
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Project(Project {
                                    input: pushed_filter_id,
                                    items: project.items,
                                }),
                                schema: child.schema,
                                origin: child.origin,
                            })
                        } else {
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Filter(Filter {
                                    input: mapped_input,
                                    predicate: filter.predicate,
                                }),
                                schema: relation.schema,
                                origin: relation.origin,
                            })
                        }
                    }
                    RelationKind::Join(join)
                        if matches!(
                            join.kind,
                            JoinKind::Inner
                                | JoinKind::Cross
                                | JoinKind::LeftSemi
                                | JoinKind::LeftAnti
                                | JoinKind::LeftOuter
                        ) && join.condition.is_ready() =>
                    {
                        self.push_filter_into_join(
                            graph,
                            join,
                            child.schema,
                            child.origin,
                            filter.predicate,
                            relation.origin,
                        )
                    }
                    _ => graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin: relation.origin,
                    }),
                }
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, relation.origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct PushDownFilterExpressionRewriter<'a> {
    substitution: &'a [(AttributeId, AttributeId)],
}

impl ExpressionRewriter for PushDownFilterExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let replaced = find_substitution(self.substitution, attribute_id);
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(replaced)),
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn expr_is_volatile(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(expr) => match expr.properties {
            Deferred::Ready(props) => props.volatile,
            Deferred::Pending(_) => true,
        },
        None => true,
    }
}

fn project_has_volatile_expression(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        let is_vol = match &project.items[i] {
            SelectItem::Expression { expression, .. } => expr_is_volatile(graph, *expression),
            _ => true,
        };
        if is_vol {
            return true;
        }
        i += 1;
    }
    false
}

fn build_passthrough_substitution(
    graph: &PlanGraph,
    project: &Project,
    project_schema: Option<&RelationSchema>,
    predicate: ExpressionId,
) -> PlanResult<Option<Vec<(AttributeId, AttributeId)>>> {
    let Some(schema) = project_schema else {
        return Ok(None);
    };
    let needed = collect_referenced_attributes(graph, predicate)?;
    let mut substitution = Vec::with_capacity(needed.len());
    for attribute_id in needed {
        let Some(source_attribute) =
            resolve_passthrough_attribute(graph, project, schema, attribute_id)
        else {
            return Ok(None);
        };
        substitution.push((attribute_id, source_attribute));
    }
    Ok(Some(substitution))
}

fn resolve_passthrough_attribute(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    id: AttributeId,
) -> Option<AttributeId> {
    let position = schema.find_position(id)? as usize;
    let item = project.items.get(position)?;
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let expression = graph.expression(*expression)?;
    match expression.kind {
        ExpressionKind::Column(ColumnReference::Resolved(source_attribute)) => {
            Some(source_attribute)
        }
        _ => None,
    }
}

fn substitute_attributes(
    graph: &mut PlanGraph,
    root: ExpressionId,
    substitution: &[(AttributeId, AttributeId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = PushDownFilterExpressionRewriter { substitution };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn find_substitution(
    substitution: &[(AttributeId, AttributeId)],
    target: AttributeId,
) -> AttributeId {
    for &(from, to) in substitution {
        if from == target {
            return to;
        }
    }
    target
}

impl PushDownFilterRelationRewriter {
    fn maybe_wrap_side_filter(
        &mut self,
        graph: &mut PlanGraph,
        input: RelationId,
        side_only: &[ExpressionId],
        side_schema: RelationSchema,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(pred) = combine_conjuncts(
            graph,
            side_only,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(input);
        };
        self.changed = true;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input,
                predicate: pred,
            }),
            schema: Deferred::Ready(side_schema),
            origin: filter_origin,
        })
    }

    fn maybe_apply_equi_keys(
        &mut self,
        cond: &mut JoinCondition,
        kind: &mut JoinKind,
        extracted_equi_keys: Vec<JoinKeyPair>,
    ) {
        if !extracted_equi_keys.is_empty() {
            self.changed = true;
            for pair in extracted_equi_keys {
                cond.equi_keys.push(pair);
            }
            if *kind == JoinKind::Cross {
                *kind = JoinKind::Inner;
            }
        }
    }

    fn maybe_merge_join_residuals(
        &mut self,
        graph: &mut PlanGraph,
        cond: &mut JoinCondition,
        kind: &mut JoinKind,
        join_residuals: &[ExpressionId],
        filter_origin: Origin,
    ) -> PlanResult<()> {
        let Some(res_pred) = combine_conjuncts(
            graph,
            join_residuals,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(());
        };
        self.changed = true;
        cond.filter = match cond.filter {
            Some(existing) => Some(combine_and(
                graph,
                existing,
                res_pred,
                self.boolean_type,
                self.default_name,
                filter_origin,
            )?),
            None => Some(res_pred),
        };
        if *kind == JoinKind::Cross {
            *kind = JoinKind::Inner;
        }
        Ok(())
    }

    fn maybe_wrap_top_filter(
        &self,
        graph: &mut PlanGraph,
        join_id: RelationId,
        top_residuals: &[ExpressionId],
        join_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(top_pred) = combine_conjuncts(
            graph,
            top_residuals,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(join_id);
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: join_id,
                predicate: top_pred,
            }),
            schema: join_schema,
            origin: filter_origin,
        })
    }

    fn push_filter_into_join(
        &mut self,
        graph: &mut PlanGraph,
        join: Join,
        join_schema: Deferred<RelationSchema>,
        join_origin: Origin,
        predicate: ExpressionId,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(mut cond) = join.condition else {
            return Err(PlanError::ConstraintViolation {
                origin: join_origin,
            });
        };
        let left_schema = graph
            .require_relation_schema(join.left, join_origin)?
            .clone();
        let right_schema = graph
            .require_relation_schema(join.right, join_origin)?
            .clone();
        let conjuncts = split_conjuncts(graph, predicate)?;
        let is_inner_or_cross = is_inner_or_cross_join(join.kind);
        let classified = classify_join_filter_conjuncts(
            graph,
            conjuncts.as_slice(),
            &left_schema,
            &right_schema,
            is_inner_or_cross,
        )?;
        let filtered_left = self.maybe_wrap_side_filter(
            graph,
            join.left,
            classified.left_only.as_slice(),
            left_schema,
            filter_origin,
        )?;
        let filtered_right = self.maybe_wrap_side_filter(
            graph,
            join.right,
            classified.right_only.as_slice(),
            right_schema,
            filter_origin,
        )?;
        let mut kind = join.kind;
        self.maybe_apply_equi_keys(&mut cond, &mut kind, classified.equi_keys);
        self.maybe_merge_join_residuals(
            graph,
            &mut cond,
            &mut kind,
            classified.join_residuals.as_slice(),
            filter_origin,
        )?;
        let join_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: filtered_left,
                right: filtered_right,
                kind,
                condition: Deferred::Ready(cond),
                join_data_type: join.join_data_type,
                strategy: Deferred::pending(),
            }),
            schema: join_schema.clone(),
            origin: join_origin,
        })?;
        self.maybe_wrap_top_filter(
            graph,
            join_id,
            classified.top_residuals.as_slice(),
            join_schema,
            filter_origin,
        )
    }
}

struct ClassifiedJoinConjuncts {
    left_only: Vec<ExpressionId>,
    right_only: Vec<ExpressionId>,
    equi_keys: Vec<JoinKeyPair>,
    join_residuals: Vec<ExpressionId>,
    top_residuals: Vec<ExpressionId>,
}

fn is_inner_or_cross_join(kind: JoinKind) -> bool {
    matches!(kind, JoinKind::Inner | JoinKind::Cross)
}

fn all_attrs_in_schema(attrs: &[AttributeId], schema: &RelationSchema) -> bool {
    for &id in attrs {
        if schema.find_attribute(id).is_none() {
            return false;
        }
    }
    true
}

fn try_extract_join_equi_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, left_expr, right_expr) = match expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => (false, left, right),
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } => (true, left, right),
        _ => return None,
    };
    let left_refs = collect_referenced_attributes(graph, left_expr).ok()?;
    let right_refs = collect_referenced_attributes(graph, right_expr).ok()?;
    if left_refs.is_empty() || right_refs.is_empty() {
        return None;
    }
    if all_attrs_in_schema(left_refs.as_slice(), left_schema)
        && all_attrs_in_schema(right_refs.as_slice(), right_schema)
    {
        return Some(JoinKeyPair {
            left: left_expr,
            right: right_expr,
            null_safe,
        });
    }
    if all_attrs_in_schema(left_refs.as_slice(), right_schema)
        && all_attrs_in_schema(right_refs.as_slice(), left_schema)
    {
        return Some(JoinKeyPair {
            left: right_expr,
            right: left_expr,
            null_safe,
        });
    }
    None
}

fn classify_join_filter_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    is_inner_or_cross: bool,
) -> PlanResult<ClassifiedJoinConjuncts> {
    let mut left_only = Vec::new();
    let mut right_only = Vec::new();
    let mut equi_keys = Vec::new();
    let mut join_residuals = Vec::new();
    let mut top_residuals = Vec::new();
    for &conjunct in conjuncts {
        if !is_pure_total_expression(graph, conjunct) {
            if is_inner_or_cross {
                join_residuals.push(conjunct);
            } else {
                top_residuals.push(conjunct);
            }
        } else {
            let refs = collect_referenced_attributes(graph, conjunct)?;
            if refs.is_empty() {
                left_only.push(conjunct);
            } else {
                let all_left = all_attrs_in_schema(refs.as_slice(), left_schema);
                let all_right = all_attrs_in_schema(refs.as_slice(), right_schema);
                if all_left && !all_right {
                    left_only.push(conjunct);
                } else if is_inner_or_cross && all_right && !all_left {
                    right_only.push(conjunct);
                } else if is_inner_or_cross
                    && let Some(pair) =
                        try_extract_join_equi_pair(graph, conjunct, left_schema, right_schema)
                {
                    equi_keys.push(pair);
                } else if is_inner_or_cross {
                    join_residuals.push(conjunct);
                } else {
                    top_residuals.push(conjunct);
                }
            }
        }
    }
    Ok(ClassifiedJoinConjuncts {
        left_only,
        right_only,
        equi_keys,
        join_residuals,
        top_residuals,
    })
}
