// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/filter_pushdown.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, CastExpression, DataType, Deferred, Expression, ExpressionId, ExpressionKind,
    Filter, Join, JoinCondition, JoinKind, Origin, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem, TypedValue, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    all_attrs_in_schema, expr_contains_input_file_metadata, expr_contains_lambda, expr_is_volatile,
    rebuild_analyzed_expression, remap_relation_children, substitute_attribute_expressions,
};
use crate::physical::helpers::{collect_expression_attributes, combine_conjuncts_nonempty};

/// Pushes physical `Filter` predicates down through transparent physical operators (`Sort`,
/// `Project`, `Buffer`, `Cooperative`, and eligible `Join` sides).
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
    ),
    preserves(),
)]
pub struct PhysicalFilterPushdown;

impl PhysicalFilterPushdown {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_filter_pushdown {
            return Ok(graph);
        }
        let mut rewriter = PhysicalFilterPushdownRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct PhysicalFilterPushdownRewriter;

impl RelationRewriter for PhysicalFilterPushdownRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Filter(filter) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
            if !expr_is_volatile(graph, filter.predicate)
                && !expr_contains_lambda(graph, filter.predicate)
                && !expr_contains_input_file_metadata(graph, filter.predicate)
                && let Some(pushed) =
                    try_push_filter_physically(graph, mapped_input, filter.predicate, origin)?
            {
                return Ok(pushed);
            }
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: filter.predicate,
                }),
                schema: relation.schema,
                origin,
            });
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn is_column_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(e) = graph.expression(id) else {
        return false;
    };
    matches!(e.kind, ExpressionKind::Column(_))
}

fn select_item_expr(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn collect_simple_project_bindings(
    graph: &PlanGraph,
    project: &sail_plan_core::graph::Project,
    proj_schema: &RelationSchema,
) -> Option<Vec<(sail_plan_core::graph::AttributeId, ExpressionId)>> {
    let mut bindings = Vec::with_capacity(project.items.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < project.items.len() && i < proj_schema.attributes.len() {
        match select_item_expr(&project.items[i]) {
            Some(expr_id) => {
                let v = expr_is_volatile(graph, expr_id);
                let l = expr_contains_lambda(graph, expr_id);
                let m = expr_contains_input_file_metadata(graph, expr_id);
                let col = is_column_expr(graph, expr_id);
                let good = !v & !l & !m & col;
                if good {
                    bindings.push((proj_schema.attributes[i].id, expr_id));
                } else {
                    ok = false;
                }
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(bindings) } else { None }
}

fn try_push_filter_through_simple_project(
    graph: &mut PlanGraph,
    project: sail_plan_core::graph::Project,
    child_schema: Deferred<RelationSchema>,
    child_origin: Origin,
    predicate: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Deferred::Ready(proj_schema) = &child_schema else {
        return Ok(None);
    };
    let Some(bindings) = collect_simple_project_bindings(graph, &project, proj_schema) else {
        return Ok(None);
    };
    let rewritten_pred = substitute_attribute_expressions(graph, predicate, bindings.as_slice())?;
    let inner_schema = graph
        .require_relation_schema(project.input, origin)?
        .clone();
    let pushed_filter = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: project.input,
            predicate: rewritten_pred,
        }),
        schema: Deferred::Ready(inner_schema),
        origin,
    })?;
    let new_project = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(sail_plan_core::graph::Project {
            input: pushed_filter,
            items: project.items,
        }),
        schema: child_schema,
        origin: child_origin,
    })?;
    Ok(Some(new_project))
}

fn partition_physical_join_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> (Vec<ExpressionId>, Vec<ExpressionId>, Vec<ExpressionId>) {
    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();
    let mut remaining = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        let mut c_attrs = Vec::new();
        collect_expression_attributes(graph, c, &mut c_attrs);
        let in_left = all_attrs_in_schema(c_attrs.as_slice(), left_schema);
        let in_right = all_attrs_in_schema(c_attrs.as_slice(), right_schema);
        if in_left {
            left_preds.push(c);
        } else if in_right {
            right_preds.push(c);
        } else {
            remaining.push(c);
        }
        i += 1;
    }
    (left_preds, right_preds, remaining)
}

fn try_push_filter_physically(
    graph: &mut PlanGraph,
    child: RelationId,
    predicate: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(child_rel) = graph.relation(child).cloned() else {
        return Ok(None);
    };
    match child_rel.kind {
        RelationKind::Sort(sort) if sort.fetch.is_none() => {
            let inner_schema = graph.require_relation_schema(sort.input, origin)?.clone();
            let pushed_filter = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: sort.input,
                    predicate,
                }),
                schema: Deferred::Ready(inner_schema),
                origin,
            })?;
            let new_sort = graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(sail_plan_core::graph::Sort {
                    input: pushed_filter,
                    order: sort.order,
                    is_global: sort.is_global,
                    fetch: None,
                }),
                schema: child_rel.schema,
                origin: child_rel.origin,
            })?;
            Ok(Some(new_sort))
        }
        RelationKind::Cooperative(coop) => {
            let inner_schema = graph.require_relation_schema(coop.input, origin)?.clone();
            let pushed_filter = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: coop.input,
                    predicate,
                }),
                schema: Deferred::Ready(inner_schema),
                origin,
            })?;
            let new_coop = graph.add_relation_detached(Relation {
                kind: RelationKind::Cooperative(sail_plan_core::graph::Cooperative {
                    input: pushed_filter,
                }),
                schema: child_rel.schema,
                origin: child_rel.origin,
            })?;
            Ok(Some(new_coop))
        }
        RelationKind::Buffer(buf) => {
            let inner_schema = graph.require_relation_schema(buf.input, origin)?.clone();
            let pushed_filter = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: buf.input,
                    predicate,
                }),
                schema: Deferred::Ready(inner_schema),
                origin,
            })?;
            let new_buf = graph.add_relation_detached(Relation {
                kind: RelationKind::Buffer(sail_plan_core::graph::Buffer {
                    input: pushed_filter,
                    capacity: buf.capacity,
                }),
                schema: child_rel.schema,
                origin: child_rel.origin,
            })?;
            Ok(Some(new_buf))
        }
        RelationKind::Join(join)
            if matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
                && matches!(join.condition, Deferred::Ready(_)) =>
        {
            let left_schema = graph.require_relation_schema(join.left, origin)?.clone();
            let right_schema = graph.require_relation_schema(join.right, origin)?.clone();
            let conjuncts = split_conjuncts(graph, predicate)?;
            let (left_preds, right_preds, remaining) = partition_physical_join_conjuncts(
                graph,
                conjuncts.as_slice(),
                &left_schema,
                &right_schema,
            );
            let no_left = left_preds.is_empty();
            let no_right = right_preds.is_empty();
            if no_left & no_right {
                return Ok(None);
            }
            let new_left = if left_preds.is_empty() {
                join.left
            } else {
                let pred = combine_conjuncts_nonempty(graph, left_preds.as_slice(), origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: join.left,
                        predicate: pred,
                    }),
                    schema: Deferred::Ready(left_schema),
                    origin,
                })?
            };
            let new_right = if right_preds.is_empty() {
                join.right
            } else {
                let pred = combine_conjuncts_nonempty(graph, right_preds.as_slice(), origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: join.right,
                        predicate: pred,
                    }),
                    schema: Deferred::Ready(right_schema),
                    origin,
                })?
            };
            let new_join = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: new_left,
                    right: new_right,
                    kind: join.kind,
                    condition: join.condition,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: child_rel.schema.clone(),
                origin: child_rel.origin,
            })?;
            if remaining.is_empty() {
                Ok(Some(new_join))
            } else {
                let rem = combine_conjuncts_nonempty(graph, remaining.as_slice(), origin)?;
                let outer = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: new_join,
                        predicate: rem,
                    }),
                    schema: child_rel.schema,
                    origin,
                })?;
                Ok(Some(outer))
            }
        }
        RelationKind::Project(project) => try_push_filter_through_simple_project(
            graph,
            project,
            child_rel.schema,
            child_rel.origin,
            predicate,
            origin,
        ),
        _ => Ok(None),
    }
}

/// Post-optimization filter pushdown and mixed-numeric comparison specialization.
///
/// Simplifies widened integer comparisons against in-range literals (e.g.,
/// `CAST(int32_col AS Int64) = 42i64` -> `int32_col = 42i32`) so filters and scans evaluate
/// natively on the narrower column type.
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    preserves(),
)]
pub struct PostFilterPushdown;

impl PostFilterPushdown {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = PostFilterPushdownRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct PostFilterPushdownRewriter;

impl RelationRewriter for PostFilterPushdownRewriter {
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
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let mut expr_rewriter = MixedNumericExprRewriter;
                let pred = rewrite_expression(graph, filter.predicate, false, &mut expr_rewriter)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: pred,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let condition = match join.condition {
                    Deferred::Ready(cond) => {
                        let new_filter = match cond.filter {
                            Some(f) => {
                                let mut expr_rewriter = MixedNumericExprRewriter;
                                Some(rewrite_expression(graph, f, false, &mut expr_rewriter)?)
                            }
                            None => None,
                        };
                        Deferred::Ready(JoinCondition {
                            equi_keys: cond.equi_keys,
                            filter: new_filter,
                            null_aware: cond.null_aware,
                        })
                    }
                    other => other,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct MixedNumericExprRewriter;

impl ExpressionRewriter for MixedNumericExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let ExpressionKind::Binary {
            operator,
            left,
            right,
        } = expression.kind
            && matches!(
                operator,
                BinaryOperator::Equal
                    | BinaryOperator::NotEqual
                    | BinaryOperator::IsNotDistinctFrom
                    | BinaryOperator::IsDistinctFrom
                    | BinaryOperator::LessThan
                    | BinaryOperator::LessThanOrEqual
                    | BinaryOperator::GreaterThan
                    | BinaryOperator::GreaterThanOrEqual
            )
        {
            let ml = require_mapped_expression(mapped, left, origin)?;
            let mr = require_mapped_expression(mapped, right, origin)?;
            if let Some((narrow_lhs, narrow_rhs)) =
                try_narrow_int_comparison(graph, ml, mr, origin)?
            {
                return graph.add_expression(Expression {
                    kind: ExpressionKind::Binary {
                        operator,
                        left: narrow_lhs,
                        right: narrow_rhs,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                });
            }
            if let Some((narrow_rhs, narrow_lhs)) =
                try_narrow_int_comparison(graph, mr, ml, origin)?
            {
                return graph.add_expression(Expression {
                    kind: ExpressionKind::Binary {
                        operator,
                        left: narrow_lhs,
                        right: narrow_rhs,
                    },
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                });
            }
        }
        let _ = id;
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn try_narrow_int_comparison(
    graph: &mut PlanGraph,
    cast_expr_id: ExpressionId,
    lit_expr_id: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<(ExpressionId, ExpressionId)>> {
    let Some(cast_expr) = graph.expression(cast_expr_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Cast(CastExpression {
        expression: inner_id,
        target_type,
        is_try: false,
        ..
    }) = cast_expr.kind
    else {
        return Ok(None);
    };
    let Some(lit_expr) = graph.expression(lit_expr_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Literal(lit_tv) = lit_expr.kind else {
        return Ok(None);
    };
    let Some(val_id) = lit_tv.value else {
        return Ok(None);
    };
    let Some(inner_expr) = graph.expression(inner_id).cloned() else {
        return Ok(None);
    };
    let Deferred::Ready(inner_field) = inner_expr.field else {
        return Ok(None);
    };
    let Some(src_dt) = graph.data_type(inner_field.data_type).cloned() else {
        return Ok(None);
    };
    let Some(dst_dt) = graph.data_type(target_type).cloned() else {
        return Ok(None);
    };
    let Some(lit_val) = graph.values().get(val_id).cloned() else {
        return Ok(None);
    };
    let wide_val: i128 = match (&dst_dt, &lit_val) {
        (DataType::Int64, Value::Int64(v)) => *v as i128,
        (DataType::Int32, Value::Int32(v)) => *v as i128,
        (DataType::Int16, Value::Int16(v)) => *v as i128,
        _ => return Ok(None),
    };
    let narrowed_value = match (&src_dt, &dst_dt) {
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64) => {
            match i8::try_from(wide_val) {
                Ok(n) => Some(Value::Int8(n)),
                Err(_) => None,
            }
        }
        (DataType::Int16, DataType::Int32 | DataType::Int64) => match i16::try_from(wide_val) {
            Ok(n) => Some(Value::Int16(n)),
            Err(_) => None,
        },
        (DataType::Int32, DataType::Int64) => match i32::try_from(wide_val) {
            Ok(n) => Some(Value::Int32(n)),
            Err(_) => None,
        },
        _ => None,
    };
    let Some(narrowed_value) = narrowed_value else {
        return Ok(None);
    };
    let new_val_id = graph.add_value(narrowed_value)?;
    let Deferred::Ready(mut lit_field) = lit_expr.field else {
        return Ok(None);
    };
    lit_field.data_type = inner_field.data_type;
    let new_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: inner_field.data_type,
            value: Some(new_val_id),
        }),
        field: Deferred::Ready(lit_field),
        properties: lit_expr.properties,
        origin,
    })?;
    Ok(Some((inner_id, new_lit)))
}
