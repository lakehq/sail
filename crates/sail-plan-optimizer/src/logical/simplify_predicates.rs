// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/simplify_expressions/simplify_exprs.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/simplify_expressions/expr_simplifier.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, BinaryOperator, CaseExpression, CastExpression, DataType, DataTypeId, Deferred,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter,
    InListExpression, Join, JoinCondition, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, SeededRandom, SelectItem, SymbolId, TypedValue, UnaryOperator, Value,
    WindowRelation, expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, combine_conjuncts, is_pure_total_expression,
    require_mapped_expression, require_mapped_relation, rewrite_expression, rewrite_relations,
    split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    boolean_literal_value, data_type_contains_float, integer_literal_value, is_null_literal,
    rebuild_analyzed_expression, remap_relation_children,
};

/// Simplifies expressions and boolean predicates while preserving SQL three-valued logic,
/// nullability, and error semantics. Includes constant folding, algebraic identities, `CASE`/`IN`
/// simplification, identity cast removal, and Sail exact float-widening comparison unwrapping.
#[rule(
    method = run,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
)]
pub struct SimplifyPredicates;

impl SimplifyPredicates {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let or_name = graph.intern_symbol("or")?;
        let mut rewriter = SimplifyPredicatesRelationRewriter {
            boolean_type,
            and_name,
            or_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for SimplifyPredicates {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct SimplifyPredicatesRelationRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    or_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for SimplifyPredicatesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        let schema = relation.schema;
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let (predicate, expr_changed) =
                    self.simplify_expression(graph, filter.predicate)?;
                if expr_changed {
                    self.changed = true;
                }
                if boolean_literal_value(graph, predicate) == Some(true) {
                    self.changed = true;
                    return Ok(mapped_input);
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let items = self.simplify_project_items(graph, project.items.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema,
                    origin,
                })
            }
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let condition = match join.condition {
                    Deferred::Ready(mut cond) => {
                        if let Some(filter_expr) = cond.filter {
                            let (simplified, expr_changed) =
                                self.simplify_expression(graph, filter_expr)?;
                            if expr_changed {
                                self.changed = true;
                                cond.filter =
                                    if boolean_literal_value(graph, simplified) == Some(true) {
                                        None
                                    } else {
                                        Some(simplified)
                                    };
                            }
                        }
                        Deferred::Ready(JoinCondition {
                            equi_keys: cond.equi_keys,
                            filter: cond.filter,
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
                    schema,
                    origin,
                })
            }
            RelationKind::Aggregate(agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let new_grouping = self.simplify_expression_list(graph, agg.grouping.as_slice())?;
                let new_aggs = self.simplify_expression_list(graph, agg.aggregates.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: mapped_input,
                        grouping: new_grouping,
                        aggregates: new_aggs,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: agg.having,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                        limit: agg.limit,
                        slot_mapping: agg.slot_mapping,
                    }),
                    schema,
                    origin,
                })
            }
            RelationKind::Window(window) => {
                let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
                let new_items = self.simplify_window_items(graph, window.items.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: mapped_input,
                        items: new_items,
                    }),
                    schema,
                    origin,
                })
            }
            RelationKind::SeededRandom(sr) => {
                let mapped_input = require_mapped_relation(mapped, sr.input, origin)?;
                let new_cols = self.simplify_seeded_random_columns(graph, sr.columns.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SeededRandom(SeededRandom {
                        input: mapped_input,
                        columns: new_cols,
                    }),
                    schema,
                    origin,
                })
            }
            kind => remap_relation_children(
                graph,
                id,
                Relation {
                    kind,
                    schema,
                    origin,
                },
                mapped,
            ),
        }
    }
}

impl SimplifyPredicatesRelationRewriter {
    fn simplify_expression_list(
        &mut self,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        let mut i = 0usize;
        while i < exprs.len() {
            let (simplified, expr_changed) = self.simplify_expression(graph, exprs[i])?;
            if expr_changed {
                self.changed = true;
            }
            out.push(simplified);
            i += 1;
        }
        Ok(out)
    }

    fn simplify_window_items(
        &mut self,
        graph: &mut PlanGraph,
        items: &[sail_plan_core::graph::WindowItem],
    ) -> PlanResult<Vec<sail_plan_core::graph::WindowItem>> {
        let mut new_items = Vec::with_capacity(items.len());
        let mut i = 0usize;
        while i < items.len() {
            let (simplified, expr_changed) =
                self.simplify_expression(graph, items[i].expression)?;
            if expr_changed {
                self.changed = true;
            }
            new_items.push(sail_plan_core::graph::WindowItem {
                expression: simplified,
                alias: items[i].alias,
            });
            i += 1;
        }
        Ok(new_items)
    }

    fn simplify_seeded_random_columns(
        &mut self,
        graph: &mut PlanGraph,
        cols: &[sail_plan_core::graph::SeededRandomColumn],
    ) -> PlanResult<Vec<sail_plan_core::graph::SeededRandomColumn>> {
        let mut new_cols = Vec::with_capacity(cols.len());
        let mut i = 0usize;
        while i < cols.len() {
            let (simplified, expr_changed) = self.simplify_expression(graph, cols[i].expression)?;
            if expr_changed {
                self.changed = true;
            }
            new_cols.push(sail_plan_core::graph::SeededRandomColumn {
                name: cols[i].name,
                expression: simplified,
            });
            i += 1;
        }
        Ok(new_cols)
    }

    fn simplify_project_items(
        &mut self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
    ) -> PlanResult<Vec<SelectItem>> {
        let mut simplified_items = Vec::with_capacity(items.len());
        for item in items {
            simplified_items.push(self.simplify_project_item(graph, item)?);
        }
        Ok(simplified_items)
    }

    fn simplify_project_item(
        &mut self,
        graph: &mut PlanGraph,
        item: &SelectItem,
    ) -> PlanResult<SelectItem> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let (simplified, expr_changed) = self.simplify_expression(graph, *expression)?;
                let original_field = graph.expression_field(*expression).cloned();
                let simplified_field = graph.expression_field(simplified).cloned();
                let expression = match (original_field, simplified_field) {
                    (Some(original_field), Some(simplified_field))
                        if original_field.data_type == simplified_field.data_type
                            && original_field.nullable == simplified_field.nullable =>
                    {
                        if expr_changed {
                            self.changed = true;
                        }
                        simplified
                    }
                    _ => *expression,
                };
                Ok(SelectItem::Expression {
                    expression,
                    alias: *alias,
                    metadata: metadata.clone(),
                })
            }
            SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => Ok(item.clone()),
        }
    }

    fn simplify_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
    ) -> PlanResult<(ExpressionId, bool)> {
        let mut rewriter = SimplifyPredicatesExpressionRewriter {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            or_name: self.or_name,
            changed: false,
        };
        let result = rewrite_expression(graph, root, false, &mut rewriter)?;
        Ok((result, rewriter.changed))
    }
}

struct SimplifyPredicatesExpressionRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    or_name: SymbolId,
    changed: bool,
}

impl ExpressionRewriter for SimplifyPredicatesExpressionRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let Deferred::Ready(field) = expression.field else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        match expression.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => Ok(id),
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                self.simplify_unary(graph, operator, child, field, expression.properties, origin)
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let right = require_mapped_expression(mapped, right, origin)?;
                self.simplify_binary(
                    graph,
                    operator,
                    left,
                    right,
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::Cast(cast) => {
                let child = require_mapped_expression(mapped, cast.expression, origin)?;
                self.simplify_cast(graph, cast, child, field, expression.properties, origin)
            }
            ExpressionKind::Case(case) => {
                let operand = match case.operand {
                    Some(op) => Some(require_mapped_expression(mapped, op, origin)?),
                    None => None,
                };
                let when_then = remap_when_then(case.when_then.as_slice(), mapped, origin)?;
                let else_expression = match case.else_expression {
                    Some(e) => Some(require_mapped_expression(mapped, e, origin)?),
                    None => None,
                };
                self.simplify_case(
                    graph,
                    CaseExpression {
                        operand,
                        when_then,
                        else_expression,
                    },
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::InList(in_list) => {
                let child = require_mapped_expression(mapped, in_list.expression, origin)?;
                let list = remap_expr_slice(in_list.list.as_slice(), mapped, origin)?;
                self.simplify_in_list(
                    graph,
                    InListExpression {
                        expression: child,
                        list,
                        negated: in_list.negated,
                    },
                    field,
                    expression.properties,
                    origin,
                )
            }
            ExpressionKind::FunctionCall(call) => {
                if let Some(simplified) =
                    self.try_simplify_if_call(graph, &call, &field, mapped, origin)?
                {
                    return Ok(simplified);
                }
                rebuild_analyzed_expression(
                    graph,
                    Expression {
                        kind: ExpressionKind::FunctionCall(call),
                        field: Deferred::Ready(field),
                        properties: expression.properties,
                        origin,
                    },
                    mapped,
                )
            }
            _ => rebuild_analyzed_expression(
                graph,
                Expression {
                    kind: expression.kind,
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin,
                },
                mapped,
            ),
        }
    }
}

fn choose_if_branch(
    cond_bool: Option<bool>,
    cond_null: bool,
    then_expr: ExpressionId,
    else_expr: ExpressionId,
) -> Option<ExpressionId> {
    match cond_bool {
        Some(true) => Some(then_expr),
        Some(false) => Some(else_expr),
        None => {
            if cond_null {
                Some(else_expr)
            } else {
                None
            }
        }
    }
}

fn remap_when_then(
    when_then: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(when_then.len());
    let mut i = 0usize;
    while i < when_then.len() {
        let (w, t) = when_then[i];
        let mw = require_mapped_expression(mapped, w, origin)?;
        let mt = require_mapped_expression(mapped, t, origin)?;
        out.push((mw, mt));
        i += 1;
    }
    Ok(out)
}

fn remap_expr_slice(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let me = require_mapped_expression(mapped, exprs[i], origin)?;
        out.push(me);
        i += 1;
    }
    Ok(out)
}

impl SimplifyPredicatesExpressionRewriter {
    fn try_simplify_if_call(
        &mut self,
        graph: &mut PlanGraph,
        call: &sail_plan_core::graph::FunctionCall,
        field: &Field,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let Deferred::Ready(fn_id) = call.function else {
            return Ok(None);
        };
        if call.arguments.len() != 3 || call.filter.is_some() || !call.order_by.is_empty() {
            return Ok(None);
        }
        let Some(def) = graph.resources().function(fn_id) else {
            return Ok(None);
        };
        let prim_sym = def.primitive.name;
        if graph.symbols().get(prim_sym) != Some("spark.scalar.if") {
            return Ok(None);
        }
        let cond = require_mapped_expression(mapped, call.arguments[0].expression, origin)?;
        let then_expr = require_mapped_expression(mapped, call.arguments[1].expression, origin)?;
        let else_expr = require_mapped_expression(mapped, call.arguments[2].expression, origin)?;
        let cond_bool = boolean_literal_value(graph, cond);
        let cond_null = is_null_literal(graph, cond);
        let Some(chosen_id) = choose_if_branch(cond_bool, cond_null, then_expr, else_expr) else {
            return Ok(None);
        };
        let Some(cf) = graph.expression_field(chosen_id).cloned() else {
            return Ok(None);
        };
        if cf.data_type != field.data_type {
            return Ok(None);
        }
        self.changed = true;
        if cf.nullable == field.nullable {
            return Ok(Some(chosen_id));
        }
        let Some(chosen_expr) = graph.expression(chosen_id).cloned() else {
            return Ok(None);
        };
        let rebuilt = graph.add_expression(Expression {
            kind: chosen_expr.kind,
            field: Deferred::Ready(Field {
                name: cf.name,
                data_type: cf.data_type,
                nullable: field.nullable,
                metadata: cf.metadata,
            }),
            properties: chosen_expr.properties,
            origin: chosen_expr.origin,
        })?;
        Ok(Some(rebuilt))
    }

    fn simplify_unary(
        &mut self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        match operator {
            UnaryOperator::Not => {
                if let Some(boolean) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, !boolean, field, origin)
                } else if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_null_literal(graph, field, origin)
                } else if let Some(grandchild) = inner_not_child(graph, child) {
                    self.changed = true;
                    Ok(grandchild)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::Negate => {
                if let Some(grandchild) = inner_negate_child(graph, child)
                    && let Some(gf) = graph.expression_field(grandchild)
                    && gf.data_type == field.data_type
                    && gf.nullable == field.nullable
                    && is_pure_total_expression(graph, grandchild)
                {
                    self.changed = true;
                    return Ok(grandchild);
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Unary {
                        operator,
                        expression: child,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
            UnaryOperator::IsNull | UnaryOperator::IsUnknown => {
                if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsTrue => {
                if let Some(b) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, b, field, origin)
                } else if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNotTrue => {
                if let Some(b) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, !b, field, origin)
                } else if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsFalse => {
                if let Some(b) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, !b, field, origin)
                } else if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNotFalse => {
                if let Some(b) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, b, field, origin)
                } else if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::BitwiseNot => graph.add_expression(Expression {
                kind: ExpressionKind::Unary {
                    operator,
                    expression: child,
                },
                field: Deferred::Ready(field),
                properties,
                origin,
            }),
        }
    }

    fn simplify_binary(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let simplified = match operator {
            BinaryOperator::And | BinaryOperator::Or => {
                self.try_simplify_logical(graph, operator, left, right, &field, origin)?
            }
            BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::LessThan
            | BinaryOperator::LessThanOrEqual
            | BinaryOperator::GreaterThan
            | BinaryOperator::GreaterThanOrEqual
            | BinaryOperator::IsDistinctFrom
            | BinaryOperator::IsNotDistinctFrom => self.try_simplify_comparison(
                graph, operator, left, right, &field, properties, origin,
            )?,
            BinaryOperator::Add | BinaryOperator::Subtract | BinaryOperator::Multiply => {
                try_simplify_integer_arithmetic(graph, operator, left, right, &field, origin)?
            }
            _ => None,
        };
        if let Some(expr) = simplified {
            self.changed = true;
            return Ok(expr);
        }
        let rebuilt_props = recompute_binary_properties(graph, operator, left, right, properties);
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            field: Deferred::Ready(field),
            properties: rebuilt_props,
            origin,
        })
    }

    fn try_simplify_logical(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let identity = operator == BinaryOperator::And;
        if let Some(res) =
            self.try_simplify_logical_identity(graph, identity, left, right, field, origin)?
        {
            return Ok(Some(res));
        }
        if let Some(res) =
            self.try_simplify_logical_identities(graph, identity, left, right, field, origin)?
        {
            return Ok(Some(res));
        }
        if operator == BinaryOperator::Or {
            return self.try_factor_or_common_conjuncts(graph, left, right, field, origin);
        }
        Ok(None)
    }

    fn try_simplify_logical_identity(
        &self,
        graph: &mut PlanGraph,
        identity: bool,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let left_value = boolean_literal_value(graph, left);
        let right_value = boolean_literal_value(graph, right);
        if left_value == Some(identity) {
            return Ok(Some(right));
        }
        if right_value == Some(identity) {
            return Ok(Some(left));
        }
        let absorbs = (left_value == Some(!identity) && is_pure_total_expression(graph, right))
            || (right_value == Some(!identity) && is_pure_total_expression(graph, left));
        if absorbs {
            let expr = self.add_boolean_literal(graph, !identity, field.clone(), origin)?;
            return Ok(Some(expr));
        }
        Ok(None)
    }

    fn try_simplify_logical_identities(
        &self,
        graph: &mut PlanGraph,
        identity: bool,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        if is_pure_total_expression(graph, left) && expressions_equal_bound(graph, left, right) {
            return Ok(Some(left));
        }
        if is_complement_pair(graph, left, right) {
            let expr = self.add_boolean_literal(graph, !identity, field.clone(), origin)?;
            return Ok(Some(expr));
        }
        Ok(None)
    }

    fn try_simplify_comparison(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        if let Some((unwrapped_left, unwrapped_right)) =
            try_unwrap_widening_float_comparison(graph, left, right, origin)?
        {
            let expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator,
                    left: unwrapped_left,
                    right: unwrapped_right,
                },
                field: Deferred::Ready(field.clone()),
                properties,
                origin,
            })?;
            return Ok(Some(expr));
        }
        if let Some(null_safe) =
            self.try_simplify_null_safe_vs_null(graph, operator, left, right, field, origin)?
        {
            return Ok(Some(null_safe));
        }
        if let Some(folded) = fold_literal_comparison(graph, operator, left, right) {
            let expr = self.add_boolean_literal(graph, folded, field.clone(), origin)?;
            return Ok(Some(expr));
        }
        if let Some(refl) = fold_reflexive_comparison(graph, operator, left, right) {
            let expr = self.add_boolean_literal(graph, refl, field.clone(), origin)?;
            return Ok(Some(expr));
        }
        Ok(None)
    }

    fn try_simplify_null_safe_vs_null(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let unary_op = match operator {
            BinaryOperator::IsNotDistinctFrom => UnaryOperator::IsNull,
            BinaryOperator::IsDistinctFrom => UnaryOperator::IsNotNull,
            _ => return Ok(None),
        };
        let target = if is_null_literal(graph, right) && is_pure_total_expression(graph, left) {
            Some(left)
        } else if is_null_literal(graph, left) && is_pure_total_expression(graph, right) {
            Some(right)
        } else {
            None
        };
        match target {
            Some(expr) => {
                let res = self.simplify_unary(
                    graph,
                    unary_op,
                    expr,
                    field.clone(),
                    Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                )?;
                Ok(Some(res))
            }
            None => Ok(None),
        }
    }

    fn simplify_cast(
        &mut self,
        graph: &mut PlanGraph,
        cast: CastExpression,
        child: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if is_identity_cast(graph, child, cast.target_type, &field) {
            self.changed = true;
            return Ok(child);
        }
        if is_foldable_null_cast(graph, child, cast.target_type) {
            self.changed = true;
            return graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: cast.target_type,
                    value: None,
                }),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            });
        }
        if let Some(casted_val) = try_fold_cast_value(graph, child, cast.target_type) {
            let val_id = graph.add_value(casted_val)?;
            self.changed = true;
            return graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: cast.target_type,
                    value: Some(val_id),
                }),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            });
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: child,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }

    fn simplify_case(
        &mut self,
        graph: &mut PlanGraph,
        case: CaseExpression,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if case.operand.is_none() {
            let (kept, resolved_else, modified) =
                filter_case_when_then(graph, case.when_then.as_slice(), case.else_expression);
            if kept.is_empty() {
                if let Some(reduced) =
                    self.try_reduce_empty_case(graph, resolved_else, &field, origin)?
                {
                    return Ok(reduced);
                }
                return graph.add_expression(Expression {
                    kind: ExpressionKind::Case(case),
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                });
            }
            if modified {
                self.changed = true;
            }
            return graph.add_expression(Expression {
                kind: ExpressionKind::Case(CaseExpression {
                    operand: None,
                    when_then: kept,
                    else_expression: resolved_else,
                }),
                field: Deferred::Ready(field),
                properties,
                origin,
            });
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::Case(case),
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }

    fn try_reduce_empty_case(
        &mut self,
        graph: &mut PlanGraph,
        resolved_else: Option<ExpressionId>,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        match resolved_else {
            Some(else_id) => {
                let Some(ef) = graph.expression_field(else_id).cloned() else {
                    return Ok(None);
                };
                if ef.data_type != field.data_type {
                    return Ok(None);
                }
                self.changed = true;
                if ef.nullable == field.nullable {
                    return Ok(Some(else_id));
                }
                let Some(else_expr) = graph.expression(else_id).cloned() else {
                    return Ok(None);
                };
                let rebuilt = graph.add_expression(Expression {
                    kind: else_expr.kind,
                    field: Deferred::Ready(Field {
                        name: ef.name,
                        data_type: ef.data_type,
                        nullable: field.nullable,
                        metadata: ef.metadata,
                    }),
                    properties: else_expr.properties,
                    origin: else_expr.origin,
                })?;
                Ok(Some(rebuilt))
            }
            None => {
                if field.nullable {
                    self.changed = true;
                    let lit = self.add_null_literal(graph, field.clone(), origin)?;
                    Ok(Some(lit))
                } else {
                    Ok(None)
                }
            }
        }
    }

    fn simplify_in_list(
        &mut self,
        graph: &mut PlanGraph,
        in_list: InListExpression,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if in_list.list.is_empty() && is_pure_total_expression(graph, in_list.expression) {
            self.changed = true;
            return self.add_boolean_literal(graph, in_list.negated, field, origin);
        }
        if in_list.list.len() == 1 {
            let single = in_list.list[0];
            if !is_null_literal(graph, single) {
                let op = if in_list.negated {
                    BinaryOperator::NotEqual
                } else {
                    BinaryOperator::Equal
                };
                self.changed = true;
                return self.simplify_binary(
                    graph,
                    op,
                    in_list.expression,
                    single,
                    field,
                    properties,
                    origin,
                );
            }
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::InList(in_list),
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }

    fn try_factor_or_common_conjuncts(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let disjuncts = split_disjuncts(graph, left, right)?;
        if disjuncts.len() < 2 {
            return Ok(None);
        }
        let branch_conjuncts = collect_branch_conjuncts(graph, disjuncts.as_slice())?;
        let common = find_common_conjuncts(graph, branch_conjuncts.as_slice());
        if common.is_empty() {
            return Ok(None);
        }
        let (mut remaining_branches, has_true_branch) = build_remaining_branches(
            graph,
            branch_conjuncts.as_slice(),
            common.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let mut all_conjuncts = common;
        if has_true_branch {
            if !all_branches_pure(graph, remaining_branches.as_slice()) {
                let true_lit = self.add_boolean_literal(graph, true, field.clone(), origin)?;
                remaining_branches.push(true_lit);
                if let Some(or_expr) = combine_disjuncts(
                    graph,
                    remaining_branches.as_slice(),
                    self.boolean_type,
                    self.or_name,
                    origin,
                )? {
                    all_conjuncts.push(or_expr);
                }
            }
        } else if let Some(or_expr) = combine_disjuncts(
            graph,
            remaining_branches.as_slice(),
            self.boolean_type,
            self.or_name,
            origin,
        )? {
            all_conjuncts.push(or_expr);
        }
        combine_conjuncts(
            graph,
            all_conjuncts.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )
    }

    fn add_boolean_literal(
        &self,
        graph: &mut PlanGraph,
        value: bool,
        field: Field,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let value_id = graph.add_value(Value::Boolean(value))?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: self.boolean_type,
                value: Some(value_id),
            }),
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: self.boolean_type,
                nullable: false,
                metadata: field.metadata,
            }),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })
    }

    fn add_null_literal(
        &self,
        graph: &mut PlanGraph,
        field: Field,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let data_type = field.data_type;
        graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type,
                value: None,
            }),
            field: Deferred::Ready(Field {
                name: field.name,
                data_type,
                nullable: true,
                metadata: field.metadata,
            }),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })
    }
}

/// Sail exact numeric widening comparison unwrapping using pure integer IEEE-754 bit arithmetic.
fn try_unwrap_widening_float_comparison(
    graph: &mut PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<(ExpressionId, ExpressionId)>> {
    if let Some((val, narrowed_lit)) = try_unwrap_float_cast_pair(graph, left, right, origin)? {
        return Ok(Some((val, narrowed_lit)));
    }
    if let Some((val, narrowed_lit)) = try_unwrap_float_cast_pair(graph, right, left, origin)? {
        return Ok(Some((narrowed_lit, val)));
    }
    Ok(None)
}

fn try_unwrap_float_cast_pair(
    graph: &mut PlanGraph,
    cast_id: ExpressionId,
    lit_id: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<(ExpressionId, ExpressionId)>> {
    let Some(cast_expr) = graph.expression(cast_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Cast(cast) = cast_expr.kind else {
        return Ok(None);
    };
    let Some(source_field) = graph.expression_field(cast.expression).cloned() else {
        return Ok(None);
    };
    if cast.is_try && !source_field.nullable {
        return Ok(None);
    }
    let Some(lit_expr) = graph.expression(lit_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Literal(tv) = lit_expr.kind else {
        return Ok(None);
    };
    let Some(val_id) = tv.value else {
        return Ok(None);
    };
    let Some(source_dt) = graph.data_type(source_field.data_type).cloned() else {
        return Ok(None);
    };
    let Some(target_dt) = graph.data_type(cast.target_type).cloned() else {
        return Ok(None);
    };
    if tv.data_type != cast.target_type {
        return Ok(None);
    }
    let Some(lit_val) = graph.value(val_id).cloned() else {
        return Ok(None);
    };
    let Some(lit_field) = lit_expr.field.as_ready().cloned() else {
        return Ok(None);
    };

    let narrowed_value = match (&source_dt, &target_dt, &lit_val) {
        (DataType::Int8, DataType::Int16, Value::Int16(v)) => match i8::try_from(*v) {
            Ok(n) => Some(Value::Int8(n)),
            Err(_) => None,
        },
        (DataType::Int8, DataType::Int32, Value::Int32(v)) => match i8::try_from(*v) {
            Ok(n) => Some(Value::Int8(n)),
            Err(_) => None,
        },
        (DataType::Int8, DataType::Int64, Value::Int64(v)) => match i8::try_from(*v) {
            Ok(n) => Some(Value::Int8(n)),
            Err(_) => None,
        },
        (DataType::Int16, DataType::Int32, Value::Int32(v)) => match i16::try_from(*v) {
            Ok(n) => Some(Value::Int16(n)),
            Err(_) => None,
        },
        (DataType::Int16, DataType::Int64, Value::Int64(v)) => match i16::try_from(*v) {
            Ok(n) => Some(Value::Int16(n)),
            Err(_) => None,
        },
        (DataType::Int32, DataType::Int64, Value::Int64(v)) => match i32::try_from(*v) {
            Ok(n) => Some(Value::Int32(n)),
            Err(_) => None,
        },
        (DataType::UInt8, DataType::UInt16, Value::UInt16(v)) => match u8::try_from(*v) {
            Ok(n) => Some(Value::UInt8(n)),
            Err(_) => None,
        },
        (DataType::UInt8, DataType::UInt32, Value::UInt32(v)) => match u8::try_from(*v) {
            Ok(n) => Some(Value::UInt8(n)),
            Err(_) => None,
        },
        (DataType::UInt8, DataType::UInt64, Value::UInt64(v)) => match u8::try_from(*v) {
            Ok(n) => Some(Value::UInt8(n)),
            Err(_) => None,
        },
        (DataType::UInt16, DataType::UInt32, Value::UInt32(v)) => match u16::try_from(*v) {
            Ok(n) => Some(Value::UInt16(n)),
            Err(_) => None,
        },
        (DataType::UInt16, DataType::UInt64, Value::UInt64(v)) => match u16::try_from(*v) {
            Ok(n) => Some(Value::UInt16(n)),
            Err(_) => None,
        },
        (DataType::UInt32, DataType::UInt64, Value::UInt64(v)) => match u32::try_from(*v) {
            Ok(n) => Some(Value::UInt32(n)),
            Err(_) => None,
        },
        (DataType::Int8, DataType::Float32, Value::Float32Bits(bits)) => {
            match exact_f32_bits_to_i64(*bits) {
                Some(v) => match i8::try_from(v) {
                    Ok(n) => Some(Value::Int8(n)),
                    Err(_) => None,
                },
                None => None,
            }
        }
        (DataType::Int16, DataType::Float32, Value::Float32Bits(bits)) => {
            match exact_f32_bits_to_i64(*bits) {
                Some(v) => match i16::try_from(v) {
                    Ok(n) => Some(Value::Int16(n)),
                    Err(_) => None,
                },
                None => None,
            }
        }
        (DataType::Int8, DataType::Float64, Value::Float64Bits(bits)) => {
            match exact_f64_bits_to_i64(*bits) {
                Some(v) => match i8::try_from(v) {
                    Ok(n) => Some(Value::Int8(n)),
                    Err(_) => None,
                },
                None => None,
            }
        }
        (DataType::Int16, DataType::Float64, Value::Float64Bits(bits)) => {
            match exact_f64_bits_to_i64(*bits) {
                Some(v) => match i16::try_from(v) {
                    Ok(n) => Some(Value::Int16(n)),
                    Err(_) => None,
                },
                None => None,
            }
        }
        (DataType::Int32, DataType::Float64, Value::Float64Bits(bits)) => {
            match exact_f64_bits_to_i64(*bits) {
                Some(v) => match i32::try_from(v) {
                    Ok(n) => Some(Value::Int32(n)),
                    Err(_) => None,
                },
                None => None,
            }
        }
        #[expect(clippy::manual_map)]
        (DataType::Float32, DataType::Float64, Value::Float64Bits(bits)) => {
            match exact_f64_bits_to_f32_bits(*bits) {
                Some(f32_bits) => Some(Value::Float32Bits(f32_bits)),
                None => None,
            }
        }
        _ => None,
    };

    let Some(narrowed) = narrowed_value else {
        return Ok(None);
    };
    let narrowed_val_id = graph.add_value(narrowed)?;
    let narrowed_lit_id = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: source_field.data_type,
            value: Some(narrowed_val_id),
        }),
        field: Deferred::Ready(Field {
            name: lit_field.name,
            data_type: source_field.data_type,
            nullable: false,
            metadata: lit_field.metadata,
        }),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    Ok(Some((cast.expression, narrowed_lit_id)))
}

/// Converts finite IEEE-754 f32 bits to an exact integer when the value is an exact integer
/// (note: rejects `-0.0` so integer `0` never loses negative-zero bit equality if compared).
fn exact_f32_bits_to_i64(bits: u32) -> Option<i64> {
    let sign = (bits >> 31) != 0;
    let exp = ((bits >> 23) & 0xff) as i32;
    let frac = bits & 0x7f_ffff;
    if exp == 0xff {
        return None;
    }
    if exp == 0 {
        if frac == 0 && !sign {
            return Some(0);
        }
        return None;
    }
    let unbiased = exp - 127;
    if !(0..=23).contains(&unbiased) {
        return None;
    }
    let shift = 23 - unbiased;
    if shift > 0 && (frac & ((1u32 << shift) - 1)) != 0 {
        return None;
    }
    let mag = ((1u32 << 23) | frac) >> shift;
    let signed = if sign { -(mag as i64) } else { mag as i64 };
    Some(signed)
}

/// Converts finite IEEE-754 f64 bits to an exact integer when exact (and not `-0.0`).
fn exact_f64_bits_to_i64(bits: u64) -> Option<i64> {
    let sign = (bits >> 63) != 0;
    let exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & 0x000f_ffff_ffff_ffff;
    if exp == 0x7ff {
        return None;
    }
    if exp == 0 {
        if frac == 0 && !sign {
            return Some(0);
        }
        return None;
    }
    let unbiased = exp - 1023;
    if !(0..=52).contains(&unbiased) {
        return None;
    }
    let shift = 52 - unbiased;
    if shift > 0 && (frac & ((1u64 << shift) - 1)) != 0 {
        return None;
    }
    let mag = ((1u64 << 52) | frac) >> shift;
    let signed = if sign { -(mag as i64) } else { mag as i64 };
    Some(signed)
}

/// Converts finite IEEE-754 f64 bits to f32 bits iff widening back recovers the exact f64 bits.
fn exact_f64_bits_to_f32_bits(bits: u64) -> Option<u32> {
    let sign = ((bits >> 63) as u32) << 31;
    let exp64 = ((bits >> 52) & 0x7ff) as i32;
    let frac64 = bits & 0x000f_ffff_ffff_ffff;
    if exp64 == 0x7ff {
        return None;
    }
    if exp64 == 0 && frac64 == 0 {
        return Some(sign);
    }
    // Lower 29 mantissa bits must be zero for normal f32 representation.
    let exp32 = exp64 - 1023 + 127;
    if (1..=254).contains(&exp32) {
        if (frac64 & ((1u64 << 29) - 1)) != 0 {
            return None;
        }
        let frac32 = (frac64 >> 29) as u32;
        return Some(sign | ((exp32 as u32) << 23) | frac32);
    }
    // Exact f32 subnormal: exp32 in -22..=0, implicit leading 1 shifts right by (1 - exp32).
    if (-22..=0).contains(&exp32) {
        let shift = (30 - exp32) as u32;
        let full_sig = (1u64 << 52) | frac64;
        if (full_sig & ((1u64 << shift) - 1)) != 0 {
            return None;
        }
        let frac32 = (full_sig >> shift) as u32;
        return Some(sign | frac32);
    }
    None
}

fn is_complement_pair(graph: &PlanGraph, left: ExpressionId, right: ExpressionId) -> bool {
    if let Some(inner) = inner_not_child(graph, left)
        && is_non_null_pure_total(graph, inner)
        && expressions_equal_bound(graph, inner, right)
    {
        return true;
    }
    if let Some(inner) = inner_not_child(graph, right)
        && is_non_null_pure_total(graph, inner)
        && expressions_equal_bound(graph, inner, left)
    {
        return true;
    }
    false
}

fn fold_reflexive_comparison(
    graph: &PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
) -> Option<bool> {
    if !is_pure_total_expression(graph, left) || !expressions_equal_bound(graph, left, right) {
        return None;
    }
    let non_null_non_float = match graph.expression_field(left) {
        Some(field) => !field.nullable && !data_type_contains_float(graph, field.data_type),
        None => false,
    };
    match operator {
        BinaryOperator::IsNotDistinctFrom => Some(true),
        BinaryOperator::IsDistinctFrom => Some(false),
        BinaryOperator::Equal
        | BinaryOperator::LessThanOrEqual
        | BinaryOperator::GreaterThanOrEqual
            if non_null_non_float =>
        {
            Some(true)
        }
        BinaryOperator::NotEqual | BinaryOperator::LessThan | BinaryOperator::GreaterThan
            if non_null_non_float =>
        {
            Some(false)
        }
        _ => None,
    }
}

fn fold_literal_comparison(
    graph: &PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
) -> Option<bool> {
    if let (Some(l), Some(r)) = (
        integer_literal_value(graph, left),
        integer_literal_value(graph, right),
    ) {
        return match operator {
            BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom => Some(l == r),
            BinaryOperator::NotEqual | BinaryOperator::IsDistinctFrom => Some(l != r),
            BinaryOperator::LessThan => Some(l < r),
            BinaryOperator::LessThanOrEqual => Some(l <= r),
            BinaryOperator::GreaterThan => Some(l > r),
            BinaryOperator::GreaterThanOrEqual => Some(l >= r),
            _ => None,
        };
    }
    if let (Some(l), Some(r)) = (
        boolean_literal_value(graph, left),
        boolean_literal_value(graph, right),
    ) {
        return match operator {
            BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom => Some(l == r),
            BinaryOperator::NotEqual | BinaryOperator::IsDistinctFrom => Some(l != r),
            BinaryOperator::LessThan => Some(!l && r),
            BinaryOperator::LessThanOrEqual => Some(!l || r),
            BinaryOperator::GreaterThan => Some(l && !r),
            BinaryOperator::GreaterThanOrEqual => Some(l || !r),
            _ => None,
        };
    }
    None
}

fn is_forbidden_null_cast(graph: &PlanGraph, from: DataTypeId, to: DataTypeId) -> bool {
    let (Some(src), Some(dst)) = (graph.data_type(from), graph.data_type(to)) else {
        return false;
    };
    let src_is_collection = matches!(
        src,
        DataType::List { .. }
            | DataType::LargeList { .. }
            | DataType::FixedSizeList { .. }
            | DataType::Map { .. }
    );
    if !src_is_collection {
        return false;
    }
    !matches!(
        dst,
        DataType::Null
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::List { .. }
            | DataType::LargeList { .. }
            | DataType::FixedSizeList { .. }
            | DataType::Map { .. }
            | DataType::Struct { .. }
    )
}

fn cast_i64_to_int_value(val: i64, target_dt: &DataType) -> Option<Value> {
    match target_dt {
        DataType::Int8 if val >= i8::MIN as i64 && val <= i8::MAX as i64 => {
            Some(Value::Int8(val as i8))
        }
        DataType::Int16 if val >= i16::MIN as i64 && val <= i16::MAX as i64 => {
            Some(Value::Int16(val as i16))
        }
        DataType::Int32 if val >= i32::MIN as i64 && val <= i32::MAX as i64 => {
            Some(Value::Int32(val as i32))
        }
        DataType::Int64 => Some(Value::Int64(val)),
        _ => None,
    }
}

fn try_simplify_integer_arithmetic(
    graph: &mut PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    field: &Field,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(dt) = graph.data_type(field.data_type).cloned() else {
        return Ok(None);
    };
    let is_int = matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    );
    if !is_int {
        return Ok(None);
    }

    // Constant fold integer literal arithmetic safely (checked).
    if let (Some(l), Some(r)) = (
        integer_literal_value(graph, left),
        integer_literal_value(graph, right),
    ) && let Some(folded_val) = fold_checked_integer_binary(&dt, operator, l, r)
    {
        let val_id = graph.add_value(folded_val)?;
        let expr_id = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: field.data_type,
                value: Some(val_id),
            }),
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: field.data_type,
                nullable: false,
                metadata: field.metadata.clone(),
            }),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })?;
        return Ok(Some(expr_id));
    }

    // Algebraic identities preserving exact type and nullability.
    let left_int = integer_literal_value(graph, left);
    let right_int = integer_literal_value(graph, right);
    let candidate = match operator {
        BinaryOperator::Add => {
            if right_int == Some(0) {
                Some(left)
            } else if left_int == Some(0) {
                Some(right)
            } else {
                None
            }
        }
        BinaryOperator::Subtract => {
            if right_int == Some(0) {
                Some(left)
            } else {
                None
            }
        }
        BinaryOperator::Multiply => {
            if right_int == Some(1) {
                Some(left)
            } else if left_int == Some(1) {
                Some(right)
            } else {
                None
            }
        }
        _ => None,
    };
    if let Some(cand) = candidate
        && let Some(cf) = graph.expression_field(cand)
        && cf.data_type == field.data_type
        && cf.nullable == field.nullable
    {
        return Ok(Some(cand));
    }
    Ok(None)
}

fn inner_not_child(graph: &PlanGraph, id: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(id)?;
    match inner.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: grandchild,
        } => Some(grandchild),
        _ => None,
    }
}

fn inner_negate_child(graph: &PlanGraph, id: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(id)?;
    match inner.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            expression: grandchild,
        } => Some(grandchild),
        _ => None,
    }
}

fn is_non_null_pure_total(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    !field.nullable && is_pure_total_expression(graph, id)
}

fn split_disjuncts(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
) -> PlanResult<Vec<ExpressionId>> {
    let mut disjuncts = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    let mut stack = Vec::new();
    stack.push((right, false));
    stack.push((left, false));
    while let Some((expr_id, exiting)) = stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= active.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if exiting {
            active[idx] = false;
            continue;
        }
        let expr = graph.require_expression(expr_id, Origin::none())?;
        if active[idx] {
            return Err(PlanError::InvalidGraph {
                origin: expr.origin,
            });
        }
        if let ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } = expr.kind
        {
            active[idx] = true;
            stack.push((expr_id, true));
            stack.push((right, false));
            stack.push((left, false));
        } else {
            disjuncts.push(expr_id);
        }
    }
    Ok(disjuncts)
}

fn combine_or(
    graph: &mut PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (left_field, left_properties) =
        graph.require_expression_field_and_properties(left, origin)?;
    let left_nullable = left_field.nullable;
    let (right_field, right_properties) =
        graph.require_expression_field_and_properties(right, origin)?;
    let right_nullable = right_field.nullable;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        },
        field: Deferred::Ready(Field::new(
            name,
            boolean_type,
            left_nullable || right_nullable,
        )),
        properties: Deferred::Ready(left_properties.combine(right_properties)),
        origin,
    })
}

fn combine_disjuncts(
    graph: &mut PlanGraph,
    disjuncts: &[ExpressionId],
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if disjuncts.is_empty() {
        return Ok(None);
    }
    let mut combined = disjuncts[0];
    for &disjunct in &disjuncts[1..] {
        combined = combine_or(graph, combined, disjunct, boolean_type, name, origin)?;
    }
    Ok(Some(combined))
}

fn collect_branch_conjuncts(
    graph: &PlanGraph,
    disjuncts: &[ExpressionId],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut branch_conjuncts = Vec::with_capacity(disjuncts.len());
    let mut i = 0usize;
    while i < disjuncts.len() {
        branch_conjuncts.push(split_conjuncts(graph, disjuncts[i])?);
        i += 1;
    }
    Ok(branch_conjuncts)
}

fn is_in_all_branches(
    graph: &PlanGraph,
    branches: &[Vec<ExpressionId>],
    candidate: ExpressionId,
) -> bool {
    let mut found_all = true;
    let mut i = 0usize;
    while found_all && i < branches.len() {
        if !contains_equivalent_expr(graph, branches[i].as_slice(), candidate) {
            found_all = false;
        }
        i += 1;
    }
    found_all
}

fn find_common_conjuncts(
    graph: &PlanGraph,
    branch_conjuncts: &[Vec<ExpressionId>],
) -> Vec<ExpressionId> {
    let mut common = Vec::new();
    if branch_conjuncts.is_empty() {
        return common;
    }
    let first = branch_conjuncts[0].as_slice();
    let rest = &branch_conjuncts[1..];
    let mut i = 0usize;
    while i < first.len() {
        let candidate = first[i];
        if is_pure_total_expression(graph, candidate)
            && !contains_equivalent_expr(graph, common.as_slice(), candidate)
            && is_in_all_branches(graph, rest, candidate)
        {
            common.push(candidate);
        }
        i += 1;
    }
    common
}

fn filter_non_common_conjuncts(
    graph: &PlanGraph,
    branch: &[ExpressionId],
    common: &[ExpressionId],
) -> Vec<ExpressionId> {
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < branch.len() {
        let expr_id = branch[i];
        if !contains_equivalent_expr(graph, common, expr_id) {
            kept.push(expr_id);
        }
        i += 1;
    }
    kept
}

fn build_remaining_branches(
    graph: &mut PlanGraph,
    branch_conjuncts: &[Vec<ExpressionId>],
    common: &[ExpressionId],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<ExpressionId>, bool)> {
    let mut remaining_branches = Vec::with_capacity(branch_conjuncts.len());
    let mut has_true_branch = false;
    let mut i = 0usize;
    while i < branch_conjuncts.len() {
        let kept = filter_non_common_conjuncts(graph, branch_conjuncts[i].as_slice(), common);
        if let Some(combined_branch) =
            combine_conjuncts(graph, kept.as_slice(), boolean_type, and_name, origin)?
        {
            remaining_branches.push(combined_branch);
        } else {
            has_true_branch = true;
        }
        i += 1;
    }
    Ok((remaining_branches, has_true_branch))
}

fn all_branches_pure(graph: &PlanGraph, branches: &[ExpressionId]) -> bool {
    let mut all_pure = true;
    let mut i = 0usize;
    while all_pure && i < branches.len() {
        if !is_pure_total_expression(graph, branches[i]) {
            all_pure = false;
        }
        i += 1;
    }
    all_pure
}

fn contains_equivalent_expr(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < haystack.len() {
        if expressions_structurally_equal(graph, haystack[i], needle) {
            found = true;
        }
        i += 1;
    }
    found
}

fn expressions_structurally_equal(
    graph: &PlanGraph,
    left_root: ExpressionId,
    right_root: ExpressionId,
) -> bool {
    if expressions_equal_bound(graph, left_root, right_root) {
        return true;
    }
    let Some((op_a, la, ra)) = extract_commutative_binary(graph, left_root) else {
        return false;
    };
    let Some((op_b, lb, rb)) = extract_commutative_binary(graph, right_root) else {
        return false;
    };
    op_a == op_b && expressions_equal_bound(graph, la, rb) && expressions_equal_bound(graph, ra, lb)
}

fn extract_commutative_binary(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(BinaryOperator, ExpressionId, ExpressionId)> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    match operator {
        BinaryOperator::Equal
        | BinaryOperator::NotEqual
        | BinaryOperator::IsDistinctFrom
        | BinaryOperator::IsNotDistinctFrom => Some((operator, left, right)),
        _ => None,
    }
}

fn recompute_binary_properties(
    graph: &PlanGraph,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    fallback: Deferred<ExpressionProperties>,
) -> Deferred<ExpressionProperties> {
    let is_total_op = matches!(
        operator,
        BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::LessThan
            | BinaryOperator::LessThanOrEqual
            | BinaryOperator::GreaterThan
            | BinaryOperator::GreaterThanOrEqual
            | BinaryOperator::IsDistinctFrom
            | BinaryOperator::IsNotDistinctFrom
            | BinaryOperator::And
            | BinaryOperator::Or
    );
    if !is_total_op {
        return fallback;
    }
    let lp = match graph.expression(left) {
        Some(e) => match e.properties {
            Deferred::Ready(p) => p,
            Deferred::Pending(_) => return fallback,
        },
        None => return fallback,
    };
    let rp = match graph.expression(right) {
        Some(e) => match e.properties {
            Deferred::Ready(p) => p,
            Deferred::Pending(_) => return fallback,
        },
        None => return fallback,
    };
    Deferred::Ready(ExpressionProperties::combine(lp, rp))
}

fn fold_checked_integer_binary(
    dt: &DataType,
    operator: BinaryOperator,
    l: i64,
    r: i64,
) -> Option<Value> {
    match dt {
        DataType::Int8 => {
            let a = i8::try_from(l).ok()?;
            let b = i8::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::Int8(v))
        }
        DataType::Int16 => {
            let a = i16::try_from(l).ok()?;
            let b = i16::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::Int16(v))
        }
        DataType::Int32 => {
            let a = i32::try_from(l).ok()?;
            let b = i32::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::Int32(v))
        }
        DataType::Int64 => {
            let v = match operator {
                BinaryOperator::Add => l.checked_add(r)?,
                BinaryOperator::Subtract => l.checked_sub(r)?,
                BinaryOperator::Multiply => l.checked_mul(r)?,
                _ => return None,
            };
            Some(Value::Int64(v))
        }
        DataType::UInt8 => {
            let a = u8::try_from(l).ok()?;
            let b = u8::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::UInt8(v))
        }
        DataType::UInt16 => {
            let a = u16::try_from(l).ok()?;
            let b = u16::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::UInt16(v))
        }
        DataType::UInt32 => {
            let a = u32::try_from(l).ok()?;
            let b = u32::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::UInt32(v))
        }
        DataType::UInt64 => {
            let a = u64::try_from(l).ok()?;
            let b = u64::try_from(r).ok()?;
            let v = match operator {
                BinaryOperator::Add => a.checked_add(b)?,
                BinaryOperator::Subtract => a.checked_sub(b)?,
                BinaryOperator::Multiply => a.checked_mul(b)?,
                _ => return None,
            };
            Some(Value::UInt64(v))
        }
        _ => None,
    }
}

fn is_ascii_ws_byte(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0c
}

fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    while start < bytes.len() && is_ascii_ws_byte(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_ascii_ws_byte(bytes[end - 1]) {
        end -= 1;
    }
    &bytes[start..end]
}

#[expect(clippy::manual_range_contains)]
fn eq_ascii_bytes_ci(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        let mut ca = a[i];
        let mut cb = b[i];
        if ca >= b'A' && ca <= b'Z' {
            ca += 32;
        }
        if cb >= b'A' && cb <= b'Z' {
            cb += 32;
        }
        if ca != cb {
            return false;
        }
        i += 1;
    }
    true
}

fn parse_special_float_cast(text: &str, target_dt: &DataType) -> Option<Value> {
    let trimmed = trim_ascii_bytes(text.as_bytes());
    if eq_ascii_bytes_ci(trimmed, b"nan") {
        return match target_dt {
            DataType::Float32 => Some(Value::Float32Bits(0x7fc0_0000)),
            DataType::Float64 => Some(Value::Float64Bits(0x7ff8_0000_0000_0000)),
            _ => None,
        };
    }
    if eq_ascii_bytes_ci(trimmed, b"inf")
        || eq_ascii_bytes_ci(trimmed, b"+inf")
        || eq_ascii_bytes_ci(trimmed, b"infinity")
        || eq_ascii_bytes_ci(trimmed, b"+infinity")
    {
        return match target_dt {
            DataType::Float32 => Some(Value::Float32Bits(0x7f80_0000)),
            DataType::Float64 => Some(Value::Float64Bits(0x7ff0_0000_0000_0000)),
            _ => None,
        };
    }
    if eq_ascii_bytes_ci(trimmed, b"-inf") || eq_ascii_bytes_ci(trimmed, b"-infinity") {
        return match target_dt {
            DataType::Float32 => Some(Value::Float32Bits(0xff80_0000)),
            DataType::Float64 => Some(Value::Float64Bits(0xfff0_0000_0000_0000)),
            _ => None,
        };
    }
    None
}

fn is_identity_cast(
    graph: &PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    field: &Field,
) -> bool {
    let Some(child_field) = graph.expression_field(child) else {
        return false;
    };
    child_field.data_type == target_type
        && child_field.nullable == field.nullable
        && child_field.metadata == field.metadata
}

fn is_foldable_null_cast(graph: &PlanGraph, child: ExpressionId, target_type: DataTypeId) -> bool {
    let Some(child_expr) = graph.expression(child) else {
        return false;
    };
    let ExpressionKind::Literal(tv) = &child_expr.kind else {
        return false;
    };
    tv.value.is_none() && !is_forbidden_null_cast(graph, tv.data_type, target_type)
}

fn try_fold_cast_value(
    graph: &PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
) -> Option<Value> {
    let target_dt = graph.data_type(target_type)?;
    if let Some(val_i64) = integer_literal_value(graph, child)
        && let Some(casted_val) = cast_i64_to_int_value(val_i64, target_dt)
    {
        return Some(casted_val);
    }
    let child_expr = graph.expression(child)?;
    let ExpressionKind::Literal(tv) = &child_expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let Value::Utf8(sym) = graph.values().get(val_id)? else {
        return None;
    };
    let text = graph.symbols().get(*sym)?;
    parse_special_float_cast(text, target_dt)
}

type FilteredCaseWhenThen = (
    Vec<(ExpressionId, ExpressionId)>,
    Option<ExpressionId>,
    bool,
);

fn filter_case_when_then(
    graph: &PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
) -> FilteredCaseWhenThen {
    let mut kept = Vec::with_capacity(when_then.len());
    let mut resolved_else = else_expr;
    let mut modified = false;
    let mut done = false;
    let mut i = 0usize;
    while !done && i < when_then.len() {
        let (w, t) = when_then[i];
        if boolean_literal_value(graph, w) == Some(false) || is_null_literal(graph, w) {
            modified = true;
        } else if boolean_literal_value(graph, w) == Some(true) {
            modified = true;
            resolved_else = Some(t);
            done = true;
        } else {
            kept.push((w, t));
        }
        i += 1;
    }
    (kept, resolved_else, modified)
}
