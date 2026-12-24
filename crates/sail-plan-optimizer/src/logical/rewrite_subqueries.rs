// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, ColumnReference, DataType, DataTypeId,
    Deferred, Distinct, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field,
    Filter, Join, JoinCondition, JoinKeyPair, JoinKind, Limit, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, RelationSchema, SelectItem, SymbolId, TypedValue,
    UnaryOperator, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, combine_conjuncts, require_mapped_relation,
    rewrite_expression, rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Mandatory subquery rewriting rule lowering `Exists`, `InSubquery`, `ScalarSubquery`, and
/// `LateralJoin` into relational joins, establishing `Decorrelated`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(),
)]
pub struct RewriteSubqueries;

impl RewriteSubqueries {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !has_any_subquery_or_lateral(&graph) {
            return graph.compact();
        }
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let mut rewriter = RewriteSubqueriesRelationRewriter {
            boolean_type,
            and_name,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        graph.compact()
    }
}

fn has_any_subquery_or_lateral(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            if matches!(relation.kind, RelationKind::LateralJoin(_)) {
                return true;
            }
            let mut exprs = Vec::new();
            relation.kind.push_root_expressions(&mut exprs);
            if expressions_contain_subquery(graph, exprs.as_slice()) {
                return true;
            }
        }
    }
    false
}

fn expressions_contain_subquery(graph: &PlanGraph, roots: &[ExpressionId]) -> bool {
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

struct RewriteSubqueriesRelationRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
}

impl RelationRewriter for RewriteSubqueriesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::LateralJoin(lateral) => {
                let left = require_mapped_relation(mapped, lateral.left, origin)?;
                let right = require_mapped_relation(mapped, lateral.right, origin)?;
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                let (clean_right, corr_filter) =
                    strip_outer_filter(graph, right, self.boolean_type, self.and_name, origin)?;
                let combined_filter = combine_optional_filters(
                    graph,
                    lateral.condition,
                    corr_filter,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let right_schema = graph.require_relation_schema(clean_right, origin)?.clone();
                let (equi_keys, residual_filter) = split_join_equi_keys(
                    graph,
                    combined_filter,
                    &left_schema,
                    &right_schema,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let out_schema = build_join_schema(lateral.kind, &left_schema, &right_schema);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right: clean_right,
                        kind: lateral.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter: residual_filter,
                            null_aware: false,
                        }),
                        join_data_type: None,
                        strategy: Deferred::pending(),
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mut current = require_mapped_relation(mapped, filter.input, origin)?;
                if !expressions_contain_subquery(graph, &[filter.predicate]) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: current,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let conjuncts = split_conjuncts(graph, filter.predicate)?;
                let mut residuals = Vec::new();
                current = self.lower_filter_conjuncts(
                    graph,
                    current,
                    conjuncts.as_slice(),
                    mapped,
                    &mut residuals,
                    origin,
                )?;
                let Some(residual_pred) = combine_conjuncts(
                    graph,
                    residuals.as_slice(),
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?
                else {
                    return Ok(current);
                };
                let current_schema = graph.require_relation_schema(current, origin)?.clone();
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: current,
                        predicate: residual_pred,
                    }),
                    schema: Deferred::Ready(current_schema),
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let (current, items) = self.lower_project_scalar_subqueries(
                    graph,
                    mapped_input,
                    project.items,
                    mapped,
                    origin,
                )?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: current,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl RewriteSubqueriesRelationRewriter {
    fn lower_filter_conjuncts(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        conjuncts: &[ExpressionId],
        mapped: &[Option<RelationId>],
        residuals: &mut Vec<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        for &conjunct in conjuncts {
            current = self.lower_single_filter_conjunct(
                graph, current, conjunct, mapped, residuals, origin,
            )?;
        }
        Ok(current)
    }

    fn lower_single_filter_conjunct(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        conjunct: ExpressionId,
        mapped: &[Option<RelationId>],
        residuals: &mut Vec<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let expr = graph.require_expression(conjunct, origin)?.clone();
        match expr.kind {
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_exists_subquery(graph, current, subquery, negated, origin)
            }
            ExpressionKind::Unary {
                operator: UnaryOperator::Not,
                expression: inner_id,
            } => {
                let inner = graph.require_expression(inner_id, origin)?.clone();
                match inner.kind {
                    ExpressionKind::Exists { subquery, negated } => {
                        let subquery = remap_subquery_relation(mapped, subquery);
                        self.lower_exists_subquery(graph, current, subquery, !negated, origin)
                    }
                    ExpressionKind::InSubquery {
                        expression,
                        subquery,
                        negated,
                    } => {
                        let subquery = remap_subquery_relation(mapped, subquery);
                        self.lower_in_subquery(
                            graph, current, expression, subquery, !negated, origin,
                        )
                    }
                    _ => {
                        let (next_input, rewritten_expr) = self.lower_scalar_subqueries_in_expr(
                            graph, current, conjunct, mapped, origin,
                        )?;
                        residuals.push(rewritten_expr);
                        Ok(next_input)
                    }
                }
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_in_subquery(graph, current, expression, subquery, negated, origin)
            }
            _ => {
                let (next_input, rewritten_expr) =
                    self.lower_scalar_subqueries_in_expr(graph, current, conjunct, mapped, origin)?;
                residuals.push(rewritten_expr);
                Ok(next_input)
            }
        }
    }

    fn lower_exists_subquery(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let right_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &right_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let kind = if negated {
            JoinKind::LeftAnti
        } else {
            JoinKind::LeftSemi
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right: clean_sub,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        })
    }

    fn lower_in_subquery(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        lhs_expr: ExpressionId,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let Some(first_attr) = sub_schema.attributes.first().cloned() else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let rhs_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
            field: Deferred::Ready(first_attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let (mut equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        equi_keys.push(JoinKeyPair {
            left: lhs_expr,
            right: rhs_col,
            null_safe: false,
        });
        let kind = if negated {
            JoinKind::LeftAnti
        } else {
            JoinKind::LeftSemi
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right: clean_sub,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: negated,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        })
    }

    fn lower_project_scalar_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        items: Vec<SelectItem>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, Vec<SelectItem>)> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let (next, rewritten) =
                self.lower_project_item_subqueries(graph, current, item, mapped, origin)?;
            current = next;
            out.push(rewritten);
        }
        Ok((current, out))
    }

    fn lower_project_item_subqueries(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        item: SelectItem,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, SelectItem)> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let (next, rewritten) = self
                    .lower_scalar_subqueries_in_expr(graph, current, expression, mapped, origin)?;
                Ok((
                    next,
                    SelectItem::Expression {
                        expression: rewritten,
                        alias,
                        metadata,
                    },
                ))
            }
            other => Ok((current, other)),
        }
    }

    fn lower_scalar_subqueries_in_expr(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        root: ExpressionId,
        mapped: &[Option<RelationId>],
        _origin: Origin,
    ) -> PlanResult<(RelationId, ExpressionId)> {
        if !expressions_contain_subquery(graph, &[root]) {
            return Ok((current, root));
        }
        let mut rewriter = ScalarSubqueryExtractor {
            current,
            mapped_rels: mapped,
            boolean_type: self.boolean_type,
            and_name: self.and_name,
        };
        let rewritten = rewrite_expression(graph, root, false, &mut rewriter)?;
        Ok((rewriter.current, rewritten))
    }
}

struct ScalarSubqueryExtractor<'a> {
    current: RelationId,
    mapped_rels: &'a [Option<RelationId>],
    boolean_type: DataTypeId,
    and_name: SymbolId,
}

impl ExpressionRewriter for ScalarSubqueryExtractor<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
                let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
                let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
                    return Err(PlanError::InvalidProjection { origin });
                };
                let (clean_sub, corr_filter) =
                    strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
                let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
                let (equi_keys, residual_filter) = split_join_equi_keys(
                    graph,
                    corr_filter,
                    &left_schema,
                    &sub_schema,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let is_uncorrelated = equi_keys.is_empty() && residual_filter.is_none();
                let limited_sub = if is_uncorrelated {
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input: clean_sub,
                            skip: None,
                            fetch: None,
                            resolved_skip: None,
                            resolved_fetch: Some(1),
                        }),
                        schema: Deferred::Ready(sub_schema.clone()),
                        origin,
                    })?
                } else {
                    clean_sub
                };
                let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &sub_schema);
                let joined = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: self.current,
                        right: limited_sub,
                        kind: JoinKind::LeftOuter,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter: residual_filter,
                            null_aware: false,
                        }),
                        join_data_type: None,
                        strategy: Deferred::pending(),
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })?;
                self.current = joined;
                let mut col_field = first_attr.field;
                col_field.nullable = true;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
                    field: Deferred::Ready(col_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                self.lower_value_exists(graph, subquery, negated, origin)
            }
            ExpressionKind::InSubquery {
                expression: lhs_id,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                let lhs =
                    sail_plan_core::rewrite::require_mapped_expression(mapped, lhs_id, origin)?;
                self.lower_value_in_subquery(graph, lhs, subquery, negated, origin)
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn remap_subquery_relation(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

impl ScalarSubqueryExtractor<'_> {
    fn lower_value_exists(
        &mut self,
        graph: &mut PlanGraph,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (marked_sub, mark_attr) =
            build_exists_marker_relation(graph, clean_sub, &sub_schema, self.boolean_type, origin)?;
        let marked_schema = graph.require_relation_schema(marked_sub, origin)?.clone();
        let (equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &marked_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &marked_schema);
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: self.current,
                right: marked_sub,
                kind: JoinKind::LeftOuter,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?;
        self.current = joined;
        build_marker_check_expr(graph, mark_attr, negated, self.boolean_type, origin)
    }

    fn lower_value_in_subquery(
        &mut self,
        graph: &mut PlanGraph,
        lhs: ExpressionId,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let Some(first_attr) = sub_schema.attributes.first().cloned() else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let (marked_sub, mark_attr) =
            build_exists_marker_relation(graph, clean_sub, &sub_schema, self.boolean_type, origin)?;
        let marked_schema = graph.require_relation_schema(marked_sub, origin)?.clone();
        let (mut equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &marked_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let rhs_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
            field: Deferred::Ready(first_attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        equi_keys.push(JoinKeyPair {
            left: lhs,
            right: rhs_col,
            null_safe: false,
        });
        let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &marked_schema);
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: self.current,
                right: marked_sub,
                kind: JoinKind::LeftOuter,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: negated,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?;
        self.current = joined;
        build_marker_check_expr(graph, mark_attr, negated, self.boolean_type, origin)
    }
}

fn build_exists_marker_relation(
    graph: &mut PlanGraph,
    sub: RelationId,
    sub_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, Attribute)> {
    let distinct_sub = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(Distinct {
            input: sub,
            on_exprs: None,
        }),
        schema: Deferred::Ready(sub_schema.clone()),
        origin,
    })?;
    let mark_name = graph.intern_symbol("__sail_subquery_mark")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(mark_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mark_attr_id = graph.allocate_attribute_id()?;
    let mark_attr = Attribute {
        id: mark_attr_id,
        field: Field::new(mark_name, boolean_type, false),
    };
    let mut items = Vec::with_capacity(sub_schema.attributes.len() + 1);
    let mut attrs = Vec::with_capacity(sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        sub_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    items.push(SelectItem::Expression {
        expression: true_expr,
        alias: Some(mark_name),
        metadata: None,
    });
    attrs.push(mark_attr.clone());
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: distinct_sub,
            items,
        }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })?;
    Ok((proj, mark_attr))
}

fn append_passthrough_select_items(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    items: &mut Vec<SelectItem>,
    attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for a in attributes {
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(a.id)),
            field: Deferred::Ready(a.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(a.field.name),
            metadata: None,
        });
        attrs.push(a.clone());
    }
    Ok(())
}

fn build_marker_check_expr(
    graph: &mut PlanGraph,
    mark_attr: Attribute,
    negated: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut nullable_field = mark_attr.field;
    nullable_field.nullable = true;
    let mark_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(mark_attr.id)),
        field: Deferred::Ready(nullable_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let op = if negated {
        UnaryOperator::IsNull
    } else {
        UnaryOperator::IsNotNull
    };
    let check_name = graph.intern_symbol("exists")?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: op,
            expression: mark_col,
        },
        field: Deferred::Ready(Field::new(check_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

enum OuterFilterWrapper {
    Project(Project, RelationSchema, Origin),
    Aggregate(Aggregate, RelationSchema, Origin),
}

type UnwrappedSubqueryFilter = (
    Vec<OuterFilterWrapper>,
    Option<(Filter, RelationSchema, Origin)>,
);

fn unwrap_subquery_to_filter(
    graph: &PlanGraph,
    subquery: RelationId,
    origin: Origin,
) -> PlanResult<UnwrappedSubqueryFilter> {
    let mut wrappers: Vec<OuterFilterWrapper> = Vec::new();
    let mut current = subquery;
    let mut depth = 0usize;
    let mut found_filter: Option<(Filter, RelationSchema, Origin)> = None;
    let mut keep_going = true;
    while depth < 8 && keep_going {
        depth += 1;
        let rel = graph.require_relation(current, origin)?.clone();
        match rel.schema {
            Deferred::Ready(rel_schema) => match rel.kind {
                RelationKind::Filter(filter) => {
                    found_filter = Some((filter, rel_schema, rel.origin));
                    keep_going = false;
                }
                RelationKind::Project(proj) => {
                    current = proj.input;
                    wrappers.push(OuterFilterWrapper::Project(proj, rel_schema, rel.origin));
                }
                RelationKind::Aggregate(agg) => {
                    current = agg.input;
                    wrappers.push(OuterFilterWrapper::Aggregate(agg, rel_schema, rel.origin));
                }
                _ => {
                    keep_going = false;
                }
            },
            Deferred::Pending(_) => {
                keep_going = false;
            }
        }
    }
    Ok((wrappers, found_filter))
}

fn rebuild_agg_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut agg: Aggregate,
    mut agg_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    agg.input = rebuilt;
    add_corr_attrs_to_agg(
        graph,
        &mut agg,
        &mut agg_schema,
        current_schema,
        inner_corr_attrs,
        w_origin,
    )?;
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(agg),
        schema: Deferred::Ready(agg_schema.clone()),
        origin: w_origin,
    })?;
    Ok((rel_id, agg_schema))
}

fn add_corr_attrs_to_agg(
    graph: &mut PlanGraph,
    agg: &mut Aggregate,
    agg_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<()> {
    for &attr_id in inner_corr_attrs {
        if agg_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: w_origin,
            })?;
            let insert_pos = agg.grouping.len();
            agg.grouping.push(col_expr);
            agg.with_grouping_expressions = true;
            if insert_pos <= agg_schema.attributes.len() {
                agg_schema.attributes.insert(insert_pos, src_attr);
            } else {
                agg_schema.attributes.push(src_attr);
            }
        }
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
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    proj.input = rebuilt;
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

fn add_corr_attrs_to_proj(
    graph: &mut PlanGraph,
    proj: &mut Project,
    proj_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<()> {
    for &attr_id in inner_corr_attrs {
        if proj_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: w_origin,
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

fn rebuild_outer_filter_wrappers(
    graph: &mut PlanGraph,
    mut wrappers: Vec<OuterFilterWrapper>,
    mut rebuilt: RelationId,
    mut current_schema: RelationSchema,
    inner_corr_attrs: &[AttributeId],
) -> PlanResult<RelationId> {
    while let Some(wrapper) = wrappers.pop() {
        let (next_rel, next_schema) = match wrapper {
            OuterFilterWrapper::Aggregate(agg, agg_schema, w_origin) => {
                rebuild_agg_wrapper_with_corr(
                    graph,
                    agg,
                    agg_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    w_origin,
                )?
            }
            OuterFilterWrapper::Project(proj, proj_schema, w_origin) => {
                rebuild_proj_wrapper_with_corr(
                    graph,
                    proj,
                    proj_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    w_origin,
                )?
            }
        };
        rebuilt = next_rel;
        current_schema = next_schema;
    }
    Ok(rebuilt)
}

/// Strips `Filter` conjuncts referencing `OuterReference` from a subquery relation (walking
/// down through `Project` and `Aggregate` layers as needed), converting `OuterReference(attr)`
/// to `ColumnReference::Resolved(attr)` for join evaluation.
fn strip_outer_filter(
    graph: &mut PlanGraph,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (wrappers, found_filter) = unwrap_subquery_to_filter(graph, subquery, origin)?;
    let Some((filter, filter_schema, filter_origin)) = found_filter else {
        return Ok((subquery, None));
    };
    let conjuncts = split_conjuncts(graph, filter.predicate)?;
    let mut inner = Vec::new();
    let mut outer = Vec::new();
    for &c in &conjuncts {
        if expression_has_outer_ref(graph, c) {
            outer.push(c);
        } else {
            inner.push(c);
        }
    }
    if outer.is_empty() {
        return Ok((subquery, None));
    }
    let inner_corr_attrs = collect_resolved_column_attrs(graph, outer.as_slice());
    let converted_outer = convert_outer_refs_list(graph, outer.as_slice())?;
    let outer_pred = combine_conjuncts(
        graph,
        converted_outer.as_slice(),
        boolean_type,
        and_name,
        origin,
    )?;
    let inner_pred = combine_conjuncts(graph, inner.as_slice(), boolean_type, and_name, origin)?;
    let rebuilt = match inner_pred {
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
    let rebuilt = rebuild_outer_filter_wrappers(
        graph,
        wrappers,
        rebuilt,
        filter_schema,
        inner_corr_attrs.as_slice(),
    )?;
    Ok((rebuilt, outer_pred))
}

fn contains_attr_id(list: &[AttributeId], target: AttributeId) -> bool {
    let mut seen = false;
    for &existing in list {
        if existing == target {
            seen = true;
        }
    }
    seen
}

fn collect_resolved_column_attrs(graph: &PlanGraph, roots: &[ExpressionId]) -> Vec<AttributeId> {
    let mut out = Vec::new();
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind
                && !contains_attr_id(out.as_slice(), attr_id)
            {
                out.push(attr_id);
            }
            expr.push_children(&mut stack);
        }
    }
    out
}

fn split_join_equi_keys(
    graph: &mut PlanGraph,
    filter: Option<ExpressionId>,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Option<ExpressionId>)> {
    let Some(pred) = filter else {
        return Ok((Vec::new(), None));
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let mut equi_keys = Vec::new();
    let mut residuals = Vec::new();
    for &c in &conjuncts {
        if let Some(pair) = try_extract_equi_pair(graph, c, left_schema, right_schema) {
            equi_keys.push(pair);
        } else {
            residuals.push(c);
        }
    }
    let residual_filter =
        combine_conjuncts(graph, residuals.as_slice(), boolean_type, and_name, origin)?;
    Ok((equi_keys, residual_filter))
}

fn try_extract_equi_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, lhs, rhs) = match expr.kind {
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
    let lhs_in_left = expr_uses_only_schema(graph, lhs, left_schema);
    let rhs_in_right = expr_uses_only_schema(graph, rhs, right_schema);
    if lhs_in_left && rhs_in_right {
        return Some(JoinKeyPair {
            left: lhs,
            right: rhs,
            null_safe,
        });
    }
    let lhs_in_right = expr_uses_only_schema(graph, lhs, right_schema);
    let rhs_in_left = expr_uses_only_schema(graph, rhs, left_schema);
    if lhs_in_right && rhs_in_left {
        return Some(JoinKeyPair {
            left: rhs,
            right: lhs,
            null_safe,
        });
    }
    None
}

fn expr_uses_only_schema(graph: &PlanGraph, root: ExpressionId, schema: &RelationSchema) -> bool {
    let mut stack = vec![root];
    let mut saw_col = false;
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind {
                saw_col = true;
                if schema.find_attribute(attr_id).is_none() {
                    return false;
                }
            }
            expr.push_children(&mut stack);
        }
    }
    saw_col
}

fn expression_has_outer_ref(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::OuterReference { .. }) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

fn convert_outer_refs_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(convert_outer_refs(graph, id)?);
    }
    Ok(out)
}

fn convert_outer_refs(graph: &mut PlanGraph, root: ExpressionId) -> PlanResult<ExpressionId> {
    let mut rewriter = OuterRefToColumnRewriter;
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct OuterRefToColumnRewriter;

impl ExpressionRewriter for OuterRefToColumnRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::OuterReference { attribute } => graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                field: expression.field,
                properties: expression.properties,
                origin,
            }),
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn combine_optional_filters(
    graph: &mut PlanGraph,
    a: Option<ExpressionId>,
    b: Option<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match (a, b) {
        (None, None) => Ok(None),
        (Some(x), None) | (None, Some(x)) => Ok(Some(x)),
        (Some(x), Some(y)) => {
            let expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::And,
                    left: x,
                    right: y,
                },
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            Ok(Some(expr))
        }
    }
}

fn build_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right.clone(),
        _ => {
            let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            let mut attrs = Vec::with_capacity(left.attributes.len() + right.attributes.len());
            for a in &left.attributes {
                attrs.push(Attribute {
                    id: a.id,
                    field: Field {
                        name: a.field.name,
                        data_type: a.field.data_type,
                        nullable: a.field.nullable || left_null,
                        metadata: a.field.metadata.clone(),
                    },
                });
            }
            for a in &right.attributes {
                attrs.push(Attribute {
                    id: a.id,
                    field: Field {
                        name: a.field.name,
                        data_type: a.field.data_type,
                        nullable: a.field.nullable || right_null,
                        metadata: a.field.metadata.clone(),
                    },
                });
            }
            RelationSchema::new(attrs)
        }
    }
}
