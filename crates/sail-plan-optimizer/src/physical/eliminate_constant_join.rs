// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/eliminate_constant_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, DataType, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, JoinKeyPair, JoinKind, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    make_resolved_column, remap_relation_children, substitute_attribute_expressions,
};
use crate::physical::helpers::combine_conjuncts_nonempty;

/// Eliminates joins against single-row constant relations (`Values` with 1 row or
/// `Empty { produce_one_row: true }`) by substituting the constant row into the join condition
/// and projecting the output schema, preserving the surviving input ordering.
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
    ),
    preserves(),
)]
pub struct EliminateConstantJoin;

impl EliminateConstantJoin {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = EliminateConstantJoinRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct EliminateConstantJoinRewriter;

impl RelationRewriter for EliminateConstantJoinRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Join(join) = &relation.kind
            && let Deferred::Ready(cond) = &join.condition
            && !cond.null_aware
            && matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
        {
            let left = require_mapped_relation(mapped, join.left, origin)?;
            let right = require_mapped_relation(mapped, join.right, origin)?;
            let join_schema = relation.schema.clone();
            let equi_keys = cond.equi_keys.clone();
            let filter = cond.filter;

            if let Some(const_bindings) = extract_single_constant_row(graph, right) {
                return rewrite_constant_join(
                    graph,
                    left,
                    &const_bindings,
                    &equi_keys,
                    filter,
                    join_schema,
                    origin,
                );
            }
            if let Some(const_bindings) = extract_single_constant_row(graph, left) {
                return rewrite_constant_join(
                    graph,
                    right,
                    &const_bindings,
                    &equi_keys,
                    filter,
                    join_schema,
                    origin,
                );
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn expr_is_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    matches!(expr.kind, ExpressionKind::Literal(_))
}

fn extract_literal_row_bindings(
    graph: &PlanGraph,
    row: &[ExpressionId],
    schema: &RelationSchema,
) -> Option<Vec<(AttributeId, ExpressionId)>> {
    if row.len() != schema.attributes.len() {
        return None;
    }
    let mut bindings = Vec::with_capacity(row.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < row.len() {
        if expr_is_literal(graph, row[i]) {
            bindings.push((schema.attributes[i].id, row[i]));
        } else {
            ok = false;
        }
        i += 1;
    }
    if ok { Some(bindings) } else { None }
}

fn extract_single_constant_row(
    graph: &PlanGraph,
    id: RelationId,
) -> Option<Vec<(AttributeId, ExpressionId)>> {
    let relation = graph.relation(id)?;
    let Deferred::Ready(schema) = &relation.schema else {
        return None;
    };
    match &relation.kind {
        RelationKind::Empty(empty) if empty.produce_one_row && schema.attributes.is_empty() => {
            Some(Vec::new())
        }
        RelationKind::Values(values) if values.rows.len() == 1 => {
            extract_literal_row_bindings(graph, values.rows[0].as_slice(), schema)
        }
        _ => None,
    }
}

fn build_constant_join_equi_conjuncts(
    graph: &mut PlanGraph,
    const_bindings: &[(AttributeId, ExpressionId)],
    equi_keys: &[JoinKeyPair],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut conjuncts = Vec::with_capacity(equi_keys.len());
    let mut i = 0usize;
    while i < equi_keys.len() {
        let key = equi_keys[i];
        let lhs = substitute_attribute_expressions(graph, key.left, const_bindings)?;
        let rhs = substitute_attribute_expressions(graph, key.right, const_bindings)?;
        let op = if key.null_safe {
            BinaryOperator::IsNotDistinctFrom
        } else {
            BinaryOperator::Equal
        };
        let bool_ty = graph.add_data_type(DataType::Boolean)?;
        let name = graph.intern_symbol("eq")?;
        let cmp = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: op,
                left: lhs,
                right: rhs,
            },
            field: Deferred::Ready(Field {
                name,
                data_type: bool_ty,
                nullable: !key.null_safe,
                metadata: sail_plan_core::graph::Metadata::default(),
            }),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        conjuncts.push(cmp);
        i += 1;
    }
    Ok(conjuncts)
}

fn schemas_have_same_ids(a: &RelationSchema, b: &RelationSchema) -> bool {
    if a.attributes.len() != b.attributes.len() {
        return false;
    }
    let mut same = true;
    let mut k = 0usize;
    while same && k < a.attributes.len() {
        same = a.attributes[k].id == b.attributes[k].id;
        k += 1;
    }
    same
}

fn lookup_const_binding(
    const_bindings: &[(AttributeId, ExpressionId)],
    attr_id: AttributeId,
) -> Option<ExpressionId> {
    let mut found: Option<ExpressionId> = None;
    let mut c = 0usize;
    while found.is_none() && c < const_bindings.len() {
        let (k, v) = const_bindings[c];
        found = if k == attr_id { Some(v) } else { None };
        c += 1;
    }
    found
}

fn build_constant_join_proj_items(
    graph: &mut PlanGraph,
    out_schema: &RelationSchema,
    const_bindings: &[(AttributeId, ExpressionId)],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(out_schema.attributes.len());
    let mut k = 0usize;
    while k < out_schema.attributes.len() {
        let attr = &out_schema.attributes[k];
        let expr_id = match lookup_const_binding(const_bindings, attr.id) {
            Some(e) => e,
            None => make_resolved_column(graph, attr, origin)?,
        };
        items.push(SelectItem::Expression {
            expression: expr_id,
            alias: Some(attr.field.name),
            metadata: None,
        });
        k += 1;
    }
    Ok(items)
}

fn rewrite_constant_join(
    graph: &mut PlanGraph,
    surviving: RelationId,
    const_bindings: &[(AttributeId, ExpressionId)],
    equi_keys: &[JoinKeyPair],
    filter: Option<ExpressionId>,
    join_schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Deferred::Ready(out_schema) = join_schema else {
        return Ok(surviving);
    };
    let surviving_schema = graph.require_relation_schema(surviving, origin)?.clone();

    let mut conjuncts =
        build_constant_join_equi_conjuncts(graph, const_bindings, equi_keys, origin)?;
    if let Some(f) = filter {
        let substituted = substitute_attribute_expressions(graph, f, const_bindings)?;
        conjuncts.push(substituted);
    }

    let base = if conjuncts.is_empty() {
        surviving
    } else {
        let pred = combine_conjuncts_nonempty(graph, conjuncts.as_slice(), origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: surviving,
                predicate: pred,
            }),
            schema: Deferred::Ready(surviving_schema.clone()),
            origin,
        })?
    };

    if const_bindings.is_empty() && schemas_have_same_ids(&out_schema, &surviving_schema) {
        return Ok(base);
    }

    let items = build_constant_join_proj_items(graph, &out_schema, const_bindings, origin)?;

    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input: base, items }),
        schema: Deferred::Ready(out_schema),
        origin,
    })
}
