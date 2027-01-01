// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CastExpression, CastNaming, ColumnReference, DataType, Deferred, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, Metadata, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, SelectItem, TimestampZone,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{bytes_starts_with, remap_relation_children};

const CORRELATION_KEY_PREFIX: &str = "__sail_correlation_key";

/// Specializes correlation-key UTC timestamp casts (`__sail_correlation_key_*`) by rewriting
/// `CAST(col AS Timestamp(unit, UTC))` from `Date32` or `Timestamp(_, None)` into a direct
/// unit-preserving cast without redundant timezone parsing.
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
pub struct OptimizeCorrelationCasts;

impl OptimizeCorrelationCasts {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = OptimizeCorrelationCastsRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct OptimizeCorrelationCastsRewriter;

impl RelationRewriter for OptimizeCorrelationCastsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Project(project) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
            let mut changed = false;
            let mut new_items = Vec::with_capacity(project.items.len());
            let mut i = 0usize;
            while i < project.items.len() {
                let item = project.items[i].clone();
                if let SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                } = item
                {
                    let is_corr = is_correlation_key_alias(graph, alias);
                    if is_corr
                        && let Some(rewritten) =
                            try_optimize_correlation_cast_expr(graph, expression, origin)?
                    {
                        changed = true;
                        new_items.push(SelectItem::Expression {
                            expression: rewritten,
                            alias,
                            metadata,
                        });
                    } else {
                        new_items.push(SelectItem::Expression {
                            expression,
                            alias,
                            metadata,
                        });
                    }
                } else {
                    new_items.push(item);
                }
                i += 1;
            }
            if changed {
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: new_items,
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn is_correlation_key_alias(
    graph: &PlanGraph,
    alias: Option<sail_plan_core::graph::SymbolId>,
) -> bool {
    let Some(sym) = alias else {
        return false;
    };
    let Some(s) = graph.symbols().get(sym) else {
        return false;
    };
    let bytes = s.as_bytes();
    let prefix = CORRELATION_KEY_PREFIX.as_bytes();
    if bytes.len() <= prefix.len() {
        return false;
    }
    let starts = bytes_starts_with(bytes, prefix);
    let has_sep = bytes[prefix.len()] == b'_';
    starts & has_sep
}

fn try_optimize_correlation_cast_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Cast(cast) = expr.kind else {
        return Ok(None);
    };
    if cast.is_try {
        return Ok(None);
    }
    let Some(inner) = graph.expression(cast.expression).cloned() else {
        return Ok(None);
    };
    if !matches!(
        inner.kind,
        ExpressionKind::Column(ColumnReference::Resolved(_))
    ) {
        return Ok(None);
    }
    let Deferred::Ready(inner_field) = inner.field else {
        return Ok(None);
    };
    let Some(from_ty) = graph.data_type(inner_field.data_type).cloned() else {
        return Ok(None);
    };
    let Some(to_ty) = graph.data_type(cast.target_type).cloned() else {
        return Ok(None);
    };
    let DataType::Timestamp {
        unit,
        zone: TimestampZone::Named(zone_sym),
    } = to_ty
    else {
        return Ok(None);
    };
    let Some(z) = graph.symbols().get(zone_sym) else {
        return Ok(None);
    };
    let is_utc = matches!(
        z,
        "UTC" | "Z" | "+00:00" | "-00:00" | "Etc/UTC" | "GMT" | "UT"
    );
    if !is_utc {
        return Ok(None);
    }
    if !matches!(
        from_ty,
        DataType::Date32
            | DataType::Timestamp {
                zone: TimestampZone::None,
                ..
            }
    ) {
        return Ok(None);
    }
    let bridge_ty = if from_ty
        == (DataType::Timestamp {
            unit,
            zone: TimestampZone::None,
        }) {
        graph.add_data_type(DataType::Int64)?
    } else {
        graph.add_data_type(DataType::Timestamp {
            unit,
            zone: TimestampZone::None,
        })?
    };
    let scaled_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: cast.expression,
            target_type: bridge_ty,
            is_try: false,
            naming: CastNaming::Cast,
        }),
        field: Deferred::Ready(Field {
            name: inner_field.name,
            data_type: bridge_ty,
            nullable: inner_field.nullable,
            metadata: Metadata::default(),
        }),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let final_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: scaled_expr,
            target_type: cast.target_type,
            is_try: false,
            naming: cast.naming,
        }),
        field: expr.field,
        properties: expr.properties,
        origin,
    })?;
    Ok(Some(final_expr))
}
