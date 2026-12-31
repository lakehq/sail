// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, Expression, ExpressionId, ExpressionKind, InputIndex,
    InputSlot, JoinKeyPair, Origin, PlanGraph, PushedFilter, RelationSchema, Schema, SelectItem,
    SortOrderExpression, WindowItem,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, rewrite_expression, walk_expression_unique,
};

use crate::logical::helpers::rebuild_analyzed_expression;

pub(crate) fn bind_pushed_filters(
    graph: &PlanGraph,
    pushed: &[PushedFilter],
    source_schema: &Schema,
) -> PlanResult<Vec<PushedFilter>> {
    let mut bound = Vec::with_capacity(pushed.len());
    for filter in pushed {
        let expression = verify_source_bound_expression(graph, filter.expression, source_schema)?;
        bound.push(PushedFilter {
            expression,
            exact: filter.exact,
        });
    }
    Ok(bound)
}

pub(crate) fn bind_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut bound_items = Vec::with_capacity(items.len());
    for item in items {
        bound_items.push(bind_project_item(graph, item, child_schema, origin)?);
    }
    Ok(bound_items)
}

pub(crate) fn bind_join_keys(
    graph: &mut PlanGraph,
    keys: &[JoinKeyPair],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: bind_expression_to_relation(graph, pair.left, left_schema)?,
            right: bind_expression_to_relation(graph, pair.right, right_schema)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

pub(crate) fn bind_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: bind_expression_to_relation(graph, item.expression, child_schema)?,
            alias: item.alias,
        });
    }
    Ok(out)
}

pub(crate) fn bind_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpression],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpression {
            expression: bind_expression_to_relation(graph, order.expression, child_schema)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

pub(crate) fn bind_value_rows(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    empty_schema: &RelationSchema,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(bind_key_expressions(graph, row.as_slice(), empty_schema)?);
    }
    Ok(out)
}

pub(crate) fn bind_key_expressions(
    graph: &mut PlanGraph,
    keys: &[ExpressionId],
    child_schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut bound_keys = Vec::with_capacity(keys.len());
    for &key in keys {
        bound_keys.push(bind_expression_to_relation(graph, key, child_schema)?);
    }
    Ok(bound_keys)
}

pub(crate) fn bind_expression_to_relation(
    graph: &mut PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindColumnsExpressionRewriter {
        left_schema: child_schema,
        right_schema: None,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}

pub(crate) fn bind_expression_to_two_relations(
    graph: &mut PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindColumnsExpressionRewriter {
        left_schema,
        right_schema: Some(right_schema),
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct BindColumnsExpressionRewriter<'a> {
    left_schema: &'a RelationSchema,
    right_schema: Option<&'a RelationSchema>,
}

impl ExpressionRewriter for BindColumnsExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    let (input_idx, position, child_attribute) =
                        find_bound_slot(self.left_schema, self.right_schema, attribute_id, origin)?;
                    let Some(field) = expression.field.as_ready() else {
                        return Err(PlanError::ConstraintViolation { origin });
                    };
                    if child_attribute.field.data_type != field.data_type
                        || child_attribute.field.nullable != field.nullable
                    {
                        return Err(PlanError::TypeMismatch { origin });
                    }
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Bound {
                            attribute: attribute_id,
                            slot: InputSlot {
                                input: InputIndex(input_idx),
                                position,
                            },
                        }),
                        field: expression.field,
                        properties: expression.properties,
                        origin,
                    })
                }
                ColumnReference::Unresolved(_) => Err(PlanError::UnresolvedColumn { origin }),
            },
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn find_bound_slot<'a>(
    left_schema: &'a RelationSchema,
    right_schema: Option<&'a RelationSchema>,
    attribute_id: AttributeId,
    origin: Origin,
) -> PlanResult<(u32, u32, &'a Attribute)> {
    if let Some(position) = left_schema.find_position(attribute_id)
        && let Some(attr) = left_schema.attributes.get(position as usize)
    {
        return Ok((0, position, attr));
    }
    if let Some(right) = right_schema
        && let Some(position) = right.find_position(attribute_id)
        && let Some(attr) = right.attributes.get(position as usize)
    {
        return Ok((1, position, attr));
    }
    Err(PlanError::UnresolvedColumn { origin })
}

fn bind_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<SelectItem> {
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let expression = bind_expression_to_relation(graph, *expression, child_schema)?;
    Ok(SelectItem::Expression {
        expression,
        alias: *alias,
        metadata: metadata.clone(),
    })
}

struct VerifySourceBoundVisitor<'a> {
    source_schema: &'a Schema,
}

impl ExpressionVisitor for VerifySourceBoundVisitor<'_> {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        let origin = expression.origin;
        if expression.is_surface_syntax() {
            return Err(PlanError::ConstraintViolation { origin });
        }
        match &expression.kind {
            ExpressionKind::Column(ColumnReference::Bound { slot, .. }) => {
                if slot.input.0 != 0 {
                    return Err(PlanError::InvalidIndex { origin });
                }
                let Some(source_field) = self.source_schema.fields.get(slot.position as usize)
                else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let Some(field) = expression.field.as_ready() else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                if source_field.data_type != field.data_type
                    || source_field.nullable != field.nullable
                {
                    return Err(PlanError::TypeMismatch { origin });
                }
                Ok(WalkControl::SkipChildren)
            }
            ExpressionKind::Column(_) => Err(PlanError::UnresolvedColumn { origin }),
            _ => Ok(WalkControl::Continue),
        }
    }
}

fn verify_source_bound_expression(
    graph: &PlanGraph,
    root: ExpressionId,
    source_schema: &Schema,
) -> PlanResult<ExpressionId> {
    let mut visitor = VerifySourceBoundVisitor { source_schema };
    walk_expression_unique(graph, root, &mut visitor)?;
    Ok(root)
}
