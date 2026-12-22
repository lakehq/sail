// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall, SelectItem,
};
use sail_plan_core::graph::id::{AttributeId, DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, lookup_mapped_expression, lookup_mapped_relation,
    remap_call_arguments, rewrite_expression, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Resolves all column references to visible `AttributeId` bindings and establishes
/// `RelationSchema` for every reachable relation.
#[rule(
    method = resolve_columns,
    requires(Desugared),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct ResolveColumns;

fn resolved_column_attribute(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    child_schema: &RelationSchema,
) -> Option<Attribute> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) = expression.kind else {
        return None;
    };
    let attribute = child_schema.attribute(attribute_id)?;
    Some(attribute.clone())
}

fn resolve_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    child_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    position: usize,
    origin: Origin,
    used_ids: &mut Vec<AttributeId>,
) -> PlanResult<(SelectItem, Attribute, bool)> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let expression = resolve_expression_columns(graph, *expr, child_schema, case_sensitive)?;
    let resolved_attribute = resolved_column_attribute(graph, expression, child_schema);

    let (attribute, is_passthrough) = if let Some(input_attribute) = resolved_attribute {
        let output_id =
            if alias.is_none() && metadata.is_none() && !used_ids.contains(&input_attribute.id) {
                input_attribute.id
            } else {
                graph.allocate_attribute_id()?
            };
        used_ids.push(output_id);
        let name = alias.unwrap_or(input_attribute.field.name);
        let field_metadata = match metadata {
            Some(metadata) => metadata.clone(),
            None => input_attribute.field.metadata.clone(),
        };
        (
            Attribute {
                id: output_id,
                field: Field {
                    name,
                    data_type: input_attribute.field.data_type,
                    nullable: input_attribute.field.nullable,
                    metadata: field_metadata,
                },
            },
            true,
        )
    } else {
        let output_id = graph.allocate_attribute_id()?;
        used_ids.push(output_id);
        let name = match alias {
            Some(alias) => *alias,
            None => graph.intern_generated_column_name(position)?,
        };
        let field_metadata = match metadata {
            Some(metadata) => metadata.clone(),
            None => Metadata::empty(),
        };
        (
            Attribute {
                id: output_id,
                field: Field {
                    name,
                    data_type: placeholder_null_type,
                    nullable: true,
                    metadata: field_metadata,
                },
            },
            false,
        )
    };
    Ok((
        SelectItem::Expression {
            expr: expression,
            alias: *alias,
            metadata: metadata.clone(),
        },
        attribute,
        is_passthrough,
    ))
}

fn resolve_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    child_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>, bool)> {
    let mut resolved_items: Vec<SelectItem> = Vec::with_capacity(items.len());
    let mut output_attributes: Vec<Attribute> = Vec::with_capacity(items.len());
    let mut used_ids: Vec<AttributeId> = Vec::new();
    let mut all_passthrough = true;
    for (i, item) in items.iter().enumerate() {
        let (resolved_item, attribute, passthrough) = resolve_one_project_item(
            graph,
            item,
            child_schema,
            case_sensitive,
            placeholder_null_type,
            i,
            origin,
            &mut used_ids,
        )?;
        if !passthrough {
            all_passthrough = false;
        }
        resolved_items.push(resolved_item);
        output_attributes.push(attribute);
    }
    Ok((resolved_items, output_attributes, all_passthrough))
}

struct ResolveColumnsRelationRewriter {
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
}

impl RelationRewriter for ResolveColumnsRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource {
                        origin: relation.origin,
                    });
                };
                let schema = match relation.schema {
                    Deferred::Ready(existing) => existing,
                    Deferred::Pending(_) => {
                        let source = graph.require_source(source_id, relation.origin)?.clone();
                        let attributes =
                            graph.allocate_attributes(source.schema.fields.as_slice())?;
                        RelationSchema {
                            attributes,
                            metadata: source.schema.metadata,
                        }
                    }
                };
                if let Some(slot) = graph.relation_mut(relation_id) {
                    slot.schema = Deferred::Ready(schema);
                }
                Ok(relation_id)
            }
            RelationKind::Empty(_) => {
                let schema = RelationSchema::new(Vec::new());
                if let Some(slot) = graph.relation_mut(relation_id) {
                    slot.schema = Deferred::Ready(schema);
                }
                Ok(relation_id)
            }
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let predicate = resolve_expression_columns(
                    graph,
                    filter.predicate,
                    &child_schema,
                    self.case_sensitive,
                )?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin: relation.origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let (items, attributes, all_passthrough) = resolve_project_items(
                    graph,
                    project.items.as_slice(),
                    &child_schema,
                    self.case_sensitive,
                    self.placeholder_null_type,
                    relation.origin,
                )?;
                let metadata = if all_passthrough {
                    child_schema.metadata
                } else {
                    Metadata::empty()
                };
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: Deferred::Ready(RelationSchema {
                        attributes,
                        metadata,
                    }),
                    origin: relation.origin,
                })
            }
            _ => Err(PlanError::ConstraintViolation {
                origin: relation.origin,
            }),
        }
    }
}

impl ResolveColumns {
    fn resolve_columns(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let case_sensitive = graph.context().semantic.case_sensitive;
        let placeholder_null_type = graph.add_data_type(DataType::Null)?;
        let mut rewriter = ResolveColumnsRelationRewriter {
            case_sensitive,
            placeholder_null_type,
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn lookup_column(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<AttributeId> {
    let mut found: Option<AttributeId> = None;
    for attribute in &schema.attributes {
        if graph
            .symbols()
            .matches(attribute.field.name, name, case_sensitive)
        {
            if found.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            found = Some(attribute.id);
        }
    }
    match found {
        Some(id) => Ok(id),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

struct ResolveColumnsExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    case_sensitive: bool,
}

impl ExpressionRewriter for ResolveColumnsExpressionRewriter<'_> {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let kind = match expression.kind {
            ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(typed_value),
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    if !unresolved.qualifier.is_empty() || unresolved.is_metadata_column {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    let attribute_id = lookup_column(
                        graph,
                        self.input_schema,
                        unresolved.name,
                        self.case_sensitive,
                        origin,
                    )?;
                    ExpressionKind::Column(ColumnReference::Resolved(attribute_id))
                }
                ColumnReference::Resolved(attribute_id) => {
                    if self.input_schema.attribute(attribute_id).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    ExpressionKind::Column(ColumnReference::Resolved(attribute_id))
                }
                ColumnReference::Bound { attribute, .. } => {
                    if self.input_schema.attribute(attribute).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    ExpressionKind::Column(ColumnReference::Resolved(attribute))
                }
            },
            ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
                op,
                expr: lookup_mapped_expression(mapped, child, origin)?,
            },
            ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
                op,
                left: lookup_mapped_expression(mapped, left, origin)?,
                right: lookup_mapped_expression(mapped, right, origin)?,
            },
            ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
                expr: lookup_mapped_expression(mapped, cast.expr, origin)?,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: call.function,
                    arguments,
                })
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                return Err(PlanError::ConstraintViolation { origin });
            }
        };
        graph.append_expression(Expression::new(kind, origin))
    }
}

fn resolve_expression_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    input_schema: &RelationSchema,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    let mut rewriter = ResolveColumnsExpressionRewriter {
        input_schema,
        case_sensitive,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}
