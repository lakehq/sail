// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, CastNaming, ColumnReference, Expression,
    ExpressionKind, ExpressionProperties, FunctionCall, SelectItem, UnaryOperator,
};
use sail_plan_core::graph::id::{DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, lookup_mapped_expression, lookup_mapped_relation,
    rewrite_expression, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Type-checks expressions and relations, inserts explicit coercions, and establishes `WellTyped`.
#[rule(
    method = check_types,
    requires(Desugared, ColumnsResolved, FunctionsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(),
)]
pub struct CheckTypes;

fn type_check_one_project_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    existing_attribute: &Attribute,
    child_schema: &RelationSchema,
    boolean_type: DataTypeId,
    default_expression_name: SymbolId,
    origin: Origin,
) -> PlanResult<(SelectItem, Attribute)> {
    let SelectItem::Expression {
        expr,
        alias,
        metadata,
    } = item
    else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let expression = type_check_expression(
        graph,
        *expr,
        child_schema,
        boolean_type,
        default_expression_name,
    )?;
    let (field, _) = graph.require_expression_field_and_properties(expression, origin)?;
    let attribute = Attribute {
        id: existing_attribute.id,
        field: Field {
            name: existing_attribute.field.name,
            data_type: field.data_type,
            nullable: field.nullable,
            metadata: existing_attribute.field.metadata.clone(),
        },
    };
    let item = SelectItem::Expression {
        expr: expression,
        alias: *alias,
        metadata: metadata.clone(),
    };
    Ok((item, attribute))
}

fn type_check_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    existing_attributes: &[Attribute],
    child_schema: &RelationSchema,
    boolean_type: DataTypeId,
    default_expression_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    if existing_attributes.len() != items.len() {
        return Err(PlanError::InvalidProjection { origin });
    }
    let mut typed_items: Vec<SelectItem> = Vec::with_capacity(items.len());
    let mut typed_attributes: Vec<Attribute> = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let (typed_item, attribute) = type_check_one_project_item(
            graph,
            item,
            &existing_attributes[i],
            child_schema,
            boolean_type,
            default_expression_name,
            origin,
        )?;
        typed_items.push(typed_item);
        typed_attributes.push(attribute);
    }
    Ok((typed_items, typed_attributes))
}

struct CheckTypesRelationRewriter {
    boolean_type: DataTypeId,
    default_expression_name: SymbolId,
}

impl RelationRewriter for CheckTypesRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Scan(_) | RelationKind::Empty(_) => Ok(relation_id),
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let predicate = type_check_expression(
                    graph,
                    filter.predicate,
                    &child_schema,
                    self.boolean_type,
                    self.default_expression_name,
                )?;
                let predicate_data_type = expression_data_type(graph, predicate)?;
                let predicate = if predicate_data_type == DataType::Null {
                    wrap_cast(
                        graph,
                        predicate,
                        self.boolean_type,
                        self.default_expression_name,
                        relation.origin,
                    )?
                } else if predicate_data_type == DataType::Boolean {
                    predicate
                } else {
                    return Err(PlanError::InvalidPredicate {
                        origin: relation.origin,
                    });
                };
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
                let Deferred::Ready(existing_schema) = relation.schema else {
                    return Err(PlanError::InvalidStorage {
                        origin: relation.origin,
                    });
                };
                let (items, attributes) = type_check_project_items(
                    graph,
                    project.items.as_slice(),
                    existing_schema.attributes.as_slice(),
                    &child_schema,
                    self.boolean_type,
                    self.default_expression_name,
                    relation.origin,
                )?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: Deferred::Ready(RelationSchema {
                        attributes,
                        metadata: existing_schema.metadata,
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

impl CheckTypes {
    fn check_types(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let default_expression_name = graph.intern_symbol("expr")?;
        let mut rewriter = CheckTypesRelationRewriter {
            boolean_type,
            default_expression_name,
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn expression_data_type(graph: &PlanGraph, id: ExpressionId) -> PlanResult<DataType> {
    let expression = graph.require_expression(id, Origin::none())?;
    let Some(field) = expression.field.as_ready() else {
        return Err(PlanError::InvalidStorage {
            origin: expression.origin,
        });
    };
    let Some(data_type) = graph.data_type(field.data_type) else {
        return Err(PlanError::InvalidIndex {
            origin: expression.origin,
        });
    };
    Ok(data_type.clone())
}

fn wrap_cast(
    graph: &mut PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (child_field, child_properties) =
        graph.require_expression_field_and_properties(child, origin)?;
    let child_data_type = child_field.data_type;
    let child_nullable = child_field.nullable;
    if child_data_type == target_type {
        return Ok(child);
    }
    graph.append_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expr: child,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: default_name,
            data_type: target_type,
            nullable: child_nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(child_properties),
        origin,
    })
}

fn find_common_type(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    if left == right {
        return Ok(Some(left));
    }
    let Some(left_data_type) = graph.data_type(left) else {
        return Ok(None);
    };
    let left_data_type = left_data_type.clone();
    let Some(right_data_type) = graph.data_type(right) else {
        return Ok(None);
    };
    let right_data_type = right_data_type.clone();
    if left_data_type == DataType::Null {
        return Ok(Some(right));
    }
    if right_data_type == DataType::Null {
        return Ok(Some(left));
    }
    let common = match (left_data_type, right_data_type) {
        (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8) => {
            Some(DataType::Utf8View)
        }
        (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
            Some(DataType::LargeUtf8)
        }
        (DataType::Utf8View, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8View) => {
            Some(DataType::Utf8View)
        }
        (lhs, rhs) => widen_numeric(&lhs, &rhs),
    };
    match common {
        Some(data_type) => Ok(Some(graph.add_data_type(data_type)?)),
        None => Ok(None),
    }
}

fn numeric_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        DataType::Float32 => Some(5),
        DataType::Float64 => Some(6),
        _ => None,
    }
}

fn widen_numeric(lhs: &DataType, rhs: &DataType) -> Option<DataType> {
    let left_rank = numeric_rank(lhs)?;
    let right_rank = numeric_rank(rhs)?;
    let max_rank = if left_rank >= right_rank {
        left_rank
    } else {
        right_rank
    };
    match max_rank {
        1 => Some(DataType::Int8),
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 => Some(DataType::Int64),
        5 => Some(DataType::Float32),
        6 => Some(DataType::Float64),
        _ => None,
    }
}

type TypedCallArguments = (Vec<CallArgument>, Vec<Field>, bool, bool, bool);

fn collect_typed_call_arguments(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<TypedCallArguments> {
    let mut typed_arguments: Vec<CallArgument> = Vec::with_capacity(arguments.len());
    let mut argument_fields: Vec<Field> = Vec::with_capacity(arguments.len());
    let mut volatile = false;
    let mut fallible = false;
    let mut constant = true;
    for argument in arguments {
        let mapped_argument = lookup_mapped_expression(mapped, argument.expr, origin)?;
        let (field, properties) =
            graph.require_expression_field_and_properties(mapped_argument, origin)?;
        if properties.volatile {
            volatile = true;
        }
        if properties.fallible {
            fallible = true;
        }
        if !properties.constant {
            constant = false;
        }
        argument_fields.push(field.clone());
        typed_arguments.push(CallArgument {
            name: None,
            expr: mapped_argument,
        });
    }
    Ok((
        typed_arguments,
        argument_fields,
        volatile,
        fallible,
        constant,
    ))
}

fn compute_coalesce_type(
    graph: &mut PlanGraph,
    argument_fields: &[Field],
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    if argument_fields.is_empty() {
        return Err(PlanError::InvalidArity { origin });
    }
    let mut common = argument_fields[0].data_type;
    let mut all_nullable = argument_fields[0].nullable;
    for field in &argument_fields[1..] {
        let Some(next_common) = find_common_type(graph, common, field.data_type)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        common = next_common;
        all_nullable = all_nullable && field.nullable;
    }
    Ok((common, all_nullable))
}

fn coerce_call_arguments(
    graph: &mut PlanGraph,
    typed_arguments: Vec<CallArgument>,
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut coerced = Vec::new();
    for argument in typed_arguments {
        let expression = wrap_cast(graph, argument.expr, target_type, default_name, origin)?;
        coerced.push(CallArgument {
            name: argument.name,
            expr: expression,
        });
    }
    Ok(coerced)
}

fn type_check_function_call(
    graph: &mut PlanGraph,
    call: FunctionCall,
    mapped: &[Option<ExpressionId>],
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Deferred::Ready(function_id) = call.function else {
        return Err(PlanError::UnresolvedFunction { origin });
    };
    let Some(definition) = graph.resources().function(function_id) else {
        return Err(PlanError::UnresolvedFunction { origin });
    };
    let definition = *definition;
    let primitive_name = graph.require_symbol_owned(definition.primitive.name, origin)?;
    let (
        mut typed_arguments,
        argument_fields,
        argument_volatile,
        argument_fallible,
        argument_constant,
    ) = collect_typed_call_arguments(graph, call.arguments.as_slice(), mapped, origin)?;
    let volatile = !definition.options.deterministic || argument_volatile;
    let fallible = definition.options.fallible || argument_fallible;
    let constant = definition.options.deterministic && argument_constant;

    let primitive_name = primitive_name.as_str();
    let (result_type, result_nullable) = if primitive_name == "sail.abs"
        || primitive_name == "sail.lower"
        || primitive_name == "sail.upper"
    {
        if argument_fields.len() != 1 {
            return Err(PlanError::InvalidArity { origin });
        }
        (argument_fields[0].data_type, argument_fields[0].nullable)
    } else if primitive_name == "sail.length" {
        if argument_fields.len() != 1 {
            return Err(PlanError::InvalidArity { origin });
        }
        let int32_type = graph.add_data_type(DataType::Int32)?;
        (int32_type, argument_fields[0].nullable)
    } else if primitive_name == "sail.coalesce" {
        let (common, all_nullable) =
            compute_coalesce_type(graph, argument_fields.as_slice(), origin)?;
        typed_arguments =
            coerce_call_arguments(graph, typed_arguments, common, default_name, origin)?;
        (common, all_nullable)
    } else {
        return Err(PlanError::UnresolvedFunction { origin });
    };

    graph.append_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site: call.site,
            function: Deferred::Ready(function_id),
            arguments: typed_arguments,
        }),
        field: Deferred::Ready(Field::new(default_name, result_type, result_nullable)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile,
            fallible,
            constant,
        }),
        origin,
    })
}

fn coerce_to_boolean(
    graph: &mut PlanGraph,
    expression: ExpressionId,
    data_type: &DataType,
    boolean_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if *data_type == DataType::Null {
        wrap_cast(graph, expression, boolean_type, default_name, origin)
    } else if *data_type == DataType::Boolean {
        Ok(expression)
    } else {
        Err(PlanError::TypeMismatch { origin })
    }
}

struct CheckTypesExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    boolean_type: DataTypeId,
    default_name: SymbolId,
}

impl ExpressionRewriter for CheckTypesExpressionRewriter<'_> {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let nullable = typed_value.value.is_none();
                graph.append_expression(Expression {
                    kind: ExpressionKind::Literal(typed_value),
                    field: Deferred::Ready(Field::new(
                        self.default_name,
                        typed_value.data_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id) => {
                    let Some(attribute) = self.input_schema.attribute(attribute_id) else {
                        return Err(PlanError::UnresolvedColumn { origin });
                    };
                    graph.append_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        field: Deferred::Ready(attribute.field.clone()),
                        properties: Deferred::Ready(ExpressionProperties::pure_total()),
                        origin,
                    })
                }
                _ => Err(PlanError::ConstraintViolation { origin }),
            },
            ExpressionKind::Unary { op, expr: child } => {
                let child = lookup_mapped_expression(mapped, child, origin)?;
                let (child_field, child_properties) =
                    graph.require_expression_field_and_properties(child, origin)?;
                let child_type_id = child_field.data_type;
                let child_nullable = child_field.nullable;
                let Some(child_data_type) = graph.data_type(child_type_id) else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let child_data_type = child_data_type.clone();
                let (child, result_type, result_nullable) = match op {
                    UnaryOperator::Not => {
                        let child = coerce_to_boolean(
                            graph,
                            child,
                            &child_data_type,
                            self.boolean_type,
                            self.default_name,
                            origin,
                        )?;
                        (child, self.boolean_type, child_nullable)
                    }
                    UnaryOperator::IsNull | UnaryOperator::IsNotNull => {
                        (child, self.boolean_type, false)
                    }
                    UnaryOperator::IsTrue
                    | UnaryOperator::IsNotTrue
                    | UnaryOperator::IsFalse
                    | UnaryOperator::IsNotFalse => {
                        let child = coerce_to_boolean(
                            graph,
                            child,
                            &child_data_type,
                            self.boolean_type,
                            self.default_name,
                            origin,
                        )?;
                        (child, self.boolean_type, false)
                    }
                    UnaryOperator::Negate => {
                        if numeric_rank(&child_data_type).is_none() {
                            return Err(PlanError::TypeMismatch { origin });
                        }
                        (child, child_type_id, child_nullable)
                    }
                };
                graph.append_expression(Expression {
                    kind: ExpressionKind::Unary { op, expr: child },
                    field: Deferred::Ready(Field::new(
                        self.default_name,
                        result_type,
                        result_nullable,
                    )),
                    properties: Deferred::Ready(child_properties),
                    origin,
                })
            }
            ExpressionKind::Binary { op, left, right } => {
                let left = lookup_mapped_expression(mapped, left, origin)?;
                let right = lookup_mapped_expression(mapped, right, origin)?;
                let (left_field, left_properties) =
                    graph.require_expression_field_and_properties(left, origin)?;
                let left_type_id = left_field.data_type;
                let left_nullable = left_field.nullable;
                let (right_field, right_properties) =
                    graph.require_expression_field_and_properties(right, origin)?;
                let right_type_id = right_field.data_type;
                let right_nullable = right_field.nullable;
                let (left, right, result_type, result_nullable, extra_fallible) = match op {
                    BinaryOperator::And | BinaryOperator::Or => {
                        let left_data_type = expression_data_type(graph, left)?;
                        let right_data_type = expression_data_type(graph, right)?;
                        let left = coerce_to_boolean(
                            graph,
                            left,
                            &left_data_type,
                            self.boolean_type,
                            self.default_name,
                            origin,
                        )?;
                        let right = coerce_to_boolean(
                            graph,
                            right,
                            &right_data_type,
                            self.boolean_type,
                            self.default_name,
                            origin,
                        )?;
                        (
                            left,
                            right,
                            self.boolean_type,
                            left_nullable || right_nullable,
                            false,
                        )
                    }
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        let Some(common) = find_common_type(graph, left_type_id, right_type_id)?
                        else {
                            return Err(PlanError::TypeMismatch { origin });
                        };
                        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
                        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
                        (
                            left,
                            right,
                            self.boolean_type,
                            left_nullable || right_nullable,
                            false,
                        )
                    }
                    BinaryOperator::IsDistinctFrom | BinaryOperator::IsNotDistinctFrom => {
                        let Some(common) = find_common_type(graph, left_type_id, right_type_id)?
                        else {
                            return Err(PlanError::TypeMismatch { origin });
                        };
                        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
                        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
                        (left, right, self.boolean_type, false, false)
                    }
                    BinaryOperator::Add
                    | BinaryOperator::Sub
                    | BinaryOperator::Mul
                    | BinaryOperator::Div
                    | BinaryOperator::Mod => {
                        let Some(common) = find_common_type(graph, left_type_id, right_type_id)?
                        else {
                            return Err(PlanError::TypeMismatch { origin });
                        };
                        let Some(common_data_type) = graph.data_type(common) else {
                            return Err(PlanError::InvalidIndex { origin });
                        };
                        if numeric_rank(common_data_type).is_none() {
                            return Err(PlanError::TypeMismatch { origin });
                        }
                        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
                        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
                        let division_or_modulo =
                            matches!(op, BinaryOperator::Div | BinaryOperator::Mod);
                        (
                            left,
                            right,
                            common,
                            left_nullable || right_nullable || division_or_modulo,
                            division_or_modulo && graph.context().semantic.ansi_mode,
                        )
                    }
                };
                let properties = ExpressionProperties {
                    volatile: left_properties.volatile || right_properties.volatile,
                    fallible: left_properties.fallible
                        || right_properties.fallible
                        || extra_fallible,
                    constant: left_properties.constant && right_properties.constant,
                };
                graph.append_expression(Expression {
                    kind: ExpressionKind::Binary { op, left, right },
                    field: Deferred::Ready(Field::new(
                        self.default_name,
                        result_type,
                        result_nullable,
                    )),
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::Cast(cast) => {
                let child = lookup_mapped_expression(mapped, cast.expr, origin)?;
                let (child_field, child_properties) =
                    graph.require_expression_field_and_properties(child, origin)?;
                let nullable = child_field.nullable || cast.is_try;
                let properties = ExpressionProperties {
                    volatile: child_properties.volatile,
                    fallible: child_properties.fallible
                        || (!cast.is_try && graph.context().semantic.ansi_mode),
                    constant: child_properties.constant,
                };
                graph.append_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expr: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    field: Deferred::Ready(Field::new(
                        self.default_name,
                        cast.target_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::FunctionCall(call) => {
                type_check_function_call(graph, call, mapped, self.default_name, origin)
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                Err(PlanError::ConstraintViolation { origin })
            }
        }
    }
}

fn type_check_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    input_schema: &RelationSchema,
    boolean_type: DataTypeId,
    default_name: SymbolId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = CheckTypesExpressionRewriter {
        input_schema,
        boolean_type,
        default_name,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}
