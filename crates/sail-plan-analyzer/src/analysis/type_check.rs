// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::builtin::{
    PRIMITIVE_ABS, PRIMITIVE_COALESCE, PRIMITIVE_LENGTH, PRIMITIVE_LOWER, PRIMITIVE_UPPER,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, BinaryOperator, CallArgument, CastExpression, CastNaming, ColumnReference, DataType,
    DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field,
    Filter, FunctionCall, Metadata, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem, SymbolId, UnaryOperator,
};
use sail_plan_core::rewrite::expression::{
    ExpressionRewriter, require_mapped_expression, rewrite_expression,
};
use sail_plan_core::rewrite::relation::{
    RelationRewriter, require_mapped_relation, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Type-checks expressions and relations, inserts explicit coercions, and establishes `WellTyped`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(),
)]
pub struct CheckTypes;

impl CheckTypes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let default_name = graph.intern_symbol("expression")?;
        let mut rewriter = CheckTypesRelationRewriter {
            boolean_type,
            default_name,
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

struct CheckTypesRelationRewriter {
    boolean_type: DataTypeId,
    default_name: SymbolId,
}

impl RelationRewriter for CheckTypesRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Scan(_) | RelationKind::Empty(_) => Ok(id),
            RelationKind::Filter(filter) => {
                let mapped_input =
                    require_mapped_relation(relation_map, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let predicate =
                    self.type_check_expression(graph, filter.predicate, &child_schema)?;
                let predicate_data_type = expression_data_type(graph, predicate)?;
                let predicate = if predicate_data_type == DataType::Null {
                    wrap_cast(
                        graph,
                        predicate,
                        self.boolean_type,
                        self.default_name,
                        relation.origin,
                    )?
                } else if predicate_data_type == DataType::Boolean {
                    predicate
                } else {
                    return Err(PlanError::InvalidPredicate {
                        origin: relation.origin,
                    });
                };
                graph.add_relation_detached(Relation {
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
                    require_mapped_relation(relation_map, project.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let Deferred::Ready(existing_schema) = relation.schema else {
                    return Err(PlanError::InvalidStorage {
                        origin: relation.origin,
                    });
                };
                let (items, attributes) = self.type_check_project_items(
                    graph,
                    project.items.as_slice(),
                    existing_schema.attributes.as_slice(),
                    &child_schema,
                    relation.origin,
                )?;
                graph.add_relation_detached(Relation {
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

impl CheckTypesRelationRewriter {
    fn type_check_project_items(
        &self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
        existing_attributes: &[Attribute],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
        if existing_attributes.len() != items.len() {
            return Err(PlanError::InvalidProjection { origin });
        }
        let mut typed_items = Vec::with_capacity(items.len());
        let mut typed_attributes = Vec::with_capacity(items.len());
        for (i, item) in items.iter().enumerate() {
            let (typed_item, attribute) = self.type_check_project_item(
                graph,
                item,
                &existing_attributes[i],
                child_schema,
                origin,
            )?;
            typed_items.push(typed_item);
            typed_attributes.push(attribute);
        }
        Ok((typed_items, typed_attributes))
    }

    fn type_check_project_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        existing_attribute: &Attribute,
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<(SelectItem, Attribute)> {
        let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = item
        else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let expression = self.type_check_expression(graph, *expression, child_schema)?;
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
            expression,
            alias: *alias,
            metadata: metadata.clone(),
        };
        Ok((item, attribute))
    }

    fn type_check_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = CheckTypesExpressionRewriter {
            input_schema,
            types: self,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }
}

struct CheckTypesExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    types: &'a CheckTypesRelationRewriter,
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
        let types = self.types;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let nullable = typed_value.value.is_none();
                graph.add_expression(Expression {
                    kind: ExpressionKind::Literal(typed_value),
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        typed_value.data_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id) => {
                    let Some(attribute) = self.input_schema.find_attribute(attribute_id) else {
                        return Err(PlanError::UnresolvedColumn { origin });
                    };
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        field: Deferred::Ready(attribute.field.clone()),
                        properties: Deferred::Ready(ExpressionProperties::pure_total()),
                        origin,
                    })
                }
                _ => Err(PlanError::ConstraintViolation { origin }),
            },
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => types.type_check_unary(graph, operator, child, mapped, origin),
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => types.type_check_binary(graph, operator, left, right, mapped, origin),
            ExpressionKind::Cast(cast) => {
                let child = require_mapped_expression(mapped, cast.expression, origin)?;
                let (child_field, child_properties) =
                    graph.require_expression_field_and_properties(child, origin)?;
                let nullable = child_field.nullable || cast.is_try;
                let properties = ExpressionProperties {
                    volatile: child_properties.volatile,
                    fallible: child_properties.fallible
                        || (!cast.is_try && graph.context().semantic.ansi_mode),
                    constant: child_properties.constant,
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        cast.target_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::FunctionCall(call) => {
                types.type_check_function_call(graph, call, mapped, origin)
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                Err(PlanError::ConstraintViolation { origin })
            }
        }
    }
}

impl CheckTypesRelationRewriter {
    fn type_check_unary(
        &self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, child, origin)?;
        let (child_field, child_properties) =
            graph.require_expression_field_and_properties(child, origin)?;
        let child_type_id = child_field.data_type;
        let child_nullable = child_field.nullable;
        let Some(child_data_type) = graph.data_type(child_type_id) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let child_data_type = child_data_type.clone();
        let (child, result_type, result_nullable) = match operator {
            UnaryOperator::Not => {
                let child = self.coerce_to_boolean(graph, child, &child_data_type, origin)?;
                (child, self.boolean_type, child_nullable)
            }
            UnaryOperator::IsNull | UnaryOperator::IsNotNull => (child, self.boolean_type, false),
            UnaryOperator::IsTrue
            | UnaryOperator::IsNotTrue
            | UnaryOperator::IsFalse
            | UnaryOperator::IsNotFalse => {
                let child = self.coerce_to_boolean(graph, child, &child_data_type, origin)?;
                (child, self.boolean_type, false)
            }
            UnaryOperator::Negate => {
                if numeric_rank(&child_data_type).is_none() {
                    return Err(PlanError::TypeMismatch { origin });
                }
                (child, child_type_id, child_nullable)
            }
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::Unary {
                operator,
                expression: child,
            },
            field: Deferred::Ready(Field::new(self.default_name, result_type, result_nullable)),
            properties: Deferred::Ready(child_properties),
            origin,
        })
    }

    fn type_check_binary(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left = require_mapped_expression(mapped, left, origin)?;
        let right = require_mapped_expression(mapped, right, origin)?;
        let (left_field, left_properties) =
            graph.require_expression_field_and_properties(left, origin)?;
        let left_type_id = left_field.data_type;
        let left_nullable = left_field.nullable;
        let (right_field, right_properties) =
            graph.require_expression_field_and_properties(right, origin)?;
        let right_type_id = right_field.data_type;
        let right_nullable = right_field.nullable;
        let (left, right, result_type, result_nullable, extra_fallible) = match operator {
            BinaryOperator::And | BinaryOperator::Or => {
                let left_data_type = expression_data_type(graph, left)?;
                let right_data_type = expression_data_type(graph, right)?;
                let left = self.coerce_to_boolean(graph, left, &left_data_type, origin)?;
                let right = self.coerce_to_boolean(graph, right, &right_data_type, origin)?;
                (
                    left,
                    right,
                    self.boolean_type,
                    left_nullable || right_nullable,
                    false,
                )
            }
            BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::LessThan
            | BinaryOperator::LessThanOrEqual
            | BinaryOperator::GreaterThan
            | BinaryOperator::GreaterThanOrEqual => {
                let Some(common) = find_common_type(graph, left_type_id, right_type_id)? else {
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
                let Some(common) = find_common_type(graph, left_type_id, right_type_id)? else {
                    return Err(PlanError::TypeMismatch { origin });
                };
                let left = wrap_cast(graph, left, common, self.default_name, origin)?;
                let right = wrap_cast(graph, right, common, self.default_name, origin)?;
                (left, right, self.boolean_type, false, false)
            }
            BinaryOperator::Add
            | BinaryOperator::Subtract
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                let Some(common) = find_common_type(graph, left_type_id, right_type_id)? else {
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
                    matches!(operator, BinaryOperator::Divide | BinaryOperator::Modulo);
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
            fallible: left_properties.fallible || right_properties.fallible || extra_fallible,
            constant: left_properties.constant && right_properties.constant,
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            field: Deferred::Ready(Field::new(self.default_name, result_type, result_nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_function_call(
        &self,
        graph: &mut PlanGraph,
        call: FunctionCall,
        mapped: &[Option<ExpressionId>],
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
        let (result_type, result_nullable) = if primitive_name == PRIMITIVE_ABS
            || primitive_name == PRIMITIVE_LOWER
            || primitive_name == PRIMITIVE_UPPER
        {
            if argument_fields.len() != 1 {
                return Err(PlanError::InvalidArity { origin });
            }
            (argument_fields[0].data_type, argument_fields[0].nullable)
        } else if primitive_name == PRIMITIVE_LENGTH {
            if argument_fields.len() != 1 {
                return Err(PlanError::InvalidArity { origin });
            }
            let int32_type = graph.add_data_type(DataType::Int32)?;
            (int32_type, argument_fields[0].nullable)
        } else if primitive_name == PRIMITIVE_COALESCE {
            let (common, all_nullable) =
                compute_coalesce_type(graph, argument_fields.as_slice(), origin)?;
            typed_arguments =
                coerce_call_arguments(graph, typed_arguments, common, self.default_name, origin)?;
            (common, all_nullable)
        } else {
            return Err(PlanError::UnresolvedFunction { origin });
        };

        graph.add_expression(Expression {
            kind: ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function: Deferred::Ready(function_id),
                arguments: typed_arguments,
            }),
            field: Deferred::Ready(Field::new(self.default_name, result_type, result_nullable)),
            properties: Deferred::Ready(ExpressionProperties {
                volatile,
                fallible,
                constant,
            }),
            origin,
        })
    }

    fn coerce_to_boolean(
        &self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        data_type: &DataType,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if *data_type == DataType::Null {
            wrap_cast(graph, id, self.boolean_type, self.default_name, origin)
        } else if *data_type == DataType::Boolean {
            Ok(id)
        } else {
            Err(PlanError::TypeMismatch { origin })
        }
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
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: child,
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
        (left_type, right_type) => widen_numeric(&left_type, &right_type),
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

fn widen_numeric(left: &DataType, right: &DataType) -> Option<DataType> {
    let left_rank = numeric_rank(left)?;
    let right_rank = numeric_rank(right)?;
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
    let mut typed_arguments = Vec::with_capacity(arguments.len());
    let mut argument_fields = Vec::with_capacity(arguments.len());
    let mut volatile = false;
    let mut fallible = false;
    let mut constant = true;
    for argument in arguments {
        let mapped_argument = require_mapped_expression(mapped, argument.expression, origin)?;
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
            expression: mapped_argument,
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
    let mut coerced = Vec::with_capacity(typed_arguments.len());
    for argument in typed_arguments {
        let expression = wrap_cast(
            graph,
            argument.expression,
            target_type,
            default_name,
            origin,
        )?;
        coerced.push(CallArgument {
            name: argument.name,
            expression,
        });
    }
    Ok(coerced)
}
