// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::data_type::DataType;
use crate::graph::deferred::Deferred;
use crate::graph::expression::fragment::remap::{
    map_case_branches, map_expression_id, map_expression_slice, map_grouping_sets,
    map_optional_expression_id, map_sort_orders, map_window_boundary, remap_field_with_maps,
    remap_optional_metadata_with_map, remap_single_data_type, remap_single_value,
    remap_symbol_slice, require_data_type, require_function, require_symbol, require_value,
};
use crate::graph::expression::fragment::validate::are_expressions_below;
use crate::graph::expression::fragment::{ExpressionFragment, ImportedFunctionBinding};
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CallArgument, CaseExpression, CastExpression, ColumnReference,
    Expression, ExpressionKind, FunctionCall, FunctionSyntax, GetStructField,
    GroupingSetExpression, InListExpression, LambdaExpression, LambdaParameter, LikeExpression,
    MultiAliasSyntax, SortOrderExpression, UnresolvedColumn, UpdateFields, WindowExpression,
    WindowFrame, WindowSpec,
};
use crate::graph::id::{DataTypeId, ExpressionId, FunctionId, SiteId, SymbolId, ValueId};
use crate::graph::origin::Origin;
use crate::graph::resources::{
    ExternalFunctionBinding, FunctionDefinition, FunctionKey, FunctionPrimitiveKey,
};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, ValueStore};

#[derive(Clone, Copy)]
struct FragmentImportContext<'a> {
    argument_bindings: &'a [ExpressionId],
    symbol_map: &'a [SymbolId],
    type_map: &'a [DataTypeId],
    value_map: &'a [ValueId],
    function_map: &'a [FunctionId],
    origin_override: Option<Origin>,
}

pub(crate) fn import_expression_fragment(
    graph: &mut PlanGraph,
    fragment: &ExpressionFragment,
    argument_bindings: &[ExpressionId],
    origin_override: Option<Origin>,
) -> PlanResult<Vec<ExpressionId>> {
    fragment.validate()?;
    if argument_bindings.len() != fragment.parameters.len() {
        return Err(PlanError::InvalidFragment {
            origin: fragment.origin,
        });
    }
    if !are_expressions_below(argument_bindings, graph.expressions.len()) {
        return Err(PlanError::InvalidIndex {
            origin: fragment.origin,
        });
    }

    let symbol_map = import_symbol_table(graph, &fragment.symbols)?;
    let type_map =
        import_data_type_table(graph, fragment.data_types.as_slice(), symbol_map.as_slice())?;
    let value_map = import_value_store(graph, &fragment.values, symbol_map.as_slice())?;
    let function_map =
        import_function_definitions(graph, fragment.functions.as_slice(), symbol_map.as_slice())?;

    let context = FragmentImportContext {
        argument_bindings,
        symbol_map: symbol_map.as_slice(),
        type_map: type_map.as_slice(),
        value_map: value_map.as_slice(),
        function_map: function_map.as_slice(),
        origin_override,
    };
    let expression_map = context.import_all_expressions(graph, fragment.expressions.as_slice())?;
    map_expression_slice(
        expression_map.as_slice(),
        fragment.roots.as_slice(),
        fragment.origin,
    )
}

pub(crate) fn import_external_function_binding(
    graph: &mut PlanGraph,
    binding: &ExternalFunctionBinding,
    origin: Origin,
) -> PlanResult<ImportedFunctionBinding> {
    if binding.expansion.is_some() || binding.folded_literal.is_some() {
        return Err(PlanError::InvalidResponse { origin });
    }
    let symbol_map = import_symbol_table(graph, &binding.symbols)?;
    let type_map =
        import_data_type_table(graph, binding.data_types.as_slice(), symbol_map.as_slice())?;
    let value_map = import_value_store(graph, &binding.values, symbol_map.as_slice())?;
    let key_name = require_symbol(symbol_map.as_slice(), binding.key_name)?;
    let primitive_name = require_symbol(symbol_map.as_slice(), binding.primitive_name)?;
    let return_field = remap_field_with_maps(
        &binding.return_field,
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    let coercions = map_binding_coercions(binding.coercions.as_slice(), type_map.as_slice())?;
    let argument_constants = map_binding_argument_constants(
        binding.argument_constants.as_slice(),
        type_map.as_slice(),
        value_map.as_slice(),
    )?;
    let function_id = graph.resources_mut().add_function(FunctionDefinition {
        key: FunctionKey {
            name: key_name,
            version: binding.key_version,
        },
        primitive: FunctionPrimitiveKey {
            name: primitive_name,
            version: binding.primitive_version,
        },
        kind: binding.kind,
        options: binding.options,
    })?;
    Ok(ImportedFunctionBinding {
        function_id,
        coercions,
        argument_constants,
        return_field,
        properties: binding.properties,
    })
}

impl<'a> FragmentImportContext<'a> {
    fn import_all_expressions(
        self,
        graph: &mut PlanGraph,
        expressions: &[Expression],
    ) -> PlanResult<Vec<Option<ExpressionId>>> {
        let mut expression_map: Vec<Option<ExpressionId>> = vec![None; expressions.len()];
        let mut i = 0usize;
        while i < expressions.len() {
            let id = self.import_fragment_expression_or_slot(
                graph,
                &expressions[i],
                expression_map.as_slice(),
            )?;
            expression_map[i] = Some(id);
            i += 1;
        }
        Ok(expression_map)
    }

    fn import_fragment_expression_or_slot(
        self,
        graph: &mut PlanGraph,
        expression: &Expression,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let Some(slot_index) = expression.kind.as_argument_slot() {
            let index = slot_index as usize;
            if index >= self.argument_bindings.len() {
                return Err(PlanError::InvalidFragment {
                    origin: expression.origin,
                });
            }
            return Ok(self.argument_bindings[index]);
        }
        let imported = self.import_fragment_expression(graph, expression, expression_map)?;
        graph.add_expression(imported)
    }

    fn import_fragment_expression(
        self,
        graph: &mut PlanGraph,
        expression: &Expression,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<Expression> {
        let origin = self.origin_override.unwrap_or(expression.origin);
        let field = match &expression.field {
            Deferred::Ready(field) => Deferred::Ready(remap_field_with_maps(
                field,
                self.symbol_map,
                self.type_map,
            )?),
            Deferred::Pending(()) => Deferred::Pending(()),
        };
        let kind =
            self.import_fragment_expression_kind(graph, &expression.kind, origin, expression_map)?;
        Ok(Expression {
            kind,
            field,
            properties: expression.properties,
            origin,
        })
    }

    fn import_fragment_expression_kind(
        self,
        graph: &mut PlanGraph,
        kind: &ExpressionKind,
        origin: Origin,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionKind> {
        match kind {
            ExpressionKind::Literal(typed_value) => {
                let value = match typed_value.value {
                    Some(value_id) => Some(require_value(self.value_map, value_id)?),
                    None => None,
                };
                Ok(ExpressionKind::Literal(TypedValue {
                    data_type: require_data_type(self.type_map, typed_value.data_type)?,
                    value,
                }))
            }
            ExpressionKind::Column(column) => Ok(ExpressionKind::Column(match column {
                ColumnReference::Unresolved(unresolved) => {
                    ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: remap_symbol_slice(
                            unresolved.qualifier.as_slice(),
                            self.symbol_map,
                        )?,
                        name: require_symbol(self.symbol_map, unresolved.name)?,
                        plan_id: unresolved.plan_id,
                        is_metadata_column: unresolved.is_metadata_column,
                        resolved_index: unresolved.resolved_index,
                    })
                }
                ColumnReference::Resolved(attribute) => ColumnReference::Resolved(*attribute),
                ColumnReference::Bound { attribute, slot } => ColumnReference::Bound {
                    attribute: *attribute,
                    slot: *slot,
                },
            })),
            ExpressionKind::DefaultColumnValue => Ok(ExpressionKind::DefaultColumnValue),
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => Ok(ExpressionKind::Unary {
                operator: *operator,
                expression: map_expression_id(expression_map, *child, origin)?,
            }),
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => Ok(ExpressionKind::Binary {
                operator: *operator,
                left: map_expression_id(expression_map, *left, origin)?,
                right: map_expression_id(expression_map, *right, origin)?,
            }),
            ExpressionKind::Cast(cast) => Ok(ExpressionKind::Cast(CastExpression {
                expression: map_expression_id(expression_map, cast.expression, origin)?,
                target_type: require_data_type(self.type_map, cast.target_type)?,
                naming: cast.naming,
                is_try: cast.is_try,
            })),
            ExpressionKind::Case(case) => Ok(ExpressionKind::Case(CaseExpression {
                operand: map_optional_expression_id(expression_map, case.operand, origin)?,
                when_then: map_case_branches(expression_map, case.when_then.as_slice(), origin)?,
                else_expression: map_optional_expression_id(
                    expression_map,
                    case.else_expression,
                    origin,
                )?,
            })),
            ExpressionKind::InList(in_list) => Ok(ExpressionKind::InList(InListExpression {
                expression: map_expression_id(expression_map, in_list.expression, origin)?,
                list: map_expression_slice(expression_map, in_list.list.as_slice(), origin)?,
                negated: in_list.negated,
            })),
            ExpressionKind::Like(like) => Ok(ExpressionKind::Like(LikeExpression {
                expression: map_expression_id(expression_map, like.expression, origin)?,
                pattern: map_expression_id(expression_map, like.pattern, origin)?,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            })),
            ExpressionKind::GetStructField(get) => {
                Ok(ExpressionKind::GetStructField(GetStructField {
                    expression: map_expression_id(expression_map, get.expression, origin)?,
                    field_index: get.field_index,
                    field_name: require_symbol(self.symbol_map, get.field_name)?,
                }))
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                Ok(ExpressionKind::ExtractValue {
                    child: map_expression_id(expression_map, *child, origin)?,
                    extraction: map_expression_id(expression_map, *extraction, origin)?,
                })
            }
            ExpressionKind::UpdateFields(update) => {
                Ok(ExpressionKind::UpdateFields(UpdateFields {
                    struct_expression: map_expression_id(
                        expression_map,
                        update.struct_expression,
                        origin,
                    )?,
                    field_path: remap_symbol_slice(update.field_path.as_slice(), self.symbol_map)?,
                    value_expression: map_optional_expression_id(
                        expression_map,
                        update.value_expression,
                        origin,
                    )?,
                }))
            }
            ExpressionKind::FunctionCall(call) => {
                let site: SiteId = graph.allocate_site_id()?;
                let function = match &call.function {
                    Deferred::Ready(id) => {
                        Deferred::Ready(require_function(self.function_map, *id)?)
                    }
                    Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                        name: remap_symbol_slice(syntax.name.as_slice(), self.symbol_map)?,
                        inline_id: syntax.inline_id,
                        inline_is_aggregate: syntax.inline_is_aggregate,
                        is_distinct: syntax.is_distinct,
                        is_user_defined: syntax.is_user_defined,
                        is_internal: syntax.is_internal,
                        ignore_nulls: syntax.ignore_nulls,
                        filter: map_optional_expression_id(expression_map, syntax.filter, origin)?,
                        order_by: map_sort_orders(
                            expression_map,
                            syntax.order_by.as_slice(),
                            origin,
                        )?,
                        capabilities: syntax.capabilities,
                    }),
                };
                let arguments =
                    self.import_call_arguments(call.arguments.as_slice(), expression_map, origin)?;
                let argument_constants =
                    self.import_optional_typed_values(call.argument_constants.as_slice())?;
                Ok(ExpressionKind::FunctionCall(FunctionCall {
                    site,
                    function,
                    arguments,
                    argument_constants,
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter: map_optional_expression_id(expression_map, call.filter, origin)?,
                    order_by: map_sort_orders(expression_map, call.order_by.as_slice(), origin)?,
                }))
            }
            ExpressionKind::Window(window) => {
                let spec = match &window.spec {
                    WindowSpec::Named(symbol) => {
                        WindowSpec::Named(require_symbol(self.symbol_map, *symbol)?)
                    }
                    WindowSpec::Inline {
                        cluster_by,
                        partition_by,
                        order_by,
                        frame,
                    } => {
                        let frame = match frame {
                            Some(frame) => Some(WindowFrame {
                                kind: frame.kind,
                                lower: map_window_boundary(expression_map, frame.lower, origin)?,
                                upper: map_window_boundary(expression_map, frame.upper, origin)?,
                            }),
                            None => None,
                        };
                        WindowSpec::Inline {
                            cluster_by: map_expression_slice(
                                expression_map,
                                cluster_by.as_slice(),
                                origin,
                            )?,
                            partition_by: map_expression_slice(
                                expression_map,
                                partition_by.as_slice(),
                                origin,
                            )?,
                            order_by: map_sort_orders(expression_map, order_by.as_slice(), origin)?,
                            frame,
                        }
                    }
                };
                Ok(ExpressionKind::Window(WindowExpression {
                    function: map_expression_id(expression_map, window.function, origin)?,
                    spec,
                }))
            }
            ExpressionKind::Lambda(lambda) => Ok(ExpressionKind::Lambda(LambdaExpression {
                parameters: self.import_lambda_parameters(lambda.parameters.as_slice())?,
                body: map_expression_id(expression_map, lambda.body, origin)?,
            })),
            ExpressionKind::LambdaVariable { name, id } => Ok(ExpressionKind::LambdaVariable {
                name: remap_symbol_slice(name.as_slice(), self.symbol_map)?,
                id: *id,
            }),
            ExpressionKind::GroupingSet(grouping) => {
                Ok(ExpressionKind::GroupingSet(match grouping {
                    GroupingSetExpression::Rollup(items) => GroupingSetExpression::Rollup(
                        map_expression_slice(expression_map, items.as_slice(), origin)?,
                    ),
                    GroupingSetExpression::Cube(items) => GroupingSetExpression::Cube(
                        map_expression_slice(expression_map, items.as_slice(), origin)?,
                    ),
                    GroupingSetExpression::GroupingSets(sets) => {
                        GroupingSetExpression::GroupingSets(map_grouping_sets(
                            expression_map,
                            sets.as_slice(),
                            origin,
                        )?)
                    }
                }))
            }
            ExpressionKind::Wildcard { qualifier } => Ok(ExpressionKind::Wildcard {
                qualifier: remap_symbol_slice(qualifier.as_slice(), self.symbol_map)?,
            }),
            ExpressionKind::Alias(alias) => Ok(ExpressionKind::Alias(AliasSyntax {
                expression: map_expression_id(expression_map, alias.expression, origin)?,
                name: require_symbol(self.symbol_map, alias.name)?,
                metadata: remap_optional_metadata_with_map(&alias.metadata, self.symbol_map)?,
            })),
            ExpressionKind::MultiAlias(alias) => Ok(ExpressionKind::MultiAlias(MultiAliasSyntax {
                expression: map_expression_id(expression_map, alias.expression, origin)?,
                names: remap_symbol_slice(alias.names.as_slice(), self.symbol_map)?,
                metadata: remap_optional_metadata_with_map(&alias.metadata, self.symbol_map)?,
            })),
            ExpressionKind::Between(between) => Ok(ExpressionKind::Between(BetweenSyntax {
                expression: map_expression_id(expression_map, between.expression, origin)?,
                low: map_expression_id(expression_map, between.low, origin)?,
                high: map_expression_id(expression_map, between.high, origin)?,
                negated: between.negated,
            })),
            ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
                Ok(ExpressionKind::UnresolvedRegex {
                    pattern: require_symbol(self.symbol_map, *pattern)?,
                    plan_id: *plan_id,
                })
            }
            ExpressionKind::Placeholder { name } => Ok(ExpressionKind::Placeholder {
                name: require_symbol(self.symbol_map, *name)?,
            }),
            ExpressionKind::IdentifierClause { expression: child } => {
                Ok(ExpressionKind::IdentifierClause {
                    expression: map_expression_id(expression_map, *child, origin)?,
                })
            }
            ExpressionKind::UnresolvedTemporal { kind, value } => {
                Ok(ExpressionKind::UnresolvedTemporal {
                    kind: *kind,
                    value: require_symbol(self.symbol_map, *value)?,
                })
            }
            ExpressionKind::SortOrder(order) => {
                Ok(ExpressionKind::SortOrder(SortOrderExpression {
                    expression: map_expression_id(expression_map, order.expression, origin)?,
                    ascending: order.ascending,
                    nulls_first: order.nulls_first,
                    explicit_direction: order.explicit_direction,
                    explicit_nulls: order.explicit_nulls,
                }))
            }
            ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. } => Err(PlanError::InvalidFragment { origin }),
        }
    }

    fn import_call_arguments(
        self,
        arguments: &[CallArgument],
        expression_map: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<Vec<CallArgument>> {
        let mut out = Vec::with_capacity(arguments.len());
        let mut i = 0usize;
        while i < arguments.len() {
            let argument = &arguments[i];
            let name = match argument.name {
                Some(symbol) => Some(require_symbol(self.symbol_map, symbol)?),
                None => None,
            };
            out.push(CallArgument {
                name,
                expression: map_expression_id(expression_map, argument.expression, origin)?,
            });
            i += 1;
        }
        Ok(out)
    }

    fn import_lambda_parameters(
        self,
        parameters: &[LambdaParameter],
    ) -> PlanResult<Vec<LambdaParameter>> {
        let mut out = Vec::with_capacity(parameters.len());
        let mut i = 0usize;
        while i < parameters.len() {
            let parameter = &parameters[i];
            let field = match &parameter.field {
                Deferred::Ready(field) => Deferred::Ready(remap_field_with_maps(
                    field,
                    self.symbol_map,
                    self.type_map,
                )?),
                Deferred::Pending(()) => Deferred::Pending(()),
            };
            out.push(LambdaParameter {
                name: remap_symbol_slice(parameter.name.as_slice(), self.symbol_map)?,
                id: parameter.id,
                field,
            });
            i += 1;
        }
        Ok(out)
    }

    fn import_optional_typed_value(
        self,
        option: &Option<TypedValue>,
    ) -> PlanResult<Option<TypedValue>> {
        match option {
            Some(typed_value) => {
                let value = match typed_value.value {
                    Some(value_id) => Some(require_value(self.value_map, value_id)?),
                    None => None,
                };
                Ok(Some(TypedValue {
                    data_type: require_data_type(self.type_map, typed_value.data_type)?,
                    value,
                }))
            }
            None => Ok(None),
        }
    }

    fn import_optional_typed_values(
        self,
        values: &[Option<TypedValue>],
    ) -> PlanResult<Vec<Option<TypedValue>>> {
        let mut out = Vec::with_capacity(values.len());
        let mut i = 0usize;
        while i < values.len() {
            out.push(self.import_optional_typed_value(&values[i])?);
            i += 1;
        }
        Ok(out)
    }
}

fn import_symbol_table(graph: &mut PlanGraph, src: &SymbolTable) -> PlanResult<Vec<SymbolId>> {
    let mut map = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        let Some(text) = src.get(SymbolId(i as u32)) else {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        };
        map.push(graph.intern_symbol(text)?);
        i += 1;
    }
    Ok(map)
}

fn import_data_type_table(
    graph: &mut PlanGraph,
    src_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(src_types.len());
    let mut i = 0usize;
    while i < src_types.len() {
        let remapped = remap_single_data_type(&src_types[i], symbol_map, type_map.as_slice())?;
        type_map.push(graph.add_data_type(remapped)?);
        i += 1;
    }
    Ok(type_map)
}

fn import_value_store(
    graph: &mut PlanGraph,
    src_values: &ValueStore,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    let mut value_map = Vec::with_capacity(src_values.len());
    let mut i = 0usize;
    while i < src_values.len() {
        let Some(value) = src_values.get(ValueId(i as u32)) else {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        };
        let remapped = remap_single_value(value, symbol_map, value_map.as_slice())?;
        value_map.push(graph.add_value(remapped)?);
        i += 1;
    }
    Ok(value_map)
}

fn import_function_definitions(
    graph: &mut PlanGraph,
    functions: &[FunctionDefinition],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<FunctionId>> {
    let mut map = Vec::with_capacity(functions.len());
    let mut i = 0usize;
    while i < functions.len() {
        let function = &functions[i];
        let definition = FunctionDefinition {
            key: FunctionKey {
                name: require_symbol(symbol_map, function.key.name)?,
                version: function.key.version,
            },
            primitive: FunctionPrimitiveKey {
                name: require_symbol(symbol_map, function.primitive.name)?,
                version: function.primitive.version,
            },
            kind: function.kind,
            options: function.options,
        };
        map.push(graph.resources_mut().add_function(definition)?);
        i += 1;
    }
    Ok(map)
}

fn map_binding_coercions(
    coercions: &[Option<DataTypeId>],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Option<DataTypeId>>> {
    let mut out = Vec::with_capacity(coercions.len());
    let mut i = 0usize;
    while i < coercions.len() {
        let item = coercions[i];
        let mapped = match item {
            Some(data_type) => Some(require_data_type(type_map, data_type)?),
            None => None,
        };
        out.push(mapped);
        i += 1;
    }
    Ok(out)
}

fn map_binding_argument_constants(
    constants: &[Option<TypedValue>],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(constants.len());
    let mut i = 0usize;
    while i < constants.len() {
        let item = constants[i];
        let mapped = match item {
            Some(typed_value) => {
                let data_type = require_data_type(type_map, typed_value.data_type)?;
                let value = match typed_value.value {
                    Some(value) => Some(require_value(value_map, value)?),
                    None => None,
                };
                Some(TypedValue { data_type, value })
            }
            None => None,
        };
        out.push(mapped);
        i += 1;
    }
    Ok(out)
}
