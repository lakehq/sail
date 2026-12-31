// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::data_type::{Attribute, Field, RelationSchema};
use crate::graph::deferred::Deferred;
use crate::graph::expression::fragment::remap::{
    copy_metadata, copy_optional_metadata, map_case_branches, map_expression_id,
    map_expression_slice, map_grouping_sets, map_optional_expression_id, map_sort_orders,
    map_window_boundary,
};
use crate::graph::expression::fragment::{CompactTableBuilder, ExpressionFragment};
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CallArgument, CaseExpression, CastExpression, ColumnReference,
    Expression, ExpressionKind, FunctionCall, FunctionSyntax, GetStructField,
    GroupingSetExpression, InListExpression, LambdaExpression, LambdaParameter, LikeExpression,
    MultiAliasSyntax, SortOrderExpression, UnresolvedColumn, UpdateFields, WindowExpression,
    WindowFrame, WindowSpec,
};
use crate::graph::id::{ExpressionId, FunctionId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::resources::{FunctionDefinition, FunctionKey, FunctionPrimitiveKey};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::TypedValue;

struct FragmentExtractState {
    tables: CompactTableBuilder,
    functions: Vec<FunctionDefinition>,
    function_map: Vec<Option<FunctionId>>,
}

#[derive(Clone, Copy)]
struct FragmentExtractContext<'a> {
    expression_map: &'a [Option<ExpressionId>],
    // Keep `graph` last because Aeneas emits relative `graph.*` type paths in Lean 4
    // `structure` declarations, where an earlier field named `graph` shadows the
    // `sail_plan_core.graph` namespace for subsequent fields.
    graph: &'a PlanGraph,
}

pub(crate) fn extract_expression_fragment(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    input_schema: Option<RelationSchema>,
    parameters: Vec<Field>,
) -> PlanResult<ExpressionFragment> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable_expressions = collect_reachable_fragment_expressions(graph, roots)?;
    let mut state = FragmentExtractState {
        tables: CompactTableBuilder::new(graph.data_types.len(), graph.values.len()),
        functions: Vec::new(),
        function_map: vec![None; graph.resources.functions.len()],
    };

    let mapped_input_schema = match &input_schema {
        Some(schema) => Some(copy_relation_schema(graph, &mut state.tables, schema)?),
        None => None,
    };
    let mapped_parameters = copy_field_slice(graph, &mut state.tables, parameters.as_slice())?;

    let (expressions, expression_map) = copy_reachable_expressions_into_fragment(
        graph,
        reachable_expressions.as_slice(),
        &mut state,
    )?;
    let mapped_roots = map_expression_slice(expression_map.as_slice(), roots, Origin::none())?;
    let (output_field, origin) =
        extract_fragment_output_metadata(expressions.as_slice(), mapped_roots.as_slice());

    let fragment = ExpressionFragment {
        context: graph.context.clone(),
        input_schema: mapped_input_schema,
        parameters: mapped_parameters,
        symbols: state.tables.symbols,
        data_types: state.tables.data_types,
        values: state.tables.values,
        expressions,
        functions: state.functions,
        roots: mapped_roots,
        output_field,
        origin,
    };
    fragment.validate()?;
    Ok(fragment)
}

impl<'a> FragmentExtractContext<'a> {
    fn copy_expression(
        self,
        expression: &Expression,
        state: &mut FragmentExtractState,
    ) -> PlanResult<Expression> {
        let origin = expression.origin;
        let field = match &expression.field {
            Deferred::Ready(field) => Deferred::Ready(state.tables.copy_field(
                &self.graph.symbols,
                self.graph.data_types.as_slice(),
                field,
            )?),
            Deferred::Pending(()) => Deferred::Pending(()),
        };
        let kind = self.copy_expression_kind(&expression.kind, origin, state)?;
        Ok(Expression {
            kind,
            field,
            properties: expression.properties,
            origin,
        })
    }

    fn copy_expression_kind(
        self,
        kind: &ExpressionKind,
        origin: Origin,
        state: &mut FragmentExtractState,
    ) -> PlanResult<ExpressionKind> {
        let graph = self.graph;
        let expression_map = self.expression_map;
        match kind {
            ExpressionKind::Literal(typed_value) => {
                Ok(ExpressionKind::Literal(state.tables.copy_typed_value(
                    &graph.symbols,
                    graph.data_types.as_slice(),
                    &graph.values,
                    *typed_value,
                )?))
            }
            ExpressionKind::Column(column) => Ok(ExpressionKind::Column(match column {
                ColumnReference::Unresolved(unresolved) => {
                    ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: copy_symbol_slice(
                            &graph.symbols,
                            &mut state.tables,
                            unresolved.qualifier.as_slice(),
                        )?,
                        name: state.tables.copy_symbol(&graph.symbols, unresolved.name)?,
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
            ExpressionKind::ArgumentSlot(index) => Ok(ExpressionKind::ArgumentSlot(*index)),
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
                target_type: state.tables.copy_data_type(
                    &graph.symbols,
                    graph.data_types.as_slice(),
                    cast.target_type,
                )?,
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
                    field_name: state.tables.copy_symbol(&graph.symbols, get.field_name)?,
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
                    field_path: copy_symbol_slice(
                        &graph.symbols,
                        &mut state.tables,
                        update.field_path.as_slice(),
                    )?,
                    value_expression: map_optional_expression_id(
                        expression_map,
                        update.value_expression,
                        origin,
                    )?,
                }))
            }
            ExpressionKind::FunctionCall(call) => {
                let function = match &call.function {
                    Deferred::Ready(id) => Deferred::Ready(copy_function_id(graph, *id, state)?),
                    Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                        name: copy_symbol_slice(
                            &graph.symbols,
                            &mut state.tables,
                            syntax.name.as_slice(),
                        )?,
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
                    self.copy_call_arguments(call.arguments.as_slice(), origin, &mut state.tables)?;
                let argument_constants = copy_optional_typed_values_into_fragment(
                    graph,
                    &mut state.tables,
                    call.argument_constants.as_slice(),
                )?;
                Ok(ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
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
                        WindowSpec::Named(state.tables.copy_symbol(&graph.symbols, *symbol)?)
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
                parameters: copy_lambda_parameters_into_fragment(
                    graph,
                    &mut state.tables,
                    lambda.parameters.as_slice(),
                )?,
                body: map_expression_id(expression_map, lambda.body, origin)?,
            })),
            ExpressionKind::LambdaVariable { name, id } => Ok(ExpressionKind::LambdaVariable {
                name: copy_symbol_slice(&graph.symbols, &mut state.tables, name.as_slice())?,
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
                qualifier: copy_symbol_slice(
                    &graph.symbols,
                    &mut state.tables,
                    qualifier.as_slice(),
                )?,
            }),
            ExpressionKind::Alias(alias) => Ok(ExpressionKind::Alias(AliasSyntax {
                expression: map_expression_id(expression_map, alias.expression, origin)?,
                name: state.tables.copy_symbol(&graph.symbols, alias.name)?,
                metadata: copy_optional_metadata(
                    &alias.metadata,
                    &graph.symbols,
                    &mut state.tables.symbols,
                )?,
            })),
            ExpressionKind::MultiAlias(alias) => Ok(ExpressionKind::MultiAlias(MultiAliasSyntax {
                expression: map_expression_id(expression_map, alias.expression, origin)?,
                names: copy_symbol_slice(
                    &graph.symbols,
                    &mut state.tables,
                    alias.names.as_slice(),
                )?,
                metadata: copy_optional_metadata(
                    &alias.metadata,
                    &graph.symbols,
                    &mut state.tables.symbols,
                )?,
            })),
            ExpressionKind::Between(between) => Ok(ExpressionKind::Between(BetweenSyntax {
                expression: map_expression_id(expression_map, between.expression, origin)?,
                low: map_expression_id(expression_map, between.low, origin)?,
                high: map_expression_id(expression_map, between.high, origin)?,
                negated: between.negated,
            })),
            ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
                Ok(ExpressionKind::UnresolvedRegex {
                    pattern: state.tables.copy_symbol(&graph.symbols, *pattern)?,
                    plan_id: *plan_id,
                })
            }
            ExpressionKind::Placeholder { name } => Ok(ExpressionKind::Placeholder {
                name: state.tables.copy_symbol(&graph.symbols, *name)?,
            }),
            ExpressionKind::IdentifierClause { expression: child } => {
                Ok(ExpressionKind::IdentifierClause {
                    expression: map_expression_id(expression_map, *child, origin)?,
                })
            }
            ExpressionKind::UnresolvedTemporal { kind, value } => {
                Ok(ExpressionKind::UnresolvedTemporal {
                    kind: *kind,
                    value: state.tables.copy_symbol(&graph.symbols, *value)?,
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
            ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. } => Err(PlanError::InvalidFragment { origin }),
        }
    }

    fn copy_call_arguments(
        self,
        arguments: &[CallArgument],
        origin: Origin,
        tables: &mut CompactTableBuilder,
    ) -> PlanResult<Vec<CallArgument>> {
        let mut out = Vec::with_capacity(arguments.len());
        let mut i = 0usize;
        while i < arguments.len() {
            let argument = &arguments[i];
            let name = match argument.name {
                Some(symbol) => Some(tables.copy_symbol(&self.graph.symbols, symbol)?),
                None => None,
            };
            out.push(CallArgument {
                name,
                expression: map_expression_id(self.expression_map, argument.expression, origin)?,
            });
            i += 1;
        }
        Ok(out)
    }
}

fn collect_initial_fragment_stack(
    expression_count: usize,
    roots: &[ExpressionId],
) -> PlanResult<Vec<ExpressionId>> {
    let mut stack = Vec::with_capacity(roots.len());
    let mut i = 0usize;
    while i < roots.len() {
        let root = roots[i];
        if (root.0 as usize) >= expression_count {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        }
        stack.push(root);
        i += 1;
    }
    Ok(stack)
}

fn visit_fragment_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    reachable: &mut [bool],
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let index = id.0 as usize;
    if index >= reachable.len() {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    }
    if !reachable[index] {
        let expression = &graph.expressions[index];
        if is_disallowed_in_expression_fragment(&expression.kind) {
            return Err(PlanError::InvalidFragment {
                origin: expression.origin,
            });
        }
        reachable[index] = true;
        expression.push_children(stack);
    }
    Ok(())
}

fn collect_reachable_fragment_expressions(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> PlanResult<Vec<bool>> {
    let mut reachable = vec![false; graph.expressions.len()];
    let mut stack = collect_initial_fragment_stack(graph.expressions.len(), roots)?;
    while let Some(id) = stack.pop() {
        visit_fragment_expression(graph, id, reachable.as_mut_slice(), &mut stack)?;
    }
    Ok(reachable)
}

fn is_disallowed_in_expression_fragment(kind: &ExpressionKind) -> bool {
    matches!(
        kind,
        ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. }
    )
}

fn copy_relation_schema(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    schema: &RelationSchema,
) -> PlanResult<RelationSchema> {
    let mut attributes = Vec::with_capacity(schema.attributes.len());
    let mut i = 0usize;
    while i < schema.attributes.len() {
        let attribute = &schema.attributes[i];
        attributes.push(Attribute {
            id: attribute.id,
            field: tables.copy_field(
                &graph.symbols,
                graph.data_types.as_slice(),
                &attribute.field,
            )?,
        });
        i += 1;
    }
    let metadata = copy_metadata(&schema.metadata, &graph.symbols, &mut tables.symbols)?;
    Ok(RelationSchema {
        attributes,
        metadata,
    })
}

fn copy_field_slice(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    fields: &[Field],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(tables.copy_field(&graph.symbols, graph.data_types.as_slice(), &fields[i])?);
        i += 1;
    }
    Ok(out)
}

fn copy_symbol_slice(
    src: &SymbolTable,
    tables: &mut CompactTableBuilder,
    symbols: &[SymbolId],
) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(symbols.len());
    let mut i = 0usize;
    while i < symbols.len() {
        out.push(tables.copy_symbol(src, symbols[i])?);
        i += 1;
    }
    Ok(out)
}

fn copy_function_id(
    graph: &PlanGraph,
    id: FunctionId,
    state: &mut FragmentExtractState,
) -> PlanResult<FunctionId> {
    let index = id.0 as usize;
    if index >= state.function_map.len() {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    }
    if let Some(mapped) = state.function_map[index] {
        return Ok(mapped);
    }
    let Some(definition) = graph.resources.function(id) else {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    };
    let copied = FunctionDefinition {
        key: FunctionKey {
            name: state
                .tables
                .copy_symbol(&graph.symbols, definition.key.name)?,
            version: definition.key.version,
        },
        primitive: FunctionPrimitiveKey {
            name: state
                .tables
                .copy_symbol(&graph.symbols, definition.primitive.name)?,
            version: definition.primitive.version,
        },
        kind: definition.kind,
        options: definition.options,
    };
    let id = FunctionId(state.functions.len() as u32);
    state.functions.push(copied);
    state.function_map[index] = Some(id);
    Ok(id)
}

fn copy_lambda_parameters_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    parameters: &[LambdaParameter],
) -> PlanResult<Vec<LambdaParameter>> {
    let mut out = Vec::with_capacity(parameters.len());
    let mut i = 0usize;
    while i < parameters.len() {
        let parameter = &parameters[i];
        let field = match &parameter.field {
            Deferred::Ready(field) => Deferred::Ready(tables.copy_field(
                &graph.symbols,
                graph.data_types.as_slice(),
                field,
            )?),
            Deferred::Pending(()) => Deferred::Pending(()),
        };
        out.push(LambdaParameter {
            name: copy_symbol_slice(&graph.symbols, tables, parameter.name.as_slice())?,
            id: parameter.id,
            field,
        });
        i += 1;
    }
    Ok(out)
}

fn copy_reachable_expressions_into_fragment(
    graph: &PlanGraph,
    reachable_expressions: &[bool],
    state: &mut FragmentExtractState,
) -> PlanResult<(Vec<Expression>, Vec<Option<ExpressionId>>)> {
    let mut expression_map: Vec<Option<ExpressionId>> = vec![None; graph.expressions.len()];
    let mut expressions = Vec::new();
    let mut i = 0usize;
    while i < graph.expressions.len() {
        if i < reachable_expressions.len() && reachable_expressions[i] {
            let context = FragmentExtractContext {
                expression_map: expression_map.as_slice(),
                graph,
            };
            let mapped = context.copy_expression(&graph.expressions[i], state)?;
            let id = ExpressionId(expressions.len() as u32);
            expressions.push(mapped);
            expression_map[i] = Some(id);
        }
        i += 1;
    }
    Ok((expressions, expression_map))
}

fn extract_fragment_output_metadata(
    expressions: &[Expression],
    mapped_roots: &[ExpressionId],
) -> (Option<Field>, Origin) {
    if mapped_roots.len() == 1 {
        let index = mapped_roots[0].0 as usize;
        if index < expressions.len() {
            let root_expression = &expressions[index];
            return (
                root_expression.field.as_ready().cloned(),
                root_expression.origin,
            );
        }
    }
    (None, Origin::none())
}

fn copy_optional_typed_value_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    option: &Option<TypedValue>,
) -> PlanResult<Option<TypedValue>> {
    match option {
        Some(typed_value) => Ok(Some(tables.copy_typed_value(
            &graph.symbols,
            graph.data_types.as_slice(),
            &graph.values,
            *typed_value,
        )?)),
        None => Ok(None),
    }
}

fn copy_optional_typed_values_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    values: &[Option<TypedValue>],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        out.push(copy_optional_typed_value_into_fragment(
            graph, tables, &values[i],
        )?);
        i += 1;
    }
    Ok(out)
}
