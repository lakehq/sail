// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CastExpression, ColumnReference, Deferred, Expression, ExpressionId,
    ExpressionKind, Field, Filter, FunctionCall, Metadata, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, SelectItem, SymbolId, UnaryOperator, UnresolvedColumn,
};
use sail_plan_core::rewrite::expression::{
    ExpressionRewriter, remap_call_arguments, require_mapped_expression, rewrite_expression,
};
use sail_plan_core::rewrite::relation::{
    RelationRewriter, require_mapped_relation, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Desugars surface syntax (`Wildcard`, `Alias`, `Between`, and `SubqueryAlias`) before resolution.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(Desugared),
    preserves(),
)]
pub struct DesugarPlan;

impl DesugarPlan {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = DesugarPlanRelationRewriter {
            case_sensitive: graph.context().semantic.case_sensitive,
            scopes: vec![None; graph.relations().len()],
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

#[derive(Clone)]
struct ScopeInfo {
    qualifier: Option<SymbolId>,
    column_names: Vec<SymbolId>,
}

struct DesugarPlanRelationRewriter {
    case_sensitive: bool,
    scopes: Vec<Option<ScopeInfo>>,
}

impl RelationRewriter for DesugarPlanRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(id, Origin::none())?.clone();
        let index = id.0 as usize;
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource {
                        origin: relation.origin,
                    });
                };
                let source = graph.require_source(source_id, relation.origin)?;
                let names = collect_field_names(source.schema.fields.as_slice());
                let qualifier = Some(source.key.identifier);
                self.scopes[index] = Some(ScopeInfo {
                    qualifier,
                    column_names: names,
                });
                Ok(id)
            }
            RelationKind::Empty(_) => {
                self.scopes[index] = Some(ScopeInfo {
                    qualifier: None,
                    column_names: Vec::new(),
                });
                Ok(id)
            }
            RelationKind::SubqueryAlias(alias) => {
                let mapped_input =
                    require_mapped_relation(relation_map, alias.input, relation.origin)?;
                let input_scope =
                    require_scope(self.scopes.as_slice(), alias.input, relation.origin)?;
                self.scopes[index] = Some(ScopeInfo {
                    qualifier: Some(alias.alias),
                    column_names: input_scope.column_names,
                });
                Ok(mapped_input)
            }
            RelationKind::Filter(filter) => {
                let mapped_input =
                    require_mapped_relation(relation_map, filter.input, relation.origin)?;
                let input_scope =
                    require_scope(self.scopes.as_slice(), filter.input, relation.origin)?;
                let predicate =
                    self.desugar_expression(graph, filter.predicate, input_scope.qualifier)?;
                let rewritten = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: Deferred::pending(),
                    origin: relation.origin,
                })?;
                self.scopes[index] = Some(input_scope);
                Ok(rewritten)
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    require_mapped_relation(relation_map, project.input, relation.origin)?;
                let input_scope =
                    require_scope(self.scopes.as_slice(), project.input, relation.origin)?;
                let (items, output_names) = self.desugar_project_items(
                    graph,
                    project.items.as_slice(),
                    &input_scope,
                    relation.origin,
                )?;
                let rewritten = graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: Deferred::pending(),
                    origin: relation.origin,
                })?;
                self.scopes[index] = Some(ScopeInfo {
                    qualifier: None,
                    column_names: output_names,
                });
                Ok(rewritten)
            }
            RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_) => Err(PlanError::ConstraintViolation {
                origin: relation.origin,
            }),
        }
    }
}

impl DesugarPlanRelationRewriter {
    fn desugar_project_items(
        &self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
        let mut desugared = Vec::new();
        let mut output_names = Vec::new();
        for (i, item) in items.iter().enumerate() {
            self.desugar_select_item(
                graph,
                item,
                input_scope,
                i,
                origin,
                &mut desugared,
                &mut output_names,
            )?;
        }
        Ok((desugared, output_names))
    }

    fn desugar_select_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        input_scope: &ScopeInfo,
        position: usize,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        match item {
            SelectItem::Wildcard { qualifier } => {
                if !has_matching_qualifier(
                    graph,
                    qualifier.as_slice(),
                    input_scope.qualifier,
                    self.case_sensitive,
                ) {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
                expand_wildcard_columns(
                    graph,
                    input_scope.column_names.as_slice(),
                    origin,
                    items,
                    output_names,
                )
            }
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let (expression, hoisted_alias, hoisted_metadata) =
                    unwrap_top_alias(graph, *expression)?;
                let alias = match alias {
                    Some(alias) => Some(*alias),
                    None => hoisted_alias,
                };
                let metadata = match metadata {
                    Some(metadata) => Some(metadata.clone()),
                    None => hoisted_metadata,
                };
                let expression =
                    self.desugar_expression(graph, expression, input_scope.qualifier)?;
                let derived_name = match alias {
                    Some(alias) => alias,
                    None => derive_expression_name(graph, expression, position)?,
                };
                output_names.push(derived_name);
                items.push(SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                });
                Ok(())
            }
        }
    }

    fn desugar_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope_qualifier: Option<SymbolId>,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = DesugarPlanExpressionRewriter {
            scope_qualifier,
            case_sensitive: self.case_sensitive,
        };
        rewrite_expression(graph, root, true, &mut rewriter)
    }
}

struct DesugarPlanExpressionRewriter {
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
}

impl ExpressionRewriter for DesugarPlanExpressionRewriter {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => graph.add_expression(Expression::new(
                ExpressionKind::Literal(typed_value),
                origin,
            )),
            ExpressionKind::Column(column) => {
                let column = match column {
                    ColumnReference::Unresolved(mut unresolved) => {
                        if !unresolved.qualifier.is_empty() {
                            if !has_matching_qualifier(
                                graph,
                                unresolved.qualifier.as_slice(),
                                self.scope_qualifier,
                                self.case_sensitive,
                            ) {
                                return Err(PlanError::UnresolvedColumn { origin });
                            }
                            unresolved.qualifier.clear();
                        }
                        ColumnReference::Unresolved(unresolved)
                    }
                    other => other,
                };
                graph.add_expression(Expression::new(ExpressionKind::Column(column), origin))
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Unary {
                        operator,
                        expression: child,
                    },
                    origin,
                ))
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let right = require_mapped_expression(mapped, right, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator,
                        left,
                        right,
                    },
                    origin,
                ))
            }
            ExpressionKind::Cast(cast) => {
                let child = require_mapped_expression(mapped, cast.expression, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    origin,
                ))
            }
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::FunctionCall(FunctionCall {
                        site: call.site,
                        function: call.function,
                        arguments,
                    }),
                    origin,
                ))
            }
            ExpressionKind::Alias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::Between(between) => {
                let value = require_mapped_expression(mapped, between.expression, origin)?;
                let low = require_mapped_expression(mapped, between.low, origin)?;
                let high = require_mapped_expression(mapped, between.high, origin)?;
                let low_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::GreaterThanOrEqual,
                        left: value,
                        right: low,
                    },
                    origin,
                ))?;
                let high_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::LessThanOrEqual,
                        left: value,
                        right: high,
                    },
                    origin,
                ))?;
                let conjunction = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::And,
                        left: low_bound,
                        right: high_bound,
                    },
                    origin,
                ))?;
                if between.negated {
                    graph.add_expression(Expression::new(
                        ExpressionKind::Unary {
                            operator: UnaryOperator::Not,
                            expression: conjunction,
                        },
                        origin,
                    ))
                } else {
                    Ok(conjunction)
                }
            }
        }
    }
}

fn collect_field_names(fields: &[Field]) -> Vec<SymbolId> {
    let mut names = Vec::with_capacity(fields.len());
    for field in fields {
        names.push(field.name);
    }
    names
}

fn require_scope(
    scopes: &[Option<ScopeInfo>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<ScopeInfo> {
    let Some(Some(scope)) = scopes.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(scope.clone())
}

fn has_matching_qualifier(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
) -> bool {
    if qualifier.is_empty() {
        return true;
    }
    let last_symbol = qualifier[qualifier.len() - 1];
    match scope_qualifier {
        Some(scope_symbol) => graph
            .symbols()
            .matches(last_symbol, scope_symbol, case_sensitive),
        None => false,
    }
}

fn expand_wildcard_columns(
    graph: &mut PlanGraph,
    column_names: &[SymbolId],
    origin: Origin,
    items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for &column_name in column_names {
        let expression = Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: Vec::new(),
                name: column_name,
                plan_id: None,
                is_metadata_column: false,
            })),
            origin,
        );
        let expression_id = graph.add_expression(expression)?;
        items.push(SelectItem::Expression {
            expression: expression_id,
            alias: None,
            metadata: None,
        });
        output_names.push(column_name);
    }
    Ok(())
}

fn unwrap_top_alias(
    graph: &PlanGraph,
    start: ExpressionId,
) -> PlanResult<(ExpressionId, Option<SymbolId>, Option<Metadata>)> {
    let mut current = start;
    let mut alias = None;
    let mut metadata = None;
    let max_steps = graph.expressions().len() + 1;
    for _ in 0..max_steps {
        match step_top_alias(graph, current)? {
            Some((next, name, next_metadata)) => {
                if alias.is_none() {
                    alias = Some(name);
                }
                if metadata.is_none() {
                    metadata = next_metadata;
                }
                current = next;
            }
            None => return Ok((current, alias, metadata)),
        }
    }
    Err(PlanError::CycleDetected {
        origin: Origin::none(),
    })
}

fn step_top_alias(
    graph: &PlanGraph,
    id: ExpressionId,
) -> PlanResult<Option<(ExpressionId, SymbolId, Option<Metadata>)>> {
    let expression = graph.require_expression(id, Origin::none())?;
    match &expression.kind {
        ExpressionKind::Alias(alias) => {
            Ok(Some((alias.expression, alias.name, alias.metadata.clone())))
        }
        _ => Ok(None),
    }
}

fn derive_expression_name(
    graph: &mut PlanGraph,
    id: ExpressionId,
    position: usize,
) -> PlanResult<SymbolId> {
    if let Some(expression) = graph.expression(id)
        && let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expression.kind
    {
        return Ok(unresolved.name);
    }
    graph.intern_generated_column_name(position)
}
