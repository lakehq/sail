// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::Field;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall,
    SelectItem, UnaryOperator, UnresolvedColumn,
};
use sail_plan_core::graph::id::{ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::Metadata;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, lookup_mapped_expression, lookup_mapped_relation,
    remap_call_arguments, rewrite_expression, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Lowers surface syntax (`Wildcard`, `Alias`, `Between`, and `SubqueryAlias`) before resolution.
#[rule(
    method = desugar,
    requires(InputSyntaxValid),
    ensures(Desugared),
    preserves(),
)]
pub struct DesugarPlan;

#[derive(Clone)]
struct ScopeInfo {
    qualifier: Option<SymbolId>,
    column_names: Vec<SymbolId>,
}

fn collect_field_names(fields: &[Field]) -> Vec<SymbolId> {
    let mut names = Vec::with_capacity(fields.len());
    for field in fields {
        names.push(field.name);
    }
    names
}

fn lookup_scope(
    scopes: &[Option<ScopeInfo>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<ScopeInfo> {
    let Some(entry) = scopes.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    match entry {
        Some(scope) => Ok(scope.clone()),
        None => Err(PlanError::InvalidIndex { origin }),
    }
}

fn qualifier_matches(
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
        let expression_id = graph.append_expression(expression)?;
        items.push(SelectItem::Expression {
            expr: expression_id,
            alias: None,
            metadata: None,
        });
        output_names.push(column_name);
    }
    Ok(())
}

fn desugar_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    input_scope: &ScopeInfo,
    position: usize,
    case_sensitive: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    match item {
        SelectItem::Wildcard { qualifier } => {
            if !qualifier_matches(
                graph,
                qualifier.as_slice(),
                input_scope.qualifier,
                case_sensitive,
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
            expr,
            alias,
            metadata,
        } => {
            let (expression, hoisted_alias, hoisted_metadata) = unwrap_top_alias(graph, *expr)?;
            let alias = match alias {
                Some(alias) => Some(*alias),
                None => hoisted_alias,
            };
            let metadata = match metadata {
                Some(metadata) => Some(metadata.clone()),
                None => hoisted_metadata,
            };
            let expression =
                desugar_expression(graph, expression, input_scope.qualifier, case_sensitive)?;
            let derived_name = match alias {
                Some(alias) => alias,
                None => derive_expression_name(graph, expression, position)?,
            };
            output_names.push(derived_name);
            items.push(SelectItem::Expression {
                expr: expression,
                alias,
                metadata,
            });
            Ok(())
        }
    }
}

fn desugar_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
    let mut desugared: Vec<SelectItem> = Vec::new();
    let mut output_names: Vec<SymbolId> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        desugar_select_item(
            graph,
            item,
            input_scope,
            i,
            case_sensitive,
            origin,
            &mut desugared,
            &mut output_names,
        )?;
    }
    Ok((desugared, output_names))
}

struct DesugarRelationRewriter {
    case_sensitive: bool,
    scopes: Vec<Option<ScopeInfo>>,
}

impl RelationRewriter for DesugarRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        let index = relation_id.0 as usize;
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
                Ok(relation_id)
            }
            RelationKind::Empty(_) => {
                self.scopes[index] = Some(ScopeInfo {
                    qualifier: None,
                    column_names: Vec::new(),
                });
                Ok(relation_id)
            }
            RelationKind::SubqueryAlias(alias) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, alias.input, relation.origin)?;
                let input_scope =
                    lookup_scope(self.scopes.as_slice(), alias.input, relation.origin)?;
                self.scopes[index] = Some(ScopeInfo {
                    qualifier: Some(alias.alias),
                    column_names: input_scope.column_names,
                });
                Ok(mapped_input)
            }
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let input_scope =
                    lookup_scope(self.scopes.as_slice(), filter.input, relation.origin)?;
                let predicate = desugar_expression(
                    graph,
                    filter.predicate,
                    input_scope.qualifier,
                    self.case_sensitive,
                )?;
                let rewritten = graph.append_relation_detached(Relation {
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
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                let input_scope =
                    lookup_scope(self.scopes.as_slice(), project.input, relation.origin)?;
                let (items, output_names) = desugar_project_items(
                    graph,
                    project.items.as_slice(),
                    &input_scope,
                    self.case_sensitive,
                    relation.origin,
                )?;
                let rewritten = graph.append_relation_detached(Relation {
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

impl DesugarPlan {
    fn desugar(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = DesugarRelationRewriter {
            case_sensitive: graph.context().semantic.case_sensitive,
            scopes: vec![None; graph.relations().len()],
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn step_top_alias(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> PlanResult<Option<(ExpressionId, SymbolId, Option<Metadata>)>> {
    let expression = graph.require_expression(expression_id, Origin::none())?;
    match &expression.kind {
        ExpressionKind::Alias(alias) => Ok(Some((alias.expr, alias.name, alias.metadata.clone()))),
        _ => Ok(None),
    }
}

fn unwrap_top_alias(
    graph: &PlanGraph,
    start: ExpressionId,
) -> PlanResult<(ExpressionId, Option<SymbolId>, Option<Metadata>)> {
    let mut current = start;
    let mut alias: Option<SymbolId> = None;
    let mut metadata: Option<Metadata> = None;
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

fn derive_expression_name(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    position: usize,
) -> PlanResult<SymbolId> {
    if let Some(expression) = graph.expression(expression_id)
        && let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expression.kind
    {
        return Ok(unresolved.name);
    }
    graph.intern_generated_column_name(position)
}

struct DesugarExpressionRewriter {
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
}

impl ExpressionRewriter for DesugarExpressionRewriter {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => graph.append_expression(Expression::new(
                ExpressionKind::Literal(typed_value),
                origin,
            )),
            ExpressionKind::Column(column) => {
                let column = match column {
                    ColumnReference::Unresolved(mut unresolved) => {
                        if !unresolved.qualifier.is_empty() {
                            if !qualifier_matches(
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
                graph.append_expression(Expression::new(ExpressionKind::Column(column), origin))
            }
            ExpressionKind::Unary { op, expr: child } => {
                let child = lookup_mapped_expression(mapped, child, origin)?;
                graph.append_expression(Expression::new(
                    ExpressionKind::Unary { op, expr: child },
                    origin,
                ))
            }
            ExpressionKind::Binary { op, left, right } => {
                let left = lookup_mapped_expression(mapped, left, origin)?;
                let right = lookup_mapped_expression(mapped, right, origin)?;
                graph.append_expression(Expression::new(
                    ExpressionKind::Binary { op, left, right },
                    origin,
                ))
            }
            ExpressionKind::Cast(cast) => {
                let child = lookup_mapped_expression(mapped, cast.expr, origin)?;
                graph.append_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expr: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    origin,
                ))
            }
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                graph.append_expression(Expression::new(
                    ExpressionKind::FunctionCall(FunctionCall {
                        site: call.site,
                        function: call.function,
                        arguments,
                    }),
                    origin,
                ))
            }
            ExpressionKind::Alias(alias) => lookup_mapped_expression(mapped, alias.expr, origin),
            ExpressionKind::Between(between) => {
                let value = lookup_mapped_expression(mapped, between.expr, origin)?;
                let low = lookup_mapped_expression(mapped, between.low, origin)?;
                let high = lookup_mapped_expression(mapped, between.high, origin)?;
                let lower_bound = graph.append_expression(Expression::new(
                    ExpressionKind::Binary {
                        op: BinaryOperator::GtEq,
                        left: value,
                        right: low,
                    },
                    origin,
                ))?;
                let upper_bound = graph.append_expression(Expression::new(
                    ExpressionKind::Binary {
                        op: BinaryOperator::LtEq,
                        left: value,
                        right: high,
                    },
                    origin,
                ))?;
                let conjunction = graph.append_expression(Expression::new(
                    ExpressionKind::Binary {
                        op: BinaryOperator::And,
                        left: lower_bound,
                        right: upper_bound,
                    },
                    origin,
                ))?;
                if between.negated {
                    graph.append_expression(Expression::new(
                        ExpressionKind::Unary {
                            op: UnaryOperator::Not,
                            expr: conjunction,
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

fn desugar_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    scope_qualifier: Option<SymbolId>,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    let mut rewriter = DesugarExpressionRewriter {
        scope_qualifier,
        case_sensitive,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}
