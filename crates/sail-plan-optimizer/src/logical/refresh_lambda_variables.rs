// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    DataType, Deferred, Expression, ExpressionId, ExpressionKind, Field, Filter, LambdaExpression,
    LambdaId, LambdaParameter, PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_lambda, rebuild_analyzed_expression, remap_relation_children,
};

/// Refreshes `LambdaParameter` and `LambdaVariable` fields after expression simplification and
/// constant folding may have tightened the types or nullability of higher-order function arguments.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct RefreshLambdaVariables;

impl RefreshLambdaVariables {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = RefreshLambdaRelationRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for RefreshLambdaVariables {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct RefreshLambdaRelationRewriter {
    changed: bool,
}

impl RelationRewriter for RefreshLambdaRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Project(project) => {
                let input = require_mapped_relation(mapped, project.input, origin)?;
                let items = self.refresh_project_items(graph, project.items)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project { input, items }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let input = require_mapped_relation(mapped, filter.input, origin)?;
                let predicate = if expr_contains_lambda(graph, filter.predicate) {
                    let (rewritten, changed) = refresh_lambdas_in_expr(graph, filter.predicate)?;
                    if changed {
                        self.changed = true;
                    }
                    rewritten
                } else {
                    filter.predicate
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter { input, predicate }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl RefreshLambdaRelationRewriter {
    fn refresh_project_items(
        &mut self,
        graph: &mut PlanGraph,
        project_items: Vec<SelectItem>,
    ) -> PlanResult<Vec<SelectItem>> {
        let mut items = Vec::with_capacity(project_items.len());
        for item in project_items {
            match item {
                SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                } => {
                    let expression = if expr_contains_lambda(graph, expression) {
                        let (rewritten, changed) = refresh_lambdas_in_expr(graph, expression)?;
                        if changed {
                            self.changed = true;
                        }
                        rewritten
                    } else {
                        expression
                    };
                    items.push(SelectItem::Expression {
                        expression,
                        alias,
                        metadata,
                    });
                }
                other => items.push(other),
            }
        }
        Ok(items)
    }
}

struct RefreshLambdaExprRewriter {
    changed: bool,
}

fn remap_call_argument_ids(
    graph: &PlanGraph,
    arguments: &[sail_plan_core::graph::CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<(Vec<ExpressionId>, bool)> {
    let mut has_lambda_arg = false;
    let mut arg_ids = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let mapped_arg = require_mapped_expression(mapped, arguments[i].expression, origin)?;
        if let Some(expr) = graph.expression(mapped_arg)
            && matches!(expr.kind, ExpressionKind::Lambda(_))
        {
            has_lambda_arg = true;
        }
        arg_ids.push(mapped_arg);
        i += 1;
    }
    Ok((arg_ids, has_lambda_arg))
}

fn try_refresh_lambda_arg(
    graph: &mut PlanGraph,
    mapped_arg: ExpressionId,
    elem: &Field,
) -> PlanResult<Option<ExpressionId>> {
    let Some(lambda_expr) = graph.expression(mapped_arg).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::Lambda(mut lambda) = lambda_expr.kind else {
        return Ok(None);
    };
    if lambda.parameters.is_empty() {
        return Ok(None);
    }
    let Deferred::Ready(ref p0_field) = lambda.parameters[0].field else {
        return Ok(None);
    };
    if p0_field.data_type != elem.data_type || p0_field.nullable == elem.nullable {
        return Ok(None);
    }
    let updated_field = Field {
        name: p0_field.name,
        data_type: elem.data_type,
        nullable: elem.nullable,
        metadata: p0_field.metadata.clone(),
    };
    let param_id = lambda.parameters[0].id;
    lambda.parameters[0] = LambdaParameter {
        name: lambda.parameters[0].name.clone(),
        id: param_id,
        field: Deferred::Ready(updated_field.clone()),
    };
    let updated_body = update_lambda_var_field(graph, lambda.body, param_id, &updated_field)?;
    let new_lambda = graph.add_expression(Expression {
        kind: ExpressionKind::Lambda(LambdaExpression {
            parameters: lambda.parameters,
            body: updated_body,
        }),
        field: lambda_expr.field,
        properties: lambda_expr.properties,
        origin: lambda_expr.origin,
    })?;
    Ok(Some(new_lambda))
}

fn apply_lambda_arg_refreshes(
    graph: &mut PlanGraph,
    arguments: &mut [sail_plan_core::graph::CallArgument],
    arg_ids: &[ExpressionId],
    elem_field: Option<&Field>,
) -> PlanResult<bool> {
    let mut any_param_updated = false;
    let mut i = 0usize;
    while i < arguments.len() {
        let mapped_arg = arg_ids[i];
        let updated = match elem_field {
            Some(elem) => try_refresh_lambda_arg(graph, mapped_arg, elem)?,
            None => None,
        };
        if let Some(new_lambda) = updated {
            arguments[i].expression = new_lambda;
            any_param_updated = true;
        } else {
            arguments[i].expression = mapped_arg;
        }
        i += 1;
    }
    Ok(any_param_updated)
}

impl RefreshLambdaExprRewriter {
    fn rewrite_function_call(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        mut call: sail_plan_core::graph::FunctionCall,
        field: Deferred<Field>,
        properties: Deferred<sail_plan_core::graph::ExpressionProperties>,
        origin: sail_plan_core::graph::Origin,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let (arg_ids, has_lambda_arg) =
            remap_call_argument_ids(graph, call.arguments.as_slice(), mapped, origin)?;
        if !has_lambda_arg || arg_ids.is_empty() {
            return rebuild_analyzed_expression(
                graph,
                Expression {
                    kind: ExpressionKind::FunctionCall(call),
                    field,
                    properties,
                    origin,
                },
                mapped,
            );
        }

        let elem_field = first_list_element_field(graph, arg_ids[0]);
        let any_param_updated = apply_lambda_arg_refreshes(
            graph,
            call.arguments.as_mut_slice(),
            arg_ids.as_slice(),
            elem_field.as_ref(),
        )?;
        if !any_param_updated {
            return Ok(id);
        }
        self.changed = true;
        graph.add_expression(Expression {
            kind: ExpressionKind::FunctionCall(call),
            field,
            properties,
            origin,
        })
    }
}

impl ExpressionRewriter for RefreshLambdaExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(call) => self.rewrite_function_call(
                graph,
                id,
                call,
                expression.field,
                expression.properties,
                origin,
                mapped,
            ),
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn first_list_element_field(graph: &PlanGraph, expr_id: ExpressionId) -> Option<Field> {
    let field = graph.expression_field(expr_id)?;
    let dt = graph.data_type(field.data_type)?;
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.clone()),
        _ => None,
    }
}

struct LambdaVarFieldUpdater<'a> {
    target_id: LambdaId,
    new_field: &'a Field,
}

impl ExpressionRewriter for LambdaVarFieldUpdater<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::LambdaVariable {
                name,
                id: Some(lid),
            } if lid == self.target_id => graph.add_expression(Expression {
                kind: ExpressionKind::LambdaVariable {
                    name,
                    id: Some(lid),
                },
                field: Deferred::Ready(self.new_field.clone()),
                properties: expression.properties,
                origin,
            }),
            ExpressionKind::LambdaVariable { .. } => Ok(id),
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn update_lambda_var_field(
    graph: &mut PlanGraph,
    body: ExpressionId,
    target_id: LambdaId,
    new_field: &Field,
) -> PlanResult<ExpressionId> {
    let mut updater = LambdaVarFieldUpdater {
        target_id,
        new_field,
    };
    rewrite_expression(graph, body, false, &mut updater)
}

fn refresh_lambdas_in_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
) -> PlanResult<(ExpressionId, bool)> {
    let mut rewriter = RefreshLambdaExprRewriter { changed: false };
    let out = rewrite_expression(graph, root, false, &mut rewriter)?;
    Ok((out, rewriter.changed))
}
