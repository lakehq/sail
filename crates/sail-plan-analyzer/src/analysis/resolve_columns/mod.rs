// SPDX-License-Identifier: Apache-2.0

mod display;
mod expression;
mod relation;
mod scope;

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CommandId, DataType, DataTypeId, Expression, ExpressionId, ExpressionKind, ExpressionScope,
    ExpressionUseContext, Origin, PlanGraph, RelationId, RelationSchema,
};
use sail_plan_core::rewrite::{
    rewrite_relations, rewrite_relations_without_compact, set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::command::{
    CommandExpressionRewriter, is_unshadowed_default_keyword, reachable_commands_with_expressions,
    resolve_expression_scope_schema, rewrite_command_expressions,
};
use crate::analysis::resolve_columns::expression::resolve_sql_distinct_metadata_keys;
use crate::analysis::resolve_columns::scope::{
    OuterBindContext, bind_lambda_vars_in_graph, bind_outer_refs_in_expression_subqueries,
    graph_contains_subqueries, validate_lambda_param_names, verify_no_unresolved_columns,
};

/// Resolves all column references to visible `AttributeId` bindings and establishes
/// `RelationSchema` for every reachable relation.
#[rule(
    method = run,
    requires(Desugared),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct ResolveColumns;

impl ResolveColumns {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let case_sensitive = graph.context().semantic.case_sensitive;
        validate_lambda_param_names(&graph)?;
        bind_lambda_vars_in_graph(&mut graph, case_sensitive);
        let has_subqueries = graph_contains_subqueries(&graph);
        let relation_count = graph.relations().len();
        let placeholder_null_type = graph.add_data_type(DataType::Null)?;
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let float64_type = graph.add_data_type(DataType::Float64)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let command_ids = reachable_commands_with_expressions(&graph);
        let mut rewriter = ResolveColumnsRelationRewriter {
            case_sensitive,
            allow_deferred_outer: has_subqueries,
            mapped_relations: vec![None; relation_count],
            placeholder_null_type,
            int64_type,
            int32_type,
            float64_type,
            utf8_type,
        };
        let mut graph = if !command_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            resolve_columns_in_commands(
                &mut graph,
                &rewriter,
                mapped.as_slice(),
                command_ids.as_slice(),
            )?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            graph.compact()?
        } else {
            rewrite_relations(graph, &mut rewriter)?
        };
        if has_subqueries {
            verify_no_unresolved_columns(&graph)?;
        }
        resolve_sql_distinct_metadata_keys(&mut graph, int32_type)?;
        Ok(graph)
    }
}

pub(crate) struct ResolveColumnsRelationRewriter {
    pub(crate) case_sensitive: bool,
    pub(crate) allow_deferred_outer: bool,
    pub(crate) mapped_relations: Vec<Option<RelationId>>,
    pub(crate) placeholder_null_type: DataTypeId,
    pub(crate) int64_type: DataTypeId,
    pub(crate) int32_type: DataTypeId,
    pub(crate) float64_type: DataTypeId,
    pub(crate) utf8_type: DataTypeId,
}

fn resolve_columns_in_commands(
    graph: &mut PlanGraph,
    rewriter: &ResolveColumnsRelationRewriter,
    mapped: &[Option<RelationId>],
    command_ids: &[CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < command_ids.len() {
        let command_id = command_ids[i];
        let mut command_rewriter = ResolveColumnsCommandExprRewriter {
            relation_rewriter: rewriter,
            mapped,
        };
        rewrite_command_expressions(graph, command_id, &mut command_rewriter)?;
        i += 1;
    }
    Ok(())
}

struct ResolveColumnsCommandExprRewriter<'a> {
    relation_rewriter: &'a ResolveColumnsRelationRewriter,
    mapped: &'a [Option<RelationId>],
}

impl ResolveColumnsCommandExprRewriter<'_> {
    fn resolve_with_schema(
        &self,
        graph: &mut PlanGraph,
        expression: ExpressionId,
        active_schema: &RelationSchema,
        allow_default: bool,
    ) -> PlanResult<ExpressionId> {
        if allow_default
            && let Some(origin) = is_unshadowed_default_keyword(
                graph,
                expression,
                active_schema,
                self.relation_rewriter.case_sensitive,
            )
        {
            return graph
                .add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin));
        }
        let resolved = self.relation_rewriter.resolve_expression_with_options(
            graph,
            expression,
            active_schema,
            None,
            true,
            allow_default,
        )?;
        if self.relation_rewriter.allow_deferred_outer {
            let bind_context = OuterBindContext {
                outer_schema: active_schema,
                case_sensitive: self.relation_rewriter.case_sensitive,
                placeholder_null_type: self.relation_rewriter.placeholder_null_type,
            };
            bind_outer_refs_in_expression_subqueries(graph, resolved, bind_context)?;
        }
        Ok(resolved)
    }
}

impl CommandExpressionRewriter for ResolveColumnsCommandExprRewriter<'_> {
    fn rewrite_expression(
        &mut self,
        graph: &mut PlanGraph,
        command_id: CommandId,
        expression: ExpressionId,
        scope: &ExpressionScope,
        context: ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        let active_schema = resolve_expression_scope_schema(
            graph,
            command_id,
            Some(self.mapped),
            scope,
            Origin::none(),
        )?;
        self.resolve_with_schema(
            graph,
            expression,
            &active_schema,
            context.allow_default_keyword,
        )
    }
}
