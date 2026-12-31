// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ColumnReference, CommandId, CommandKind, Expression, ExpressionId, ExpressionKind,
    ExpressionScope, ExpressionUseContext, Origin, PlanGraph, RelationId, RelationKind,
    SchemaBinding, ScopeInput, SymbolId, SymbolTable, WriteCommand,
};
use sail_plan_core::rewrite::{ExpressionRewriter, rewrite_expression};

use crate::analysis::command::{CommandExpressionRewriter, rewrite_command_expressions};
use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, require_scope};
use crate::analysis::helpers::rebuild_expression_preserving_bound_fn;

struct DesugarCommandExprRewriter<'a> {
    relation_rewriter: &'a DesugarPlanRelationRewriter,
}

impl DesugarCommandExprRewriter<'_> {
    fn rewrite_for_scope(
        &self,
        graph: &mut PlanGraph,
        command_id: CommandId,
        expr: ExpressionId,
        scope: &ExpressionScope,
    ) -> PlanResult<ExpressionId> {
        let scopes = self.relation_rewriter.scopes.as_slice();
        if scope.inputs.is_empty() {
            let empty_scope = ScopeInfo::empty();
            return self
                .relation_rewriter
                .desugar_expression(graph, expr, &empty_scope);
        }
        if scope.inputs.len() == 1 {
            let single = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[0])?;
            return self
                .relation_rewriter
                .desugar_expression(graph, expr, &single);
        }
        let first = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[0])?;
        let second = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[1])?;
        let effective_expr = if scope.inputs.len() == 2 {
            disambiguate_spark_connect_merge_columns_functional(
                graph,
                expr,
                &first,
                &second,
                self.relation_rewriter.case_sensitive,
            )?
        } else {
            expr
        };
        let combined = append_remaining_scopes(
            graph,
            scopes,
            command_id,
            scope.inputs.as_slice(),
            combine_scopes(&first, &second),
        )?;
        self.relation_rewriter
            .desugar_expression(graph, effective_expr, &combined)
    }
}

impl CommandExpressionRewriter for DesugarCommandExprRewriter<'_> {
    fn rewrite_expression(
        &mut self,
        graph: &mut PlanGraph,
        command_id: CommandId,
        expr: ExpressionId,
        scope: &ExpressionScope,
        _context: ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        self.rewrite_for_scope(graph, command_id, expr, scope)
    }
}

struct MergeUnqualifiedDisambiguator<'a> {
    target_scope: &'a ScopeInfo,
    source_scope: &'a ScopeInfo,
    target_len: u32,
    case_sensitive: bool,
}

impl ExpressionRewriter for MergeUnqualifiedDisambiguator<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let saved_field = expression.field;
        let saved_props = expression.properties;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(mut unresolved))
                if unresolved.qualifier.is_empty()
                    && unresolved.plan_id.is_none()
                    && !unresolved.is_metadata_column
                    && unresolved.resolved_index.is_none() =>
            {
                let slot_opt = if let Some(target_idx) = find_unique_column_index_in_scope(
                    graph.symbols(),
                    self.target_scope,
                    unresolved.name,
                    self.case_sensitive,
                ) {
                    Some(target_idx as usize)
                } else if !scope_contains_visible_column(
                    graph.symbols(),
                    self.target_scope,
                    unresolved.name,
                    self.case_sensitive,
                ) {
                    find_unique_column_index_in_scope(
                        graph.symbols(),
                        self.source_scope,
                        unresolved.name,
                        self.case_sensitive,
                    )
                    .map(|source_idx| (self.target_len + source_idx) as usize)
                } else {
                    None
                };
                if let Some(slot_idx) = slot_opt {
                    unresolved.resolved_index = Some(slot_idx);
                    return graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                        origin,
                    ));
                }
                Ok(id)
            }
            ExpressionKind::Lambda(_) => Ok(id),
            other => rebuild_expression_preserving_bound_fn(
                graph,
                other,
                saved_field,
                saved_props,
                mapped,
                origin,
            ),
        }
    }
}

pub(crate) fn desugar_commands(
    graph: &mut PlanGraph,
    rewriter: &DesugarPlanRelationRewriter,
    command_ids: &[CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < command_ids.len() {
        let command_id = command_ids[i];
        let mut command_rewriter = DesugarCommandExprRewriter {
            relation_rewriter: rewriter,
        };
        rewrite_command_expressions(graph, command_id, &mut command_rewriter)?;
        i += 1;
    }
    Ok(())
}

pub(crate) fn collect_deferred_command_wrapper_relations(graph: &PlanGraph) -> Vec<bool> {
    let relation_count = graph.relations().len();
    let mut keep = vec![false; relation_count];
    let command_count = graph.commands().len();
    let mut c = 0usize;
    while c < command_count {
        if let Some(command) = graph.command(CommandId(c as u32))
            && command.defer_command_expressions
        {
            let mut inputs = Vec::new();
            command.push_input_relations(&mut inputs);
            let mut j = 0usize;
            while j < inputs.len() {
                mark_wrapper_chain(graph, inputs[j], &mut keep);
                j += 1;
            }
        }
        c += 1;
    }
    keep
}

fn wrapper_child_relation(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let relation = graph.relation(id)?;
    match &relation.kind {
        RelationKind::SubqueryAlias(subquery_alias) => Some(subquery_alias.input),
        RelationKind::PlanIdScope(plan_scope) => Some(plan_scope.input),
        RelationKind::Hint(hint) => Some(hint.input),
        _ => None,
    }
}

fn mark_wrapper_chain(graph: &PlanGraph, start: RelationId, keep: &mut [bool]) {
    let mut current = start;
    let mut steps = 0usize;
    let limit = keep.len();
    while steps < limit {
        let idx = current.0 as usize;
        if idx >= keep.len() {
            break;
        }
        match wrapper_child_relation(graph, current) {
            Some(child) => {
                keep[idx] = true;
                current = child;
                steps += 1;
            }
            None => break,
        }
    }
}

fn resolve_scope_input_info(
    graph: &PlanGraph,
    scopes: &[Option<ScopeInfo>],
    command_id: CommandId,
    input: ScopeInput,
) -> PlanResult<ScopeInfo> {
    match input {
        ScopeInput::Relation(relation_id) => {
            Ok(require_scope(scopes, relation_id, Origin::none())?.clone())
        }
        ScopeInput::Schema { index, alias } => {
            if let Some(binding) = graph.command_schema_binding(command_id, index) {
                let mut info = scope_info_from_schema_binding(binding, alias);
                if let Some(target_relation) =
                    merge_evolved_target_relation(graph, command_id, index)
                {
                    let target_scope = require_scope(scopes, target_relation, Origin::none())?;
                    inherit_scope_qualifier_and_plan_ids(&mut info, &target_scope);
                }
                Ok(info)
            } else {
                Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                })
            }
        }
    }
}

fn scope_info_from_schema_binding(
    binding: &SchemaBinding,
    alias_override: Option<SymbolId>,
) -> ScopeInfo {
    let qualifier = match alias_override.or(binding.qualifier) {
        Some(q) => vec![q],
        None => Vec::new(),
    };
    let plan_ids = match binding.plan_id {
        Some(pid) => vec![pid],
        None => Vec::new(),
    };
    let mut columns = Vec::with_capacity(binding.schema.attributes.len());
    let mut i = 0usize;
    while i < binding.schema.attributes.len() {
        let attribute = &binding.schema.attributes[i];
        columns.push(ScopedColumn {
            name: attribute.field.name,
            qualifier: qualifier.clone(),
            plan_ids: plan_ids.clone(),
            data_type: Some(attribute.field.data_type),
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        });
        i += 1;
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn inherit_scope_qualifier_and_plan_ids(info: &mut ScopeInfo, source: &ScopeInfo) {
    if source.columns.is_empty() {
        return;
    }
    let qualifier = source.columns[0].qualifier.clone();
    let plan_ids = source.columns[0].plan_ids.clone();
    let mut i = 0usize;
    while i < info.columns.len() {
        info.columns[i].qualifier = qualifier.clone();
        info.columns[i].plan_ids = plan_ids.clone();
        i += 1;
    }
}

fn merge_evolved_target_relation(
    graph: &PlanGraph,
    command_id: CommandId,
    index: u32,
) -> Option<RelationId> {
    let command = graph.command(command_id)?;
    match &command.kind {
        CommandKind::Write(WriteCommand::Merge(merge)) => match merge.target_schema_binding {
            Some(bound) if bound == index => Some(merge.target.relation),
            _ => None,
        },
        _ => None,
    }
}

fn append_remaining_scopes(
    graph: &PlanGraph,
    scopes: &[Option<ScopeInfo>],
    command_id: CommandId,
    inputs: &[ScopeInput],
    mut combined: ScopeInfo,
) -> PlanResult<ScopeInfo> {
    let mut i = 2usize;
    while i < inputs.len() {
        let next = resolve_scope_input_info(graph, scopes, command_id, inputs[i])?;
        combined = combine_scopes(&combined, &next);
        i += 1;
    }
    Ok(combined)
}

fn combine_scopes(target: &ScopeInfo, source: &ScopeInfo) -> ScopeInfo {
    let mut columns = Vec::with_capacity(target.columns.len() + source.columns.len());
    for column in &target.columns {
        columns.push(column.clone());
    }
    for column in &source.columns {
        columns.push(column.clone());
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn disambiguate_spark_connect_merge_columns_functional(
    graph: &mut PlanGraph,
    root: ExpressionId,
    target_scope: &ScopeInfo,
    source_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    if scope_has_any_plan_ids(target_scope) || !scope_has_any_plan_ids(source_scope) {
        return Ok(root);
    }
    let target_len = target_scope.columns.len() as u32;
    let mut rewriter = MergeUnqualifiedDisambiguator {
        target_scope,
        source_scope,
        target_len,
        case_sensitive,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}

fn scope_has_any_plan_ids(scope: &ScopeInfo) -> bool {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].plan_ids.is_empty() {
            return true;
        }
        i += 1;
    }
    false
}

fn find_unique_column_index_in_scope(
    symbols: &SymbolTable,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<u32> {
    let mut found = None;
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].hidden_metadata
            && !scope.columns[i].hidden_using_key
            && symbols.matches(scope.columns[i].name, name, case_sensitive)
        {
            if found.is_some() {
                return None;
            }
            found = Some(i as u32);
        }
        i += 1;
    }
    found
}

fn scope_contains_visible_column(
    symbols: &SymbolTable,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].hidden_metadata
            && !scope.columns[i].hidden_using_key
            && symbols.matches(scope.columns[i].name, name, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}
