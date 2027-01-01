// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ColumnReference, DataType, DataTypeId, Expression, ExpressionId, ExpressionKind, Field, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem, SymbolId, SymbolTable,
    UnresolvedColumn,
};
use sail_plan_core::rewrite::{
    ExpressionVisitor, WalkControl, require_mapped_relation, walk_expressions_unique,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{
    extract_utf8_literal_symbol, make_indexed_unresolved_col, push_usize_decimal,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, count_matching_columns_in_scope, find_first_matching_column_in_scope,
    unresolved_col_resolves_in_scope,
};

#[derive(Clone, Copy)]
pub(crate) struct RecoveryRequest<'a> {
    pub(crate) input_pre: RelationId,
    pub(crate) mapped_input: RelationId,
    pub(crate) input_scope: &'a ScopeInfo,
    pub(crate) raw_expressions: &'a [ExpressionId],
    pub(crate) mapped: &'a [Option<RelationId>],
    pub(crate) allow_shadowed_extract_recovery: bool,
    pub(crate) resolve_independently: bool,
    pub(crate) origin: Origin,
}

pub(crate) enum StructFieldMatch {
    Unknown,
    Missing,
    Unique,
    Ambiguous,
}

enum StructFieldStep {
    Next(DataTypeId),
    Done(StructFieldMatch),
}

enum AncestorLookup {
    NotFound,
    Found(usize, ScopedColumn),
    Failed,
}

struct RecoveredColumn {
    depth: usize,
    source_index: usize,
    column: ScopedColumn,
}

struct CollectExtractFieldPathsVisitor {
    out: Vec<(UnresolvedColumn, Vec<SymbolId>)>,
}

impl ExpressionVisitor for CollectExtractFieldPathsVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        match &expr.kind {
            ExpressionKind::ExtractValue { .. } => {
                if let Some((unresolved, path)) = unwrap_extract_path_chain(graph, id) {
                    self.out.push((unresolved, path));
                    Ok(WalkControl::SkipChildren)
                } else {
                    Ok(WalkControl::Continue)
                }
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(WalkControl::SkipChildren)
            }
            _ => Ok(WalkControl::Continue),
        }
    }
}

struct CollectExtractFieldRefsVisitor {
    out: Vec<(UnresolvedColumn, SymbolId)>,
}

impl ExpressionVisitor for CollectExtractFieldRefsVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        match &expr.kind {
            ExpressionKind::ExtractValue { child, extraction } => {
                if let Some(field_symbol) = extract_utf8_literal_symbol(graph, *extraction)
                    && let Some(child_expr) = graph.expression(*child)
                    && let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) =
                        &child_expr.kind
                {
                    self.out.push((unresolved.clone(), field_symbol));
                }
                Ok(WalkControl::Continue)
            }
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                if let Some(pair) = extract_qualified_root_and_field(unresolved) {
                    self.out.push(pair);
                }
                Ok(WalkControl::SkipChildren)
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(WalkControl::SkipChildren)
            }
            _ => Ok(WalkControl::Continue),
        }
    }
}

struct CollectRawUnresolvedColumnsVisitor {
    out: Vec<UnresolvedColumn>,
}

impl ExpressionVisitor for CollectRawUnresolvedColumnsVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                self.out.push(unresolved.clone());
                Ok(WalkControl::SkipChildren)
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(WalkControl::SkipChildren)
            }
            _ => Ok(WalkControl::Continue),
        }
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn recover_missing_inputs(
        &self,
        graph: &mut PlanGraph,
        request: RecoveryRequest<'_>,
    ) -> PlanResult<(RelationId, ScopeInfo, bool)> {
        if request.input_scope.transparent_parent.is_none() {
            return Ok((request.mapped_input, request.input_scope.clone(), false));
        }
        // Build the chain of transparent pre-desugar relations starting at `input_pre`.
        let mut chain_pre = Vec::new();
        let mut current = Some(request.input_pre);
        let mut visited = vec![false; self.scopes.len()];
        while let Some(relation_id) = current {
            let idx = relation_id.0 as usize;
            if idx < visited.len() {
                if visited[idx] {
                    break;
                }
                visited[idx] = true;
            }
            chain_pre.push(relation_id);
            if idx < self.scopes.len()
                && let Some(ref scope) = self.scopes[idx]
            {
                current = scope.transparent_parent;
            } else {
                current = None;
            }
        }
        if chain_pre.len() <= 1 {
            return Ok((request.mapped_input, request.input_scope.clone(), false));
        }
        let all_raw_columns = collect_raw_unresolved_columns(graph, request.raw_expressions);
        let all_extract_paths = collect_extract_field_paths(graph, request.raw_expressions);
        let all_dynamic_extracts = collect_dynamic_extract_targets(graph, request.raw_expressions);
        let mut extract_paths = Vec::new();
        for (unresolved, path) in all_extract_paths {
            if unresolved.resolved_index.is_none()
                && !unresolved_col_resolves_in_scope(
                    graph,
                    request.input_scope,
                    &unresolved,
                    self.case_sensitive,
                )
                && !is_zero_arg_literal_function_col(graph, &unresolved)
            {
                extract_paths.push((unresolved, path));
            }
        }
        let mut dynamic_extracts = Vec::new();
        for (unresolved, path) in all_dynamic_extracts {
            if unresolved.resolved_index.is_none()
                && !unresolved_col_resolves_in_scope(
                    graph,
                    request.input_scope,
                    &unresolved,
                    self.case_sensitive,
                )
                && !is_zero_arg_literal_function_col(graph, &unresolved)
            {
                dynamic_extracts.push((unresolved, path));
            }
        }
        let mut raw_columns = Vec::new();
        for unresolved in all_raw_columns {
            if unresolved.resolved_index.is_none()
                && !unresolved_col_resolves_in_scope(
                    graph,
                    request.input_scope,
                    &unresolved,
                    self.case_sensitive,
                )
                && !is_zero_arg_literal_function_col(graph, &unresolved)
                && !has_extract_path_for_column(
                    graph,
                    extract_paths.as_slice(),
                    &unresolved,
                    self.case_sensitive,
                )
                && !has_extract_path_for_column(
                    graph,
                    dynamic_extracts.as_slice(),
                    &unresolved,
                    self.case_sensitive,
                )
            {
                raw_columns.push(unresolved);
            }
        }
        let mut resolved_dyn = vec![false; dynamic_extracts.len()];
        let mut resolved_extract = vec![false; extract_paths.len()];
        let mut resolved_raw = vec![false; raw_columns.len()];
        let mut recoveries = Vec::new();
        let mut d = 1usize;
        while d < chain_pre.len() {
            let idx = chain_pre[d].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref sc) = self.scopes[idx]
            {
                let mut level_failed = false;
                let mut level_recs: Vec<(usize, ScopedColumn)> = Vec::new();
                let mut level_dyn_done: Vec<usize> = Vec::new();
                let mut level_ext_done: Vec<usize> = Vec::new();
                let mut level_raw_done: Vec<usize> = Vec::new();

                let mut i = 0usize;
                while i < dynamic_extracts.len() && !level_failed {
                    if !resolved_dyn[i] {
                        let (ref u, ref path) = dynamic_extracts[i];
                        match lookup_dynamic_extract_in_scope(
                            graph,
                            sc,
                            u,
                            path.as_slice(),
                            self.case_sensitive,
                        ) {
                            AncestorLookup::NotFound => {}
                            AncestorLookup::Found(column_idx, column) => {
                                level_recs.push((column_idx, column));
                                level_dyn_done.push(i);
                            }
                            AncestorLookup::Failed => {
                                if !request.resolve_independently {
                                    level_failed = true;
                                }
                            }
                        }
                    }
                    i += 1;
                }

                let mut i = 0usize;
                while i < extract_paths.len() && !level_failed {
                    if !resolved_extract[i] {
                        let (ref u, ref path) = extract_paths[i];
                        match lookup_extract_path_in_scope(
                            graph,
                            sc,
                            u,
                            path.as_slice(),
                            self.case_sensitive,
                        ) {
                            AncestorLookup::NotFound => {}
                            AncestorLookup::Found(column_idx, column) => {
                                level_recs.push((column_idx, column));
                                level_ext_done.push(i);
                            }
                            AncestorLookup::Failed => {
                                if !request.resolve_independently {
                                    level_failed = true;
                                }
                            }
                        }
                    }
                    i += 1;
                }

                let mut i = 0usize;
                while i < raw_columns.len() && !level_failed {
                    if !resolved_raw[i] {
                        match lookup_raw_col_in_scope(
                            graph,
                            sc,
                            &raw_columns[i],
                            self.case_sensitive,
                        ) {
                            AncestorLookup::NotFound => {}
                            AncestorLookup::Found(column_idx, column) => {
                                level_recs.push((column_idx, column));
                                level_raw_done.push(i);
                            }
                            AncestorLookup::Failed => {
                                if !request.resolve_independently {
                                    level_failed = true;
                                }
                            }
                        }
                    }
                    i += 1;
                }

                if !level_failed {
                    for (column_idx, mut column) in level_recs {
                        if !has_recovery(&recoveries, d, column_idx) {
                            column.recovery_depth = d;
                            recoveries.push(RecoveredColumn {
                                depth: d,
                                source_index: column_idx,
                                column,
                            });
                        }
                    }
                    for done_i in level_dyn_done {
                        resolved_dyn[done_i] = true;
                    }
                    for done_i in level_ext_done {
                        resolved_extract[done_i] = true;
                    }
                    for done_i in level_raw_done {
                        resolved_raw[done_i] = true;
                    }
                }
            }
            d += 1;
        }
        if request.allow_shadowed_extract_recovery {
            let extract_refs = collect_extract_field_refs(graph, request.raw_expressions);
            let before = recoveries.len();
            self.collect_shadowed_extract_recoveries(
                graph,
                request.input_scope,
                chain_pre.as_slice(),
                extract_refs.as_slice(),
                &mut recoveries,
            );
            if recoveries.len() > before {
                self.collect_shadowed_extract_key_recoveries(
                    graph,
                    request.input_scope,
                    request.raw_expressions,
                    chain_pre.as_slice(),
                    &mut recoveries,
                );
            }
        }
        if recoveries.is_empty() {
            return Ok((request.mapped_input, request.input_scope.clone(), false));
        }
        let mut max_depth = 0usize;
        for recovery in &recoveries {
            if recovery.depth > max_depth {
                max_depth = recovery.depth;
            }
        }
        // Collect post-desugar mapped relation IDs along the chain.
        let chain_mapped = collect_mapped_chain(
            request.mapped,
            chain_pre.as_slice(),
            max_depth,
            request.origin,
        )?;
        let Some(rebuilt) = rebuild_transparent_chain_with_recoveries(
            graph,
            chain_mapped.as_slice(),
            recoveries.as_slice(),
            request.origin,
        )?
        else {
            return Ok((request.mapped_input, request.input_scope.clone(), false));
        };
        let mut extended_scope = request.input_scope.clone();
        for recovery in &recoveries {
            extended_scope.columns.push(recovery.column.clone());
        }
        Ok((rebuilt, extended_scope, true))
    }

    fn collect_shadowed_extract_recoveries(
        &self,
        graph: &PlanGraph,
        input_scope: &ScopeInfo,
        chain_pre: &[RelationId],
        extract_refs: &[(UnresolvedColumn, SymbolId)],
        recoveries: &mut Vec<RecoveredColumn>,
    ) {
        for (unresolved, field_symbol) in extract_refs {
            if unresolved.resolved_index.is_some() {
                continue;
            }
            let match_count = count_matching_columns_in_scope(
                graph,
                input_scope,
                unresolved,
                self.case_sensitive,
            );
            let needs_recovery = if match_count > 1 {
                true
            } else if match_count == 1 {
                match find_first_matching_column_in_scope(
                    graph,
                    input_scope,
                    unresolved,
                    self.case_sensitive,
                ) {
                    Some(column_idx) => matches!(
                        match_struct_field(
                            graph,
                            input_scope.columns[column_idx].data_type,
                            *field_symbol,
                            self.case_sensitive,
                        ),
                        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
                    ),
                    None => false,
                }
            } else {
                false
            };
            if needs_recovery
                && let Some((depth, ancestor_idx, column)) = self.find_extract_column_in_ancestors(
                    graph,
                    chain_pre,
                    unresolved,
                    *field_symbol,
                )
                && !has_recovery(recoveries.as_slice(), depth, ancestor_idx)
            {
                recoveries.push(RecoveredColumn {
                    depth,
                    source_index: ancestor_idx,
                    column,
                });
            }
        }
    }

    fn maybe_push_ancestor_recovery(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        unresolved: &UnresolvedColumn,
        recoveries: &mut Vec<RecoveredColumn>,
    ) {
        if unresolved.resolved_index.is_some()
            || is_zero_arg_literal_function_col(graph, unresolved)
        {
            return;
        }
        let Some((depth, column_idx, column)) =
            self.find_column_in_ancestors(graph, chain_pre, unresolved)
        else {
            return;
        };
        if !has_recovery(recoveries.as_slice(), depth, column_idx) {
            recoveries.push(RecoveredColumn {
                depth,
                source_index: column_idx,
                column,
            });
        }
    }

    fn collect_shadowed_extract_key_cols_for_expr(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        root_expr: ExpressionId,
        recoveries: &mut Vec<RecoveredColumn>,
    ) {
        let key_cols = collect_raw_unresolved_columns(graph, &[root_expr]);
        let mut col_i = 0usize;
        while col_i < key_cols.len() {
            self.maybe_push_ancestor_recovery(graph, chain_pre, &key_cols[col_i], recoveries);
            col_i += 1;
        }
    }

    fn collect_shadowed_extract_key_recoveries(
        &self,
        graph: &PlanGraph,
        input_scope: &ScopeInfo,
        raw_exprs: &[ExpressionId],
        chain_pre: &[RelationId],
        recoveries: &mut Vec<RecoveredColumn>,
    ) {
        let mut expr_i = 0usize;
        while expr_i < raw_exprs.len() {
            let root_expr = raw_exprs[expr_i];
            if sort_key_has_shadowed_extract(graph, input_scope, root_expr, self.case_sensitive) {
                self.collect_shadowed_extract_key_cols_for_expr(
                    graph, chain_pre, root_expr, recoveries,
                );
            }
            expr_i += 1;
        }
    }

    fn find_extract_column_in_ancestors(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        unresolved: &UnresolvedColumn,
        field_symbol: SymbolId,
    ) -> Option<(usize, usize, ScopedColumn)> {
        let mut found = None;
        let mut depth = 1usize;
        while depth < chain_pre.len() && found.is_none() {
            let idx = chain_pre[depth].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref scope) = self.scopes[idx]
                && count_matching_columns_in_scope(graph, scope, unresolved, self.case_sensitive)
                    == 1
                && let Some(column_idx) = find_first_matching_column_in_scope(
                    graph,
                    scope,
                    unresolved,
                    self.case_sensitive,
                )
                && matches!(
                    match_struct_field(
                        graph,
                        scope.columns[column_idx].data_type,
                        field_symbol,
                        self.case_sensitive,
                    ),
                    StructFieldMatch::Unique
                )
            {
                found = Some((depth, column_idx, scope.columns[column_idx].clone()));
            }
            depth += 1;
        }
        found
    }

    fn find_column_in_ancestors(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        unresolved: &UnresolvedColumn,
    ) -> Option<(usize, usize, ScopedColumn)> {
        let mut found = None;
        let mut depth = 1usize;
        while depth < chain_pre.len() && found.is_none() {
            let idx = chain_pre[depth].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref scope) = self.scopes[idx]
            {
                found = find_column_or_struct_root_in_scope(
                    graph,
                    scope,
                    unresolved,
                    depth,
                    self.case_sensitive,
                );
            }
            depth += 1;
        }
        found
    }
}

fn resolve_struct_container_type_id(
    data_type_id: DataTypeId,
    resolved_data_type: &DataType,
) -> Option<DataTypeId> {
    match resolved_data_type {
        DataType::Struct { .. } => Some(data_type_id),
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.data_type),
        _ => None,
    }
}

pub(crate) fn match_struct_field(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
    field_symbol: SymbolId,
    case_sensitive: bool,
) -> StructFieldMatch {
    let Some(data_type_id) = data_type else {
        return StructFieldMatch::Unknown;
    };
    let Some(resolved_data_type) = graph.data_type(data_type_id) else {
        return StructFieldMatch::Unknown;
    };
    let Some(struct_data_type) = resolve_struct_container_type_id(data_type_id, resolved_data_type)
    else {
        return StructFieldMatch::Missing;
    };
    let Some(DataType::Struct { fields }) = graph.data_type(struct_data_type) else {
        return StructFieldMatch::Missing;
    };
    let count = count_matching_struct_fields(
        graph.symbols(),
        fields.as_slice(),
        field_symbol,
        case_sensitive,
    );
    if count == 0 {
        StructFieldMatch::Missing
    } else if count == 1 {
        StructFieldMatch::Unique
    } else {
        StructFieldMatch::Ambiguous
    }
}

pub(crate) fn find_recovered_extract_column(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    recovered_start: usize,
    column_name: SymbolId,
    field_symbol: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found = None;
    let mut i = recovered_start;
    while i < scope.columns.len() && found.is_none() {
        let column = &scope.columns[i];
        if graph
            .symbols()
            .matches(column.name, column_name, case_sensitive)
            && matches!(
                match_struct_field(graph, column.data_type, field_symbol, case_sensitive),
                StructFieldMatch::Unique
            )
        {
            found = Some(i);
        }
        i += 1;
    }
    found
}

pub(crate) fn desugar_extract_value_with_recovered(
    graph: &mut PlanGraph,
    mapped_child: ExpressionId,
    mapped_extraction: ExpressionId,
    scope: &ScopeInfo,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut final_child = mapped_child;
    if let Some(recovered_offset) = recovered_start
        && let Some(field_symbol) = extract_utf8_literal_symbol(graph, mapped_extraction)
        && let Some(child_expr) = graph.expression(mapped_child)
        && let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &child_expr.kind
    {
        let needs_recovered = match unresolved.resolved_index {
            Some(idx) => {
                if idx < recovered_offset && idx < scope.columns.len() {
                    matches!(
                        match_struct_field(
                            graph,
                            scope.columns[idx].data_type,
                            field_symbol,
                            case_sensitive,
                        ),
                        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
                    )
                } else {
                    false
                }
            }
            None => true,
        };
        if needs_recovered
            && let Some(recovered_idx) = find_recovered_extract_column(
                graph,
                scope,
                recovered_offset,
                unresolved.name,
                field_symbol,
                case_sensitive,
            )
        {
            let recovered_name = scope.columns[recovered_idx].name;
            final_child =
                make_indexed_unresolved_col(graph, recovered_name, recovered_idx, origin)?;
        }
    }
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child: final_child,
            extraction: mapped_extraction,
        },
        origin,
    ))
}

fn count_matching_struct_fields(
    symbols: &SymbolTable,
    fields: &[Field],
    field_symbol: SymbolId,
    case_sensitive: bool,
) -> usize {
    let mut count = 0usize;
    for field in fields {
        if symbols.matches(field.name, field_symbol, case_sensitive) {
            count += 1;
        }
    }
    count
}

fn find_matching_struct_field_type(
    symbols: &SymbolTable,
    fields: &[Field],
    field_symbol: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let mut next_data_type = None;
    for field in fields {
        if symbols.matches(field.name, field_symbol, case_sensitive) {
            next_data_type = Some(field.data_type);
        }
    }
    next_data_type
}

fn step_struct_field_path(
    graph: &PlanGraph,
    current_data_type: Option<DataTypeId>,
    field_symbol: SymbolId,
    case_sensitive: bool,
) -> StructFieldStep {
    let Some(data_type_id) = current_data_type else {
        return StructFieldStep::Done(StructFieldMatch::Unknown);
    };
    let Some(data_type) = graph.data_type(data_type_id) else {
        return StructFieldStep::Done(StructFieldMatch::Unknown);
    };
    let struct_data_type = if data_type.as_struct_fields().is_some() {
        data_type_id
    } else if let Some(item) = data_type.as_list_item() {
        item.data_type
    } else if let Some(item) = data_type.as_large_list_item() {
        item.data_type
    } else if let Some((item, _)) = data_type.as_fixed_size_list() {
        item.data_type
    } else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let Some(resolved_struct) = graph.data_type(struct_data_type) else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let Some(fields) = resolved_struct.as_struct_fields() else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let count = count_matching_struct_fields(graph.symbols(), fields, field_symbol, case_sensitive);
    if count == 0 {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    }
    if count > 1 {
        return StructFieldStep::Done(StructFieldMatch::Ambiguous);
    }
    match find_matching_struct_field_type(graph.symbols(), fields, field_symbol, case_sensitive) {
        Some(next_data_type) => StructFieldStep::Next(next_data_type),
        None => StructFieldStep::Done(StructFieldMatch::Missing),
    }
}

fn match_struct_field_path(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
    path: &[SymbolId],
    case_sensitive: bool,
) -> StructFieldMatch {
    let mut current_data_type = data_type;
    let mut result = StructFieldMatch::Unique;
    let mut done = false;
    let mut step = 0usize;
    while step < path.len() && !done {
        match step_struct_field_path(graph, current_data_type, path[step], case_sensitive) {
            StructFieldStep::Next(next_data_type) => {
                current_data_type = Some(next_data_type);
            }
            StructFieldStep::Done(status) => {
                result = status;
                done = true;
            }
        }
        step += 1;
    }
    result
}

fn is_zero_arg_literal_function_col(graph: &PlanGraph, unresolved: &UnresolvedColumn) -> bool {
    if !unresolved.qualifier.is_empty()
        || unresolved.plan_id.is_some()
        || unresolved.is_metadata_column
    {
        return false;
    }
    let Some(text) = graph.symbols().get(unresolved.name) else {
        return false;
    };
    text.eq_ignore_ascii_case("user")
        || text.eq_ignore_ascii_case("session_user")
        || text.eq_ignore_ascii_case("current_user")
        || text.eq_ignore_ascii_case("current_date")
        || text.eq_ignore_ascii_case("current_time")
        || text.eq_ignore_ascii_case("current_timestamp")
        || text.eq_ignore_ascii_case("current_catalog")
        || text.eq_ignore_ascii_case("current_database")
        || text.eq_ignore_ascii_case("current_schema")
}

fn unwrap_extract_path_chain(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(UnresolvedColumn, Vec<SymbolId>)> {
    let mut reversed_path = Vec::new();
    let mut current = expr_id;
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        let expr = graph.expression(current)?;
        match &expr.kind {
            ExpressionKind::Alias(alias) => {
                current = alias.expression;
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                let field_symbol = extract_utf8_literal_symbol(graph, *extraction)?;
                reversed_path.push(field_symbol);
                current = *child;
            }
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                if reversed_path.is_empty() {
                    return None;
                }
                let mut path = Vec::with_capacity(reversed_path.len());
                let mut k = reversed_path.len();
                while k > 0 {
                    k -= 1;
                    path.push(reversed_path[k]);
                }
                return Some((unresolved.clone(), path));
            }
            _ => return None,
        }
    }
}

fn collect_extract_field_paths(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(UnresolvedColumn, Vec<SymbolId>)> {
    let mut visitor = CollectExtractFieldPathsVisitor { out: Vec::new() };
    let _ = walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn has_extract_path_for_column(
    graph: &PlanGraph,
    extract_paths: &[(UnresolvedColumn, Vec<SymbolId>)],
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    for (extract_col, _) in extract_paths {
        if extract_col.qualifier.len() == unresolved.qualifier.len()
            && extract_col.plan_id == unresolved.plan_id
            && graph
                .symbols()
                .matches(extract_col.name, unresolved.name, case_sensitive)
        {
            return true;
        }
    }
    false
}

fn extract_qualified_root_and_field(
    unresolved: &UnresolvedColumn,
) -> Option<(UnresolvedColumn, SymbolId)> {
    if unresolved.qualifier.is_empty() || unresolved.resolved_index.is_some() {
        return None;
    }
    let root_column = UnresolvedColumn {
        qualifier: Vec::new(),
        name: unresolved.qualifier[0],
        plan_id: unresolved.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    let field_symbol = if unresolved.qualifier.len() >= 2 {
        unresolved.qualifier[1]
    } else {
        unresolved.name
    };
    Some((root_column, field_symbol))
}

fn collect_extract_field_refs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(UnresolvedColumn, SymbolId)> {
    let mut visitor = CollectExtractFieldRefsVisitor { out: Vec::new() };
    let _ = walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

pub(crate) fn collect_raw_unresolved_columns(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<UnresolvedColumn> {
    let mut visitor = CollectRawUnresolvedColumnsVisitor { out: Vec::new() };
    let _ = walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn resolve_struct_field_path_leaf_type(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
    path: &[SymbolId],
    case_sensitive: bool,
) -> (StructFieldMatch, Option<DataTypeId>) {
    let mut cur_dt = data_type;
    let mut step = 0usize;
    while step < path.len() {
        match step_struct_field_path(graph, cur_dt, path[step], case_sensitive) {
            StructFieldStep::Next(next_dt) => {
                cur_dt = Some(next_dt);
            }
            StructFieldStep::Done(status) => {
                return (status, None);
            }
        }
        step += 1;
    }
    (StructFieldMatch::Unique, cur_dt)
}

fn data_type_supports_dynamic_extract(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    matches!(
        graph.data_type(dt_id),
        Some(
            DataType::Map { .. }
                | DataType::List { .. }
                | DataType::LargeList { .. }
                | DataType::FixedSizeList { .. }
        )
    )
}

fn lookup_extract_path_in_scope(
    graph: &PlanGraph,
    sc: &ScopeInfo,
    u: &UnresolvedColumn,
    path: &[SymbolId],
    case_sensitive: bool,
) -> AncestorLookup {
    let count = count_matching_columns_in_scope(graph, sc, u, case_sensitive);
    if count == 0 {
        return AncestorLookup::NotFound;
    }
    if count > 1 {
        return AncestorLookup::Failed;
    }
    let Some(col_idx) = find_first_matching_column_in_scope(graph, sc, u, case_sensitive) else {
        return AncestorLookup::NotFound;
    };
    match match_struct_field_path(graph, sc.columns[col_idx].data_type, path, case_sensitive) {
        StructFieldMatch::Missing | StructFieldMatch::Ambiguous => AncestorLookup::Failed,
        StructFieldMatch::Unique | StructFieldMatch::Unknown => {
            AncestorLookup::Found(col_idx, sc.columns[col_idx].clone())
        }
    }
}

fn lookup_dynamic_extract_in_scope(
    graph: &PlanGraph,
    sc: &ScopeInfo,
    u: &UnresolvedColumn,
    prefix_path: &[SymbolId],
    case_sensitive: bool,
) -> AncestorLookup {
    let count = count_matching_columns_in_scope(graph, sc, u, case_sensitive);
    if count == 0 {
        return AncestorLookup::NotFound;
    }
    if count > 1 {
        return AncestorLookup::Failed;
    }
    let Some(col_idx) = find_first_matching_column_in_scope(graph, sc, u, case_sensitive) else {
        return AncestorLookup::NotFound;
    };
    let (status, leaf_dt) = resolve_struct_field_path_leaf_type(
        graph,
        sc.columns[col_idx].data_type,
        prefix_path,
        case_sensitive,
    );
    if matches!(
        status,
        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
    ) {
        return AncestorLookup::Failed;
    }
    if let Some(dt_id) = leaf_dt
        && !data_type_supports_dynamic_extract(graph, dt_id)
    {
        return AncestorLookup::Failed;
    }
    AncestorLookup::Found(col_idx, sc.columns[col_idx].clone())
}

fn lookup_raw_col_in_scope(
    graph: &PlanGraph,
    sc: &ScopeInfo,
    u: &UnresolvedColumn,
    case_sensitive: bool,
) -> AncestorLookup {
    let count = count_matching_columns_in_scope(graph, sc, u, case_sensitive);
    if count > 1 {
        return AncestorLookup::Failed;
    }
    if count == 1
        && let Some(col_idx) = find_first_matching_column_in_scope(graph, sc, u, case_sensitive)
    {
        return AncestorLookup::Found(col_idx, sc.columns[col_idx].clone());
    }
    if u.qualifier.is_empty() {
        return AncestorLookup::NotFound;
    }
    if u.qualifier.len() >= 2 {
        let qual_root_u = UnresolvedColumn {
            qualifier: vec![u.qualifier[0]],
            name: u.qualifier[1],
            plan_id: u.plan_id,
            is_metadata_column: false,
            resolved_index: None,
        };
        let qcount = count_matching_columns_in_scope(graph, sc, &qual_root_u, case_sensitive);
        if qcount > 1 {
            return AncestorLookup::Failed;
        }
        if qcount == 1
            && let Some(col_idx) =
                find_first_matching_column_in_scope(graph, sc, &qual_root_u, case_sensitive)
        {
            let mut path = Vec::with_capacity(u.qualifier.len().saturating_sub(1));
            let mut k = 2usize;
            while k < u.qualifier.len() {
                path.push(u.qualifier[k]);
                k += 1;
            }
            path.push(u.name);
            return match match_struct_field_path(
                graph,
                sc.columns[col_idx].data_type,
                path.as_slice(),
                case_sensitive,
            ) {
                StructFieldMatch::Missing | StructFieldMatch::Ambiguous => AncestorLookup::Failed,
                StructFieldMatch::Unique | StructFieldMatch::Unknown => {
                    AncestorLookup::Found(col_idx, sc.columns[col_idx].clone())
                }
            };
        }
    }
    let root_u = UnresolvedColumn {
        qualifier: Vec::new(),
        name: u.qualifier[0],
        plan_id: u.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    let rcount = count_matching_columns_in_scope(graph, sc, &root_u, case_sensitive);
    if rcount > 1 {
        return AncestorLookup::Failed;
    }
    if rcount == 1
        && let Some(col_idx) =
            find_first_matching_column_in_scope(graph, sc, &root_u, case_sensitive)
    {
        let mut path = Vec::with_capacity(u.qualifier.len());
        let mut k = 1usize;
        while k < u.qualifier.len() {
            path.push(u.qualifier[k]);
            k += 1;
        }
        path.push(u.name);
        return match match_struct_field_path(
            graph,
            sc.columns[col_idx].data_type,
            path.as_slice(),
            case_sensitive,
        ) {
            StructFieldMatch::Missing | StructFieldMatch::Ambiguous => AncestorLookup::Failed,
            StructFieldMatch::Unique | StructFieldMatch::Unknown => {
                AncestorLookup::Found(col_idx, sc.columns[col_idx].clone())
            }
        };
    }
    AncestorLookup::NotFound
}

fn collect_dynamic_extract_child_targets(
    graph: &PlanGraph,
    child_expr: ExpressionId,
    out: &mut Vec<(UnresolvedColumn, Vec<SymbolId>)>,
) {
    // Worklist of (expr_id, reversed_prefix_path)
    let mut stack: Vec<(ExpressionId, Vec<SymbolId>)> = vec![(child_expr, Vec::new())];
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(16);
    while let Some((cur, mut rev_path)) = stack.pop() {
        steps += 1;
        if steps > limit {
            break;
        }
        let Some(expr) = graph.expression(cur) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Alias(alias) => {
                stack.push((alias.expression, rev_path));
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                if let Some(field_sym) = extract_utf8_literal_symbol(graph, *extraction) {
                    rev_path.push(field_sym);
                    stack.push((*child, rev_path));
                }
            }
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                let mut path = Vec::with_capacity(rev_path.len());
                let mut k = rev_path.len();
                while k > 0 {
                    k -= 1;
                    path.push(rev_path[k]);
                }
                out.push((u.clone(), path));
            }
            ExpressionKind::Case(case_expr) => {
                let mut wi = 0usize;
                while wi < case_expr.when_then.len() {
                    stack.push((case_expr.when_then[wi].1, rev_path.clone()));
                    wi += 1;
                }
                if let Some(else_e) = case_expr.else_expression {
                    stack.push((else_e, rev_path));
                }
            }
            _ => {}
        }
    }
}

struct CollectDynamicExtractTargetsVisitor {
    out: Vec<(UnresolvedColumn, Vec<SymbolId>)>,
}

impl ExpressionVisitor for CollectDynamicExtractTargetsVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        match &expr.kind {
            ExpressionKind::ExtractValue { child, extraction } => {
                if extract_utf8_literal_symbol(graph, *extraction).is_none() {
                    collect_dynamic_extract_child_targets(graph, *child, &mut self.out);
                }
                Ok(WalkControl::Continue)
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(WalkControl::SkipChildren)
            }
            _ => Ok(WalkControl::Continue),
        }
    }
}

fn collect_dynamic_extract_targets(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(UnresolvedColumn, Vec<SymbolId>)> {
    let mut visitor = CollectDynamicExtractTargetsVisitor { out: Vec::new() };
    let _ = walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn is_shadowed_extract_ref(
    graph: &PlanGraph,
    input_scope: &ScopeInfo,
    u: &UnresolvedColumn,
    field_sym: SymbolId,
    case_sensitive: bool,
) -> bool {
    if u.resolved_index.is_some() {
        return false;
    }
    let match_count = count_matching_columns_in_scope(graph, input_scope, u, case_sensitive);
    if match_count > 1 {
        return true;
    }
    if match_count != 1 {
        return false;
    }
    let Some(col_idx) = find_first_matching_column_in_scope(graph, input_scope, u, case_sensitive)
    else {
        return false;
    };
    matches!(
        match_struct_field(
            graph,
            input_scope.columns[col_idx].data_type,
            field_sym,
            case_sensitive,
        ),
        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
    )
}

pub(crate) fn sort_key_has_shadowed_extract(
    graph: &PlanGraph,
    input_scope: &ScopeInfo,
    expr_id: ExpressionId,
    case_sensitive: bool,
) -> bool {
    let extract_refs = collect_extract_field_refs(graph, &[expr_id]);
    let mut i = 0usize;
    while i < extract_refs.len() {
        let (u, field_sym) = &extract_refs[i];
        if is_shadowed_extract_ref(graph, input_scope, u, *field_sym, case_sensitive) {
            return true;
        }
        i += 1;
    }
    false
}

fn find_unique_matching_column_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    if count_matching_columns_in_scope(graph, scope, unresolved, case_sensitive) != 1 {
        return None;
    }
    find_first_matching_column_in_scope(graph, scope, unresolved, case_sensitive)
}

fn find_qualified_struct_root_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    depth: usize,
    case_sensitive: bool,
) -> Option<(usize, usize, ScopedColumn)> {
    if unresolved.qualifier.len() < 2 {
        return None;
    }
    let qualified_root = UnresolvedColumn {
        qualifier: vec![unresolved.qualifier[0]],
        name: unresolved.qualifier[1],
        plan_id: unresolved.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    let column_idx =
        find_unique_matching_column_in_scope(graph, scope, &qualified_root, case_sensitive)?;
    let next_field = if unresolved.qualifier.len() >= 3 {
        unresolved.qualifier[2]
    } else {
        unresolved.name
    };
    if !matches!(
        match_struct_field(
            graph,
            scope.columns[column_idx].data_type,
            next_field,
            case_sensitive,
        ),
        StructFieldMatch::Missing
    ) {
        return Some((depth, column_idx, scope.columns[column_idx].clone()));
    }
    None
}

fn find_column_or_struct_root_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    depth: usize,
    case_sensitive: bool,
) -> Option<(usize, usize, ScopedColumn)> {
    if let Some(column_idx) =
        find_unique_matching_column_in_scope(graph, scope, unresolved, case_sensitive)
    {
        return Some((depth, column_idx, scope.columns[column_idx].clone()));
    }
    if unresolved.qualifier.is_empty() {
        return None;
    }
    if let Some(found) =
        find_qualified_struct_root_in_scope(graph, scope, unresolved, depth, case_sensitive)
    {
        return Some(found);
    }
    let root_unresolved = UnresolvedColumn {
        qualifier: Vec::new(),
        name: unresolved.qualifier[0],
        plan_id: unresolved.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    let column_idx =
        find_unique_matching_column_in_scope(graph, scope, &root_unresolved, case_sensitive)?;
    let next_field = if unresolved.qualifier.len() >= 2 {
        unresolved.qualifier[1]
    } else {
        unresolved.name
    };
    if matches!(
        match_struct_field(
            graph,
            scope.columns[column_idx].data_type,
            next_field,
            case_sensitive,
        ),
        StructFieldMatch::Unknown | StructFieldMatch::Unique
    ) {
        return Some((depth, column_idx, scope.columns[column_idx].clone()));
    }
    None
}

fn has_recovery(recoveries: &[RecoveredColumn], depth: usize, source_index: usize) -> bool {
    for recovery in recoveries {
        if recovery.depth == depth && recovery.source_index == source_index {
            return true;
        }
    }
    false
}

fn collect_mapped_chain(
    mapped: &[Option<RelationId>],
    chain_pre: &[RelationId],
    max_depth: usize,
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut chain_mapped = Vec::with_capacity(max_depth + 1);
    let mut depth = 0usize;
    while depth <= max_depth {
        let mapped_id = require_mapped_relation(mapped, chain_pre[depth], origin)?;
        chain_mapped.push(mapped_id);
        depth += 1;
    }
    Ok(chain_mapped)
}

fn unary_transparent_input(graph: &PlanGraph, relation_id: RelationId) -> Option<RelationId> {
    let relation = graph.relation(relation_id)?;
    match &relation.kind {
        RelationKind::Project(p) => Some(p.input),
        RelationKind::Filter(f) => Some(f.input),
        RelationKind::Sort(s) => Some(s.input),
        RelationKind::Limit(l) => Some(l.input),
        RelationKind::Sample(s) => Some(s.input),
        RelationKind::Distinct(d) => {
            if d.on_expressions.is_some() {
                Some(d.input)
            } else {
                None
            }
        }
        RelationKind::Repartition(r) => Some(r.input),
        RelationKind::Window(w) => Some(w.input),
        RelationKind::Generate(g) => Some(g.input),
        RelationKind::MonotonicId(m) => Some(m.input),
        RelationKind::SparkPartitionId(sp) => Some(sp.input),
        RelationKind::SeededRandom(sr) => Some(sr.input),
        _ => None,
    }
}

fn collect_actual_post_chain(
    graph: &PlanGraph,
    start: RelationId,
    target_leaf: RelationId,
) -> Option<Vec<RelationId>> {
    let mut chain = Vec::new();
    let mut current = start;
    let mut visited = vec![false; graph.relations().len()];
    let mut reached = false;
    let mut stuck = false;
    while !reached && !stuck {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            stuck = true;
        } else {
            visited[idx] = true;
            chain.push(current);
            if current == target_leaf {
                reached = true;
            } else if let Some(next) = unary_transparent_input(graph, current) {
                current = next;
            } else {
                stuck = true;
            }
        }
    }
    if reached { Some(chain) } else { None }
}

fn find_relation_in_chain(chain: &[RelationId], target: RelationId) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < chain.len() && found.is_none() {
        if chain[i] == target {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn count_projects_above_leaf(graph: &PlanGraph, chain: &[RelationId], from_idx: usize) -> usize {
    let mut count = 0usize;
    let mut i = from_idx;
    while i + 1 < chain.len() {
        if let Some(relation) = graph.relation(chain[i])
            && matches!(relation.kind, RelationKind::Project(_))
        {
            count += 1;
        }
        i += 1;
    }
    count
}

fn find_kth_project_from_bottom(
    graph: &PlanGraph,
    chain: &[RelationId],
    target_k: usize,
) -> Option<usize> {
    if target_k == 0 || chain.len() < 2 {
        return None;
    }
    let mut seen = 0usize;
    let mut found = None;
    let mut i = chain.len() - 1;
    while i > 0 && found.is_none() {
        i -= 1;
        if let Some(relation) = graph.relation(chain[i])
            && matches!(relation.kind, RelationKind::Project(_))
        {
            seen += 1;
            if seen == target_k {
                found = Some(i);
            }
        }
    }
    found
}

fn map_single_recovery_depth(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    actual_chain: &[RelationId],
    orig_depth: usize,
) -> Option<usize> {
    if orig_depth >= chain_mapped.len() {
        return None;
    }
    let target_relation = chain_mapped[orig_depth];
    match find_relation_in_chain(actual_chain, target_relation) {
        Some(pos) => Some(pos),
        None => {
            let k = count_projects_above_leaf(graph, chain_mapped, orig_depth);
            find_kth_project_from_bottom(graph, actual_chain, k)
        }
    }
}

fn map_recoveries_to_actual_chain(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    actual_chain: &[RelationId],
    recoveries: &[RecoveredColumn],
) -> Option<Vec<usize>> {
    let mut mapped_depths = Vec::with_capacity(recoveries.len());
    let mut ok = true;
    let mut i = 0usize;
    while i < recoveries.len() && ok {
        match map_single_recovery_depth(graph, chain_mapped, actual_chain, recoveries[i].depth) {
            Some(pos) => mapped_depths.push(pos),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(mapped_depths) } else { None }
}

fn select_recovery_work_chain(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    recoveries: &[RecoveredColumn],
) -> (Vec<RelationId>, Vec<usize>) {
    let max_depth = chain_mapped.len() - 1;
    if let Some(actual) = collect_actual_post_chain(graph, chain_mapped[0], chain_mapped[max_depth])
        && let Some(depths) =
            map_recoveries_to_actual_chain(graph, chain_mapped, actual.as_slice(), recoveries)
    {
        return (actual, depths);
    }
    let mut depths = Vec::with_capacity(recoveries.len());
    let mut i = 0usize;
    while i < recoveries.len() {
        depths.push(recoveries[i].depth);
        i += 1;
    }
    (chain_mapped.to_vec(), depths)
}

fn activate_recoveries_at_depth(
    recoveries: &[RecoveredColumn],
    start_depths: &[usize],
    depth: usize,
    current_positions: &mut [Option<usize>],
) {
    let mut k = 0usize;
    while k < recoveries.len() && k < start_depths.len() && k < current_positions.len() {
        if start_depths[k] == depth {
            current_positions[k] = Some(recoveries[k].source_index);
        }
        k += 1;
    }
}

fn rebuild_transparent_chain_with_recoveries(
    graph: &mut PlanGraph,
    chain_mapped: &[RelationId],
    recoveries: &[RecoveredColumn],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let (work_chain, start_depths) = select_recovery_work_chain(graph, chain_mapped, recoveries);
    let leaf_idx = work_chain.len() - 1;
    let mut current = work_chain[leaf_idx];
    let mut current_positions = vec![None; recoveries.len()];
    activate_recoveries_at_depth(
        recoveries,
        start_depths.as_slice(),
        leaf_idx,
        current_positions.as_mut_slice(),
    );
    let mut depth = leaf_idx;
    while depth > 0 {
        depth -= 1;
        let step_relation = work_chain[depth];
        let child_relation = work_chain[depth + 1];
        if step_relation != child_relation {
            let Some(next) = rebuild_single_transparent_step(
                graph,
                step_relation,
                current,
                recoveries,
                current_positions.as_mut_slice(),
                origin,
            )?
            else {
                return Ok(None);
            };
            current = next;
        }
        activate_recoveries_at_depth(
            recoveries,
            start_depths.as_slice(),
            depth,
            current_positions.as_mut_slice(),
        );
    }
    Ok(Some(current))
}

fn rebuild_single_transparent_step(
    graph: &mut PlanGraph,
    step_relation: RelationId,
    rebuilt_input: RelationId,
    recoveries: &[RecoveredColumn],
    current_positions: &mut [Option<usize>],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let relation = graph.require_relation(step_relation, origin)?.clone();
    match relation.kind {
        RelationKind::Project(mut proj) => {
            proj.input = rebuilt_input;
            append_recovered_project_items(
                graph,
                &mut proj,
                recoveries,
                current_positions,
                origin,
            )?;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::Project(proj),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Filter(mut f) => {
            f.input = rebuilt_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Filter(f), relation.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Sort(mut s) => {
            s.input = rebuilt_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Sort(s), relation.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Limit(mut l) => {
            l.input = rebuilt_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Limit(l), relation.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Sample(mut s) => {
            s.input = rebuilt_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Sample(s), relation.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Distinct(mut dist) => {
            if dist.on_expressions.is_none() {
                return Ok(None);
            }
            dist.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::Distinct(dist),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Repartition(mut rep) => {
            rep.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::Repartition(rep),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Window(mut win) => {
            win.input = rebuilt_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Window(win), relation.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Generate(mut gen_node) => {
            gen_node.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::Generate(gen_node),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::MonotonicId(mut m) => {
            m.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::MonotonicId(m),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::SparkPartitionId(mut sp) => {
            sp.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::SparkPartitionId(sp),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::SeededRandom(mut sr) => {
            sr.input = rebuilt_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::SeededRandom(sr),
                relation.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        _ => Ok(None),
    }
}

fn copy_opt_usize(slice: &[Option<usize>], idx: usize) -> Option<usize> {
    if idx < slice.len() { slice[idx] } else { None }
}

fn append_recovered_project_items(
    graph: &mut PlanGraph,
    proj: &mut Project,
    recoveries: &[RecoveredColumn],
    current_positions: &mut [Option<usize>],
    origin: Origin,
) -> PlanResult<()> {
    let limit = if recoveries.len() < current_positions.len() {
        recoveries.len()
    } else {
        current_positions.len()
    };
    let mut i = 0usize;
    while i < limit {
        let pos_opt = copy_opt_usize(current_positions, i);
        if let Some(pos) = pos_opt {
            let recovered_position = proj.items.len();
            let column_expr =
                make_indexed_unresolved_col(graph, recoveries[i].column.name, pos, origin)?;
            let hidden_alias = intern_recovered_column_name(graph, recovered_position)?;
            proj.items.push(SelectItem::Expression {
                expression: column_expr,
                alias: Some(hidden_alias),
                metadata: None,
            });
            current_positions[i] = Some(recovered_position);
        }
        i += 1;
    }
    Ok(())
}

fn intern_recovered_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_recovered_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol(name.as_str())
}
