// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, ColumnReference, DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind,
    Field, Metadata, Origin, PlanGraph, PlanRoot, Project, Relation, RelationId, RelationKind,
    RelationSchema, SeededRandomColumn, SelectItem, SymbolId, SymbolTable, UnresolvedColumn,
};

use crate::analysis::desugar::generator::expr_is_map_producing;
use crate::analysis::desugar::helpers::{
    contains_symbol, contains_usize, derive_expression_name, extract_call_name_symbol,
    extract_function_syntax_output_fields, extract_utf8_literal_symbol,
    make_indexed_unresolved_col,
};

#[derive(Clone)]
pub(crate) struct ScopedColumn {
    pub(crate) name: SymbolId,
    pub(crate) qualifier: Vec<SymbolId>,
    pub(crate) plan_ids: Vec<i64>,
    pub(crate) data_type: Option<DataTypeId>,
    pub(crate) hidden_metadata: bool,
    pub(crate) through_projection: bool,
    pub(crate) bound_for_outer: bool,
    pub(crate) hidden_using_key: bool,
    pub(crate) origin: Option<(RelationId, u32)>,
    pub(crate) from_unrenewed_cte: bool,
    pub(crate) recovery_depth: usize,
}

impl ScopedColumn {
    pub(crate) fn plain(name: SymbolId) -> Self {
        Self {
            name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            through_projection: false,
            bound_for_outer: false,
            hidden_using_key: false,
            origin: None,
            from_unrenewed_cte: false,
            recovery_depth: 0,
        }
    }

    pub(crate) fn is_hidden(&self) -> bool {
        self.hidden_metadata || self.hidden_using_key
    }

    pub(crate) fn is_outer_accessible(&self) -> bool {
        !self.hidden_metadata || !self.through_projection || self.bound_for_outer
    }

    pub(crate) fn has_plan_id(&self, plan_id: i64) -> bool {
        for &id in &self.plan_ids {
            if id == plan_id {
                return true;
            }
        }
        false
    }
}

#[derive(Clone)]
pub(crate) struct ScopeInfo {
    pub(crate) columns: Vec<ScopedColumn>,
    pub(crate) transparent_parent: Option<RelationId>,
}

impl ScopeInfo {
    pub(crate) fn empty() -> Self {
        Self {
            columns: Vec::new(),
            transparent_parent: None,
        }
    }

    pub(crate) fn from_fields(
        graph: &PlanGraph,
        fields: &[Field],
        qualifier: Vec<SymbolId>,
    ) -> Self {
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            let (hidden_metadata, through_projection, bound_for_outer) =
                field_hidden_metadata_flags(graph, field);
            columns.push(ScopedColumn {
                name: field.name,
                qualifier: qualifier.clone(),
                plan_ids: Vec::new(),
                data_type: Some(field.data_type),
                hidden_metadata,
                through_projection,
                bound_for_outer,
                hidden_using_key: false,
                origin: None,
                from_unrenewed_cte: false,
                recovery_depth: 0,
            });
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    pub(crate) fn from_names(names: &[SymbolId]) -> Self {
        let mut columns = Vec::with_capacity(names.len());
        for &name in names {
            columns.push(ScopedColumn::plain(name));
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    pub(crate) fn renamed_preserving_types(&self, names: &[SymbolId]) -> Self {
        let mut columns = Vec::with_capacity(names.len());
        let mut i = 0usize;
        while i < names.len() {
            let mut column = ScopedColumn::plain(names[i]);
            if i < self.columns.len() {
                column.data_type = self.columns[i].data_type;
                column.hidden_metadata = self.columns[i].hidden_metadata;
                column.through_projection = self.columns[i].through_projection;
                column.bound_for_outer = self.columns[i].bound_for_outer;
            }
            columns.push(column);
            i += 1;
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    pub(crate) fn with_transparent_parent(mut self, parent: RelationId) -> Self {
        self.transparent_parent = Some(parent);
        self
    }

    pub(crate) fn with_qualifier(&self, qualifier: Vec<SymbolId>) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let next_qualifier = if column.hidden_using_key {
                column.qualifier.clone()
            } else {
                qualifier.clone()
            };
            columns.push(ScopedColumn {
                name: column.name,
                qualifier: next_qualifier,
                plan_ids: column.plan_ids.clone(),
                data_type: column.data_type,
                hidden_metadata: column.hidden_metadata,
                through_projection: column.through_projection,
                bound_for_outer: column.bound_for_outer,
                hidden_using_key: column.hidden_using_key,
                origin: column.origin,
                from_unrenewed_cte: column.from_unrenewed_cte,
                recovery_depth: column.recovery_depth,
            });
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    pub(crate) fn with_plan_id(&self, plan_id: i64) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let mut plan_ids = column.plan_ids.clone();
            if !column.hidden_using_key && !column.has_plan_id(plan_id) {
                plan_ids.push(plan_id);
            }
            columns.push(ScopedColumn {
                name: column.name,
                qualifier: column.qualifier.clone(),
                plan_ids,
                data_type: column.data_type,
                hidden_metadata: column.hidden_metadata,
                through_projection: column.through_projection,
                bound_for_outer: column.bound_for_outer,
                hidden_using_key: column.hidden_using_key,
                origin: column.origin,
                from_unrenewed_cte: false,
                recovery_depth: column.recovery_depth,
            });
        }
        Self {
            columns,
            transparent_parent: self.transparent_parent,
        }
    }

    pub(crate) fn concat_for_join(&self, other: &Self, join_relation_id: RelationId) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len() + other.columns.len());
        for column in &self.columns {
            columns.push(column.clone());
        }
        let mut i = 0usize;
        while i < other.columns.len() {
            let mut column = other.columns[i].clone();
            if let Some(column_origin) = column.origin
                && scope_has_origin(self.columns.as_slice(), column_origin)
            {
                let first_position =
                    find_first_origin_index(other.columns.as_slice(), column_origin);
                column.origin = Some((join_relation_id, first_position as u32));
            }
            columns.push(column);
            i += 1;
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }
}

pub(crate) fn require_scope(
    scopes: &[Option<ScopeInfo>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<ScopeInfo> {
    let Some(Some(scope)) = scopes.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(scope.clone())
}

pub(crate) fn scope_from_deferred_schema(
    graph: &PlanGraph,
    schema: &Deferred<RelationSchema>,
) -> ScopeInfo {
    match schema {
        Deferred::Ready(schema) => scope_from_relation_schema(graph, schema),
        Deferred::Pending(_) => ScopeInfo::empty(),
    }
}

fn scope_from_relation_schema(graph: &PlanGraph, schema: &RelationSchema) -> ScopeInfo {
    let mut columns = Vec::with_capacity(schema.attributes.len());
    for attribute in &schema.attributes {
        let (hidden_metadata, through_projection, bound_for_outer) =
            field_hidden_metadata_flags(graph, &attribute.field);
        columns.push(ScopedColumn {
            name: attribute.field.name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: Some(attribute.field.data_type),
            hidden_metadata,
            through_projection,
            bound_for_outer,
            hidden_using_key: false,
            origin: None,
            from_unrenewed_cte: false,
            recovery_depth: 0,
        });
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn is_hidden_metadata_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(text) => text == "__sail_hidden_metadata",
        None => false,
    }
}

fn field_hidden_metadata_flags(graph: &PlanGraph, field: &Field) -> (bool, bool, bool) {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let entry = &field.metadata.entries[i];
        if is_hidden_metadata_key(graph, entry.key) {
            return match graph.symbols().get(entry.value) {
                Some("project") => (true, true, false),
                Some("project_bound") => (true, true, true),
                _ => (true, false, true),
            };
        }
        i += 1;
    }
    (false, false, false)
}

pub(crate) fn collect_plan_root_relations(graph: &PlanGraph) -> Vec<RelationId> {
    match graph.root() {
        PlanRoot::Relation(relation_id) => vec![relation_id],
        PlanRoot::Command(_) => {
            let reachable = graph.reachable_commands();
            let mut out = Vec::new();
            for (i, command) in graph.commands().iter().enumerate() {
                if i < reachable.len() && reachable[i] {
                    command.push_input_relations(&mut out);
                }
            }
            out
        }
    }
}

pub(crate) fn collect_scoped_column_names(columns: &[ScopedColumn]) -> Vec<SymbolId> {
    let mut out = Vec::with_capacity(columns.len());
    let mut i = 0usize;
    while i < columns.len() {
        out.push(columns[i].name);
        i += 1;
    }
    out
}

pub(crate) fn scope_has_hidden_columns(scope: &ScopeInfo) -> bool {
    for column in &scope.columns {
        if column.is_hidden() {
            return true;
        }
    }
    false
}

pub(crate) fn scope_has_hidden_metadata(scope: &ScopeInfo) -> bool {
    for column in &scope.columns {
        if column.hidden_metadata {
            return true;
        }
    }
    false
}

pub(crate) fn count_visible_columns(columns: &[ScopedColumn]) -> usize {
    let mut count = 0usize;
    for column in columns {
        if !column.is_hidden() {
            count += 1;
        }
    }
    count
}

pub(crate) fn build_visible_indexed_column_expr_list(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        if !column.is_hidden() {
            out.push(make_indexed_unresolved_col(graph, column.name, i, origin)?);
        }
    }
    Ok(out)
}

pub(crate) fn build_visible_rename_projection_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    target_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(target_names.len());
    let mut next_name = 0usize;
    for (i, column) in old_columns.iter().enumerate() {
        if !column.is_hidden() && next_name < target_names.len() {
            let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(target_names[next_name]),
                metadata: None,
            });
            next_name += 1;
        }
    }
    Ok(items)
}

pub(crate) fn renamed_visible_scope(
    input_scope: &ScopeInfo,
    target_names: &[SymbolId],
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(target_names.len());
    let mut next_name = 0usize;
    for column in &input_scope.columns {
        if !column.is_hidden() && next_name < target_names.len() {
            let mut renamed = ScopedColumn::plain(target_names[next_name]);
            renamed.data_type = column.data_type;
            columns.push(renamed);
            next_name += 1;
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

pub(crate) fn strip_hidden_columns_from_relation(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    scope: ScopeInfo,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    if !scope_has_hidden_columns(&scope) {
        return Ok((relation_id, scope));
    }
    let items = build_visible_projection_items(graph, scope.columns.as_slice(), origin)?;
    let projected = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: relation_id,
            items,
        }),
        origin,
    ))?;
    Ok((projected, filter_visible_scope(scope)))
}

fn build_visible_projection_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        if !column.is_hidden() {
            let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
        }
    }
    Ok(items)
}

fn filter_visible_scope(scope: ScopeInfo) -> ScopeInfo {
    let mut columns = Vec::new();
    for column in scope.columns {
        if !column.is_hidden() {
            columns.push(column);
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

pub(crate) fn shadow_hidden_metadata_by_aliases(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    aliases: &[SymbolId],
    case_sensitive: bool,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(scope.columns.len());
    let mut i = 0usize;
    while i < scope.columns.len() {
        let column = &scope.columns[i];
        let is_file_metadata_struct = symbol_is_metadata_name(graph, column.name);
        if column.hidden_metadata
            && is_file_metadata_struct
            && contains_symbol(graph, aliases, column.name, case_sensitive)
        {
            let mut shadowed = column.clone();
            // Keep slot count and qualifier aligned while preventing unqualified name matches
            // so lateral aliases shadow unqualified `_metadata` without breaking `t._metadata`.
            shadowed.hidden_using_key = true;
            columns.push(shadowed);
        } else {
            columns.push(column.clone());
        }
        i += 1;
    }
    ScopeInfo {
        columns,
        transparent_parent: scope.transparent_parent,
    }
}

fn symbol_is_metadata_name(graph: &PlanGraph, sym: SymbolId) -> bool {
    let Some(s) = graph.symbols().get(sym) else {
        return false;
    };
    s.eq_ignore_ascii_case("_metadata")
}

pub(crate) fn update_shared_cte_scope_columns(
    id: RelationId,
    renewed: bool,
    body_scope: &mut ScopeInfo,
) {
    let orig_columns = if renewed {
        body_scope.columns.clone()
    } else {
        Vec::new()
    };
    let mut col_i = 0usize;
    while col_i < body_scope.columns.len() {
        if renewed {
            body_scope.columns[col_i].plan_ids.clear();
            body_scope.columns[col_i].from_unrenewed_cte = false;
            let first_pos = match orig_columns[col_i].origin {
                Some(orig) => find_first_origin_index(orig_columns.as_slice(), orig),
                None => col_i,
            };
            body_scope.columns[col_i].origin = Some((id, first_pos as u32));
        } else if !body_scope.columns[col_i].plan_ids.is_empty() {
            body_scope.columns[col_i].from_unrenewed_cte = true;
        }
        col_i += 1;
    }
}

fn infer_values_col_type(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    col_idx: usize,
    empty_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<Option<DataTypeId>> {
    let mut row_idx = 0usize;
    while row_idx < rows.len() {
        if col_idx < rows[row_idx].len() {
            let cell = rows[row_idx][col_idx];
            if let Some(dt) = infer_struct_shape_data_type(graph, cell)? {
                return Ok(Some(dt));
            }
            if expr_is_map_producing(graph, cell, empty_scope, case_sensitive) {
                return Ok(Some(build_placeholder_map_type(graph)?));
            }
        }
        row_idx += 1;
    }
    Ok(None)
}

pub(crate) fn populate_values_scope_types(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    scope: &mut ScopeInfo,
    empty_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<()> {
    let mut col_idx = 0usize;
    while col_idx < scope.columns.len() {
        scope.columns[col_idx].data_type =
            infer_values_col_type(graph, rows, col_idx, empty_scope, case_sensitive)?;
        col_idx += 1;
    }
    Ok(())
}

pub(crate) fn append_seeded_random_scope_columns(
    input_scope: &mut ScopeInfo,
    columns: &[SeededRandomColumn],
) {
    let mut i = 0usize;
    while i < columns.len() {
        input_scope
            .columns
            .push(ScopedColumn::plain(columns[i].name));
        i += 1;
    }
}

pub(crate) fn scope_has_through_projection_metadata(scope: &ScopeInfo) -> bool {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if scope.columns[i].hidden_metadata && scope.columns[i].through_projection {
            return true;
        }
        i += 1;
    }
    false
}

fn collect_direct_resolved_indices_no_subqueries(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    out: &mut Vec<usize>,
) {
    let mut stack = roots.to_vec();
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                if let Some(col_idx) = u.resolved_index
                    && !contains_usize(out.as_slice(), col_idx)
                {
                    out.push(col_idx);
                }
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {}
            ExpressionKind::InSubquery { expression, .. } => {
                stack.push(*expression);
            }
            _ => expr.push_children(&mut stack),
        }
    }
}

pub(crate) fn mark_bound_through_projection_metadata_in_scope(
    graph: &PlanGraph,
    scope: &mut ScopeInfo,
    roots: &[ExpressionId],
) {
    if !scope_has_through_projection_metadata(scope) {
        return;
    }
    let mut used = Vec::new();
    collect_direct_resolved_indices_no_subqueries(graph, roots, &mut used);
    let mut i = 0usize;
    while i < scope.columns.len() {
        if scope.columns[i].hidden_metadata
            && scope.columns[i].through_projection
            && contains_usize(used.as_slice(), i)
        {
            scope.columns[i].bound_for_outer = true;
        }
        i += 1;
    }
}

pub(crate) fn strip_hidden_metadata_on_explicit_project_items(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    input_scope: &ScopeInfo,
) {
    if !scope_has_hidden_metadata(input_scope) {
        return;
    }
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression {
            expression,
            metadata,
            ..
        } = &mut items[i]
            && metadata.is_none()
            && let Some(expr) = graph.expression(*expression)
            && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
            && let Some(col_idx) = u.resolved_index
            && col_idx < input_scope.columns.len()
            && input_scope.columns[col_idx].hidden_metadata
        {
            *metadata = Some(Metadata::empty());
        }
        i += 1;
    }
}

fn scope_has_connector_metadata(columns: &[ScopedColumn]) -> bool {
    let mut i = 0usize;
    while i < columns.len() {
        if columns[i].hidden_metadata && !columns[i].through_projection {
            return true;
        }
        i += 1;
    }
    false
}

fn build_non_connector_metadata_projection(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(columns.len());
    let mut kept_cols = Vec::with_capacity(columns.len());
    let mut ci = 0usize;
    while ci < columns.len() {
        let col = &columns[ci];
        if !(col.hidden_metadata && !col.through_projection) {
            let expr = make_indexed_unresolved_col(graph, col.name, ci, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            kept_cols.push(col.clone());
        }
        ci += 1;
    }
    Ok((items, kept_cols))
}

pub(crate) fn strip_connector_metadata_from_relation(
    graph: &mut PlanGraph,
    rel: RelationId,
    scope: ScopeInfo,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    if !scope_has_connector_metadata(scope.columns.as_slice()) {
        return Ok((rel, scope));
    }
    let (items, kept_cols) =
        build_non_connector_metadata_projection(graph, scope.columns.as_slice(), origin)?;
    let projected = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project { input: rel, items }),
        origin,
    ))?;
    Ok((
        projected,
        ScopeInfo {
            columns: kept_cols,
            transparent_parent: scope.transparent_parent,
        },
    ))
}

fn collect_select_item_expressions(items: &[SelectItem]) -> Vec<ExpressionId> {
    let mut exprs = Vec::new();
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[i] {
            exprs.push(*expression);
        }
        i += 1;
    }
    exprs
}

pub(crate) fn carry_through_projection_metadata(
    graph: &mut PlanGraph,
    input_scope: &ScopeInfo,
    desugared: &mut Vec<SelectItem>,
    out_scope: &mut ScopeInfo,
    origin: Origin,
) -> PlanResult<()> {
    let visible_exprs = collect_select_item_expressions(desugared.as_slice());
    let mut bound_indices = Vec::new();
    collect_direct_resolved_indices_no_subqueries(
        graph,
        visible_exprs.as_slice(),
        &mut bound_indices,
    );
    let mut ci = 0usize;
    while ci < input_scope.columns.len() {
        let col = &input_scope.columns[ci];
        if col.hidden_metadata && col.through_projection {
            let pass_expr = make_indexed_unresolved_col(graph, col.name, ci, origin)?;
            desugared.push(SelectItem::Expression {
                expression: pass_expr,
                alias: None,
                metadata: None,
            });
            let mut carried = col.clone();
            if contains_usize(bound_indices.as_slice(), ci) {
                carried.bound_for_outer = true;
            }
            out_scope.columns.push(carried);
        }
        ci += 1;
    }
    Ok(())
}

pub(crate) fn strip_hidden_columns_from_subquery_root(
    graph: &mut PlanGraph,
    orig_subquery: RelationId,
    mapped_subquery: RelationId,
    scopes: &[Option<ScopeInfo>],
    origin: Origin,
) -> PlanResult<RelationId> {
    let idx = orig_subquery.0 as usize;
    if idx >= scopes.len() {
        return Ok(mapped_subquery);
    }
    let Some(scope) = &scopes[idx] else {
        return Ok(mapped_subquery);
    };
    let scope = scope.clone();
    if !scope_has_hidden_columns(&scope) {
        return Ok(mapped_subquery);
    }
    let (stripped, _) = strip_hidden_columns_from_relation(graph, mapped_subquery, scope, origin)?;
    Ok(stripped)
}

pub(crate) fn stamp_default_column_origins(scope: &mut ScopeInfo, relation_id: RelationId) {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if scope.columns[i].origin.is_none() {
            scope.columns[i].origin = Some((relation_id, i as u32));
        }
        i += 1;
    }
}

pub(crate) fn column_origin_matches(
    origin: Option<(RelationId, u32)>,
    target: (RelationId, u32),
) -> bool {
    match origin {
        Some((relation_id, position)) => relation_id.0 == target.0.0 && position == target.1,
        None => false,
    }
}

fn scope_has_origin(columns: &[ScopedColumn], target: (RelationId, u32)) -> bool {
    let mut i = 0usize;
    let mut found = false;
    while i < columns.len() && !found {
        if column_origin_matches(columns[i].origin, target) {
            found = true;
        }
        i += 1;
    }
    found
}

fn find_first_origin_index(columns: &[ScopedColumn], target: (RelationId, u32)) -> usize {
    for (i, column) in columns.iter().enumerate() {
        if column_origin_matches(column.origin, target) {
            return i;
        }
    }
    0
}

pub(crate) fn scoped_columns_same_origin(
    graph: &PlanGraph,
    left: &ScopedColumn,
    right: &ScopedColumn,
    case_sensitive: bool,
) -> bool {
    if left.qualifier.len() != right.qualifier.len() {
        return false;
    }
    if !left.qualifier.is_empty()
        && !qualifier_matches_suffix(
            graph,
            left.qualifier.as_slice(),
            right.qualifier.as_slice(),
            case_sensitive,
        )
    {
        return false;
    }
    if left.plan_ids.len() != right.plan_ids.len() {
        return false;
    }
    let mut i = 0usize;
    while i < left.plan_ids.len() {
        if left.plan_ids[i] != right.plan_ids[i] {
            return false;
        }
        i += 1;
    }
    true
}

pub(crate) fn column_matches_target(
    graph: &PlanGraph,
    column: &ScopedColumn,
    qualifier: &[SymbolId],
    plan_id: Option<i64>,
    case_sensitive: bool,
) -> bool {
    if column.hidden_using_key && qualifier.is_empty() && plan_id.is_none() {
        return false;
    }
    if let Some(pid) = plan_id
        && !column.has_plan_id(pid)
    {
        return false;
    }
    if qualifier.is_empty() {
        return true;
    }
    qualifier_matches_suffix(
        graph,
        column.qualifier.as_slice(),
        qualifier,
        case_sensitive,
    )
}

pub(crate) fn qualifier_matches_suffix(
    graph: &PlanGraph,
    column_qualifier: &[SymbolId],
    target_qualifier: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if column_qualifier.len() < target_qualifier.len() {
        return false;
    }
    let offset = column_qualifier.len() - target_qualifier.len();
    for i in 0..target_qualifier.len() {
        if !graph.symbols().matches(
            column_qualifier[offset + i],
            target_qualifier[i],
            case_sensitive,
        ) {
            return false;
        }
    }
    true
}

pub(crate) fn scope_has_matching_qualifier(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    qualifier: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    for column in &scope.columns {
        if qualifier_matches_suffix(
            graph,
            column.qualifier.as_slice(),
            qualifier,
            case_sensitive,
        ) {
            return true;
        }
    }
    false
}

pub(crate) fn scope_contains_visible_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for column in &scope.columns {
        if !column.is_hidden() && graph.symbols().matches(column.name, name, case_sensitive) {
            return true;
        }
    }
    false
}

pub(crate) fn scope_contains_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for column in &scope.columns {
        if graph.symbols().matches(column.name, name, case_sensitive) {
            return true;
        }
    }
    false
}

pub(crate) fn scope_has_column_with_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    scope_contains_name(graph, scope, name, case_sensitive)
}

pub(crate) fn scope_has_column_name(
    symbols: &SymbolTable,
    input_scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    for column in &input_scope.columns {
        if symbols.matches(column.name, name, case_sensitive) {
            found = true;
        }
    }
    found
}

pub(crate) fn scope_has_unqualified_col(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < scope.columns.len() && !found {
        if graph
            .symbols()
            .matches(scope.columns[i].name, name, case_sensitive)
        {
            found = true;
        }
        i += 1;
    }
    found
}

pub(crate) fn scope_has_dotted_column_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    qualifier: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    match build_dotted_column_name(graph, qualifier, name) {
        Some(dotted) => scope_contains_str_name(graph, scope, dotted.as_str(), case_sensitive),
        None => false,
    }
}

fn build_dotted_column_name(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    name: SymbolId,
) -> Option<String> {
    let name_text = graph.symbols().get(name)?;
    let mut dotted = String::new();
    let mut ok = true;
    for &part in qualifier {
        match graph.symbols().get(part) {
            Some(part_text) => {
                dotted.push_str(part_text);
                #[expect(clippy::single_char_add_str)]
                dotted.push_str(".");
            }
            None => {
                ok = false;
            }
        }
    }
    if !ok {
        return None;
    }
    dotted.push_str(name_text);
    Some(dotted)
}

fn scope_contains_str_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    target: &str,
    case_sensitive: bool,
) -> bool {
    for column in &scope.columns {
        if let Some(column_text) = graph.symbols().get(column.name) {
            let matched = if case_sensitive {
                column_text == target
            } else {
                column_text.eq_ignore_ascii_case(target)
            };
            if matched {
                return true;
            }
        }
    }
    false
}

pub(crate) fn scope_has_matching_visible_column_in_prefix(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    prefix_len: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < prefix_len && i < scope.columns.len() {
        let col = &scope.columns[i];
        if !col.hidden_metadata
            && column_matches_target(
                graph,
                col,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
            && graph
                .symbols()
                .matches(col.name, unresolved.name, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn scope_has_matching_non_using_visible_column_in_prefix(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    prefix_len: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < prefix_len && i < scope.columns.len() {
        let col = &scope.columns[i];
        if !col.hidden_metadata
            && !col.hidden_using_key
            && column_matches_target(
                graph,
                col,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
            && graph
                .symbols()
                .matches(col.name, unresolved.name, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn column_matches_unresolved_visibility(
    col: &ScopedColumn,
    is_metadata_column: bool,
    prefer_visible_only: bool,
) -> bool {
    if is_metadata_column {
        col.hidden_metadata
    } else if prefer_visible_only {
        !col.hidden_metadata
    } else {
        true
    }
}

fn contains_origin(origins: &[(RelationId, u32)], target: (RelationId, u32)) -> bool {
    let mut i = 0usize;
    while i < origins.len() {
        if origins[i] == target {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn count_matching_columns_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> usize {
    let prefer_non_using_visible = !unresolved.is_metadata_column
        && scope_has_matching_non_using_visible_column_in_prefix(
            graph,
            scope,
            scope.columns.len(),
            unresolved,
            case_sensitive,
        );
    let prefer_visible_only = !unresolved.is_metadata_column
        && scope_has_matching_visible_column_in_prefix(
            graph,
            scope,
            scope.columns.len(),
            unresolved,
            case_sensitive,
        );
    let mut count = 0usize;
    let mut seen_origins: Vec<(RelationId, u32)> = Vec::new();
    for column in &scope.columns {
        if (!prefer_non_using_visible || !column.hidden_using_key)
            && column_matches_unresolved_visibility(
                column,
                unresolved.is_metadata_column,
                prefer_visible_only,
            )
            && column_matches_target(
                graph,
                column,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
            && graph
                .symbols()
                .matches(column.name, unresolved.name, case_sensitive)
        {
            if let Some(orig) = column.origin {
                if !contains_origin(seen_origins.as_slice(), orig) {
                    seen_origins.push(orig);
                    count += 1;
                }
            } else {
                count += 1;
            }
        }
    }
    count
}

pub(crate) fn find_first_matching_column_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let prefer_visible_only = !unresolved.is_metadata_column
        && scope_has_matching_visible_column_in_prefix(
            graph,
            scope,
            scope.columns.len(),
            unresolved,
            case_sensitive,
        );
    for (i, column) in scope.columns.iter().enumerate() {
        if column_matches_unresolved_visibility(
            column,
            unresolved.is_metadata_column,
            prefer_visible_only,
        ) && column_matches_target(
            graph,
            column,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(column.name, unresolved.name, case_sensitive)
        {
            return Some(i);
        }
    }
    None
}

pub(crate) fn find_same_origin_matching_column_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let prefer_non_using_visible = !unresolved.is_metadata_column
        && scope_has_matching_non_using_visible_column_in_prefix(
            graph,
            scope,
            scope.columns.len(),
            unresolved,
            case_sensitive,
        );
    let prefer_visible_only = !unresolved.is_metadata_column
        && scope_has_matching_visible_column_in_prefix(
            graph,
            scope,
            scope.columns.len(),
            unresolved,
            case_sensitive,
        );
    let mut first_index = None;
    let mut expected_origin = None;
    let mut all_same = true;
    let mut i = 0usize;
    while i < scope.columns.len() && all_same {
        let column = &scope.columns[i];
        if (!prefer_non_using_visible || !column.hidden_using_key)
            && column_matches_unresolved_visibility(
                column,
                unresolved.is_metadata_column,
                prefer_visible_only,
            )
            && column_matches_target(
                graph,
                column,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
            && graph
                .symbols()
                .matches(column.name, unresolved.name, case_sensitive)
        {
            match (expected_origin, column.origin) {
                (None, Some(column_origin)) => {
                    first_index = Some(i);
                    expected_origin = Some(column_origin);
                }
                (Some(expected), Some(column_origin)) if expected == column_origin => {}
                _ => {
                    all_same = false;
                }
            }
        }
        i += 1;
    }
    if all_same { first_index } else { None }
}

pub(crate) fn find_unique_matching_column_in_prefix(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    prefix_len: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let prefer_non_using_visible = !unresolved.is_metadata_column
        && scope_has_matching_non_using_visible_column_in_prefix(
            graph,
            scope,
            prefix_len,
            unresolved,
            case_sensitive,
        );
    let prefer_visible_only = !unresolved.is_metadata_column
        && scope_has_matching_visible_column_in_prefix(
            graph,
            scope,
            prefix_len,
            unresolved,
            case_sensitive,
        );
    let mut found = None;
    let mut count = 0usize;
    let mut i = 0usize;
    while i < prefix_len && i < scope.columns.len() {
        let column = &scope.columns[i];
        if (!prefer_non_using_visible || !column.hidden_using_key)
            && column_matches_unresolved_visibility(
                column,
                unresolved.is_metadata_column,
                prefer_visible_only,
            )
            && column_matches_target(
                graph,
                column,
                unresolved.qualifier.as_slice(),
                unresolved.plan_id,
                case_sensitive,
            )
            && graph
                .symbols()
                .matches(column.name, unresolved.name, case_sensitive)
        {
            count += 1;
            if count == 1 {
                found = Some(i);
            }
        }
        i += 1;
    }
    if count == 1 { found } else { None }
}

pub(crate) fn unresolved_col_resolves_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    if count_matching_columns_in_scope(graph, scope, unresolved, case_sensitive) > 0 {
        return true;
    }
    if !unresolved.qualifier.is_empty() {
        let root_name = unresolved.qualifier[0];
        let mut found = false;
        let mut i = 0usize;
        while i < scope.columns.len() && !found {
            let column = &scope.columns[i];
            let plan_id_ok = match unresolved.plan_id {
                Some(pid) => column.has_plan_id(pid),
                None => true,
            };
            if plan_id_ok
                && graph
                    .symbols()
                    .matches(column.name, root_name, case_sensitive)
            {
                found = true;
            }
            i += 1;
        }
        return found;
    }
    false
}

pub(crate) fn fill_scope_types_from_schema(scope: &mut ScopeInfo, schema: &RelationSchema) {
    let mut i = 0usize;
    while i < scope.columns.len() && i < schema.attributes.len() {
        if scope.columns[i].data_type.is_none() {
            scope.columns[i].data_type = Some(schema.attributes[i].field.data_type);
        }
        i += 1;
    }
}

pub(crate) fn build_project_output_scope(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    output_names: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<ScopeInfo> {
    let mut columns = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let out_name = if i < output_names.len() {
            output_names[i]
        } else {
            continue;
        };
        let (preserved, has_alias, expr_data_type) = match item {
            SelectItem::Expression {
                expression, alias, ..
            } => {
                let shape_data_type = infer_struct_shape_data_type(graph, *expression)?;
                let data_type = match shape_data_type {
                    Some(data_type) => Some(data_type),
                    None => {
                        if expr_is_map_producing(graph, *expression, input_scope, case_sensitive) {
                            Some(build_placeholder_map_type(graph)?)
                        } else {
                            None
                        }
                    }
                };
                (
                    extract_passthrough_scoped_column(graph, *expression, input_scope),
                    alias.is_some(),
                    data_type,
                )
            }
            _ => (None, false, None),
        };
        match preserved {
            Some(mut column) => {
                column.hidden_metadata = false;
                column.hidden_using_key = false;
                if column.data_type.is_none() {
                    column.data_type = expr_data_type;
                }
                if has_alias {
                    column.name = out_name;
                    column.qualifier = Vec::new();
                    column.plan_ids = Vec::new();
                    column.origin = None;
                }
                columns.push(column);
            }
            None => {
                let mut column = ScopedColumn::plain(out_name);
                column.data_type = expr_data_type;
                columns.push(column);
            }
        }
    }
    Ok(ScopeInfo {
        columns,
        transparent_parent: None,
    })
}

pub(crate) fn extract_passthrough_scoped_column(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
) -> Option<ScopedColumn> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return None;
    };
    if let Some(idx) = unresolved.resolved_index
        && idx < input_scope.columns.len()
    {
        return Some(input_scope.columns[idx].clone());
    }
    None
}

fn build_placeholder_map_type(graph: &mut PlanGraph) -> PlanResult<DataTypeId> {
    let null_type = graph.add_data_type(DataType::Null)?;
    let entry_name = graph.intern_symbol("entries")?;
    let key_name = graph.intern_symbol("key")?;
    let value_name = graph.intern_symbol("value")?;
    graph.add_data_type(DataType::Map {
        entry_name,
        key: Field::new(key_name, null_type, false),
        value: Field::new(value_name, null_type, true),
        keys_sorted: false,
    })
}

pub(crate) fn infer_struct_shape_data_type(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(data_type) = infer_direct_struct_data_type(graph, expr_id)? {
        return Ok(Some(data_type));
    }
    let Some(call_name_symbol) = extract_expr_call_name_symbol(graph, expr_id) else {
        return Ok(None);
    };
    let Some(call_name) = graph.symbols().get(call_name_symbol) else {
        return Ok(None);
    };
    if !call_name.eq_ignore_ascii_case("array") {
        return Ok(None);
    }
    let first_argument = match graph.expression(expr_id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::FunctionCall(call) if !call.arguments.is_empty() => {
                call.arguments[0].expression
            }
            _ => return Ok(None),
        },
        None => return Ok(None),
    };
    let Some(element_data_type) = infer_direct_struct_data_type(graph, first_argument)? else {
        return Ok(None);
    };
    let item_symbol = graph.intern_symbol("item")?;
    let list_data_type = graph.add_data_type(DataType::List {
        item: Field::new(item_symbol, element_data_type, true),
    })?;
    Ok(Some(list_data_type))
}

fn infer_direct_struct_data_type(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(data_type) = extract_expression_ready_data_type(graph, expr_id) {
        return Ok(Some(data_type));
    }
    if let Some(data_type) = extract_literal_or_cast_data_type(graph, expr_id) {
        return Ok(Some(data_type));
    }
    if let Some(names) = extract_function_syntax_output_fields(graph, expr_id) {
        let data_type = build_placeholder_struct_type(graph, names.as_slice())?;
        return Ok(Some(data_type));
    }
    let Some(is_struct) = classify_struct_constructor(graph, expr_id) else {
        return Ok(None);
    };
    let Some(arguments) = extract_function_call_arguments(graph, expr_id) else {
        return Ok(None);
    };
    if is_struct {
        let names = collect_struct_call_field_names(graph, arguments.as_slice())?;
        let data_type = build_placeholder_struct_type(graph, names.as_slice())?;
        Ok(Some(data_type))
    } else {
        match collect_named_struct_field_names(graph, arguments.as_slice()) {
            Some(names) => {
                let data_type = build_placeholder_struct_type(graph, names.as_slice())?;
                Ok(Some(data_type))
            }
            None => Ok(None),
        }
    }
}

fn extract_expression_ready_data_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<DataTypeId> {
    let field = graph.expression_field(expr_id)?;
    Some(field.data_type)
}

fn extract_literal_or_cast_data_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<DataTypeId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Literal(literal) => Some(literal.data_type),
        ExpressionKind::Cast(cast) => Some(cast.target_type),
        _ => None,
    }
}

fn extract_expr_call_name_symbol(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    extract_call_name_symbol(graph, &call.function)
}

fn extract_function_call_arguments(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Vec<CallArgument>> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::FunctionCall(call) => Some(call.arguments.clone()),
        _ => None,
    }
}

fn classify_struct_constructor(graph: &PlanGraph, expr_id: ExpressionId) -> Option<bool> {
    let call_name_symbol = extract_expr_call_name_symbol(graph, expr_id)?;
    let call_name = graph.symbols().get(call_name_symbol)?;
    if call_name.eq_ignore_ascii_case("struct") {
        Some(true)
    } else if call_name.eq_ignore_ascii_case("named_struct") {
        Some(false)
    } else {
        None
    }
}

fn collect_struct_call_field_names(
    graph: &mut PlanGraph,
    arguments: &[CallArgument],
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let name = resolve_struct_argument_field_name(graph, &arguments[i], i)?;
        names.push(name);
        i += 1;
    }
    Ok(names)
}

fn resolve_struct_argument_field_name(
    graph: &mut PlanGraph,
    argument: &CallArgument,
    index: usize,
) -> PlanResult<SymbolId> {
    match argument.name {
        Some(symbol) => Ok(symbol),
        None => derive_expression_name(graph, argument.expression, index),
    }
}

fn collect_named_struct_field_names(
    graph: &PlanGraph,
    arguments: &[CallArgument],
) -> Option<Vec<SymbolId>> {
    if arguments.is_empty() || (arguments.len() / 2) * 2 != arguments.len() {
        return None;
    }
    let mut names = Vec::with_capacity(arguments.len() / 2);
    let mut i = 0usize;
    let mut ok = true;
    while i < arguments.len() && ok {
        match extract_utf8_literal_symbol(graph, arguments[i].expression) {
            Some(symbol) => names.push(symbol),
            None => ok = false,
        }
        i += 2;
    }
    if ok { Some(names) } else { None }
}

fn build_placeholder_struct_type(
    graph: &mut PlanGraph,
    field_names: &[SymbolId],
) -> PlanResult<DataTypeId> {
    let null_type = graph.add_data_type(DataType::Null)?;
    let mut fields = Vec::with_capacity(field_names.len());
    for &name in field_names {
        fields.push(Field::new(name, null_type, true));
    }
    graph.add_data_type(DataType::Struct { fields })
}
