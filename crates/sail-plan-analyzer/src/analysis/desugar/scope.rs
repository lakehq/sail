// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, ColumnReference, DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind,
    Field, Origin, PlanGraph, PlanRoot, Project, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem, SymbolId, SymbolTable, UnresolvedColumn,
};

use crate::analysis::desugar::generator::expr_is_map_producing;
use crate::analysis::desugar::helpers::{
    contains_symbol, derive_expression_name, extract_call_name_symbol, extract_utf8_literal_symbol,
    make_indexed_unresolved_col,
};

#[derive(Clone)]
pub(crate) struct ScopedColumn {
    pub(crate) name: SymbolId,
    pub(crate) qualifier: Vec<SymbolId>,
    pub(crate) plan_ids: Vec<i64>,
    pub(crate) data_type: Option<DataTypeId>,
    pub(crate) hidden_metadata: bool,
    pub(crate) hidden_using_key: bool,
    pub(crate) origin: Option<(RelationId, u32)>,
}

impl ScopedColumn {
    pub(crate) fn plain(name: SymbolId) -> Self {
        Self {
            name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        }
    }

    pub(crate) fn is_hidden(&self) -> bool {
        self.hidden_metadata || self.hidden_using_key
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
            columns.push(ScopedColumn {
                name: field.name,
                qualifier: qualifier.clone(),
                plan_ids: Vec::new(),
                data_type: Some(field.data_type),
                hidden_metadata: field_is_hidden_metadata(graph, field),
                hidden_using_key: false,
                origin: None,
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
                hidden_using_key: column.hidden_using_key,
                origin: column.origin,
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
                hidden_using_key: column.hidden_using_key,
                origin: column.origin,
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
        columns.push(ScopedColumn {
            name: attribute.field.name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: Some(attribute.field.data_type),
            hidden_metadata: field_is_hidden_metadata(graph, &attribute.field),
            hidden_using_key: false,
            origin: None,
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

fn field_is_hidden_metadata(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let key = field.metadata.entries[i].key;
        if is_hidden_metadata_key(graph, key) {
            return true;
        }
        i += 1;
    }
    false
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
    for column in &scope.columns {
        if column.hidden_metadata && contains_symbol(graph, aliases, column.name, case_sensitive) {
            let mut shadowed = column.clone();
            // Keep slot count aligned with the input schema while preventing name matches.
            shadowed.hidden_using_key = true;
            shadowed.qualifier = Vec::new();
            shadowed.plan_ids = Vec::new();
            columns.push(shadowed);
        } else {
            columns.push(column.clone());
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: scope.transparent_parent,
    }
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

fn column_origin_matches(origin: Option<(RelationId, u32)>, target: (RelationId, u32)) -> bool {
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

fn qualifier_matches_suffix(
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

pub(crate) fn count_matching_columns_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> usize {
    let mut count = 0usize;
    for column in &scope.columns {
        if column_matches_target(
            graph,
            column,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(column.name, unresolved.name, case_sensitive)
        {
            count += 1;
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
    for (i, column) in scope.columns.iter().enumerate() {
        if column_matches_target(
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
    let mut first_index = None;
    let mut expected_origin = None;
    let mut all_same = true;
    let mut i = 0usize;
    while i < scope.columns.len() && all_same {
        let column = &scope.columns[i];
        if column_matches_target(
            graph,
            column,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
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
    let mut found = None;
    let mut count = 0usize;
    let mut i = 0usize;
    while i < prefix_len && i < scope.columns.len() {
        let column = &scope.columns[i];
        if column_matches_target(
            graph,
            column,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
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

fn infer_struct_shape_data_type(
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
