// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, CastExpression, ColumnReference, DataType, DataTypeId, Deferred,
    Expression, ExpressionId, ExpressionKind, Field, GetStructField, Origin, PlanGraph, RelationId,
    RelationKind, RelationSchema, SelectItem, SymbolId, SymbolTable, TypedValue, UnresolvedColumn,
    Value,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::helpers::rebuild_expression_preserving_bound_fn;
use crate::analysis::resolve_columns::ResolveColumnsRelationRewriter;
use crate::analysis::resolve_columns::scope::is_outer_index_sentinel;

impl ResolveColumnsRelationRewriter {
    pub(crate) fn resolve_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
        lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    ) -> PlanResult<ExpressionId> {
        self.resolve_expression_with_options(
            graph,
            root,
            input_schema,
            lateral_aliases,
            false,
            false,
        )
    }

    pub(crate) fn resolve_expression_with_options(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
        lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
        strict_qualifiers: bool,
        allow_default_keyword: bool,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = ResolveColumnsExpressionRewriter {
            input_schema,
            lateral_aliases,
            mapped_relations: self.mapped_relations.as_slice(),
            case_sensitive: self.case_sensitive,
            allow_deferred_outer: self.allow_deferred_outer,
            strict_qualifiers,
            allow_default_keyword,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }
}

struct ResolveColumnsExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    lateral_aliases: Option<&'a [(SymbolId, AttributeId)]>,
    mapped_relations: &'a [Option<RelationId>],
    case_sensitive: bool,
    allow_deferred_outer: bool,
    strict_qualifiers: bool,
    allow_default_keyword: bool,
}

fn resolve_unqualified_column(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    case_sensitive: bool,
    allow_default_keyword: bool,
    allow_deferred_outer: bool,
    unresolved: UnresolvedColumn,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if let Some(attribute_id) =
        find_visible_column_optional(graph, input_schema, unresolved.name, case_sensitive, origin)?
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
            origin,
        ));
    }
    if let Some(laterals) = lateral_aliases
        && let Some(alias_attribute_id) =
            find_lateral_alias(graph, laterals, unresolved.name, case_sensitive)
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(alias_attribute_id)),
            origin,
        ));
    }
    if let Some(attribute_id) =
        find_column_optional(graph, input_schema, unresolved.name, case_sensitive, origin)?
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
            origin,
        ));
    }
    if let Some(function_expr) = try_resolve_literal_function(graph, unresolved.name, origin)? {
        return Ok(function_expr);
    }
    if allow_default_keyword
        && unresolved.qualifier.is_empty()
        && unresolved.plan_id.is_none()
        && !unresolved.is_metadata_column
        && graph
            .symbols()
            .get(unresolved.name)
            .is_some_and(|text| text.eq_ignore_ascii_case("DEFAULT"))
    {
        return graph.add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin));
    }
    if allow_deferred_outer {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
            origin,
        ));
    }
    Err(PlanError::UnresolvedColumn { origin })
}

fn try_resolve_qualified_lateral(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    case_sensitive: bool,
    qualifier: &[SymbolId],
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(laterals) = lateral_aliases else {
        return Ok(None);
    };
    if qualifier.is_empty() {
        return Ok(None);
    }
    let root_symbol = qualifier[0];
    if schema_has_visible_name(graph, input_schema, root_symbol, case_sensitive) {
        return Ok(None);
    }
    let Some(alias_attribute_id) = find_lateral_alias(graph, laterals, root_symbol, case_sensitive)
    else {
        return Ok(None);
    };
    let root_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(alias_attribute_id)),
        origin,
    ))?;
    let path = build_qualified_extract_path(qualifier, name);
    let extracted = build_extract_value_chain(graph, root_expr, path.as_slice(), origin)?;
    Ok(Some(extracted))
}

impl ExpressionRewriter for ResolveColumnsExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let saved_field = expression.field;
        let saved_properties = expression.properties;
        match expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    // 0. Honor exact positional disambiguation resolved during desugaring.
                    if let Some(idx) = unresolved.resolved_index
                        && idx < self.input_schema.attributes.len()
                    {
                        let attribute_id = self.input_schema.attributes[idx].id;
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                            origin,
                        ));
                    }
                    // Defer outer-indexed references tagged during desugaring until outer binding.
                    if is_outer_index_sentinel(graph, unresolved.qualifier.as_slice()) {
                        if self.allow_deferred_outer {
                            return graph.add_expression(Expression::new(
                                ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                                origin,
                            ));
                        }
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    // If a bound `plan_id` reference failed to match in desugaring (e.g. across an
                    // explicit alias or set-operation boundary), do not silently bind to an
                    // unrelated column by name.
                    if unresolved.plan_id.is_some() {
                        if self.allow_deferred_outer {
                            return graph.add_expression(Expression::new(
                                ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                                origin,
                            ));
                        }
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    // 1. Try direct unqualified column lookup when qualifier is empty.
                    if unresolved.qualifier.is_empty() {
                        return resolve_unqualified_column(
                            graph,
                            self.input_schema,
                            self.lateral_aliases,
                            self.case_sensitive,
                            self.allow_default_keyword,
                            self.allow_deferred_outer,
                            unresolved,
                            origin,
                        );
                    }
                    // Qualified reference: try lateral alias struct extraction first when no
                    // visible input column shares the root name.
                    if let Some(lateral_expr) = try_resolve_qualified_lateral(
                        graph,
                        self.input_schema,
                        self.lateral_aliases,
                        self.case_sensitive,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        origin,
                    )? {
                        return Ok(lateral_expr);
                    }
                    // Try struct field navigation first (`col.field.sub`).
                    if let Some(struct_expression) = try_resolve_struct_path(
                        graph,
                        self.input_schema,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        self.case_sensitive,
                        self.allow_deferred_outer,
                        origin,
                    )? {
                        return Ok(struct_expression);
                    }
                    // Try exact literal dotted column name (e.g. `b.foo` from `select(df.b["foo"])`).
                    if let Some(attribute_id) = try_find_dotted_column(
                        graph,
                        self.input_schema,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        self.case_sensitive,
                        origin,
                    )? {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                            origin,
                        ));
                    }
                    // When an unknown qualifier survived desugaring inside a query with subqueries,
                    // defer it for outer-scope correlation rather than stripping it onto an inner
                    // table with the same column name (e.g. `l2.l_suppkey <> l1.l_suppkey`).
                    if self.allow_deferred_outer {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                            origin,
                        ));
                    }
                    let _ = self.strict_qualifiers;
                    Err(PlanError::UnresolvedColumn { origin })
                }
                ColumnReference::Resolved(attribute_id) => {
                    if self.input_schema.find_attribute(attribute_id).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        origin,
                    ))
                }
                ColumnReference::Bound { attribute, .. } => {
                    if self.input_schema.find_attribute(attribute).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                        origin,
                    ))
                }
            },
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
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_resolve_subquery(self.mapped_relations, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_resolve_subquery(self.mapped_relations, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists { subquery, negated },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: left,
                subquery,
                negated,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let subquery = remap_resolve_subquery(self.mapped_relations, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: left,
                        subquery,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::LambdaVariable { name, id } => {
                if name.len() > 1 {
                    let base = graph.add_expression(Expression::new(
                        ExpressionKind::LambdaVariable {
                            name: vec![name[0]],
                            id,
                        },
                        origin,
                    ))?;
                    build_extract_value_chain(graph, base, &name[1..], origin)
                } else {
                    graph.add_expression(Expression::new(
                        ExpressionKind::LambdaVariable { name, id },
                        origin,
                    ))
                }
            }
            other => rebuild_expression_preserving_bound_fn(
                graph,
                other,
                saved_field,
                saved_properties,
                mapped,
                origin,
            ),
        }
    }
}

pub(crate) fn is_null_or_map_data_type(graph: &PlanGraph, data_type: DataTypeId) -> bool {
    matches!(
        graph.data_type(data_type),
        Some(DataType::Null)
            | Some(DataType::Map { .. })
            | Some(DataType::List { .. })
            | Some(DataType::LargeList { .. })
            | Some(DataType::FixedSizeList { .. })
    )
}

pub(crate) fn build_extract_value_chain(
    graph: &mut PlanGraph,
    mut current_expr: ExpressionId,
    path: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    for &field_name in path {
        current_expr =
            append_extract_value_step(graph, current_expr, utf8_type, field_name, origin)?;
    }
    Ok(current_expr)
}

pub(crate) fn resolve_struct_field_steps(
    graph: &PlanGraph,
    mut current_type: DataTypeId,
    path: &[SymbolId],
    case_sensitive: bool,
) -> Option<Vec<(u32, SymbolId)>> {
    let mut steps = Vec::with_capacity(path.len());
    for &field_name in path {
        let (field_index, field_type) =
            find_struct_field(graph, current_type, field_name, case_sensitive)?;
        steps.push((field_index, field_name));
        current_type = field_type;
    }
    Some(steps)
}

pub(crate) fn find_lateral_alias(
    graph: &PlanGraph,
    laterals: &[(SymbolId, AttributeId)],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<AttributeId> {
    for &(alias_name, attribute_id) in laterals {
        if graph.symbols().matches(alias_name, name, case_sensitive) {
            return Some(attribute_id);
        }
    }
    None
}

pub(crate) fn resolved_column_attribute(
    graph: &PlanGraph,
    id: ExpressionId,
    child_schema: &RelationSchema,
) -> Option<Attribute> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) = expression.kind else {
        return None;
    };
    let attribute = child_schema.find_attribute(attribute_id)?;
    Some(attribute.clone())
}

pub(crate) fn schema_has_visible_name(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for attribute in &schema.attributes {
        if !is_hidden_metadata_field(graph, &attribute.field)
            && graph
                .symbols()
                .matches(attribute.field.name, name, case_sensitive)
        {
            return true;
        }
    }
    false
}

pub(crate) fn find_visible_column_optional(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut primary = None;
    let mut primary_ambiguous = false;
    let mut evolved = None;
    let mut evolved_ambiguous = false;
    for attribute in &schema.attributes {
        if !is_hidden_metadata_field(graph, &attribute.field)
            && graph
                .symbols()
                .matches(attribute.field.name, name, case_sensitive)
        {
            if is_merge_evolved_target_field(graph, &attribute.field) {
                if evolved.is_some() {
                    evolved_ambiguous = true;
                } else {
                    evolved = Some(attribute.id);
                }
            } else if primary.is_some() {
                primary_ambiguous = true;
            } else {
                primary = Some(attribute.id);
            }
        }
    }
    if primary_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    if primary.is_some() {
        return Ok(primary);
    }
    if evolved_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(evolved)
}

pub(crate) fn find_column_optional(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut primary = None;
    let mut primary_ambiguous = false;
    let mut evolved = None;
    let mut evolved_ambiguous = false;
    for attribute in &schema.attributes {
        if graph
            .symbols()
            .matches(attribute.field.name, name, case_sensitive)
        {
            if is_merge_evolved_target_field(graph, &attribute.field) {
                if evolved.is_some() {
                    evolved_ambiguous = true;
                } else {
                    evolved = Some(attribute.id);
                }
            } else if primary.is_some() {
                primary_ambiguous = true;
            } else {
                primary = Some(attribute.id);
            }
        }
    }
    if primary_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    if primary.is_some() {
        return Ok(primary);
    }
    if evolved_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(evolved)
}

pub(crate) fn find_column(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<AttributeId> {
    match find_column_optional(graph, schema, name, case_sensitive, origin)? {
        Some(id) => Ok(id),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn build_qualified_extract_path(qualifier: &[SymbolId], name: SymbolId) -> Vec<SymbolId> {
    let mut path = Vec::with_capacity(qualifier.len());
    let mut qi = 1usize;
    while qi < qualifier.len() {
        path.push(qualifier[qi]);
        qi += 1;
    }
    path.push(name);
    path
}

fn try_resolve_struct_path(
    graph: &mut PlanGraph,
    schema: &RelationSchema,
    qualifier: &[SymbolId],
    leaf: SymbolId,
    case_sensitive: bool,
    allow_deferred_outer: bool,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if qualifier.is_empty() {
        return Ok(None);
    }
    let root_name = qualifier[0];
    let Some(root_attribute_id) =
        find_column_optional(graph, schema, root_name, case_sensitive, origin)?
    else {
        return Ok(None);
    };
    let Some(root_attribute) = schema.find_attribute(root_attribute_id) else {
        return Ok(None);
    };
    let root_type = root_attribute.field.data_type;
    let root_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(root_attribute_id)),
        origin,
    ))?;
    let mut path = Vec::with_capacity(qualifier.len());
    for &part in &qualifier[1..] {
        path.push(part);
    }
    path.push(leaf);
    if let Some(steps) =
        resolve_struct_field_steps(graph, root_type, path.as_slice(), case_sensitive)
    {
        let expression = build_struct_field_chain(graph, root_expr, steps.as_slice(), origin)?;
        return Ok(Some(expression));
    }
    if is_null_or_map_data_type(graph, root_type) {
        let expression = build_extract_value_chain(graph, root_expr, path.as_slice(), origin)?;
        return Ok(Some(expression));
    }
    // When `qualifier[0]` resolved to a struct column in scope (e.g. `_metadata`),
    // a missing field on that struct must NOT fall through to stripping the
    // qualifier onto an unrelated column with the same leaf name (e.g. `row_id`).
    if !allow_deferred_outer && is_struct_data_type(graph, root_type) {
        return Err(PlanError::UnresolvedColumn { origin });
    }
    Ok(None)
}

fn is_struct_data_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    let Some(t) = graph.data_type(dt) else {
        return false;
    };
    matches!(t, DataType::Struct { .. })
}

fn append_extract_value_step(
    graph: &mut PlanGraph,
    current_expr: ExpressionId,
    utf8_type: DataTypeId,
    field_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let value_id = graph.add_value(Value::Utf8(field_name))?;
    let extraction_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_type,
            value: Some(value_id),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child: current_expr,
            extraction: extraction_expr,
        },
        origin,
    ))
}

fn build_struct_field_chain(
    graph: &mut PlanGraph,
    mut current_expr: ExpressionId,
    steps: &[(u32, SymbolId)],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for &(field_index, field_name) in steps {
        current_expr = graph.add_expression(Expression::new(
            ExpressionKind::GetStructField(GetStructField {
                expression: current_expr,
                field_index,
                field_name,
            }),
            origin,
        ))?;
    }
    Ok(current_expr)
}

fn find_struct_field(
    graph: &PlanGraph,
    data_type_id: DataTypeId,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<(u32, DataTypeId)> {
    let fields = match graph.data_type(data_type_id) {
        Some(DataType::Struct { fields }) => fields.clone(),
        _ => return None,
    };
    find_struct_field_in_slice(graph.symbols(), fields.as_slice(), name, case_sensitive)
}

fn find_struct_field_in_slice(
    symbols: &SymbolTable,
    fields: &[Field],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<(u32, DataTypeId)> {
    for (i, field) in fields.iter().enumerate() {
        if symbols.matches(field.name, name, case_sensitive) {
            return Some((i as u32, field.data_type));
        }
    }
    None
}

fn try_resolve_literal_function(
    graph: &mut PlanGraph,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let text = graph.require_symbol(name, origin)?;
    let canonical = if text.eq_ignore_ascii_case("current_date") {
        Some("current_date")
    } else if text.eq_ignore_ascii_case("current_time") {
        Some("current_time")
    } else if text.eq_ignore_ascii_case("current_timestamp") {
        Some("current_timestamp")
    } else if text.eq_ignore_ascii_case("current_user")
        || text.eq_ignore_ascii_case("user")
        || text.eq_ignore_ascii_case("session_user")
    {
        Some("current_user")
    } else if text.eq_ignore_ascii_case("current_database")
        || text.eq_ignore_ascii_case("current_schema")
    {
        Some("current_database")
    } else if text.eq_ignore_ascii_case("current_catalog") {
        Some("current_catalog")
    } else {
        None
    };
    match canonical {
        Some(function_name) => {
            let symbol = graph.intern_symbol(function_name)?;
            let expression =
                graph.add_system_call(symbol, Vec::new(), false, None, None, Vec::new(), origin)?;
            Ok(Some(expression))
        }
        None => Ok(None),
    }
}

fn is_hidden_metadata_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(text) => text == "__sail_hidden_metadata",
        None => false,
    }
}

pub(crate) fn is_hidden_metadata_field(graph: &PlanGraph, field: &Field) -> bool {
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

pub(crate) fn symbol_equals_bytes(graph: &PlanGraph, sym: SymbolId, target: &[u8]) -> bool {
    let Some(s) = graph.symbols().get(sym) else {
        return false;
    };
    s.as_bytes() == target
}

pub(crate) fn is_unbound_project_metadata_field(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let entry = &field.metadata.entries[i];
        if is_hidden_metadata_key(graph, entry.key) {
            return symbol_equals_bytes(graph, entry.value, b"project");
        }
        i += 1;
    }
    false
}

fn contains_attribute_id(ids: &[AttributeId], target: AttributeId) -> bool {
    sail_plan_core::graph::remap::slice_contains(ids, &target)
}

fn collect_direct_resolved_attrs_no_subqueries(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    out: &mut Vec<AttributeId>,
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
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                if !contains_attribute_id(out.as_slice(), *attr_id) {
                    out.push(*attr_id);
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

pub(crate) fn upgrade_bound_project_metadata_in_schema(
    graph: &mut PlanGraph,
    schema: &mut RelationSchema,
    direct_exprs: &[ExpressionId],
) -> PlanResult<()> {
    let mut has_unbound = false;
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if is_unbound_project_metadata_field(graph, &schema.attributes[i].field) {
            has_unbound = true;
            break;
        }
        i += 1;
    }
    if !has_unbound || direct_exprs.is_empty() {
        return Ok(());
    }
    let mut used = Vec::new();
    collect_direct_resolved_attrs_no_subqueries(graph, direct_exprs, &mut used);
    if used.is_empty() {
        return Ok(());
    }
    let bound_val = graph.intern_symbol("project_bound")?;
    let mut a_i = 0usize;
    while a_i < schema.attributes.len() {
        let attr_id = schema.attributes[a_i].id;
        if contains_attribute_id(used.as_slice(), attr_id)
            && is_unbound_project_metadata_field(graph, &schema.attributes[a_i].field)
        {
            let mut e_i = 0usize;
            while e_i < schema.attributes[a_i].field.metadata.entries.len() {
                let key = schema.attributes[a_i].field.metadata.entries[e_i].key;
                if is_hidden_metadata_key(graph, key) {
                    schema.attributes[a_i].field.metadata.entries[e_i].value = bound_val;
                }
                e_i += 1;
            }
        }
        a_i += 1;
    }
    Ok(())
}

fn collect_used_attrs_in_expr_including_outer(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    out: &mut Vec<AttributeId>,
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
            ExpressionKind::Column(ColumnReference::Resolved(attr_id))
            | ExpressionKind::OuterReference { attribute: attr_id } => {
                if !contains_attribute_id(out.as_slice(), *attr_id) {
                    out.push(*attr_id);
                }
            }
            _ => expr.push_children(&mut stack),
        }
    }
}

fn mark_relation_subtree(graph: &PlanGraph, root: RelationId, marks: &mut [bool]) {
    let mut stack = vec![root];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= marks.len() || marks[idx] {
            continue;
        }
        marks[idx] = true;
        if let Some(rel) = graph.relation(rel_id) {
            rel.kind.push_inputs(&mut stack);
        }
    }
}

fn collect_used_attrs_outside_subtree(
    graph: &PlanGraph,
    excluded: &[bool],
    out: &mut Vec<AttributeId>,
) {
    let rel_count = graph.relations().len();
    let mut roots = Vec::new();
    let mut ri = 0usize;
    while ri < rel_count {
        if ri < excluded.len() && excluded[ri] {
            ri += 1;
            continue;
        }
        if let Some(rel) = graph.relation(RelationId(ri as u32)) {
            match &rel.kind {
                RelationKind::Project(p) => {
                    let schema_opt = match &rel.schema {
                        Deferred::Ready(s) => Some(s),
                        Deferred::Pending(_) => None,
                    };
                    let mut pi = 0usize;
                    while pi < p.items.len() {
                        let is_hidden_passthrough = match schema_opt {
                            Some(s) => {
                                pi < s.attributes.len()
                                    && is_hidden_metadata_field(graph, &s.attributes[pi].field)
                            }
                            None => false,
                        };
                        if !is_hidden_passthrough
                            && let SelectItem::Expression { expression, .. } = p.items[pi]
                        {
                            roots.push(expression);
                        }
                        pi += 1;
                    }
                }
                RelationKind::Distinct(_) => {}
                _ => {
                    rel.kind.push_root_expressions(&mut roots);
                }
            }
        }
        ri += 1;
    }
    collect_used_attrs_in_expr_including_outer(graph, roots.as_slice(), out);
}

fn schema_has_hidden_metadata_attr(graph: &PlanGraph, schema: &RelationSchema) -> bool {
    let mut a_i = 0usize;
    while a_i < schema.attributes.len() {
        if is_hidden_metadata_field(graph, &schema.attributes[a_i].field) {
            return true;
        }
        a_i += 1;
    }
    false
}

fn find_sql_distinct_metadata_candidate(
    graph: &PlanGraph,
    rel_id: RelationId,
) -> Option<(RelationId, RelationSchema, Origin)> {
    let rel = graph.relation(rel_id)?;
    let RelationKind::Distinct(d) = &rel.kind else {
        return None;
    };
    if d.on_expressions.is_some() {
        return None;
    }
    let Deferred::Ready(schema) = &rel.schema else {
        return None;
    };
    if !schema_has_hidden_metadata_attr(graph, schema) {
        return None;
    }
    Some((d.input, schema.clone(), rel.origin))
}

fn should_keep_distinct_metadata_attr(
    graph: &PlanGraph,
    attr: &Attribute,
    used: &[AttributeId],
) -> bool {
    if !is_hidden_metadata_field(graph, &attr.field) {
        return true;
    }
    contains_attribute_id(used, attr.id)
}

fn collect_distinct_metadata_key_attrs(
    graph: &PlanGraph,
    schema: &RelationSchema,
    used: &[AttributeId],
) -> Vec<AttributeId> {
    let mut key_attrs = Vec::new();
    let mut a_i = 0usize;
    while a_i < schema.attributes.len() {
        let attr = &schema.attributes[a_i];
        if should_keep_distinct_metadata_attr(graph, attr, used) {
            key_attrs.push(attr.id);
        }
        a_i += 1;
    }
    key_attrs
}

fn build_distinct_key_exprs(
    graph: &mut PlanGraph,
    key_attrs: &[AttributeId],
    int32_type: DataTypeId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut key_exprs = Vec::new();
    if key_attrs.is_empty() {
        let zero_val = graph.add_value(Value::Int32(0))?;
        let lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int32_type,
                value: Some(zero_val),
            }),
            origin,
        ))?;
        key_exprs.push(lit);
        return Ok(key_exprs);
    }
    let mut k_i = 0usize;
    while k_i < key_attrs.len() {
        let col = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(key_attrs[k_i])),
            origin,
        ))?;
        key_exprs.push(col);
        k_i += 1;
    }
    Ok(key_exprs)
}

#[expect(clippy::collapsible_if)]
fn resolve_one_sql_distinct_metadata_key(
    graph: &mut PlanGraph,
    rel_count: usize,
    ti: usize,
    int32_type: DataTypeId,
) -> PlanResult<()> {
    let rel_id = RelationId(ti as u32);
    let Some((dist_input, schema, origin)) = find_sql_distinct_metadata_candidate(graph, rel_id)
    else {
        return Ok(());
    };
    let mut excluded = vec![false; rel_count];
    excluded[ti] = true;
    mark_relation_subtree(graph, dist_input, excluded.as_mut_slice());
    let mut used = Vec::new();
    collect_used_attrs_outside_subtree(graph, excluded.as_slice(), &mut used);
    let key_attrs = collect_distinct_metadata_key_attrs(graph, &schema, used.as_slice());
    if key_attrs.len() < schema.attributes.len() {
        let key_exprs = build_distinct_key_exprs(graph, key_attrs.as_slice(), int32_type, origin)?;
        if let Some(slot) = graph.relation_mut(rel_id) {
            if let RelationKind::Distinct(ref mut d) = slot.kind {
                d.on_expressions = Some(key_exprs);
            }
        }
    }
    Ok(())
}

pub(crate) fn resolve_sql_distinct_metadata_keys(
    graph: &mut PlanGraph,
    int32_type: DataTypeId,
) -> PlanResult<()> {
    let rel_count = graph.relations().len();
    let mut ti = 0usize;
    while ti < rel_count {
        resolve_one_sql_distinct_metadata_key(graph, rel_count, ti, int32_type)?;
        ti += 1;
    }
    Ok(())
}

fn is_merge_evolved_target_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(key_text) => key_text == "__sail_merge_evolved_target",
        None => false,
    }
}

fn is_merge_evolved_target_field(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let key = field.metadata.entries[i].key;
        if is_merge_evolved_target_key(graph, key) {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::single_char_add_str)]
fn try_find_dotted_column(
    graph: &mut PlanGraph,
    schema: &RelationSchema,
    qualifier: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut joined = String::new();
    for &part in qualifier {
        if let Some(text) = graph.symbols().get(part) {
            joined.push_str(text);
            joined.push_str(".");
        } else {
            return Ok(None);
        }
    }
    let Some(name_text) = graph.symbols().get(name) else {
        return Ok(None);
    };
    joined.push_str(name_text);
    let symbol = graph.intern_symbol(joined.as_str())?;
    find_column_optional(graph, schema, symbol, case_sensitive, origin)
}

fn remap_resolve_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}
