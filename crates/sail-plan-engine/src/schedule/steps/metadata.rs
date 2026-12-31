// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ColumnReference, CommandId, CompactTableBuilder, ExpressionKind, Field, Metadata,
    MetadataEntry, Origin, PlanGraph, RelationId, Schema, SourceOption, SymbolId, UnresolvedColumn,
};

use crate::runtime::{DecodedSourceOption, SourceSchemaDescriptor};

pub(super) fn build_source_schema_descriptor(
    graph: &PlanGraph,
    schema: &Schema,
) -> PlanResult<SourceSchemaDescriptor> {
    let mut builder = CompactTableBuilder::new(graph.data_types().len(), graph.values().len());
    let fields = copy_schema_fields(&mut builder, graph, schema.fields.as_slice())?;
    let entries = copy_schema_metadata(&mut builder, graph, schema.metadata.entries.as_slice())?;
    let (symbols, data_types, _) = builder.into_parts();
    Ok(SourceSchemaDescriptor {
        symbols,
        data_types,
        schema: Schema {
            fields,
            metadata: Metadata { entries },
        },
    })
}

pub(super) fn collect_metadata_column_references(graph: &PlanGraph) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for expression in graph.expressions() {
        if let ExpressionKind::Column(ColumnReference::Unresolved(column)) = &expression.kind
            && let Some(parts) = extract_metadata_column_parts(graph, column)
        {
            out.push(parts);
        }
    }
    out
}

pub(super) fn build_symbol_list(
    graph: &PlanGraph,
    symbols: &[SymbolId],
) -> PlanResult<Vec<String>> {
    let mut list = Vec::with_capacity(symbols.len());
    for &symbol in symbols {
        list.push(graph.require_symbol_owned(symbol, Origin::none())?);
    }
    Ok(list)
}

pub(super) fn build_options(
    graph: &PlanGraph,
    options: &[SourceOption],
) -> PlanResult<Vec<DecodedSourceOption>> {
    let mut built = Vec::with_capacity(options.len());
    for option in options {
        let key = graph.require_symbol_owned(option.key, Origin::none())?;
        let value = graph.require_symbol_owned(option.value, Origin::none())?;
        built.push(DecodedSourceOption { key, value });
    }
    Ok(built)
}

pub(super) fn resolve_optional_symbol(
    graph: &PlanGraph,
    symbol: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<Option<String>> {
    match symbol {
        Some(symbol) => Ok(Some(graph.require_symbol_owned(symbol, origin)?)),
        None => Ok(None),
    }
}

pub(super) fn relation_origin(graph: &PlanGraph, relation_id: RelationId) -> Origin {
    match graph.relation(relation_id) {
        Some(relation) => relation.origin,
        None => Origin::none(),
    }
}

pub(super) fn command_origin(graph: &PlanGraph, command_id: CommandId) -> Origin {
    match graph.command(command_id) {
        Some(command) => command.origin,
        None => Origin::none(),
    }
}

fn copy_schema_fields(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    fields: &[Field],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        out.push(builder.copy_field(graph.symbols(), graph.data_types(), field)?);
    }
    Ok(out)
}

fn copy_schema_metadata(
    builder: &mut CompactTableBuilder,
    graph: &PlanGraph,
    entries: &[MetadataEntry],
) -> PlanResult<Vec<MetadataEntry>> {
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        out.push(MetadataEntry {
            key: builder.copy_symbol(graph.symbols(), entry.key)?,
            value: builder.copy_symbol(graph.symbols(), entry.value)?,
        });
    }
    Ok(out)
}

fn extract_metadata_column_parts(
    graph: &PlanGraph,
    column: &UnresolvedColumn,
) -> Option<Vec<String>> {
    let (mut parts, qualifier_is_metadata) =
        collect_qualifier_metadata_parts(graph, column.qualifier.as_slice())?;
    let name_text = graph.symbols().get(column.name)?;
    let name_is_metadata = starts_with_underscore(name_text);
    let is_metadata = column.is_metadata_column || qualifier_is_metadata || name_is_metadata;
    if !is_metadata {
        return None;
    }
    parts.push(String::from(name_text));
    Some(parts)
}

fn collect_qualifier_metadata_parts(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
) -> Option<(Vec<String>, bool)> {
    let mut parts = Vec::with_capacity(qualifier.len() + 1);
    let mut has_underscore = false;
    for &qualifier_symbol in qualifier {
        let part = graph.symbols().get(qualifier_symbol)?;
        if starts_with_underscore(part) {
            has_underscore = true;
        }
        parts.push(String::from(part));
    }
    Some((parts, has_underscore))
}

fn starts_with_underscore(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        false
    } else {
        bytes[0] == b'_'
    }
}
