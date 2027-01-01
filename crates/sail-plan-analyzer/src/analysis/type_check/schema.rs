// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, DataType, DataTypeId, Deferred, ExpressionComparePolicy, ExpressionId,
    ExpressionKind, Field, FunctionId, FunctionSyntax, GeneratorOutputShape, JoinKind, Metadata,
    MetadataEntry, Origin, PlanGraph, RelationSchema, SymbolId,
    expressions_equal_bound_display_key,
};

use crate::analysis::helpers::flatten_grouping_expressions;
use crate::analysis::type_check::coercion::{
    find_common_type, find_common_type_with_options, symbol_equals_bytes,
};
use crate::analysis::type_check::{clone_expression_field, strip_column_metadata};

pub(crate) fn compute_set_op_columns(
    graph: &mut PlanGraph,
    left_attributes: &[Attribute],
    right_attributes: &[Attribute],
    existing_attributes: &[Attribute],
    allow_missing_struct_fields: bool,
    origin: Origin,
) -> PlanResult<(Vec<DataTypeId>, Vec<Attribute>, bool, bool)> {
    let mut common_types = Vec::with_capacity(left_attributes.len());
    let mut out_attributes = Vec::with_capacity(left_attributes.len());
    let mut need_left_cast = false;
    let mut need_right_cast = false;
    for i in 0..left_attributes.len() {
        let (common, out_attribute, left_cast, right_cast) = compute_single_set_op_column(
            graph,
            &left_attributes[i],
            &right_attributes[i],
            existing_attributes.get(i),
            allow_missing_struct_fields,
            origin,
        )?;
        if left_cast {
            need_left_cast = true;
        }
        if right_cast {
            need_right_cast = true;
        }
        common_types.push(common);
        out_attributes.push(out_attribute);
    }
    Ok((
        common_types,
        out_attributes,
        need_left_cast,
        need_right_cast,
    ))
}

fn compute_single_set_op_column(
    graph: &mut PlanGraph,
    left_attribute: &Attribute,
    right_attribute: &Attribute,
    existing: Option<&Attribute>,
    allow_missing_struct_fields: bool,
    origin: Origin,
) -> PlanResult<(DataTypeId, Attribute, bool, bool)> {
    let common_opt = if allow_missing_struct_fields {
        find_common_type_with_options(
            graph,
            left_attribute.field.data_type,
            right_attribute.field.data_type,
            false,
            true,
        )?
    } else {
        find_common_type(
            graph,
            left_attribute.field.data_type,
            right_attribute.field.data_type,
        )?
    };
    let Some(common) = common_opt else {
        return Err(PlanError::TypeMismatch { origin });
    };
    let out_id = match existing {
        Some(attribute) => attribute.id,
        None => graph.allocate_attribute_id()?,
    };
    let out_attribute = Attribute {
        id: out_id,
        field: Field {
            name: left_attribute.field.name,
            data_type: common,
            nullable: left_attribute.field.nullable || right_attribute.field.nullable,
            metadata: left_attribute.field.metadata.clone(),
        },
    };
    Ok((
        common,
        out_attribute,
        left_attribute.field.data_type != common,
        right_attribute.field.data_type != common,
    ))
}

pub(crate) fn compute_value_row_column_types(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing_attributes: &[Attribute],
) -> PlanResult<(Vec<DataTypeId>, Vec<bool>)> {
    let mut column_types = Vec::with_capacity(existing_attributes.len());
    let mut column_nullable = Vec::with_capacity(existing_attributes.len());
    for (col_idx, attribute) in existing_attributes.iter().enumerate() {
        let (data_type, nullable) =
            compute_single_value_column_type(graph, rows, col_idx, attribute.field.data_type)?;
        column_types.push(data_type);
        column_nullable.push(nullable);
    }
    Ok((column_types, column_nullable))
}

fn compute_single_value_column_type(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    column_index: usize,
    default_type: DataTypeId,
) -> PlanResult<(DataTypeId, bool)> {
    let mut common = None;
    let mut nullable = false;
    for row in rows {
        let (next_common, next_nullable) =
            step_value_column_type(graph, row.as_slice(), column_index, common, nullable)?;
        common = next_common;
        nullable = next_nullable;
    }
    Ok((common.unwrap_or(default_type), nullable))
}

fn step_value_column_type(
    graph: &mut PlanGraph,
    row: &[ExpressionId],
    column_index: usize,
    common: Option<DataTypeId>,
    nullable: bool,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let Some(&expression_id) = row.get(column_index) else {
        return Ok((common, nullable));
    };
    let Some(field) = graph.expression_field(expression_id) else {
        return Ok((common, nullable));
    };
    let field_type = field.data_type;
    let next_nullable = nullable || field.nullable;
    let next_common = match common {
        None => Some(field_type),
        Some(previous) => find_common_type(graph, previous, field_type)?,
    };
    Ok((next_common, next_nullable))
}

pub(crate) fn build_value_row_attributes(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing_attributes: &[Attribute],
    column_types: &[DataTypeId],
    column_nullable: &[bool],
) -> PlanResult<Vec<Attribute>> {
    let mut attributes = Vec::with_capacity(existing_attributes.len());
    let mut col_idx = 0usize;
    while col_idx < existing_attributes.len() {
        attributes.push(build_single_value_row_attribute(
            graph,
            rows,
            &existing_attributes[col_idx],
            col_idx,
            column_types[col_idx],
            column_nullable[col_idx],
        )?);
        col_idx += 1;
    }
    Ok(attributes)
}

fn build_single_value_row_attribute(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing: &Attribute,
    column_index: usize,
    data_type: DataTypeId,
    nullable: bool,
) -> PlanResult<Attribute> {
    let metadata = if existing.field.metadata.entries.is_empty() {
        common_value_column_type_metadata(graph, rows, column_index)?
    } else {
        existing.field.metadata.clone()
    };
    Ok(Attribute {
        id: existing.id,
        field: Field {
            name: existing.field.name,
            data_type,
            nullable,
            metadata,
        },
    })
}

fn metadata_entries_equal(left: &Metadata, right: &Metadata) -> bool {
    if left.entries.len() != right.entries.len() {
        return false;
    }
    let mut i = 0usize;
    while i < left.entries.len() {
        if left.entries[i].key != right.entries[i].key
            || left.entries[i].value != right.entries[i].value
        {
            return false;
        }
        i += 1;
    }
    true
}

fn value_cell_type_metadata(
    graph: &PlanGraph,
    row: &[ExpressionId],
    column_index: usize,
) -> Option<Metadata> {
    let expression_id = *row.get(column_index)?;
    let field = graph.expression_field(expression_id)?;
    let data_type = graph.data_type(field.data_type)?;
    if *data_type == DataType::Null {
        None
    } else {
        Some(strip_column_metadata(graph, &field.metadata))
    }
}

fn step_value_column_type_metadata(
    candidate: Option<Metadata>,
    conflict: bool,
    next: Option<Metadata>,
) -> (Option<Metadata>, bool) {
    let Some(metadata) = next else {
        return (candidate, conflict);
    };
    match candidate {
        None => (Some(metadata), conflict),
        Some(previous) => {
            let next_conflict = conflict || !metadata_entries_equal(&previous, &metadata);
            (Some(previous), next_conflict)
        }
    }
}

fn bytes_match_at(haystack: &[u8], needle: &[u8], offset: usize) -> bool {
    let mut j = 0usize;
    while j < needle.len() {
        if haystack[offset + j] != needle[j] {
            return false;
        }
        j += 1;
    }
    true
}

fn bytes_contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || needle.len() > haystack.len() {
        return needle.is_empty();
    }
    let limit = haystack.len() - needle.len();
    let mut i = 0usize;
    while i <= limit {
        if bytes_match_at(haystack, needle, i) {
            return true;
        }
        i += 1;
    }
    false
}

fn parse_spark_interval_json_bounds(raw: &str) -> Option<(bool, u8, u8)> {
    let raw_bytes = raw.as_bytes();
    let is_day_time = if bytes_contains_subslice(raw_bytes, b"\"dayTime\"") {
        true
    } else if bytes_contains_subslice(raw_bytes, b"\"yearMonth\"") {
        false
    } else {
        return None;
    };
    let start = extract_interval_field_rank(raw_bytes, b"\"startField\"")?;
    let end = extract_interval_field_rank(raw_bytes, b"\"endField\"")?;
    Some((is_day_time, start, end))
}

fn match_interval_field_rank_bytes(val: &[u8]) -> Option<u8> {
    if val == b"year" {
        return Some(0);
    }
    if val == b"month" {
        return Some(1);
    }
    if val == b"day" {
        return Some(2);
    }
    if val == b"hour" {
        return Some(3);
    }
    if val == b"minute" {
        return Some(4);
    }
    if val == b"second" {
        return Some(5);
    }
    None
}

fn extract_interval_field_rank(bytes: &[u8], kbytes: &[u8]) -> Option<u8> {
    let mut i = 0usize;
    while i + kbytes.len() <= bytes.len() {
        if bytes_match_at(bytes, kbytes, i) {
            let mut k = i + kbytes.len();
            while k < bytes.len() && bytes[k] != b':' {
                k += 1;
            }
            if k >= bytes.len() {
                return None;
            }
            k += 1;
            while k < bytes.len() && bytes[k] != b'"' {
                k += 1;
            }
            if k >= bytes.len() {
                return None;
            }
            let val_start = k + 1;
            let mut val_end = val_start;
            while val_end < bytes.len() && bytes[val_end] != b'"' {
                val_end += 1;
            }
            return match_interval_field_rank_bytes(&bytes[val_start..val_end]);
        }
        i += 1;
    }
    None
}

fn interval_rank_name(rank: u8) -> &'static str {
    match rank {
        0 => "year",
        1 => "month",
        2 => "day",
        3 => "hour",
        4 => "minute",
        _ => "second",
    }
}

fn push_json_str_field(out: &mut String, key: &str, value: &str, leading_comma: bool) {
    if leading_comma {
        out.push(',');
    }
    out.push('"');
    out.push_str(key);
    out.push('"');
    out.push(':');
    out.push('"');
    out.push_str(value);
    out.push('"');
}

fn format_spark_interval_json(is_day_time: bool, start: u8, end: u8) -> String {
    let mut out = String::from("{");
    let unit = if is_day_time { "dayTime" } else { "yearMonth" };
    push_json_str_field(&mut out, "unit", unit, false);
    push_json_str_field(&mut out, "startField", interval_rank_name(start), true);
    push_json_str_field(&mut out, "endField", interval_rank_name(end), true);
    out.push('}');
    out
}

fn find_spark_interval_metadata_value(graph: &PlanGraph, field: &Field) -> Option<SymbolId> {
    let mut e = 0usize;
    while e < field.metadata.entries.len() {
        let entry = field.metadata.entries[e];
        if symbol_equals_bytes(graph, entry.key, b"SAIL::spark::interval") {
            return Some(entry.value);
        }
        e += 1;
    }
    None
}

#[expect(clippy::question_mark)]
fn extract_row_interval_bounds(
    graph: &PlanGraph,
    row: &[ExpressionId],
    col_idx: usize,
) -> Option<Option<(bool, u8, u8)>> {
    if col_idx >= row.len() {
        return Some(None);
    }
    let expr_id = row[col_idx];
    let Some(field) = graph.expression_field(expr_id) else {
        return Some(None);
    };
    let Some(dt) = graph.data_type(field.data_type) else {
        return Some(None);
    };
    if matches!(dt, DataType::Null) {
        return Some(None);
    }
    let Some(val_sym) = find_spark_interval_metadata_value(graph, field) else {
        return None;
    };
    let Some(raw) = graph.symbols().get(val_sym) else {
        return None;
    };
    let Some(bounds) = parse_spark_interval_json_bounds(raw) else {
        return None;
    };
    Some(Some(bounds))
}

#[expect(clippy::question_mark)]
fn combine_interval_bounds(
    rows: &[Vec<ExpressionId>],
    graph: &PlanGraph,
    col_idx: usize,
) -> Option<(bool, u8, u8)> {
    let mut combined: Option<(bool, u8, u8)> = None;
    let mut r = 0usize;
    while r < rows.len() {
        let Some(row_bounds) = extract_row_interval_bounds(graph, rows[r].as_slice(), col_idx)
        else {
            return None;
        };
        if let Some((is_dt, s, en)) = row_bounds {
            combined = match combined {
                None => Some((is_dt, s, en)),
                Some((prev_dt, prev_s, prev_e)) => {
                    if prev_dt != is_dt {
                        return None;
                    }
                    let min_s = if s < prev_s { s } else { prev_s };
                    let max_e = if en > prev_e { en } else { prev_e };
                    Some((is_dt, min_s, max_e))
                }
            };
        }
        r += 1;
    }
    combined
}

fn try_widen_value_column_interval_metadata(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    col_idx: usize,
) -> PlanResult<Option<Metadata>> {
    let Some((is_dt, s, en)) = combine_interval_bounds(rows, graph, col_idx) else {
        return Ok(None);
    };
    let key = graph.intern_symbol("SAIL::spark::interval")?;
    let json = format_spark_interval_json(is_dt, s, en);
    let value = graph.intern_symbol(json.as_str())?;
    Ok(Some(Metadata {
        entries: vec![MetadataEntry { key, value }],
    }))
}

fn common_value_column_type_metadata(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    column_index: usize,
) -> PlanResult<Metadata> {
    let mut candidate = None;
    let mut conflict = false;
    let mut row_index = 0usize;
    while row_index < rows.len() && !conflict {
        let next = value_cell_type_metadata(graph, rows[row_index].as_slice(), column_index);
        let (next_candidate, next_conflict) =
            step_value_column_type_metadata(candidate, conflict, next);
        candidate = next_candidate;
        conflict = next_conflict;
        row_index += 1;
    }
    if conflict {
        if let Some(widened) = try_widen_value_column_interval_metadata(graph, rows, column_index)?
        {
            return Ok(widened);
        }
        Ok(Metadata::empty())
    } else {
        Ok(match candidate {
            Some(metadata) => metadata,
            None => Metadata::empty(),
        })
    }
}

pub(crate) fn update_aggregate_schema(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    aggregates: &[ExpressionId],
    with_grouping: bool,
    existing: &[Attribute],
) -> Vec<Attribute> {
    let aggregate_count = aggregates.len();
    let existing_group_count = if with_grouping && existing.len() >= aggregate_count {
        existing.len() - aggregate_count
    } else {
        0
    };
    let flattened = if with_grouping {
        flatten_typed_grouping(graph, grouping)
    } else {
        Vec::new()
    };
    let mut selected_groups = Vec::with_capacity(existing_group_count);
    let dedup_extra_groups = flattened.len() > existing_group_count;
    let mut flat_index = 0usize;
    while flat_index < flattened.len() && selected_groups.len() < existing_group_count {
        let (expression_id, force_nullable) = flattened[flat_index];
        let skip = dedup_extra_groups
            && has_prior_grouping_output_alias(graph, selected_groups.as_slice(), expression_id);
        if !skip {
            selected_groups.push((expression_id, force_nullable));
        }
        flat_index += 1;
    }

    let mut attributes = Vec::with_capacity(existing.len());
    let mut group_index = 0usize;
    while group_index < existing_group_count {
        let updated = if group_index < selected_groups.len() {
            let (expression_id, force_nullable) = selected_groups[group_index];
            let mut attribute =
                update_attr_from_expr_opt(graph, &existing[group_index], Some(expression_id), true);
            if force_nullable {
                attribute.field.nullable = true;
            }
            attribute
        } else {
            existing[group_index].clone()
        };
        attributes.push(updated);
        group_index += 1;
    }
    let mut aggregate_index = 0usize;
    while aggregate_index < aggregate_count {
        let idx = existing_group_count + aggregate_index;
        if idx < existing.len() {
            let attribute = update_attr_from_expr_opt(
                graph,
                &existing[idx],
                Some(aggregates[aggregate_index]),
                false,
            );
            attributes.push(attribute);
        }
        aggregate_index += 1;
    }
    attributes
}

fn flatten_typed_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<(ExpressionId, bool)> {
    flatten_grouping_expressions(graph, grouping, ExpressionComparePolicy::BoundStructure)
}

fn has_prior_grouping_output_alias(
    graph: &PlanGraph,
    selected: &[(ExpressionId, bool)],
    needle: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < selected.len() {
        if expressions_equal_bound_display_key(graph, selected[i].0, needle) {
            return true;
        }
        i += 1;
    }
    false
}

fn update_attr_from_expr_opt(
    graph: &PlanGraph,
    attribute: &Attribute,
    expression_option: Option<ExpressionId>,
    is_grouping: bool,
) -> Attribute {
    let Some(id) = expression_option else {
        return attribute.clone();
    };
    let Some(field) = graph.expression_field(id) else {
        return attribute.clone();
    };
    let metadata = if attribute.field.metadata.entries.is_empty() {
        if is_grouping {
            field.metadata.clone()
        } else {
            strip_column_metadata(graph, &field.metadata)
        }
    } else {
        attribute.field.metadata.clone()
    };
    Attribute {
        id: attribute.id,
        field: Field {
            name: attribute.field.name,
            data_type: field.data_type,
            nullable: field.nullable,
            metadata,
        },
    }
}

pub(crate) fn update_generate_schema(
    graph: &mut PlanGraph,
    generator: ExpressionId,
    outer: bool,
    child_schema: &RelationSchema,
    existing: &[Attribute],
) -> PlanResult<Vec<Attribute>> {
    let mut attributes = child_schema.attributes.clone();
    let offset = child_schema.attributes.len();
    let out_types = compute_generator_output_types(graph, generator, outer)?;
    let mut out_index = 0;
    let mut existing_index = offset;
    while existing_index < existing.len() {
        let attribute = if out_index < out_types.len() {
            let (data_type, nullable, ref metadata) = out_types[out_index];
            Attribute {
                id: existing[existing_index].id,
                field: Field {
                    name: existing[existing_index].field.name,
                    data_type,
                    nullable,
                    metadata: metadata.clone(),
                },
            }
        } else {
            update_attr_from_expr_opt(graph, &existing[existing_index], Some(generator), false)
        };
        attributes.push(attribute);
        existing_index += 1;
        out_index += 1;
    }
    Ok(attributes)
}

fn generator_call_shape(
    graph: &PlanGraph,
    function: &Deferred<FunctionId, FunctionSyntax>,
) -> GeneratorOutputShape {
    match function {
        Deferred::Pending(syntax) => {
            if let Deferred::Ready(capabilities) = syntax.capabilities {
                capabilities.generator_shape
            } else {
                GeneratorOutputShape::None
            }
        }
        Deferred::Ready(function_id) => {
            if let Some(definition) = graph.resources().function(*function_id) {
                definition.options.generator_shape
            } else {
                GeneratorOutputShape::None
            }
        }
    }
}

#[expect(clippy::manual_map)]
fn generator_call_kind(
    graph: &PlanGraph,
    generator: ExpressionId,
) -> (GeneratorOutputShape, Option<DataTypeId>) {
    let Some(expression) = graph.expression(generator) else {
        return (GeneratorOutputShape::None, None);
    };
    let ExpressionKind::FunctionCall(call) = &expression.kind else {
        return (GeneratorOutputShape::None, None);
    };
    let shape = generator_call_shape(graph, &call.function);
    let arg_data_type = if call.arguments.is_empty() {
        None
    } else {
        match graph.expression_field(call.arguments[0].expression) {
            Some(field) => Some(field.data_type),
            None => None,
        }
    };
    (shape, arg_data_type)
}

fn extract_struct_generator_fields(
    graph: &PlanGraph,
    data_type_id: DataTypeId,
    force_nullable: bool,
) -> Option<Vec<(DataTypeId, bool, Metadata)>> {
    let Some(DataType::Struct { fields }) = graph.data_type(data_type_id).cloned() else {
        return None;
    };
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        let nullable = field.nullable || force_nullable;
        out.push((field.data_type, nullable, field.metadata));
    }
    Some(out)
}

fn generator_arg_list_item(arg_data_type: &DataType) -> Option<Field> {
    if let Some(item) = arg_data_type.as_list_item() {
        return Some(item.clone());
    }
    if let Some(item) = arg_data_type.as_large_list_item() {
        return Some(item.clone());
    }
    if let Some((item, _)) = arg_data_type.as_fixed_size_list() {
        return Some(item.clone());
    }
    None
}

fn is_struct_output_generator(shape: GeneratorOutputShape) -> bool {
    matches!(
        shape,
        GeneratorOutputShape::VariantExplode
            | GeneratorOutputShape::Stack
            | GeneratorOutputShape::JsonTuple
    )
}

fn try_struct_generator_output_types(
    graph: &PlanGraph,
    shape: GeneratorOutputShape,
    generator: ExpressionId,
    outer: bool,
) -> Option<Vec<(DataTypeId, bool, Metadata)>> {
    if !is_struct_output_generator(shape) {
        return None;
    }
    let generator_field = clone_expression_field(graph, generator)?;
    extract_struct_generator_fields(graph, generator_field.data_type, outer)
}

fn compute_generator_output_types(
    graph: &mut PlanGraph,
    generator: ExpressionId,
    outer: bool,
) -> PlanResult<Vec<(DataTypeId, bool, Metadata)>> {
    let (shape, arg_data_type_option) = generator_call_kind(graph, generator);
    if let Some(out) = try_struct_generator_output_types(graph, shape, generator, outer) {
        return Ok(out);
    }
    let Some(arg_data_type_id) = arg_data_type_option else {
        return Ok(Vec::new());
    };
    let Some(arg_data_type) = graph.data_type(arg_data_type_id).cloned() else {
        return Ok(Vec::new());
    };
    let int32_type = graph.add_data_type(DataType::Int32)?;
    let mut out = Vec::new();
    if let Some(item) = generator_arg_list_item(&arg_data_type) {
        if shape == GeneratorOutputShape::Inline
            && let Some(fields_out) = extract_struct_generator_fields(graph, item.data_type, true)
        {
            return Ok(fields_out);
        }
        if shape == GeneratorOutputShape::PosExplode {
            out.push((int32_type, outer, Metadata::empty()));
        }
        let element_nullable = item.nullable || outer;
        out.push((item.data_type, element_nullable, item.metadata));
        return Ok(out);
    }
    if let Some((_, key, value, _)) = arg_data_type.as_map() {
        if shape == GeneratorOutputShape::PosExplode {
            out.push((int32_type, outer, Metadata::empty()));
        }
        let key_nullable = key.nullable || outer;
        let value_nullable = value.nullable || outer;
        out.push((key.data_type, key_nullable, key.metadata.clone()));
        out.push((value.data_type, value_nullable, value.metadata.clone()));
    }
    Ok(out)
}

pub(crate) fn concat_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    for attribute in &left.attributes {
        attributes.push(attribute.clone());
    }
    for attribute in &right.attributes {
        attributes.push(attribute.clone());
    }
    RelationSchema::new(attributes)
}

fn make_nullable_attrs(attributes: &[Attribute]) -> Vec<Attribute> {
    let mut out = Vec::with_capacity(attributes.len());
    for attribute in attributes {
        out.push(Attribute {
            id: attribute.id,
            field: Field {
                name: attribute.field.name,
                data_type: attribute.field.data_type,
                nullable: true,
                metadata: attribute.field.metadata.clone(),
            },
        });
    }
    out
}

pub(crate) fn compute_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right.clone(),
        JoinKind::Inner | JoinKind::Cross => concat_schemas(left, right),
        JoinKind::LeftOuter => {
            let right_null = RelationSchema::new(make_nullable_attrs(right.attributes.as_slice()));
            concat_schemas(left, &right_null)
        }
        JoinKind::RightOuter => {
            let left_null = RelationSchema::new(make_nullable_attrs(left.attributes.as_slice()));
            concat_schemas(&left_null, right)
        }
        JoinKind::FullOuter => {
            let left_null = RelationSchema::new(make_nullable_attrs(left.attributes.as_slice()));
            let right_null = RelationSchema::new(make_nullable_attrs(right.attributes.as_slice()));
            concat_schemas(&left_null, &right_null)
        }
    }
}
