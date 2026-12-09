// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef, Fields, Schema as ArrowSchema,
};
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::spec::{DataType, DeltaError as DeltaTableError, DeltaResult, StructType};

pub mod arrow_conversions;
pub mod converter;
pub mod dependent_expressions;
pub mod manager;
pub mod mapping;
pub mod normalize;
pub mod type_widening;

pub(crate) use converter::adapt_array_to_physical_field_with_source_and_tz;
pub use converter::{
    PhysicalPartitionColumn, arrow_field_physical_name, arrow_schema_from_struct_type,
    arrow_schema_reorder_partitions, attach_column_mapping_metadata,
    get_physical_arrow_schema as get_physical_schema, logical_to_physical_arrow_paths,
    make_physical_arrow_schema, restore_logical_record_batch,
};
pub use dependent_expressions::{DependentMutation, validate_no_dependent_expressions};
pub use manager::{
    evolve_schema, metadata_for_create_with_struct_type, overwrite_table_schema,
    protocol_for_create, protocol_for_implicit_metadata_update, protocol_for_metadata,
    protocol_for_metadata_with_base, schema_has_column_defaults, schema_has_generated_columns,
    schema_has_identity_columns, strip_implicit_write_column_feature_metadata,
};
pub(crate) use manager::{
    inject_default_expressions, inject_generation_expressions, inject_identity_columns,
};
pub use mapping::{
    ColumnMappingBase, annotate_new_fields_for_column_mapping, annotate_schema_for_column_mapping,
    annotate_schema_for_overwrite, assign_column_mapping, column_mapping_metadata_only,
    column_mapping_mode, compute_max_column_id,
};
pub(crate) use mapping::{
    effective_column_mapping_mode, effective_column_mapping_mode_arrow,
    resolve_physical_partition_columns,
};
pub use normalize::{normalize_delta_schema, strip_column_mapping_metadata};
pub use type_widening::{
    add_type_widening_metadata, collect_type_changes, format_type_change_path,
    is_supported_type_change_for_schema_evolution, is_supported_type_change_for_write,
    protocol_can_write_type_widening, protocol_supports_type_widening,
    schema_contains_type_widening_metadata, validate_type_widening_metadata,
};

/// Code points introduced or given case mappings after Unicode 13.0 (OpenJDK 17).
/// OpenJDK 17's `String.toLowerCase(Locale.ROOT)` treats these characters as uncased.
#[inline]
fn is_post_jdk17_cased_char(c: char) -> bool {
    matches!(
        c,
        '\u{1C89}'..='\u{1C8A}'
            | '\u{2C2F}'
            | '\u{2C5F}'
            | '\u{A7C0}'..='\u{A7C1}'
            | '\u{A7CB}'..='\u{A7CD}'
            | '\u{A7D0}'..='\u{A7D1}'
            | '\u{A7D6}'..='\u{A7DC}'
            | '\u{10570}'..='\u{105BC}'
            | '\u{10780}'..='\u{107BA}'
            | '\u{10D50}'..='\u{10D85}'
            | '\u{1DF00}'..='\u{1DF1E}'
            | '\u{1E030}'..='\u{1E06D}'
    )
}

/// Lowercases a Delta column name matching OpenJDK 17 `String.toLowerCase(Locale.ROOT)`
/// (`SchemaMergingUtils.checkColumnNameDuplication`).
pub fn delta_col_key(name: &str) -> String {
    if name.is_ascii() {
        return name.to_ascii_lowercase();
    }
    if !name.chars().any(is_post_jdk17_cased_char) {
        return name.to_lowercase();
    }
    let mut out = String::with_capacity(name.len());
    let mut segment_start = 0;
    for (idx, ch) in name.char_indices() {
        if is_post_jdk17_cased_char(ch) {
            if let Some(seg) = name.get(segment_start..idx)
                && !seg.is_empty()
            {
                out.push_str(&seg.to_lowercase());
            }
            out.push(ch);
            segment_start = idx + ch.len_utf8();
        }
    }
    if let Some(seg) = name.get(segment_start..)
        && !seg.is_empty()
    {
        out.push_str(&seg.to_lowercase());
    }
    out
}

#[inline]
pub fn delta_col_eq(a: &str, b: &str) -> bool {
    delta_col_key(a) == delta_col_key(b)
}

pub fn find_arrow_field_ignore_case<'a>(
    fields: &'a Fields,
    name: &str,
) -> Option<(usize, &'a FieldRef)> {
    if let Some(exact) = fields.iter().enumerate().find(|(_, f)| f.name() == name) {
        return Some(exact);
    }
    let key = delta_col_key(name);
    if let Some(found) = fields
        .iter()
        .enumerate()
        .find(|(_, f)| delta_col_key(f.name()) == key)
    {
        return Some(found);
    }
    fields
        .iter()
        .enumerate()
        .find(|(_, f)| sail_common::utils::string::spark_case_insensitive_name_eq(f.name(), name))
}

pub fn validate_no_duplicate_fields_arrow(schema: &ArrowSchema) -> DeltaResult<()> {
    fn check_fields(fields: &Fields, prefix: &mut Vec<String>) -> DeltaResult<()> {
        let mut seen = HashSet::with_capacity(fields.len());
        for field in fields {
            let key = delta_col_key(field.name());
            if !seen.insert(key) {
                let dup_path = if prefix.is_empty() {
                    field.name().clone()
                } else {
                    format!("{}.{}", prefix.join("."), field.name())
                };
                return Err(DeltaTableError::schema(format!(
                    "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s) in the table definition: {dup_path}"
                )));
            }
            check_field(field.as_ref(), prefix)?;
        }
        Ok(())
    }

    fn check_field(field: &ArrowField, prefix: &mut Vec<String>) -> DeltaResult<()> {
        if is_variant_storage_field(field) {
            return Ok(());
        }
        prefix.push(field.name().clone());
        let res = check_data_type(field.data_type(), prefix);
        prefix.pop();
        res
    }

    fn check_data_type(dt: &ArrowDataType, prefix: &mut Vec<String>) -> DeltaResult<()> {
        match dt {
            ArrowDataType::Struct(children) => check_fields(children, prefix),
            ArrowDataType::List(elem)
            | ArrowDataType::LargeList(elem)
            | ArrowDataType::FixedSizeList(elem, _)
            | ArrowDataType::ListView(elem)
            | ArrowDataType::LargeListView(elem) => {
                if !is_variant_storage_field(elem.as_ref()) {
                    prefix.push("element".to_string());
                    let res = check_data_type(elem.data_type(), prefix);
                    prefix.pop();
                    res?;
                }
                Ok(())
            }
            ArrowDataType::Map(entries, _) => {
                if let ArrowDataType::Struct(kv) = entries.data_type()
                    && let [k, v] = kv.as_ref()
                {
                    if !is_variant_storage_field(k.as_ref()) {
                        prefix.push("key".to_string());
                        let res = check_data_type(k.data_type(), prefix);
                        prefix.pop();
                        res?;
                    }
                    if !is_variant_storage_field(v.as_ref()) {
                        prefix.push("value".to_string());
                        let res = check_data_type(v.data_type(), prefix);
                        prefix.pop();
                        res?;
                    }
                }
                Ok(())
            }
            ArrowDataType::Dictionary(_, val) => check_data_type(val, prefix),
            ArrowDataType::RunEndEncoded(_, val) => {
                if !is_variant_storage_field(val.as_ref()) {
                    check_data_type(val.data_type(), prefix)?;
                }
                Ok(())
            }
            ArrowDataType::Union(union_fields, _) => {
                for (_, child) in union_fields.iter() {
                    if !is_variant_storage_field(child.as_ref()) {
                        check_data_type(child.data_type(), prefix)?;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    let mut prefix = Vec::new();
    check_fields(schema.fields(), &mut prefix)
}

pub fn validate_no_duplicate_fields_delta(schema: &StructType) -> DeltaResult<()> {
    fn check_struct(st: &StructType, prefix: &mut Vec<String>) -> DeltaResult<()> {
        let mut seen = HashSet::new();
        for field in st.fields() {
            let key = delta_col_key(field.name());
            if !seen.insert(key) {
                let dup_path = if prefix.is_empty() {
                    field.name().clone()
                } else {
                    format!("{}.{}", prefix.join("."), field.name())
                };
                return Err(DeltaTableError::schema(format!(
                    "[DELTA_DUPLICATE_COLUMNS_FOUND] Found duplicate column(s) in the table definition: {dup_path}"
                )));
            }
            prefix.push(field.name().clone());
            let res = check_type(field.data_type(), prefix);
            prefix.pop();
            res?;
        }
        Ok(())
    }

    fn check_type(dt: &DataType, prefix: &mut Vec<String>) -> DeltaResult<()> {
        match dt {
            DataType::Struct(st) => check_struct(st, prefix),
            DataType::Array(arr) => {
                prefix.push("element".to_string());
                let res = check_type(arr.element_type(), prefix);
                prefix.pop();
                res
            }
            DataType::Map(map) => {
                prefix.push("key".to_string());
                check_type(map.key_type(), prefix)?;
                prefix.pop();
                prefix.push("value".to_string());
                let res = check_type(map.value_type(), prefix);
                prefix.pop();
                res
            }
            DataType::Primitive(_) | DataType::Variant(_) => Ok(()),
        }
    }

    let mut prefix = Vec::new();
    check_struct(schema, &mut prefix)
}

pub fn validate_unmapped_delta_names(schema: &StructType) -> DeltaResult<()> {
    const INVALID_CHARS: [char; 11] = [' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '=', '\r'];

    fn check_struct(st: &StructType) -> DeltaResult<()> {
        for field in st.fields() {
            if field.name().is_empty() || field.name().chars().any(|c| INVALID_CHARS.contains(&c)) {
                return Err(DeltaTableError::schema(format!(
                    "[DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES] Attribute name \"{}\" contains invalid character(s) among \" ,;{{}}()\\n\\t=\". Please use alias to rename it or enable column mapping.",
                    field.name()
                )));
            }
            check_type(field.data_type())?;
        }
        Ok(())
    }

    fn check_type(dt: &DataType) -> DeltaResult<()> {
        match dt {
            DataType::Struct(st) => check_struct(st),
            DataType::Array(arr) => check_type(arr.element_type()),
            DataType::Map(map) => {
                check_type(map.key_type())?;
                check_type(map.value_type())
            }
            DataType::Primitive(_) | DataType::Variant(_) => Ok(()),
        }
    }

    check_struct(schema)
}
