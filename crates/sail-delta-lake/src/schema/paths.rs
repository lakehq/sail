// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use datafusion::arrow::datatypes::{DataType, Schema};

use super::arrow_field_physical_name;
use crate::spec::ColumnMappingMode;

// Delta paths use element/key/value for collection members. Parquet wrapper
// field names vary by writer, so only use physical names for actual struct fields.
pub(crate) fn physical_paths(schema: &Schema, mode: ColumnMappingMode) -> HashSet<Vec<String>> {
    physical_paths_with_leaves(schema, mode, |_, _| false)
}

/// Stop at logical leaves whose physical representation can contain nested fields.
pub(crate) fn physical_paths_with_leaves(
    schema: &Schema,
    mode: ColumnMappingMode,
    mut is_leaf: impl FnMut(&[String], &DataType) -> bool,
) -> HashSet<Vec<String>> {
    fn visit(
        data_type: &DataType,
        mode: ColumnMappingMode,
        path: &mut Vec<String>,
        paths: &mut HashSet<Vec<String>>,
        is_leaf: &mut impl FnMut(&[String], &DataType) -> bool,
    ) {
        if !path.is_empty() && is_leaf(path, data_type) {
            return;
        }
        match data_type {
            DataType::Struct(fields) => {
                for field in fields {
                    path.push(arrow_field_physical_name(field, mode).to_owned());
                    paths.insert(path.clone());
                    visit(field.data_type(), mode, path, paths, is_leaf);
                    path.pop();
                }
            }
            DataType::List(entry)
            | DataType::LargeList(entry)
            | DataType::FixedSizeList(entry, _) => {
                path.push("element".into());
                visit(entry.data_type(), mode, path, paths, is_leaf);
                path.pop();
            }
            DataType::Map(entries, _) => {
                if let DataType::Struct(fields) = entries.data_type() {
                    for (name, field) in ["key", "value"].into_iter().zip(fields) {
                        path.push(name.into());
                        visit(field.data_type(), mode, path, paths, is_leaf);
                        path.pop();
                    }
                }
            }
            _ => {}
        }
    }
    let mut paths = HashSet::new();
    visit(
        &DataType::Struct(schema.fields().clone()),
        mode,
        &mut Vec::new(),
        &mut paths,
        &mut is_leaf,
    );
    paths
}

// Spark's ParquetReadSupport looks up each field using toLowerCase(Locale.ROOT).
// Preserve expansions (e.g. dotted capital I). Java and Rust can disagree on
// word boundaries for final sigma, so protect both lowercase forms.
pub(crate) fn parquet_name_key(name: &str) -> String {
    name.chars()
        .flat_map(char::to_lowercase)
        .map(|ch| if ch == 'ς' { 'σ' } else { ch })
        .collect()
}

pub(crate) fn parquet_path_key(path: &[String]) -> Vec<String> {
    path.iter()
        .map(|component| parquet_name_key(component))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::datatypes::Field;

    use super::*;
    use crate::spec::ColumnMetadataKey;

    #[test]
    fn physical_paths_normalize_collection_wrappers_and_preserve_field_boundaries() {
        let leaf = Field::new("public", DataType::Utf8, true).with_metadata(HashMap::from([(
            ColumnMetadataKey::ColumnMappingPhysicalName
                .as_ref()
                .to_owned(),
            "salary.net".to_string(),
        )]));
        let value = Field::new_list("values", Field::new_struct("item", vec![leaf], true), true);
        let schema = Schema::new(vec![Field::new_map(
            "x",
            "entries",
            Field::new("keys", DataType::Int32, false),
            value,
            false,
            true,
        )]);
        assert_eq!(
            physical_paths(&schema, ColumnMappingMode::Name),
            HashSet::from([
                vec!["x".to_string()],
                ["x", "value", "element", "salary.net"]
                    .map(str::to_owned)
                    .to_vec(),
            ])
        );
    }
}
