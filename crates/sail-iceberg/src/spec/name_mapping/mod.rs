// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/crates/iceberg/src/spec/name_mapping/mod.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/NOTICE

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{DataFile, DataFileFormat, PrimitiveType, Schema, TableMetadata, Type};

/// Default schema name mapping property key
pub const DEFAULT_SCHEMA_NAME_MAPPING: &str = "schema.name-mapping.default";

/// Snapshot summary key for the name mapping used to interpret imported footers.
/// A later mapping can reassign an alias even without a schema change.
pub(crate) const IMPORT_MAPPING_FINGERPRINT: &str = "sail.add-files.name-mapping";

impl TableMetadata {
    pub(crate) fn name_mapping(&self) -> Result<Option<NameMapping>, String> {
        self.properties
            .get(DEFAULT_SCHEMA_NAME_MAPPING)
            .map(|value| serde_json::from_str(value))
            .transpose()
            .map_err(|e| format!("Invalid Iceberg name mapping: {e}"))
    }
}

/// Parquet imports have no split offsets and include compressed sizes for
/// metric columns, except Variant which has a logical count but no size.
pub(crate) fn may_have_imported_metrics(file: &DataFile, schema: Option<&Schema>) -> bool {
    file.file_format == DataFileFormat::Parquet
        && file.split_offsets.is_empty()
        && (!file.column_sizes.is_empty()
            || file.value_counts.keys().any(|id| {
                schema.is_none_or(|schema| {
                    schema.field_by_id(*id).is_some_and(|field| {
                        matches!(
                            field.field_type.as_ref(),
                            Type::Primitive(PrimitiveType::Variant)
                        )
                    })
                })
            }))
}

/// Snapshot IDs whose imported footer metrics refer to the reader's current
/// name mapping. Expired snapshots cannot establish that correspondence.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct TrustedImports(Arc<HashSet<i64>>);

impl TrustedImports {
    pub(crate) fn new(
        metadata: &TableMetadata,
        mapping: Option<&NameMapping>,
    ) -> std::io::Result<Self> {
        let Some(mapping) = mapping else {
            return Ok(Self::default());
        };
        let fingerprint = mapping.fingerprint()?;
        Ok(Self(Arc::new(
            metadata
                .snapshots
                .iter()
                .filter(|snapshot| {
                    snapshot
                        .summary
                        .additional_properties
                        .get(IMPORT_MAPPING_FINGERPRINT)
                        == Some(&fingerprint)
                })
                .map(|s| s.snapshot_id())
                .collect(),
        )))
    }

    pub(crate) fn contains(&self, id: i64) -> bool {
        self.0.contains(&id)
    }

    /// Apply to private copies only, before predicate or equality-delete pruning.
    pub(crate) fn discard_unverified_metrics(
        &self,
        file: &mut DataFile,
        added: Option<i64>,
        schema: Option<&Schema>,
    ) {
        if !added.is_some_and(|id| self.contains(id)) && may_have_imported_metrics(file, schema) {
            file.value_counts.clear();
            file.null_value_counts.clear();
            file.nan_value_counts.clear();
            file.lower_bounds.clear();
            file.upper_bounds.clear();
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(transparent)]
pub struct NameMapping(Vec<MappedField>);

impl NameMapping {
    /// Create a new `NameMapping` given mapped fields.
    pub fn new(fields: Vec<MappedField>) -> Self {
        Self(fields)
    }

    /// Returns mapped fields
    pub fn fields(&self) -> &[MappedField] {
        &self.0
    }

    /// Only equality matters. Reordered mappings conservatively disable pruning.
    pub(crate) fn fingerprint(&self) -> std::io::Result<String> {
        let bytes = serde_json::to_vec(self)?;
        let hash = murmur3::murmur3_x64_128(&mut bytes.as_slice(), 0)?;
        Ok(format!("{hash:032x}"))
    }

    pub fn field_names(&self) -> Result<std::collections::HashMap<i32, Vec<String>>, String> {
        fn visit<'a>(
            fields: impl Iterator<Item = &'a MappedField>,
            names: &mut std::collections::HashMap<i32, Vec<String>>,
        ) -> Result<(), String> {
            let mut siblings = std::collections::HashSet::new();
            for field in fields {
                for name in &field.names {
                    if !siblings.insert(name) {
                        return Err(format!("Ambiguous Iceberg name mapping for '{name}'"));
                    }
                }
                if let Some(id) = field.field_id
                    && (id <= 0 || names.insert(id, field.names.clone()).is_some())
                {
                    return Err(format!(
                        "Invalid or duplicate Iceberg name mapping field ID {id}"
                    ));
                }
                visit(field.fields.iter().map(Arc::as_ref), names)?;
            }
            Ok(())
        }
        let mut names = std::collections::HashMap::new();
        visit(self.0.iter(), &mut names)?;
        Ok(names)
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "kebab-case")]
pub struct MappedField {
    #[serde(skip_serializing_if = "Option::is_none")]
    field_id: Option<i32>,
    names: Vec<String>,
    #[serde(default)]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    fields: Vec<Arc<MappedField>>,
}

impl MappedField {
    /// Create a new `MappedField`.
    pub fn new(field_id: Option<i32>, names: Vec<String>, fields: Vec<MappedField>) -> Self {
        Self {
            field_id,
            names,
            fields: fields.into_iter().map(Arc::new).collect(),
        }
    }

    /// Optional field id
    pub fn field_id(&self) -> Option<i32> {
        self.field_id
    }
    /// All names for this field
    pub fn names(&self) -> &[String] {
        &self.names
    }
    /// Child mapped fields
    pub fn fields(&self) -> &[Arc<MappedField>] {
        &self.fields
    }
}
