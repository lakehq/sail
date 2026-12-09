// SPDX-License-Identifier: Apache-2.0

pub mod hilbert;

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use serde::{Deserialize, Serialize};

use crate::schema::logical_to_physical_arrow_paths;
use crate::spec::{
    ColumnMappingMode, DataType as DeltaDataType, DeltaError, DeltaResult, DomainMetadata,
    Protocol, StructField, StructType, TableFeature,
};
use crate::table::DeltaSnapshot;

/// Domain metadata name used by Delta Lake Liquid Clustering.
pub const CLUSTERING_DOMAIN_NAME: &str = "delta.clustering";

/// Value stored in `Add.clusteringProvider` for files written by Liquid Clustering.
pub const LIQUID_CLUSTERING_PROVIDER: &str = "liquid";

/// Maximum number of clustering columns permitted by Delta Lake Liquid Clustering.
pub const MAX_CLUSTERING_COLUMNS: usize = 4;

/// Configuration payload serialized inside the `delta.clustering` `DomainMetadata` action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusteringMetadata {
    /// Physical column paths (e.g. `[["col1"], ["nested", "col2"]]`).
    pub clustering_columns: Vec<Vec<String>>,
}

impl ClusteringMetadata {
    pub fn new(clustering_columns: Vec<Vec<String>>) -> Self {
        Self { clustering_columns }
    }

    pub fn to_domain_metadata(&self) -> DeltaResult<DomainMetadata> {
        let configuration = serde_json::to_string(self).map_err(DeltaError::generic_err)?;
        Ok(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration,
            removed: false,
        })
    }

    pub fn from_domain_metadata(domain: &DomainMetadata) -> DeltaResult<Self> {
        if domain.removed {
            return Ok(Self {
                clustering_columns: vec![],
            });
        }
        serde_json::from_str(&domain.configuration).map_err(DeltaError::generic_err)
    }
}

/// Returns true if the table has the `clustering` writer feature enabled in its protocol.
pub fn is_liquid_clustered(snapshot: &DeltaSnapshot) -> bool {
    snapshot
        .protocol()
        .has_writer_feature(&TableFeature::Clustering)
}

/// Extracts the physical clustering column paths from a snapshot's `delta.clustering` domain metadata.
pub fn extract_physical_clustering_columns(
    snapshot: &DeltaSnapshot,
) -> DeltaResult<Vec<Vec<String>>> {
    if !is_liquid_clustered(snapshot) {
        return Ok(vec![]);
    }
    let Some(domain) = snapshot.domain_metadata().get(CLUSTERING_DOMAIN_NAME) else {
        return Ok(vec![]);
    };
    Ok(ClusteringMetadata::from_domain_metadata(domain)?.clustering_columns)
}

/// Extracts the logical clustering column paths from a snapshot, mapping physical names back
/// to logical names according to the snapshot's column mapping mode.
pub fn extract_logical_clustering_columns(
    snapshot: &DeltaSnapshot,
) -> DeltaResult<Vec<Vec<String>>> {
    let physical_cols = extract_physical_clustering_columns(snapshot)?;
    if physical_cols.is_empty() {
        return Ok(vec![]);
    }
    let names = logical_to_physical_arrow_paths(
        snapshot.schema(),
        snapshot.effective_column_mapping_mode(),
    );
    physical_cols
        .iter()
        .map(|physical| {
            names
                .iter()
                .find_map(|(logical, candidate)| {
                    (physical.len() == candidate.len()
                        && physical
                            .iter()
                            .zip(candidate)
                            .all(|(a, b)| a.eq_ignore_ascii_case(b)))
                    .then_some(logical.clone())
                })
                .ok_or_else(|| {
                    DeltaError::generic(format!(
                        "Clustering column {physical:?} is absent from the Delta schema"
                    ))
                })
        })
        .collect()
}

/// Formats a logical column path into a display string (quoting non-identifier segments).
pub fn format_logical_column_path(logical: &[String]) -> String {
    logical
        .iter()
        .map(|part| {
            if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                part.clone()
            } else {
                format!("`{}`", part.replace('`', "``"))
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Returns whether an Arrow `DataType` is supported as a Liquid Clustering column.
///
/// Delta Lake Liquid Clustering requires columns that support data-skipping statistics:
/// numeric types (integer, float, decimal), string, date, and timestamp.
pub fn is_supported_clustering_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}

/// Upgrades a Delta `Protocol` to include the `clustering` and `domainMetadata` writer features.
pub fn protocol_with_clustering(protocol: &Protocol) -> Protocol {
    protocol.merge_upgrade_requirements(&Protocol::new(
        1,
        7,
        None,
        Some(vec![TableFeature::Clustering, TableFeature::DomainMetadata]),
    ))
}

/// Resolves and validates requested logical clustering column paths against a Delta `StructType`
/// schema, returning the corresponding physical column paths.
pub fn resolve_and_validate_clustering_columns(
    schema: &StructType,
    column_mapping_mode: ColumnMappingMode,
    partition_columns: &[String],
    requested: &[Vec<String>],
    case_sensitive: bool,
) -> DeltaResult<Vec<Vec<String>>> {
    if !partition_columns.is_empty() {
        return Err(DeltaError::generic(
            "Liquid Clustering is not compatible with partitioned tables",
        ));
    }
    if requested.len() > MAX_CLUSTERING_COLUMNS {
        return Err(DeltaError::generic(format!(
            "Liquid Clustering supports at most {MAX_CLUSTERING_COLUMNS} clustering columns, got {}",
            requested.len()
        )));
    }

    let mut physical_paths = Vec::with_capacity(requested.len());
    let mut seen_physical: HashSet<Vec<String>> = HashSet::with_capacity(requested.len());

    for logical_path in requested {
        if logical_path.is_empty() {
            return Err(DeltaError::generic(
                "Clustering column path cannot be empty",
            ));
        }
        let (physical_path, leaf_field) =
            resolve_field_path(schema, logical_path, column_mapping_mode, case_sensitive)?;
        let arrow_field = datafusion::arrow::datatypes::Field::try_from(leaf_field)?;
        if !is_supported_clustering_type(arrow_field.data_type()) {
            return Err(DeltaError::generic(format!(
                "Clustering column '{}' has unsupported data type '{}'",
                logical_path.join("."),
                arrow_field.data_type()
            )));
        }
        let dedup_key: Vec<String> = if matches!(column_mapping_mode, ColumnMappingMode::None) {
            physical_path.iter().map(|s| s.to_lowercase()).collect()
        } else {
            physical_path.clone()
        };
        if !seen_physical.insert(dedup_key) {
            return Err(DeltaError::generic(format!(
                "Duplicate clustering column '{}'",
                logical_path.join(".")
            )));
        }
        physical_paths.push(physical_path);
    }

    Ok(physical_paths)
}

/// Validates that an explicitly supplied `CLUSTER BY` specification matches an existing Delta
/// table's clustering configuration.
pub fn validate_existing_table_clustering(
    snapshot: &DeltaSnapshot,
    requested: &[Vec<String>],
    case_sensitive: bool,
) -> DeltaResult<()> {
    let existing_schema = StructType::try_from(snapshot.schema())?;
    let mode = snapshot.effective_column_mapping_mode();
    let requested_physical = resolve_and_validate_clustering_columns(
        &existing_schema,
        mode,
        snapshot.metadata().partition_columns(),
        requested,
        case_sensitive,
    )?;
    if !is_liquid_clustered(snapshot) {
        return Err(DeltaError::generic(
            "Specified clustering columns do not match existing non-clustered Delta table",
        ));
    }
    let existing_physical = extract_physical_clustering_columns(snapshot)?;
    let matches = existing_physical.len() == requested_physical.len()
        && existing_physical
            .iter()
            .zip(requested_physical.iter())
            .all(|(existing, req)| {
                existing.len() == req.len()
                    && existing.iter().zip(req.iter()).all(|(a, b)| {
                        if matches!(mode, ColumnMappingMode::None) {
                            a.eq_ignore_ascii_case(b)
                        } else {
                            a == b
                        }
                    })
            });
    if !matches {
        return Err(DeltaError::generic(format!(
            "Specified clustering columns ({requested:?}) do not match existing table clustering columns"
        )));
    }
    Ok(())
}

fn resolve_field_path<'a>(
    schema: &'a StructType,
    logical_path: &[String],
    column_mapping_mode: ColumnMappingMode,
    case_sensitive: bool,
) -> DeltaResult<(Vec<String>, &'a StructField)> {
    let mut current_struct = schema;
    let mut physical_path = Vec::with_capacity(logical_path.len());

    for (idx, part) in logical_path.iter().enumerate() {
        let field = current_struct
            .fields()
            .find(|f| {
                if case_sensitive {
                    f.name() == part
                } else {
                    f.name().eq_ignore_ascii_case(part)
                }
            })
            .ok_or_else(|| {
                DeltaError::generic(format!(
                    "Clustering column '{}' not found in table schema",
                    logical_path.join(".")
                ))
            })?;
        physical_path.push(field.physical_name(column_mapping_mode).to_string());
        if idx + 1 == logical_path.len() {
            return Ok((physical_path, field));
        }
        match field.data_type() {
            DeltaDataType::Struct(nested) => {
                current_struct = nested;
            }
            _ => {
                return Err(DeltaError::generic(format!(
                    "Clustering column '{}' traverses non-struct field '{}'",
                    logical_path.join("."),
                    field.name()
                )));
            }
        }
    }

    Err(DeltaError::generic(
        "Clustering column path cannot be empty",
    ))
}

/// Validates that all active clustering columns still exist in `updated_schema` (used when
/// dropping or replacing columns).
pub fn validate_clustering_columns_present(
    snapshot: &DeltaSnapshot,
    updated_schema: &StructType,
) -> DeltaResult<()> {
    let physical_cols = extract_physical_clustering_columns(snapshot)?;
    if physical_cols.is_empty() {
        return Ok(());
    }
    let logical_cols = extract_logical_clustering_columns(snapshot).ok();
    let mode = snapshot.effective_column_mapping_mode();
    for (idx, physical_path) in physical_cols.iter().enumerate() {
        if !physical_path_exists(updated_schema, physical_path, mode) {
            let display_name = logical_cols
                .as_ref()
                .and_then(|cols| cols.get(idx))
                .map(|logical| logical.join("."))
                .unwrap_or_else(|| physical_path.join("."));
            return Err(DeltaError::generic(format!(
                "Cannot drop clustering column '{}' from a liquid-clustered table. \
                 Run ALTER TABLE ... CLUSTER BY NONE or change clustering columns first.",
                display_name
            )));
        }
    }
    Ok(())
}

fn physical_path_exists(
    schema: &StructType,
    physical_path: &[String],
    mode: ColumnMappingMode,
) -> bool {
    let mut current = schema;
    for (idx, part) in physical_path.iter().enumerate() {
        let Some(field) = current
            .fields()
            .find(|f| f.physical_name(mode).eq_ignore_ascii_case(part))
        else {
            return false;
        };
        if idx + 1 == physical_path.len() {
            return true;
        }
        match field.data_type() {
            DeltaDataType::Struct(nested) => current = nested,
            _ => return false,
        }
    }
    false
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::collections::HashMap;

    use super::*;
    use crate::spec::{DataType as DeltaDataType, MetadataValue, PrimitiveType};

    fn sample_schema() -> StructType {
        StructType::try_new(vec![
            StructField::nullable("id", DeltaDataType::Primitive(PrimitiveType::Long)),
            StructField::nullable("name", DeltaDataType::Primitive(PrimitiveType::String)),
            StructField::nullable("ts", DeltaDataType::Primitive(PrimitiveType::Timestamp)),
            StructField::nullable("score", DeltaDataType::Primitive(PrimitiveType::Double)),
            StructField::nullable("extra", DeltaDataType::Primitive(PrimitiveType::Integer)),
            StructField::nullable("flag", DeltaDataType::Primitive(PrimitiveType::Boolean)),
            StructField::nullable(
                "nested",
                DeltaDataType::Struct(Box::new(
                    StructType::try_new(vec![StructField::nullable(
                        "x",
                        DeltaDataType::Primitive(PrimitiveType::Integer),
                    )])
                    .unwrap(),
                )),
            ),
        ])
        .unwrap()
    }

    #[test]
    fn clustering_metadata_round_trip() {
        let meta = ClusteringMetadata::new(vec![
            vec!["id".to_string()],
            vec!["nested".to_string(), "x".to_string()],
        ]);
        let dm = meta.to_domain_metadata().unwrap();
        assert_eq!(dm.domain, CLUSTERING_DOMAIN_NAME);
        assert!(!dm.removed);
        assert_eq!(
            dm.configuration,
            r#"{"clusteringColumns":[["id"],["nested","x"]]}"#
        );
        assert_eq!(ClusteringMetadata::from_domain_metadata(&dm).unwrap(), meta);
    }

    #[test]
    fn resolve_and_validate_accepts_valid_and_nested_columns() {
        let schema = sample_schema();
        let resolved = resolve_and_validate_clustering_columns(
            &schema,
            ColumnMappingMode::None,
            &[],
            &[
                vec!["ID".to_string()],
                vec!["nested".to_string(), "X".to_string()],
            ],
            false,
        )
        .unwrap();
        assert_eq!(
            resolved,
            vec![
                vec!["id".to_string()],
                vec!["nested".to_string(), "x".to_string()]
            ]
        );
    }

    #[test]
    fn resolve_and_validate_respects_column_mapping_physical_names() {
        let mut metadata = HashMap::new();
        metadata.insert(
            "delta.columnMapping.physicalName".to_string(),
            MetadataValue::String("col-phys-1".to_string()),
        );
        let schema = StructType::try_new(vec![
            StructField::nullable(
                "logical_a",
                DeltaDataType::Primitive(PrimitiveType::Integer),
            )
            .with_metadata(metadata),
        ])
        .unwrap();
        let resolved = resolve_and_validate_clustering_columns(
            &schema,
            ColumnMappingMode::Name,
            &[],
            &[vec!["logical_a".to_string()]],
            false,
        )
        .unwrap();
        assert_eq!(resolved, vec![vec!["col-phys-1".to_string()]]);
    }

    #[test]
    fn resolve_and_validate_rejects_invalid_configurations() {
        let schema = sample_schema();

        // Partitioned table
        assert!(
            resolve_and_validate_clustering_columns(
                &schema,
                ColumnMappingMode::None,
                &["id".to_string()],
                &[vec!["name".to_string()]],
                false,
            )
            .is_err()
        );

        // > 4 columns
        assert!(
            resolve_and_validate_clustering_columns(
                &schema,
                ColumnMappingMode::None,
                &[],
                &[
                    vec!["id".to_string()],
                    vec!["name".to_string()],
                    vec!["ts".to_string()],
                    vec!["score".to_string()],
                    vec!["extra".to_string()],
                ],
                false,
            )
            .is_err()
        );

        // Duplicate column (case-insensitive)
        assert!(
            resolve_and_validate_clustering_columns(
                &schema,
                ColumnMappingMode::None,
                &[],
                &[vec!["id".to_string()], vec!["ID".to_string()]],
                false,
            )
            .is_err()
        );

        // Unsupported type (Boolean)
        assert!(
            resolve_and_validate_clustering_columns(
                &schema,
                ColumnMappingMode::None,
                &[],
                &[vec!["flag".to_string()]],
                false,
            )
            .is_err()
        );

        // Missing column
        assert!(
            resolve_and_validate_clustering_columns(
                &schema,
                ColumnMappingMode::None,
                &[],
                &[vec!["does_not_exist".to_string()]],
                false,
            )
            .is_err()
        );
    }

    #[test]
    fn protocol_upgrade_adds_clustering_and_domain_metadata() {
        let base = Protocol::new(1, 2, None, None);
        let upgraded = protocol_with_clustering(&base);
        assert!(upgraded.min_writer_version() >= 7);
        assert!(upgraded.has_writer_feature(&TableFeature::Clustering));
        assert!(upgraded.has_writer_feature(&TableFeature::DomainMetadata));
    }
}
