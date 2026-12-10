// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use aws_sdk_glue::types::TableInput;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, metadata_location_value, previous_metadata_location_update,
};
use sail_common_datafusion::column_features::ColumnFeatureKey;

pub(crate) fn validate_column_path(name: &[String]) -> CatalogResult<()> {
    if name.len() != 1 {
        return Err(CatalogError::NotSupported(
            "Glue ALTER COLUMN requires a top-level column".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn apply_alter_table_input(
    database: &str,
    table: &str,
    input: &mut TableInput,
    options: AlterTableOptions,
) -> CatalogResult<()> {
    if let AlterTableOptions::SetLocation { location } = &options {
        let storage = input.storage_descriptor.as_mut().ok_or_else(|| {
            CatalogError::InvalidArgument("Missing Glue storage descriptor".into())
        })?;
        let location = if crate::iceberg::is_iceberg_parameters(input.parameters.as_ref()) {
            location.clone()
        } else {
            sail_catalog::hive_format::hadoop_storage_location(location.clone())
        };
        let is_spark_datasource = !crate::iceberg::is_iceberg_parameters(input.parameters.as_ref())
            && crate::provider::table_provider_format(input.parameters.as_ref()).is_some();
        storage.location = Some(location.clone());
        if let Some(serde) = storage.serde_info.as_mut() {
            if let Some(parameters) = serde.parameters.as_mut() {
                let path_keys: Vec<String> = parameters
                    .keys()
                    .filter(|k| k.eq_ignore_ascii_case(crate::hive::SPARK_DATASOURCE_PATH_KEY))
                    .cloned()
                    .collect();
                if path_keys.is_empty() && is_spark_datasource {
                    parameters.insert(
                        crate::hive::SPARK_DATASOURCE_PATH_KEY.to_string(),
                        location.clone(),
                    );
                } else {
                    for key in path_keys {
                        parameters.insert(key, location.clone());
                    }
                }
            } else if is_spark_datasource {
                serde.parameters = Some(HashMap::from([(
                    crate::hive::SPARK_DATASOURCE_PATH_KEY.to_string(),
                    location.clone(),
                )]));
            }
        }
        return Ok(());
    }
    if let AlterTableOptions::ReplaceColumns { fields, .. } = &options {
        return replace_columns(input, &arrow::datatypes::Schema::new(fields.clone()));
    }
    if let AlterTableOptions::SetPartitioning { partition_by } = &options {
        return set_partitioning(input, partition_by);
    }
    if let AlterTableOptions::AlterColumns {
        changes,
        case_sensitive,
    } = &options
    {
        return alter_columns(input, changes, *case_sensitive);
    }
    let name = match &options {
        AlterTableOptions::AlterColumnType { name, .. }
        | AlterTableOptions::AlterColumnDefault { name, .. } => name,
        _ => {
            let comment = match &options {
                AlterTableOptions::SetTableProperties { properties } => properties
                    .iter()
                    .rev()
                    .find(|(key, _)| key == "comment")
                    .map(|(_, value)| Some(value.clone())),
                AlterTableOptions::UnsetTableProperties { keys, .. }
                    if keys.iter().any(|key| key == "comment") =>
                {
                    Some(None)
                }
                _ => None,
            };
            input.parameters = Some(apply_alter_table_options(
                database,
                table,
                input.parameters.take().unwrap_or_default(),
                options,
            )?);
            if let Some(comment) = comment {
                input.description = comment;
            }
            return Ok(());
        }
    };
    validate_column_path(name)?;
    let is_delta = input.parameters.as_ref().is_some_and(|parameters| {
        ["spark.sql.sources.provider", "classification"]
            .iter()
            .any(|key| {
                parameters
                    .get(*key)
                    .is_some_and(|value| value.eq_ignore_ascii_case("delta"))
            })
    });
    let Some(first_name) = name.first() else {
        return Err(CatalogError::InvalidArgument(
            "Glue ALTER COLUMN requires a non-empty column path".to_string(),
        ));
    };
    let column = input
        .storage_descriptor
        .iter_mut()
        .flat_map(|storage| storage.columns.iter_mut().flatten())
        .chain(input.partition_keys.iter_mut().flatten())
        .find(|column| column.name.eq_ignore_ascii_case(first_name));
    let Some(column) = column else {
        if is_delta {
            return Ok(());
        }
        return Err(CatalogError::InvalidArgument(format!(
            "Column '{first_name}' does not exist on '{database}.{table}'"
        )));
    };
    match options {
        AlterTableOptions::AlterColumnType { data_type, .. } => {
            column.r#type = Some(crate::data_type::arrow_to_glue_type(&data_type)?);
        }
        AlterTableOptions::AlterColumnDefault { default, .. } => {
            let parameters = column.parameters.get_or_insert_with(HashMap::new);
            let key = ColumnFeatureKey::CurrentDefault.as_str();
            if let Some(default) = default {
                parameters.insert(key.to_string(), default);
            } else {
                parameters.remove(key);
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn apply_alter_table_options(
    database: &str,
    table: &str,
    mut parameters: HashMap<String, String>,
    options: AlterTableOptions,
) -> CatalogResult<HashMap<String, String>> {
    match options {
        // Iceberg partition specs live in format metadata; Glue partition keys stay empty.
        AlterTableOptions::AlterSnapshotReference { .. }
        | AlterTableOptions::AlterIdentifierFields { .. }
        | AlterTableOptions::AlterPartitionSpec { .. }
        | AlterTableOptions::SetPartitioning { .. } => {}
        AlterTableOptions::SetWriteOrder { distribution, .. } => {
            if let Some(value) = distribution {
                parameters.insert("write.distribution-mode".into(), value);
            }
        }
        AlterTableOptions::SetLocation { .. }
        | AlterTableOptions::ReplaceColumns { .. }
        | AlterTableOptions::AlterColumns { .. } => {
            return Err(CatalogError::NotSupported(
                "Column schema changes require catalog schema synchronization".into(),
            ));
        }

        AlterTableOptions::SetTableProperties { properties } => {
            validate_metadata_location_precondition(database, table, &parameters, &properties)?;
            parameters.extend(properties);
        }
        AlterTableOptions::UnsetTableProperties { keys, if_exists } => {
            for key in keys {
                if parameters.remove(&key).is_none() && !if_exists {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Table property '{key}' does not exist on '{database}.{table}'"
                    )));
                }
            }
        }
        AlterTableOptions::AlterColumnType { .. } => {
            return Err(CatalogError::NotSupported(
                "AWS Glue catalog does not support ALTER COLUMN TYPE".to_string(),
            ));
        }
        AlterTableOptions::AlterColumnDefault { .. } => {
            return Err(CatalogError::NotSupported(
                "AWS Glue catalog does not support ALTER COLUMN DEFAULT".to_string(),
            ));
        }
        AlterTableOptions::AddCheckConstraint { .. }
        | AlterTableOptions::DropCheckConstraint { .. } => {
            return Err(CatalogError::NotSupported(
                "CHECK constraints are handled by lake sources".to_string(),
            ));
        }
        AlterTableOptions::ClusterBy { .. } => {}
    }
    Ok(parameters)
}

fn validate_metadata_location_precondition(
    database: &str,
    table: &str,
    parameters: &HashMap<String, String>,
    properties: &[(String, String)],
) -> CatalogResult<()> {
    let Some(expected) = previous_metadata_location_update(properties) else {
        return Ok(());
    };
    if metadata_location_update(properties).is_none() {
        return Ok(());
    }
    let current = metadata_location_value(
        parameters
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map(ToString::to_string);
    if current.as_deref() != Some(expected) {
        return Err(CatalogError::Conflict(format!(
            "Cannot commit catalog-managed table '{database}.{table}' because base metadata location '{expected}' does not match current Glue metadata location '{}'",
            current.unwrap_or_else(|| "<none>".to_string())
        )));
    }
    Ok(())
}

fn alter_columns(
    input: &mut TableInput,
    changes: &[sail_catalog::provider::ColumnChange<arrow::datatypes::DataType>],
    case_sensitive: bool,
) -> CatalogResult<()> {
    use arrow::datatypes::{Field, Schema};

    use crate::data_type::glue_type_to_arrow;
    let original = input
        .storage_descriptor
        .as_ref()
        .and_then(|s| s.columns.as_ref())
        .into_iter()
        .flatten()
        .chain(input.partition_keys.iter().flatten())
        .cloned()
        .collect::<Vec<_>>();
    let fields = original
        .iter()
        .map(|column| {
            let mut field = Field::new(
                &column.name,
                glue_type_to_arrow(column.r#type.as_deref().unwrap_or("string"))?,
                true,
            );
            if let Some(comment) = &column.comment {
                field.metadata_mut().insert("comment", comment.clone());
            }
            field
                .metadata_mut()
                .extend(column.parameters.clone().unwrap_or_default());
            Ok(field)
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    let updated = sail_common_datafusion::column_change::alter_schema(
        &Schema::new(fields),
        changes,
        case_sensitive,
    )
    .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
    let mut partition_names = input
        .partition_keys
        .iter()
        .flatten()
        .map(|c| c.name.clone())
        .collect::<Vec<_>>();
    for change in changes {
        if let sail_catalog::provider::ColumnChange::Rename { path, name } = change
            && let [old] = path.as_slice()
        {
            for partition in &mut partition_names {
                if partition.eq_ignore_ascii_case(old) {
                    *partition = name.clone();
                }
            }
        }
    }
    replace_columns_with_partitions(input, &updated, partition_names)
}

pub(crate) fn replace_columns(
    input: &mut TableInput,
    schema: &arrow::datatypes::Schema,
) -> CatalogResult<()> {
    let partition_names = input
        .partition_keys
        .iter()
        .flatten()
        .map(|c| c.name.clone())
        .collect();
    replace_columns_with_partitions(input, schema, partition_names)
}

fn refresh_glue_spark_partition_parameters(
    parameters: Option<&mut HashMap<String, String>>,
    partition_names: &[String],
) {
    let Some(params) = parameters else {
        return;
    };
    let has_spark_source_props = params.keys().any(|k| k.starts_with("spark.sql.sources."));
    params.retain(|key, _| {
        key != "spark.sql.sources.schema.numPartCols"
            && !key.starts_with("spark.sql.sources.schema.partCol.")
    });
    if has_spark_source_props && !partition_names.is_empty() {
        params.insert(
            "spark.sql.sources.schema.numPartCols".to_string(),
            partition_names.len().to_string(),
        );
        for (i, partition) in partition_names.iter().enumerate() {
            params.insert(
                format!("spark.sql.sources.schema.partCol.{i}"),
                partition.clone(),
            );
        }
    }
}

fn set_partitioning(
    input: &mut TableInput,
    partition_by: &[sail_catalog::provider::CatalogPartitionField],
) -> CatalogResult<()> {
    if crate::iceberg::is_iceberg_parameters(input.parameters.as_ref()) {
        return Ok(());
    }
    if partition_by.iter().any(|p| p.transform.is_some()) {
        return Err(CatalogError::NotSupported(
            "partition transforms are not supported by AWS Glue for non-Iceberg tables".to_string(),
        ));
    }
    let all_columns: Vec<aws_sdk_glue::types::Column> = input
        .storage_descriptor
        .as_ref()
        .and_then(|s| s.columns.as_ref())
        .into_iter()
        .flatten()
        .chain(input.partition_keys.iter().flatten())
        .cloned()
        .collect();
    let partition_names: Vec<String> = partition_by.iter().map(|p| p.column.clone()).collect();
    let mut regular_columns = Vec::new();
    let mut partition_slots: Vec<Option<aws_sdk_glue::types::Column>> =
        vec![None; partition_names.len()];
    let mut resolved_partition_names = partition_names.clone();
    for col in all_columns {
        if let Some(index) = partition_names.iter().position(|name| {
            name == &col.name
                || sail_common::utils::string::spark_case_insensitive_name_eq(name, &col.name)
        }) {
            if let Some(name_slot) = resolved_partition_names.get_mut(index) {
                *name_slot = col.name.clone();
            }
            if let Some(slot) = partition_slots.get_mut(index) {
                *slot = Some(col);
            }
        } else {
            regular_columns.push(col);
        }
    }
    let partitions: Vec<aws_sdk_glue::types::Column> =
        partition_slots.into_iter().flatten().collect();
    let storage = input
        .storage_descriptor
        .as_mut()
        .ok_or_else(|| CatalogError::InvalidArgument("Missing Glue storage descriptor".into()))?;
    storage.columns = Some(regular_columns);
    input.partition_keys = Some(partitions);
    refresh_glue_spark_partition_parameters(input.parameters.as_mut(), &resolved_partition_names);
    Ok(())
}

fn replace_columns_with_partitions(
    input: &mut TableInput,
    updated: &arrow::datatypes::Schema,
    partition_names: Vec<String>,
) -> CatalogResult<()> {
    use aws_sdk_glue::types::Column;

    use crate::data_type::arrow_to_glue_type;
    let mut columns = Vec::new();
    let mut partition_slots: Vec<Option<Column>> = vec![None; partition_names.len()];
    let mut resolved_partition_names = partition_names.clone();
    for field in updated.fields() {
        let column = Column::builder()
            .name(field.name())
            .r#type(arrow_to_glue_type(field.data_type())?)
            .set_comment(field.metadata().get("comment").cloned())
            .set_parameters(Some(
                field
                    .metadata()
                    .iter()
                    .filter(|(key, _)| !matches!(key.as_str(), "comment" | "doc"))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ))
            .build()
            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
        if let Some(index) = partition_names.iter().position(|name| {
            name == field.name()
                || sail_common::utils::string::spark_case_insensitive_name_eq(name, field.name())
        }) {
            if let Some(slot) = partition_slots.get_mut(index) {
                *slot = Some(column);
            }
            if let Some(name_slot) = resolved_partition_names.get_mut(index) {
                *name_slot = field.name().clone();
            }
        } else {
            columns.push(column);
        }
    }
    let partitions = partition_slots.into_iter().flatten().collect();
    let storage = input
        .storage_descriptor
        .as_mut()
        .ok_or_else(|| CatalogError::InvalidArgument("Missing Glue storage descriptor".into()))?;
    storage.columns = Some(columns);
    input.partition_keys = Some(partitions);
    refresh_glue_spark_partition_parameters(input.parameters.as_mut(), &resolved_partition_names);
    Ok(())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::collections::HashMap;

    use sail_catalog::error::CatalogError;
    use sail_catalog::provider::AlterTableOptions;

    #[test]
    fn test_apply_alter_table_options_rejects_stale_metadata_location() {
        let parameters = HashMap::from([(
            "metadata-location".to_string(),
            "s3://warehouse/items/metadata/00001-current.metadata.json".to_string(),
        )]);

        let error = super::apply_alter_table_options(
            "default",
            "items",
            parameters,
            AlterTableOptions::SetTableProperties {
                properties: vec![
                    (
                        "metadata-location".to_string(),
                        "s3://warehouse/items/metadata/00002-new.metadata.json".to_string(),
                    ),
                    (
                        "previous_metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00000-stale.metadata.json".to_string(),
                    ),
                ],
            },
        )
        .unwrap_err();

        assert!(matches!(error, CatalogError::Conflict(_)));
    }

    #[test]
    fn test_apply_alter_table_options_accepts_matching_metadata_location() {
        let parameters = HashMap::from([(
            "metadata_location".to_string(),
            "s3://warehouse/items/metadata/00001-current.metadata.json".to_string(),
        )]);

        let parameters = super::apply_alter_table_options(
            "default",
            "items",
            parameters,
            AlterTableOptions::SetTableProperties {
                properties: vec![
                    (
                        "metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00002-new.metadata.json".to_string(),
                    ),
                    (
                        "previous_metadata_location".to_string(),
                        "s3://warehouse/items/metadata/00001-current.metadata.json".to_string(),
                    ),
                ],
            },
        )
        .unwrap();

        assert_eq!(
            parameters.get("metadata_location"),
            Some(&"s3://warehouse/items/metadata/00002-new.metadata.json".to_string())
        );
    }

    #[test]
    fn test_apply_alter_table_set_location_converts_hive_url_and_preserves_iceberg_url() {
        let mut hive_input = aws_sdk_glue::types::TableInput::builder()
            .name("hive_t")
            .storage_descriptor(
                aws_sdk_glue::types::StorageDescriptor::builder()
                    .location("file:///tmp/old")
                    .serde_info(
                        aws_sdk_glue::types::SerDeInfo::builder()
                            .set_parameters(Some(HashMap::from([(
                                "path".to_string(),
                                "file:///tmp/old".to_string(),
                            )])))
                            .build(),
                    )
                    .build(),
            )
            .build()
            .unwrap();
        super::apply_alter_table_input(
            "default",
            "hive_t",
            &mut hive_input,
            AlterTableOptions::SetLocation {
                location: "file:///tmp/space%20here".to_string(),
            },
        )
        .unwrap();
        let hive_sd = hive_input.storage_descriptor().unwrap();
        assert_eq!(hive_sd.location(), Some("file:///tmp/space here"));
        assert_eq!(
            hive_sd
                .serde_info()
                .and_then(|s| s.parameters())
                .and_then(|p| p.get("path"))
                .map(String::as_str),
            Some("file:///tmp/space here")
        );

        let mut iceberg_input = aws_sdk_glue::types::TableInput::builder()
            .name("ice_t")
            .storage_descriptor(
                aws_sdk_glue::types::StorageDescriptor::builder()
                    .location("file:///tmp/old")
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                "table_type".to_string(),
                "ICEBERG".to_string(),
            )])))
            .build()
            .unwrap();
        super::apply_alter_table_input(
            "default",
            "ice_t",
            &mut iceberg_input,
            AlterTableOptions::SetLocation {
                location: "file:///tmp/space%20here".to_string(),
            },
        )
        .unwrap();
        assert_eq!(
            iceberg_input.storage_descriptor().unwrap().location(),
            Some("file:///tmp/space%20here")
        );

        let mut delta_input = aws_sdk_glue::types::TableInput::builder()
            .name("delta_t")
            .storage_descriptor(
                aws_sdk_glue::types::StorageDescriptor::builder()
                    .location("s3://bucket/old")
                    .serde_info(
                        aws_sdk_glue::types::SerDeInfo::builder()
                            .serialization_library(
                                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                            )
                            .build(),
                    )
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                crate::hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                "delta".to_string(),
            )])))
            .build()
            .unwrap();
        super::apply_alter_table_input(
            "default",
            "delta_t",
            &mut delta_input,
            AlterTableOptions::SetLocation {
                location: "s3://bucket/new".to_string(),
            },
        )
        .unwrap();
        let delta_sd = delta_input.storage_descriptor().unwrap();
        assert_eq!(delta_sd.location(), Some("s3://bucket/new"));
        assert_eq!(
            delta_sd
                .serde_info()
                .and_then(|s| s.parameters())
                .and_then(|p| p.get(crate::hive::SPARK_DATASOURCE_PATH_KEY))
                .map(String::as_str),
            Some("s3://bucket/new")
        );

        for provider in ["hive", "HIVE", "   "] {
            let mut hive_provider_input = aws_sdk_glue::types::TableInput::builder()
                .name("hive_provider_t")
                .storage_descriptor(
                    aws_sdk_glue::types::StorageDescriptor::builder()
                        .location("s3://bucket/old")
                        .serde_info(
                            aws_sdk_glue::types::SerDeInfo::builder()
                                .serialization_library(
                                    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                                )
                                .build(),
                        )
                        .build(),
                )
                .set_parameters(Some(HashMap::from([(
                    crate::hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                    provider.to_string(),
                )])))
                .build()
                .unwrap();
            super::apply_alter_table_input(
                "default",
                "hive_provider_t",
                &mut hive_provider_input,
                AlterTableOptions::SetLocation {
                    location: "s3://bucket/new".to_string(),
                },
            )
            .unwrap();
            let sd = hive_provider_input.storage_descriptor().unwrap();
            assert_eq!(sd.location(), Some("s3://bucket/new"));
            assert!(
                sd.serde_info()
                    .and_then(|s| s.parameters())
                    .and_then(|p| p.get(crate::hive::SPARK_DATASOURCE_PATH_KEY))
                    .is_none()
            );
        }
    }
}
