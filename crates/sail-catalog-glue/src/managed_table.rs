// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use aws_sdk_glue::types::TableInput;
use sail_catalog::data_type::hive::HiveTypeDialect;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::iceberg::WRITE_LOCATION_PROPERTIES;
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, previous_metadata_location_update,
};
use sail_common_datafusion::catalog::resolve_storage_column_index;
use sail_common_datafusion::column_features::ColumnFeatureKey;

pub(crate) fn validate_column_path(name: &[String]) -> CatalogResult<()> {
    if name.len() != 1 {
        return Err(CatalogError::NotSupported(
            "Glue ALTER COLUMN requires a top-level column".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_column_type_path(name: &[String]) -> CatalogResult<()> {
    if name.is_empty() || name.iter().any(String::is_empty) {
        return Err(CatalogError::InvalidArgument(
            "Glue ALTER COLUMN TYPE requires a non-empty column path".to_string(),
        ));
    }
    Ok(())
}

fn is_spark_delta_placeholder_columns(columns: &[aws_sdk_glue::types::Column]) -> bool {
    matches!(
        columns,
        [column]
            if column.name == "col"
                && column.r#type.as_deref() == Some("array<string>")
                && column
                    .comment
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case("from deserializer"))
    )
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
            let locations_changed = match &options {
                AlterTableOptions::SetTableProperties { properties } => properties
                    .iter()
                    .any(|(key, _)| WRITE_LOCATION_PROPERTIES.contains(&key.as_str())),
                AlterTableOptions::UnsetTableProperties { keys, .. } => keys
                    .iter()
                    .any(|key| WRITE_LOCATION_PROPERTIES.contains(&key.as_str())),
                _ => false,
            };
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
            let is_iceberg = crate::iceberg::is_iceberg_parameters(input.parameters.as_ref());
            let mut parameters = apply_alter_table_options(
                database,
                table,
                input.parameters.take().unwrap_or_default(),
                options,
            )?;
            let is_iceberg = is_iceberg || crate::iceberg::is_iceberg_parameters(Some(&parameters));
            if is_iceberg {
                parameters.remove("comment");
                if locations_changed && let Some(storage) = input.storage_descriptor.as_mut() {
                    let additional_locations =
                        crate::iceberg::extract_additional_locations(&parameters);
                    storage.additional_locations = if additional_locations.is_empty() {
                        None
                    } else {
                        Some(additional_locations)
                    };
                }
            }
            input.parameters = Some(parameters);
            if let Some(comment) = comment {
                input.description = comment;
            }
            return Ok(());
        }
    };
    let is_default = matches!(options, AlterTableOptions::AlterColumnDefault { .. });
    if is_default {
        validate_column_path(name)?;
    } else {
        validate_column_type_path(name)?;
    }
    let is_iceberg = crate::iceberg::is_iceberg_parameters(input.parameters.as_ref());
    // Use the same provider precedence as table_format. Only a preceding
    // Delta commit makes it safe to skip a stale catalog path.
    let is_delta = !is_iceberg
        && crate::provider::table_provider_format(input.parameters.as_ref()).as_deref()
            == Some("delta");
    if is_delta
        && !is_default
        && input
            .storage_descriptor
            .as_ref()
            .and_then(|storage| storage.columns.as_deref())
            .is_some_and(is_spark_delta_placeholder_columns)
    {
        return Ok(());
    }
    let allow_case_insensitive_storage_names = match &options {
        AlterTableOptions::AlterColumnType { case_sensitive, .. } => {
            !case_sensitive || is_iceberg || is_delta
        }
        AlterTableOptions::AlterColumnDefault { .. } => true,
        _ => unreachable!(),
    };
    let column_name = &name[0];
    let index = resolve_storage_column_index(
        input
            .storage_descriptor
            .iter()
            .flat_map(|storage| storage.columns.iter().flatten())
            .chain(input.partition_keys.iter().flatten())
            .map(|column| column.name.as_str()),
        column_name,
        !allow_case_insensitive_storage_names,
    );
    let column = index.and_then(|i| {
        input
            .storage_descriptor
            .iter_mut()
            .flat_map(|storage| storage.columns.iter_mut().flatten())
            .chain(input.partition_keys.iter_mut().flatten())
            .nth(i)
    });
    let Some(column) = column else {
        if is_delta {
            return Ok(());
        }
        return Err(CatalogError::InvalidArgument(format!(
            "Column '{column_name}' does not exist on '{database}.{table}'"
        )));
    };
    match options {
        AlterTableOptions::AlterColumnType {
            name,
            data_type,
            metadata,
            ..
        } => {
            let nested_path = &name[1..];
            let target_type = if is_iceberg {
                let field = arrow::datatypes::Field::new(&column.name, data_type, true)
                    .with_metadata(metadata.into_iter().collect::<arrow::datatypes::Metadata>());
                crate::iceberg::iceberg_arrow_field_to_glue_type(&field)
            } else {
                crate::data_type::arrow_to_glue_type(&data_type)?
            };
            column.r#type = Some(if nested_path.is_empty() {
                target_type
            } else {
                match HiveTypeDialect::Glue.replace_nested_type(
                    column.r#type.as_deref().unwrap_or_default(),
                    nested_path,
                    &target_type,
                    !allow_case_insensitive_storage_names,
                ) {
                    Ok(updated) => updated,
                    Err(_) if is_delta => return Ok(()),
                    Err(e) => return Err(e),
                }
            });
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
        _ => unreachable!(),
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
        AlterTableOptions::ClusterBy { .. } | AlterTableOptions::SyncIdentity { .. } => {}
    }
    Ok(parameters)
}

pub(crate) fn validate_metadata_location_precondition(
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
    let current = crate::iceberg::glue_metadata_location(parameters);
    if current != Some(expected) {
        return Err(CatalogError::Conflict(format!(
            "Cannot commit catalog-managed table '{database}.{table}' because base metadata location '{expected}' does not match current Glue metadata location '{}'",
            current.unwrap_or("<none>")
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
    replace_columns_with_partitions(input, &updated, partition_names, true)
}

fn replace_columns(input: &mut TableInput, schema: &arrow::datatypes::Schema) -> CatalogResult<()> {
    let partition_names = input
        .partition_keys
        .iter()
        .flatten()
        .map(|c| c.name.clone())
        .collect();
    replace_columns_with_partitions(input, schema, partition_names, false)
}

fn replace_columns_with_partitions(
    input: &mut TableInput,
    updated: &arrow::datatypes::Schema,
    partition_names: Vec<String>,
    preserve_partition_types: bool,
) -> CatalogResult<()> {
    use aws_sdk_glue::types::Column;

    use crate::data_type::arrow_to_glue_type;
    let mut columns = Vec::new();
    let mut partition_slots: Vec<Option<Column>> = vec![None; partition_names.len()];
    for field in updated.fields() {
        let mut column = Column::builder()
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
        if let Some(index) = partition_names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(field.name()))
        {
            if partition_slots[index].is_some() {
                return Err(CatalogError::InvalidArgument(format!(
                    "Duplicate partition column: {}",
                    field.name()
                )));
            }
            // Rebuilding the Arrow schema loses declared CHAR/VARCHAR widths.
            if preserve_partition_types
                && let Some(key) = input
                    .partition_keys
                    .as_ref()
                    .and_then(|keys| keys.get(index))
            {
                column.r#type.clone_from(&key.r#type);
            }
            partition_slots[index] = Some(column);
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

    #[test]
    fn test_apply_alter_table_nested_column_types_for_delta_and_iceberg() {
        use arrow::datatypes::DataType;
        use aws_sdk_glue::types::{Column, StorageDescriptor, TableInput};

        let make_table = |params: HashMap<String, String>| {
            TableInput::builder()
                .name("nested")
                .storage_descriptor(
                    StorageDescriptor::builder()
                        .columns(
                            Column::builder()
                                .name("s")
                                .r#type("struct<a:int,d:decimal(5,2)>")
                                .comment("struct doc")
                                .parameters("iceberg.field.id", "1")
                                .build()
                                .unwrap(),
                        )
                        .columns(
                            Column::builder()
                                .name("arr")
                                .r#type("array<struct<f:float>>")
                                .parameters("iceberg.field.id", "4")
                                .build()
                                .unwrap(),
                        )
                        .columns(
                            Column::builder()
                                .name("m")
                                .r#type("map<smallint,int>")
                                .parameters("iceberg.field.id", "7")
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .set_parameters(Some(params))
                .build()
                .unwrap()
        };

        let mut missing_type = make_table(HashMap::from([(
            "spark.sql.sources.provider".to_string(),
            "delta".to_string(),
        )]));
        missing_type
            .storage_descriptor
            .as_mut()
            .unwrap()
            .columns
            .as_mut()
            .unwrap()[0]
            .r#type = None;
        super::apply_alter_table_input(
            "default",
            "nested",
            &mut missing_type,
            AlterTableOptions::AlterColumnType {
                name: vec!["s".into(), "a".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        assert_eq!(
            missing_type.storage_descriptor().unwrap().columns()[0].r#type(),
            None
        );

        // Delta nested widening including map key and decimal scale increase.
        let mut delta_input = make_table(HashMap::from([(
            "spark.sql.sources.provider".to_string(),
            "delta".to_string(),
        )]));
        for (path, dt) in [
            (vec!["s", "a"], DataType::Int64),
            (vec!["s", "d"], DataType::Decimal128(12, 4)),
            (vec!["arr", "element", "f"], DataType::Float64),
            (vec!["m", "key"], DataType::Int32),
            (vec!["m", "value"], DataType::Int64),
        ] {
            super::apply_alter_table_input(
                "default",
                "nested",
                &mut delta_input,
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type: dt,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap();
        }
        let delta_cols = delta_input.storage_descriptor().unwrap().columns();
        assert_eq!(
            delta_cols[0].r#type(),
            Some("struct<a:bigint,d:decimal(12,4)>")
        );
        assert_eq!(delta_cols[0].comment(), Some("struct doc"));
        assert_eq!(delta_cols[1].r#type(), Some("array<struct<f:double>>"));
        assert_eq!(delta_cols[2].r#type(), Some("map<int,bigint>"));

        // Iceberg nested widening preserves iceberg.field.id column parameters.
        let mut iceberg_input = make_table(HashMap::from([(
            "table_type".to_string(),
            "ICEBERG".to_string(),
        )]));
        for (path, dt) in [
            (vec!["s", "a"], DataType::Int64),
            (vec!["s", "d"], DataType::Decimal128(12, 2)),
            (vec!["arr", "element", "f"], DataType::Float64),
            (vec!["m", "value"], DataType::Int64),
        ] {
            super::apply_alter_table_input(
                "default",
                "nested",
                &mut iceberg_input,
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type: dt,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap();
        }
        let ice_cols = iceberg_input.storage_descriptor().unwrap().columns();
        assert_eq!(
            ice_cols[0].r#type(),
            Some("struct<a:bigint,d:decimal(12,2)>")
        );
        assert_eq!(
            ice_cols[0]
                .parameters()
                .and_then(|p| p.get("iceberg.field.id")),
            Some(&"1".to_string())
        );
        assert_eq!(ice_cols[1].r#type(), Some("array<struct<f:double>>"));
        assert_eq!(
            ice_cols[1]
                .parameters()
                .and_then(|p| p.get("iceberg.field.id")),
            Some(&"4".to_string())
        );
        // Only the value changed. Preserve the key spelling in the Glue descriptor.
        assert_eq!(ice_cols[2].r#type(), Some("map<smallint,bigint>"));
        assert_eq!(
            ice_cols[2]
                .parameters()
                .and_then(|p| p.get("iceberg.field.id")),
            Some(&"7".to_string())
        );

        // Empty path and invalid nested segment are rejected for non-Delta tables.
        assert!(super::validate_column_type_path(&[]).is_err());
        assert!(super::validate_column_type_path(&["s".into(), "".into()]).is_err());
        assert!(
            super::apply_alter_table_input(
                "default",
                "nested",
                &mut iceberg_input,
                AlterTableOptions::AlterColumnType {
                    name: vec!["arr".into(), "bad".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .is_err()
        );
        assert!(
            super::apply_alter_table_input(
                "default",
                "nested",
                &mut iceberg_input,
                AlterTableOptions::AlterColumnType {
                    name: vec!["s".into(), "missing".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .is_err()
        );

        // Stale Delta nested schemas (missing nested field or drifted shape) are tolerated
        // gracefully because _delta_log is authoritative and already committed.
        for path in [vec!["s", "b"], vec!["arr", "bad"]] {
            super::apply_alter_table_input(
                "default",
                "nested",
                &mut delta_input,
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .unwrap();
        }
        let delta_cols_after = delta_input.storage_descriptor().unwrap().columns();
        assert_eq!(
            delta_cols_after[0].r#type(),
            Some("struct<a:bigint,d:decimal(12,4)>")
        );
        assert_eq!(
            delta_cols_after[1].r#type(),
            Some("array<struct<f:double>>")
        );

        // Delta also tolerates an unparseable foreign Glue column type string, while
        // non-Delta tables still reject it.
        let make_unparseable = |params: HashMap<String, String>| {
            TableInput::builder()
                .name("unparseable")
                .storage_descriptor(
                    StorageDescriptor::builder()
                        .columns(
                            Column::builder()
                                .name("s")
                                .r#type("foreign_custom_type")
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .set_parameters(Some(params))
                .build()
                .unwrap()
        };
        let mut unparseable_delta = make_unparseable(HashMap::from([(
            "spark.sql.sources.provider".to_string(),
            "delta".to_string(),
        )]));
        super::apply_alter_table_input(
            "default",
            "unparseable",
            &mut unparseable_delta,
            AlterTableOptions::AlterColumnType {
                name: vec!["s".into(), "a".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        assert_eq!(
            unparseable_delta.storage_descriptor().unwrap().columns()[0].r#type(),
            Some("foreign_custom_type")
        );

        let mut unparseable_parquet = make_unparseable(HashMap::from([(
            "classification".to_string(),
            "parquet".to_string(),
        )]));
        assert!(
            super::apply_alter_table_input(
                "default",
                "unparseable",
                &mut unparseable_parquet,
                AlterTableOptions::AlterColumnType {
                    name: vec!["s".into(), "a".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .is_err()
        );
    }

    #[test]
    fn test_apply_alter_table_non_lakehouse_respects_top_level_case_sensitivity() {
        use arrow::datatypes::DataType;
        use aws_sdk_glue::types::{Column, StorageDescriptor, TableInput};

        let mut parquet_input = TableInput::builder()
            .name("parquet_t")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .columns(
                        Column::builder()
                            .name("Payload")
                            .r#type("struct<tag:varchar(8),Val:int>")
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                "spark.sql.sources.provider".to_string(),
                "parquet".to_string(),
            )])))
            .build()
            .unwrap();

        // Top-level case mismatch must be rejected when case_sensitive = true.
        for path in [vec!["payload", "Val"], vec!["payload"]] {
            let err = super::apply_alter_table_input(
                "default",
                "parquet_t",
                &mut parquet_input,
                AlterTableOptions::AlterColumnType {
                    name: path.into_iter().map(String::from).collect(),
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: true,
                },
            )
            .unwrap_err();
            assert!(matches!(err, CatalogError::InvalidArgument(_)));
            assert_eq!(
                parquet_input.storage_descriptor().unwrap().columns()[0].r#type(),
                Some("struct<tag:varchar(8),Val:int>")
            );
        }

        // A stale classifier cannot override the authoritative Spark provider.
        parquet_input
            .parameters
            .as_mut()
            .unwrap()
            .insert("classification".into(), "delta".into());
        // Missing nested segment must still fail on non-Delta Parquet tables.
        assert!(
            super::apply_alter_table_input(
                "default",
                "parquet_t",
                &mut parquet_input,
                AlterTableOptions::AlterColumnType {
                    name: vec!["Payload".into(), "Missing".into()],
                    data_type: DataType::Int64,
                    metadata: vec![],
                    case_sensitive: false,
                },
            )
            .is_err()
        );

        // Exact case succeeds with case_sensitive = true.
        super::apply_alter_table_input(
            "default",
            "parquet_t",
            &mut parquet_input,
            AlterTableOptions::AlterColumnType {
                name: vec!["Payload".into(), "Val".into()],
                data_type: DataType::Int64,
                metadata: vec![],
                case_sensitive: true,
            },
        )
        .unwrap();
        assert_eq!(
            parquet_input.storage_descriptor().unwrap().columns()[0].r#type(),
            Some("struct<tag:varchar(8),Val:bigint>")
        );

        // Case-insensitive lookup still works when case_sensitive = false.
        super::apply_alter_table_input(
            "default",
            "parquet_t",
            &mut parquet_input,
            AlterTableOptions::AlterColumnType {
                name: vec!["payload".into(), "val".into()],
                data_type: DataType::Decimal128(20, 0),
                metadata: vec![],
                case_sensitive: false,
            },
        )
        .unwrap();
        assert_eq!(
            parquet_input.storage_descriptor().unwrap().columns()[0].r#type(),
            Some("struct<tag:varchar(8),Val:decimal(20,0)>")
        );
    }
}
