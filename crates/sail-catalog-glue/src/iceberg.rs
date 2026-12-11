// SPDX-License-Identifier: Apache-2.0

/// Iceberg table creation logic for AWS Glue Data Catalog.
use std::collections::HashMap;

use aws_sdk_glue::Client;
use aws_sdk_glue::types::{SerDeInfo, StorageDescriptor, TableInput};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::HiveStorageFormat;
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableOptions, Namespace,
};
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::catalog::iceberg::{
    ICEBERG_CLASSIFICATION_KEY, ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE,
    is_iceberg_table_properties,
};

use crate::GlueCatalogProvider;
use crate::data_type::arrow_to_glue_type;

pub(crate) fn is_iceberg_parameters(parameters: Option<&HashMap<String, String>>) -> bool {
    parameters.is_some_and(|props| {
        is_iceberg_table_properties(
            props
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
    })
}

/// Validated options for Iceberg table creation.
pub(crate) struct ValidatedIcebergOptions {
    pub columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub location: String,
    pub if_not_exists: bool,
    pub properties: Vec<(String, String)>,
}

/// Creates an Iceberg table in AWS Glue using the TableInput API.
///
/// This matches the Apache Iceberg Java Glue catalog implementation
/// (`GlueTableOperations` and `IcebergToGlueConverter`), which registers Iceberg
/// tables as `EXTERNAL_TABLE` entries with `table_type=ICEBERG` and empty Glue
/// partition keys rather than using `OpenTableFormatInput`.
pub(crate) async fn create_iceberg_table(
    provider: &GlueCatalogProvider,
    client: &Client,
    database: &Namespace,
    table: &str,
    options: CreateTableOptions,
) -> CatalogResult<TableStatus> {
    let database_name = GlueCatalogProvider::database_name(database)?;
    let options = validate_iceberg_options(options)?;
    let table_input = build_iceberg_table_input(
        table,
        options.columns,
        options.location,
        options.comment,
        options.properties,
    )?;

    let result = client
        .create_table()
        .set_catalog_id(provider.catalog_id())
        .database_name(&database_name)
        .table_input(table_input)
        .send()
        .await;

    match result {
        Ok(_) => provider.get_table(database, table).await,
        Err(sdk_err) => {
            let service_err = sdk_err.into_service_error();
            if service_err.is_already_exists_exception() {
                if options.if_not_exists {
                    provider.get_table(database, table).await
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_string(),
                    ))
                }
            } else {
                Err(CatalogError::External(format!(
                    "Failed to create Glue Iceberg table: {service_err}"
                )))
            }
        }
    }
}

pub(crate) fn build_iceberg_table_input(
    table: &str,
    columns: Vec<CreateTableColumnOptions>,
    location: String,
    comment: Option<String>,
    properties: Vec<(String, String)>,
) -> CatalogResult<TableInput> {
    let mut regular_columns = Vec::new();
    for column in columns {
        let glue_type = arrow_to_glue_type(&column.data_type)?;
        let glue_column = aws_sdk_glue::types::Column::builder()
            .name(&column.name)
            .r#type(glue_type)
            .set_comment(column.comment.clone())
            .set_parameters(
                column
                    .default
                    .as_ref()
                    .map(|value| HashMap::from([("CURRENT_DEFAULT".to_string(), value.clone())])),
            )
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to build column: {e}")))?;
        regular_columns.push(glue_column);
    }

    let format = HiveStorageFormat::parquet();
    let serde_info = SerDeInfo::builder()
        .serialization_library(format.serde_library)
        .build();
    let storage_descriptor = StorageDescriptor::builder()
        .set_columns(Some(regular_columns))
        .input_format(format.input_format)
        .output_format(format.output_format)
        .serde_info(serde_info)
        .location(location)
        .build();
    let mut parameters: HashMap<String, String> = properties.into_iter().collect();
    parameters.insert(
        ICEBERG_TABLE_TYPE_KEY.to_string(),
        ICEBERG_TABLE_TYPE_VALUE.to_string(),
    );
    parameters.insert("EXTERNAL".to_string(), "TRUE".to_string());
    parameters
        .entry(ICEBERG_CLASSIFICATION_KEY.to_string())
        .or_insert_with(|| ICEBERG_TABLE_TYPE_VALUE.to_string());

    TableInput::builder()
        .name(table)
        .set_description(comment)
        .table_type("EXTERNAL_TABLE")
        .storage_descriptor(storage_descriptor)
        .set_partition_keys(Some(Vec::new()))
        .set_parameters(Some(parameters))
        .build()
        .map_err(|e| CatalogError::InvalidArgument(format!("Failed to build table input: {e}")))
}

/// Validates CreateTableOptions for Iceberg tables.
pub(crate) fn validate_iceberg_create_table_options(
    options: &CreateTableOptions,
    allow_replace: bool,
) -> CatalogResult<()> {
    if options.mode.is_replace() && !allow_replace {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support REPLACE".to_string(),
        ));
    }
    if !options.constraints.is_empty() {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support CONSTRAINT".to_string(),
        ));
    }
    if !options.sort_by.is_empty() && !allow_replace {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support SORT BY".to_string(),
        ));
    }
    if options.bucket_by.is_some() {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support BUCKET BY".to_string(),
        ));
    }

    if !allow_replace {
        if !options.is_external {
            return Err(CatalogError::InvalidArgument(
                "Location is required for Iceberg tables".to_string(),
            ));
        }

        if options.location.is_none() {
            return Err(CatalogError::InvalidArgument(
                "Location is required for Iceberg tables".to_string(),
            ));
        }
    }

    Ok(())
}

fn validate_iceberg_options(options: CreateTableOptions) -> CatalogResult<ValidatedIcebergOptions> {
    validate_iceberg_create_table_options(&options, false)?;
    let CreateTableOptions {
        columns,
        comment,
        constraints: _,
        location,
        format: _,
        partition_by: _,
        sort_by: _,
        bucket_by: _,
        cluster_by: _,
        mode,
        properties,
        is_external: _,
        is_write_precondition: _,
    } = options;

    let location = location.ok_or_else(|| {
        CatalogError::InvalidArgument("Location is required for Iceberg tables".to_string())
    })?;

    // Preserve the table comment in both Glue description and table properties.
    let mut final_properties = properties;
    if let Some(c) = comment {
        final_properties.push(("comment".to_string(), c));
    }
    let comment = final_properties
        .iter()
        .rev()
        .find(|(key, _)| key == "comment")
        .map(|(_, value)| value.clone());

    Ok(ValidatedIcebergOptions {
        columns,
        comment,
        location,
        if_not_exists: mode.ignore_if_exists(),
        properties: final_properties,
    })
}

#[cfg(test)]
mod tests {
    use sail_catalog::provider::CreateTableMode;

    use super::*;

    #[test]
    fn validate_iceberg_create_table_options_respects_allow_replace() {
        let options = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "iceberg".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: false,
            is_write_precondition: true,
        };
        assert!(matches!(
            validate_iceberg_create_table_options(&options, false),
            Err(CatalogError::NotSupported(_))
        ));
        assert!(validate_iceberg_create_table_options(&options, true).is_ok());
    }

    #[test]
    fn validate_iceberg_options_preserves_comment_from_clause_or_property()
    -> Result<(), Box<dyn std::error::Error>> {
        let from_clause = validate_iceberg_options(CreateTableOptions {
            columns: vec![],
            comment: Some("clause comment".into()),
            constraints: vec![],
            location: Some("s3://warehouse/db/orders".into()),
            format: "iceberg".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Create,
            properties: vec![("comment".into(), "property comment".into())],
            is_external: true,
            is_write_precondition: false,
        })?;
        assert_eq!(from_clause.comment.as_deref(), Some("clause comment"));

        let from_property = validate_iceberg_options(CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("s3://warehouse/db/orders".into()),
            format: "iceberg".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Create,
            properties: vec![("comment".into(), "property comment".into())],
            is_external: true,
            is_write_precondition: false,
        })?;
        assert_eq!(from_property.comment.as_deref(), Some("property comment"));
        Ok(())
    }

    #[test]
    fn build_iceberg_table_input_sets_iceberg_markers_and_comment()
    -> Result<(), Box<dyn std::error::Error>> {
        let input = build_iceberg_table_input(
            "orders",
            vec![CreateTableColumnOptions {
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: Some("primary key".into()),
                default: None,
                generated_always_as: None,
                identity: None,
                metadata: Default::default(),
            }],
            "s3://warehouse/db/orders".into(),
            Some("orders table".into()),
            vec![
                (
                    "metadata_location".into(),
                    "s3://warehouse/db/orders/metadata/00001-new.metadata.json".into(),
                ),
                (
                    "previous_metadata_location".into(),
                    "s3://warehouse/db/orders/metadata/00000-old.metadata.json".into(),
                ),
            ],
        )?;
        assert_eq!(input.name(), "orders");
        assert_eq!(input.description(), Some("orders table"));
        assert_eq!(input.table_type(), Some("EXTERNAL_TABLE"));
        assert!(input.partition_keys().is_empty());
        let params = input.parameters().ok_or("missing parameters")?;
        assert_eq!(
            params.get(ICEBERG_TABLE_TYPE_KEY).map(String::as_str),
            Some(ICEBERG_TABLE_TYPE_VALUE)
        );
        assert_eq!(
            params.get(ICEBERG_CLASSIFICATION_KEY).map(String::as_str),
            Some(ICEBERG_TABLE_TYPE_VALUE)
        );
        assert_eq!(params.get("EXTERNAL").map(String::as_str), Some("TRUE"));
        assert_eq!(
            params.get("metadata_location").map(String::as_str),
            Some("s3://warehouse/db/orders/metadata/00001-new.metadata.json")
        );
        assert_eq!(
            params.get("previous_metadata_location").map(String::as_str),
            Some("s3://warehouse/db/orders/metadata/00000-old.metadata.json")
        );
        Ok(())
    }
}
