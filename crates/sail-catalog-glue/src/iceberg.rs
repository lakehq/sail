// SPDX-License-Identifier: Apache-2.0

/// Iceberg table creation logic for AWS Glue Data Catalog.
use std::collections::{HashMap, HashSet};

use arrow::datatypes::{DataType, Field};
use aws_sdk_glue::Client;
use aws_sdk_glue::types::{Column, StorageDescriptor, TableInput};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, ColumnChange, CreateTableColumnOptions, CreateTableOptions,
    Namespace, TableSchemaChange,
};
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::catalog::iceberg::{
    ICEBERG_TABLE_TYPE_KEY, WRITE_LOCATION_PROPERTIES, is_iceberg_table_properties,
};

use crate::GlueCatalogProvider;

/// Glue `table_type` parameter value matching Apache Iceberg Java
/// (`BaseMetastoreTableOperations.ICEBERG_TABLE_TYPE_VALUE.toUpperCase(Locale.ROOT)`).
pub(crate) const GLUE_ICEBERG_TABLE_TYPE_VALUE: &str = "ICEBERG";

/// Glue column parameter keys matching Apache Iceberg Java (`IcebergToGlueConverter`).
pub(crate) const ICEBERG_FIELD_ID_KEY: &str = "iceberg.field.id";
pub(crate) const ICEBERG_FIELD_OPTIONAL_KEY: &str = "iceberg.field.optional";
pub(crate) const ICEBERG_FIELD_CURRENT_KEY: &str = "iceberg.field.current";
pub(crate) const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";

pub(crate) fn is_iceberg_parameters(parameters: Option<&HashMap<String, String>>) -> bool {
    parameters.is_some_and(|props| {
        is_iceberg_table_properties(
            props
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
    })
}

pub(crate) fn extract_additional_locations(parameters: &HashMap<String, String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut locations = Vec::new();
    for key in WRITE_LOCATION_PROPERTIES {
        if let Some(value) = parameters.get(*key)
            && !value.is_empty()
            && seen.insert(value.as_str())
        {
            locations.push(value.clone());
        }
    }
    locations
}

/// Converts an Arrow field to a best-effort Glue display type string for Iceberg columns,
/// matching Apache Iceberg Java (`IcebergToGlueConverter.toTypeString`).
pub(crate) fn iceberg_arrow_field_to_glue_type(field: &Field) -> String {
    if sail_common_datafusion::uuid::is_uuid_field(field) {
        return "string".to_string();
    }
    iceberg_arrow_type_to_glue_type(field.data_type())
}

pub(crate) fn iceberg_arrow_type_to_glue_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "void".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => {
            "int".to_string()
        }
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "bigint".to_string(),
        DataType::Float16 | DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => format!("decimal({precision},{scale})"),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => "string".to_string(),
        DataType::Timestamp(_, _) => "timestamp".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary".to_string(),
        DataType::List(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => {
            format!("array<{}>", iceberg_arrow_field_to_glue_type(field))
        }
        DataType::Struct(fields) => {
            let formatted = fields
                .iter()
                .map(|field| {
                    format!(
                        "{}:{}",
                        field.name(),
                        iceberg_arrow_field_to_glue_type(field)
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("struct<{formatted}>")
        }
        DataType::Map(field, _) => {
            if let DataType::Struct(fields) = field.data_type()
                && fields.len() == 2
            {
                format!(
                    "map<{},{}>",
                    iceberg_arrow_field_to_glue_type(&fields[0]),
                    iceberg_arrow_field_to_glue_type(&fields[1])
                )
            } else {
                "string".to_string()
            }
        }
        DataType::Dictionary(_, value_type) => iceberg_arrow_type_to_glue_type(value_type),
        _ => "string".to_string(),
    }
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
    let new_metadata_location = sail_common_datafusion::catalog::managed::metadata_location_value(
        options
            .properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .ok_or_else(|| {
        CatalogError::InvalidArgument("Missing metadata location for Glue Iceberg creation".into())
    })?
    .to_owned();
    let table_input = build_iceberg_table_input(
        table,
        options.columns,
        options.location,
        options.comment,
        options.properties,
    )?;

    match register_iceberg_table(
        provider,
        client,
        &database_name,
        table,
        table_input,
        &new_metadata_location,
    )
    .await
    {
        Ok(()) => {
            provider.get_table(database, table).await.map_err(|error| {
                CatalogError::CommitStateUnknown(format!(
                "Glue created '{database_name}.{table}' but fetching its status failed: {error}"
            ).into())
            })
        }
        Err(CatalogError::AlreadyExists(_, _)) if options.if_not_exists => {
            provider.get_table(database, table).await
        }
        Err(error) => Err(error),
    }
}

/// Make one registration attempt so a service rejection always describes the original request.
pub(crate) async fn register_iceberg_table(
    provider: &GlueCatalogProvider,
    client: &Client,
    database: &str,
    table: &str,
    input: TableInput,
    metadata_location: &str,
) -> CatalogResult<()> {
    let Err(error) = client
        .create_table()
        .set_catalog_id(provider.catalog_id())
        .database_name(database)
        .table_input(input)
        .customize()
        .config_override(crate::no_retry_config())
        .send()
        .await
    else {
        return Ok(());
    };
    if let Some(service) = error.as_service_error() {
        if service.is_already_exists_exception() {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                table.into(),
            ));
        }
        if service.is_entity_not_found_exception() {
            return Err(CatalogError::NotFound(
                CatalogObject::Database,
                database.into(),
            ));
        }
        if service.is_invalid_input_exception() {
            return Err(CatalogError::InvalidArgument(format!(
                "Failed to create Glue table: {service}"
            )));
        }
    }
    // After a lost response, a concurrent commit may already have advanced the pointer.
    let readback = client
        .get_table()
        .set_catalog_id(provider.catalog_id())
        .database_name(database)
        .name(table)
        .send()
        .await;
    if readback
        .as_ref()
        .ok()
        .and_then(|output| output.table())
        .and_then(observed_metadata_location)
        .as_deref()
        == Some(metadata_location)
    {
        return Ok(());
    }
    Err(CatalogError::CommitStateUnknown(format!(
        "Could not confirm creation of Glue table '{database}.{table}' at '{metadata_location}': {}",
        aws_sdk_glue::error::DisplayErrorContext(&error)
    ).into()))
}

pub(crate) fn observed_metadata_location(table: &aws_sdk_glue::types::Table) -> Option<String> {
    table.parameters().and_then(|parameters| {
        sail_common_datafusion::catalog::managed::metadata_location_value(
            parameters
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .map(ToString::to_string)
    })
}

pub(crate) fn is_historical_column(column: &Column) -> bool {
    column
        .parameters()
        .and_then(|p| p.get(ICEBERG_FIELD_CURRENT_KEY))
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
}

fn build_column(
    field: &Field,
    id: String,
    comment: Option<String>,
    mut parameters: HashMap<String, String>,
) -> CatalogResult<Column> {
    parameters.insert(ICEBERG_FIELD_ID_KEY.into(), id);
    parameters.insert(
        ICEBERG_FIELD_OPTIONAL_KEY.into(),
        field.is_nullable().to_string(),
    );
    parameters.insert(ICEBERG_FIELD_CURRENT_KEY.into(), "true".into());
    Column::builder()
        .name(field.name())
        .r#type(iceberg_arrow_field_to_glue_type(field))
        .set_comment(comment)
        .set_parameters(Some(parameters))
        .build()
        .map_err(|error| CatalogError::InvalidArgument(error.to_string()))
}

fn unchanged_glue_comment<'a>(column: &'a Column, options: &AlterTableOptions) -> Option<&'a str> {
    let comment = column.comment()?;
    let AlterTableOptions::AlterColumns {
        changes,
        case_sensitive,
    } = options
    else {
        return None;
    };
    let mut name = column.name();
    for change in changes {
        if let [target] = change.path()
            && (target == name || (!case_sensitive && target.eq_ignore_ascii_case(name)))
        {
            match change {
                ColumnChange::Rename { name: new_name, .. } => name = new_name,
                ColumnChange::Comment { .. } => return None,
                _ => {}
            }
        }
    }
    Some(comment)
}

/// Rebuild current Glue columns from Iceberg. Older Glue entries can include historical
/// names or omit field IDs. Keep catalog-only parameters on the corresponding current field.
pub(crate) fn sync_schema(
    input: &mut TableInput,
    change: &TableSchemaChange,
    options: &AlterTableOptions,
) -> CatalogResult<()> {
    let storage = input
        .storage_descriptor
        .as_mut()
        .ok_or_else(|| CatalogError::InvalidArgument("Missing Glue storage descriptor".into()))?;
    let previous = storage.columns();
    let mut by_id = HashMap::new();
    let previous_ids: HashMap<_, _> = change
        .previous
        .fields()
        .iter()
        .filter_map(|field| {
            Some((
                field.name().as_str(),
                field.metadata().get(PARQUET_FIELD_ID_META_KEY)?,
            ))
        })
        .collect();
    for column in previous
        .iter()
        .filter(|column| !is_historical_column(column))
    {
        if let Some(id) = column
            .parameters()
            .and_then(|p| p.get(ICEBERG_FIELD_ID_KEY))
            .or_else(|| previous_ids.get(column.name()).copied())
        {
            by_id.insert(id.as_str(), column);
        }
    }
    let mut columns = Vec::with_capacity(change.current.fields().len());
    let mut names = HashSet::new();
    for field in change.current.fields() {
        let id = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .ok_or_else(|| {
                CatalogError::InvalidArgument(format!(
                    "Missing Iceberg field ID on '{}'",
                    field.name()
                ))
            })?;
        let previous_column = by_id.get(id.as_str());
        let parameters = previous_column
            .and_then(|c| c.parameters())
            .cloned()
            .unwrap_or_default();
        let comment = field.metadata().get("doc").cloned().or_else(|| {
            previous_column
                .and_then(|column| unchanged_glue_comment(column, options))
                .map(str::to_owned)
        });
        columns.push(build_column(field, id.clone(), comment, parameters)?);
        names.insert(field.name().as_str());
    }
    columns.extend(
        previous
            .iter()
            .filter(|c| is_historical_column(c) && !names.contains(c.name()))
            .cloned(),
    );
    storage.columns = Some(columns);
    Ok(())
}

pub(crate) fn build_iceberg_table_input(
    table: &str,
    columns: Vec<CreateTableColumnOptions>,
    location: String,
    comment: Option<String>,
    properties: Vec<(String, String)>,
) -> CatalogResult<TableInput> {
    let mut regular_columns = Vec::with_capacity(columns.len());
    for (idx, column) in columns.into_iter().enumerate() {
        let field = Field::new(&column.name, column.data_type.clone(), column.nullable)
            .with_metadata(
                column
                    .metadata
                    .iter()
                    .collect::<arrow::datatypes::Metadata>(),
            );
        let field_id = column
            .metadata
            .get(PARQUET_FIELD_ID_META_KEY)
            .or_else(|| column.metadata.get(ICEBERG_FIELD_ID_KEY))
            .cloned()
            .unwrap_or_else(|| (idx + 1).to_string());
        let mut parameters = HashMap::new();
        if let Some(default) = column.default {
            parameters.insert("CURRENT_DEFAULT".into(), default);
        }
        let glue_column = build_column(&field, field_id, column.comment, parameters)?;
        regular_columns.push(glue_column);
    }

    let mut parameters: HashMap<String, String> = properties.into_iter().collect();
    let description = comment.or_else(|| parameters.get("comment").cloned());
    parameters.remove("comment");
    parameters.insert(
        ICEBERG_TABLE_TYPE_KEY.to_string(),
        GLUE_ICEBERG_TABLE_TYPE_VALUE.to_string(),
    );

    let additional_locations = extract_additional_locations(&parameters);
    let mut storage_descriptor = StorageDescriptor::builder()
        .set_columns(Some(regular_columns))
        .location(location);
    if !additional_locations.is_empty() {
        storage_descriptor =
            storage_descriptor.set_additional_locations(Some(additional_locations));
    }

    TableInput::builder()
        .name(table)
        .set_description(description)
        .table_type("EXTERNAL_TABLE")
        .storage_descriptor(storage_descriptor.build())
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

    if !allow_replace && options.location.is_none() {
        return Err(CatalogError::InvalidArgument(
            "Location is required for Iceberg tables".to_string(),
        ));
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

    let comment = comment.or_else(|| {
        properties
            .iter()
            .rev()
            .find(|(key, _)| key == "comment")
            .map(|(_, value)| value.clone())
    });

    Ok(ValidatedIcebergOptions {
        columns,
        comment,
        location,
        if_not_exists: mode.ignore_if_exists(),
        properties,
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
    fn validate_iceberg_create_table_options_allows_derived_location() {
        let options = CreateTableOptions {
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
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };
        assert!(validate_iceberg_create_table_options(&options, false).is_ok());

        let missing_location = CreateTableOptions {
            location: None,
            ..options
        };
        assert!(matches!(
            validate_iceberg_create_table_options(&missing_location, false),
            Err(CatalogError::InvalidArgument(_))
        ));
    }

    #[test]
    fn build_iceberg_table_input_matches_iceberg_java_glue_converter()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut uuid_metadata = std::collections::BTreeMap::new();
        uuid_metadata.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
        uuid_metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), "10".to_string());

        let input = build_iceberg_table_input(
            "orders",
            vec![
                CreateTableColumnOptions {
                    name: "id".into(),
                    data_type: arrow::datatypes::DataType::Int64,
                    nullable: false,
                    comment: Some("primary key".into()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    metadata: Default::default(),
                },
                CreateTableColumnOptions {
                    name: "small".into(),
                    data_type: arrow::datatypes::DataType::Int16,
                    nullable: true,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    metadata: Default::default(),
                },
                CreateTableColumnOptions {
                    name: "amount".into(),
                    data_type: arrow::datatypes::DataType::Decimal32(8, 2),
                    nullable: true,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    metadata: Default::default(),
                },
                CreateTableColumnOptions {
                    name: "trace_id".into(),
                    data_type: arrow::datatypes::DataType::FixedSizeBinary(16),
                    nullable: true,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    metadata: uuid_metadata,
                },
            ],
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
                ("comment".into(), "stale property comment".into()),
                (
                    "write.data.path".into(),
                    "s3://warehouse/db/orders/custom-data".into(),
                ),
                (
                    "write.metadata.path".into(),
                    "s3://warehouse/db/orders/custom-meta".into(),
                ),
            ],
        )?;
        assert_eq!(input.name(), "orders");
        assert_eq!(input.description(), Some("orders table"));
        assert_eq!(input.table_type(), Some("EXTERNAL_TABLE"));
        assert!(input.partition_keys().is_empty());

        let sd = input
            .storage_descriptor()
            .ok_or("missing storage descriptor")?;
        assert_eq!(sd.location(), Some("s3://warehouse/db/orders"));
        assert_eq!(sd.input_format(), None);
        assert_eq!(sd.output_format(), None);
        assert!(sd.serde_info().is_none());
        assert_eq!(
            sd.additional_locations(),
            &[
                "s3://warehouse/db/orders/custom-data".to_string(),
                "s3://warehouse/db/orders/custom-meta".to_string(),
            ]
        );
        assert_eq!(sd.columns().len(), 4);
        assert_eq!(sd.columns()[0].r#type(), Some("bigint"));
        assert_eq!(
            sd.columns()[0]
                .parameters()
                .and_then(|p| p.get(ICEBERG_FIELD_ID_KEY))
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            sd.columns()[0]
                .parameters()
                .and_then(|p| p.get(ICEBERG_FIELD_OPTIONAL_KEY))
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            sd.columns()[0]
                .parameters()
                .and_then(|p| p.get(ICEBERG_FIELD_CURRENT_KEY))
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(sd.columns()[1].r#type(), Some("int"));
        assert_eq!(sd.columns()[2].r#type(), Some("decimal(8,2)"));
        assert_eq!(sd.columns()[3].r#type(), Some("string"));
        assert_eq!(
            sd.columns()[3]
                .parameters()
                .and_then(|p| p.get(ICEBERG_FIELD_ID_KEY))
                .map(String::as_str),
            Some("10")
        );

        let params = input.parameters().ok_or("missing parameters")?;
        assert_eq!(
            params.get(ICEBERG_TABLE_TYPE_KEY).map(String::as_str),
            Some("ICEBERG")
        );
        assert!(!params.contains_key("classification"));
        assert!(!params.contains_key("EXTERNAL"));
        assert!(!params.contains_key("comment"));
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
