// SPDX-License-Identifier: Apache-2.0

/// Iceberg table creation logic for AWS Glue Data Catalog.
use std::collections::{HashMap, HashSet};

use arrow::datatypes::{DataType, Field};
use aws_sdk_glue::Client;
use aws_sdk_glue::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_glue::types::{Column, StorageDescriptor, TableInput};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{PublishIcebergTableMode, PublishIcebergTableRequest};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableOptions, Namespace,
};
use sail_common_datafusion::catalog::TableStatus;
use sail_common_datafusion::catalog::iceberg::{
    ICEBERG_TABLE_TYPE_KEY, IcebergTableDisplay, WRITE_LOCATION_PROPERTIES,
    is_iceberg_table_properties,
};
use tokio::sync::OwnedMutexGuard;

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
    if sail_common_datafusion::variant::is_variant_arrow_field(field)
        || sail_common_datafusion::variant::is_marked_variant_storage_type(field.data_type())
    {
        return "variant".to_string();
    }
    iceberg_arrow_type_to_glue_type(field.data_type())
}

pub(crate) fn iceberg_arrow_type_to_glue_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "unknown".to_string(),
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
        DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, _) => {
            "timestamp_nano".to_string()
        }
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

/// Publishes an Iceberg metadata pointer and display metadata to AWS Glue.
pub(crate) async fn publish_iceberg_table(
    provider: &GlueCatalogProvider,
    client: &Client,
    database: &Namespace,
    table: &str,
    request: PublishIcebergTableRequest,
    lock: OwnedMutexGuard<()>,
) -> CatalogResult<()> {
    let database_name = GlueCatalogProvider::database_name(database)?;
    let catalog_id = provider.catalog_id();
    let client = client.clone();
    let table_name = table.to_string();
    let PublishIcebergTableRequest {
        mode,
        metadata_location,
        display,
    } = request;
    match mode {
        PublishIcebergTableMode::Create { if_not_exists } => {
            let table_input =
                table_input_from_metadata(&table_name, &display, &metadata_location, None, None)?;
            let result = tokio::spawn(async move {
                let _lock = lock;
                register_iceberg_table(
                    catalog_id,
                    &client,
                    &database_name,
                    &table_name,
                    table_input,
                    &metadata_location,
                )
                .await
            })
            .await
            .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?;
            match result {
                Err(CatalogError::AlreadyExists(_, _)) if if_not_exists => {
                    provider.get_table(database, table).await.map(|_| ())
                }
                result => result,
            }
        }
        PublishIcebergTableMode::Update {
            expected_metadata_location,
        } => {
            tokio::spawn(async move {
                let _lock = lock;
                let result = client
                    .get_table()
                    .set_catalog_id(catalog_id.clone())
                    .database_name(&database_name)
                    .name(&table_name)
                    .send()
                    .await;
                let table_value = match result {
                    Ok(output) => output
                        .table()
                        .ok_or_else(|| {
                            CatalogError::External("Table response is empty".to_string())
                        })?
                        .clone(),
                    Err(sdk_err) => {
                        let service_err = sdk_err.into_service_error();
                        if service_err.is_entity_not_found_exception() {
                            return Err(CatalogError::NotFound(CatalogObject::Table, table_name));
                        }
                        return Err(CatalogError::External(format!(
                            "Failed to get table for update: {service_err}"
                        )));
                    }
                };
                if table_value.table_type().unwrap_or_default() == "VIRTUAL_VIEW"
                    || !is_iceberg_parameters(table_value.parameters())
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot update Iceberg table '{database_name}.{table_name}' because the catalog entry is no longer an Iceberg table"
                    )));
                }
                let current = observed_metadata_location(&table_value);
                if let Some(expected) = expected_metadata_location.as_deref()
                    && current.as_deref() != Some(expected)
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot commit catalog-managed table '{database_name}.{table_name}' because base metadata location '{expected}' does not match current Glue metadata location '{}'",
                        current.as_deref().unwrap_or("<none>")
                    )));
                }
                let table_input = table_input_from_metadata(
                    &table_name,
                    &display,
                    &metadata_location,
                    current.as_deref(),
                    Some(&table_value),
                )?;
                let mut update_table = client
                    .update_table()
                    .set_catalog_id(catalog_id.clone())
                    .database_name(&database_name)
                    .skip_archive(true)
                    .table_input(table_input);
                if let Some(version_id) = table_value.version_id() {
                    update_table = update_table.version_id(version_id.to_string());
                }
                match update_table
                    .customize()
                    .config_override(crate::no_retry_config())
                    .send()
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(error) => {
                        publication_failure(
                            catalog_id,
                            &client,
                            &database_name,
                            &table_name,
                            &metadata_location,
                            error,
                            CatalogObject::Table,
                        )
                        .await
                    }
                }
            })
            .await
            .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
        }
    }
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
    lock: OwnedMutexGuard<()>,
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

    let catalog_id = provider.catalog_id();
    let client = client.clone();
    let db_name = database_name.clone();
    let table_name = table.to_string();
    let result = tokio::spawn(async move {
        let _lock = lock;
        register_iceberg_table(
            catalog_id,
            &client,
            &db_name,
            &table_name,
            table_input,
            &new_metadata_location,
        )
        .await
    })
    .await
    .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?;

    match result {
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
    catalog_id: Option<String>,
    client: &Client,
    database: &str,
    table: &str,
    input: TableInput,
    metadata_location: &str,
) -> CatalogResult<()> {
    let Err(error) = client
        .create_table()
        .set_catalog_id(catalog_id.clone())
        .database_name(database)
        .table_input(input)
        .customize()
        .config_override(crate::no_retry_config())
        .send()
        .await
    else {
        return Ok(());
    };
    publication_failure(
        catalog_id,
        client,
        database,
        table,
        metadata_location,
        error,
        CatalogObject::Database,
    )
    .await
}

/// Glue mutations use a single SDK attempt. A service rejection is conclusive,
/// while a timed-out request may still commit after a read observes the old pointer.
pub(crate) async fn publication_failure<E>(
    catalog_id: Option<String>,
    client: &Client,
    database: &str,
    table: &str,
    metadata_location: &str,
    error: SdkError<E>,
    missing_object: CatalogObject,
) -> CatalogResult<()>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let message = format!(
        "Glue publication for '{database}.{table}': {}",
        DisplayErrorContext(&error)
    );
    if matches!(error, SdkError::ConstructionFailure(_)) {
        return Err(CatalogError::External(message));
    }
    if let Some(service) = error.as_service_error() {
        let rejection = match service.code() {
            Some("AlreadyExistsException") => Some(CatalogError::AlreadyExists(
                CatalogObject::Table,
                table.into(),
            )),
            Some("EntityNotFoundException") => {
                let name = if missing_object == CatalogObject::Database {
                    database
                } else {
                    table
                };
                Some(CatalogError::NotFound(missing_object, name.into()))
            }
            Some("AccessDeniedException" | "AccessDenied") => {
                Some(CatalogError::Forbidden(message.clone()))
            }
            Some("InvalidInputException" | "ValidationException") => {
                Some(CatalogError::InvalidArgument(message.clone()))
            }
            Some("ConcurrentModificationException") => {
                Some(CatalogError::Conflict(message.clone()))
            }
            Some("ResourceNumberLimitExceededException") => {
                Some(CatalogError::ResourceExhausted(message.clone()))
            }
            Some("OperationTimeoutException" | "RequestTimeout" | "RequestTimeoutException") => {
                None
            }
            _ if error.raw_response().is_some_and(|r| {
                let status = r.status().as_u16();
                (400..500).contains(&status) && status != 408
            }) =>
            {
                Some(CatalogError::External(message.clone()))
            }
            _ => None,
        };
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
    }
    let readback = client
        .get_table()
        .set_catalog_id(catalog_id)
        .database_name(database)
        .name(table)
        .send()
        .await;
    if readback
        .as_ref()
        .ok()
        .and_then(|output| output.table())
        .is_some_and(|table| confirms_metadata_location(table, metadata_location))
    {
        return Ok(());
    }
    Err(CatalogError::CommitStateUnknown(
        format!("Could not confirm publication of '{metadata_location}': {message}").into(),
    ))
}

/// The predecessor is also proof of publication if another writer advanced the pointer.
pub(crate) fn confirms_metadata_location(table: &aws_sdk_glue::types::Table, target: &str) -> bool {
    observed_metadata_location(table).as_deref() == Some(target)
        || table
            .parameters()
            .and_then(|params| params.get("previous_metadata_location"))
            .is_some_and(|previous| previous == target)
}

pub(crate) fn observed_metadata_location(table: &aws_sdk_glue::types::Table) -> Option<String> {
    table
        .parameters()
        .and_then(glue_metadata_location)
        .map(str::to_owned)
}

/// Iceberg Java reads the exact, underscore-separated Glue parameter.
pub(crate) fn glue_metadata_location(parameters: &HashMap<String, String>) -> Option<&str> {
    sail_catalog::lakehouse::iceberg_catalog_metadata_location(
        parameters
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
}

pub(crate) fn is_historical_column(column: &Column) -> bool {
    column
        .parameters()
        .and_then(|p| p.get(ICEBERG_FIELD_CURRENT_KEY))
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
}

/// Build the Glue display and pointer together, as IcebergToGlueConverter and GlueTableOperations do.
pub(crate) fn table_input_from_metadata(
    name: &str,
    display: &IcebergTableDisplay,
    metadata_location: &str,
    previous_metadata_location: Option<&str>,
    existing: Option<&aws_sdk_glue::types::Table>,
) -> CatalogResult<TableInput> {
    let mut comments = HashMap::new();
    for column in existing
        .and_then(|t| t.storage_descriptor())
        .into_iter()
        .flat_map(|sd| sd.columns())
    {
        if let Some(comment) = column.comment() {
            comments.entry(column.name()).or_insert(comment);
        }
    }
    let columns = display
        .columns
        .iter()
        .map(|field| {
            Column::builder()
                .name(&field.name)
                .r#type(&field.type_name)
                .set_comment(field.doc.clone().or_else(|| {
                    comments
                        .get(field.name.as_str())
                        .map(|value| (*value).to_string())
                }))
                .parameters(ICEBERG_FIELD_ID_KEY, field.field_id.to_string())
                .parameters(ICEBERG_FIELD_CURRENT_KEY, field.current.to_string())
                .parameters(ICEBERG_FIELD_OPTIONAL_KEY, field.optional.to_string())
                .build()
                .map_err(|error| CatalogError::InvalidArgument(error.to_string()))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    // TableMetadata in Java strips trailing slashes without removing a URI scheme delimiter.
    let mut location = display.location.as_str();
    while !location.ends_with("://")
        && let Some(prefix) = location.strip_suffix('/')
    {
        location = prefix;
    }
    let mut input = match existing {
        Some(table) => GlueCatalogProvider::table_input(table)?,
        None => TableInput::builder()
            .name(name)
            .build()
            .map_err(|error| CatalogError::InvalidArgument(error.to_string()))?,
    };
    input.table_type = Some("EXTERNAL_TABLE".into());
    if let Some(description) = &display.description {
        input.description = Some(description.clone());
    }
    input.partition_keys = None;
    let storage = input
        .storage_descriptor
        .get_or_insert_with(|| StorageDescriptor::builder().build());
    storage.location = Some(location.into());
    storage.columns = Some(columns);
    storage.additional_locations = Some(display.additional_locations.clone());

    let parameters = input.parameters.get_or_insert_with(HashMap::new);
    parameters.insert(
        ICEBERG_TABLE_TYPE_KEY.into(),
        GLUE_ICEBERG_TABLE_TYPE_VALUE.into(),
    );
    parameters.insert("metadata_location".into(), metadata_location.into());
    if let Some(previous) = previous_metadata_location {
        parameters.insert("previous_metadata_location".into(), previous.into());
    }
    Ok(input)
}

pub(crate) fn build_iceberg_table_input(
    table: &str,
    columns: Vec<CreateTableColumnOptions>,
    location: String,
    comment: Option<String>,
    properties: Vec<(String, String)>,
) -> CatalogResult<TableInput> {
    // The low-level catalog API accepts a caller-supplied pointer and schema directly.
    let pointer = sail_common_datafusion::catalog::managed::metadata_location_value(
        properties.iter().map(|(k, v)| (k.as_str(), v.as_str())),
    )
    .ok_or_else(|| CatalogError::InvalidArgument("Missing Iceberg metadata location".into()))?
    .to_owned();
    let mut fields = Vec::with_capacity(columns.len());
    for (index, column) in columns.into_iter().enumerate() {
        let field = Field::new(&column.name, column.data_type, column.nullable).with_metadata(
            column
                .metadata
                .into_iter()
                .collect::<arrow::datatypes::Metadata>(),
        );
        let field_id = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .or_else(|| field.metadata().get(ICEBERG_FIELD_ID_KEY))
            .map(|value| {
                value
                    .parse::<i32>()
                    .map_err(|e| CatalogError::InvalidArgument(e.to_string()))
            })
            .transpose()?
            .unwrap_or((index + 1) as i32);
        fields.push(
            sail_common_datafusion::catalog::iceberg::IcebergDisplayColumn {
                name: column.name,
                type_name: iceberg_arrow_field_to_glue_type(&field),
                field_id,
                optional: column.nullable,
                current: true,
                doc: column.comment.filter(|doc| !doc.is_empty()),
            },
        );
    }
    let properties: HashMap<_, _> = properties.into_iter().collect();
    let display = IcebergTableDisplay {
        columns: fields,
        location,
        description: comment.or_else(|| properties.get("comment").cloned()),
        additional_locations: extract_additional_locations(&properties),
    };
    table_input_from_metadata(table, &display, &pointer, None, None)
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
        assert!(!params.contains_key("previous_metadata_location"));
        Ok(())
    }
}
