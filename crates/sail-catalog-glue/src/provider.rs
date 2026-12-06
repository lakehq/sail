// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_sdk_glue::Client;
use aws_sdk_glue::config::Region;
use aws_sdk_glue::types::{
    Partition, StorageDescriptor, Table, TableInput, ViewDefinitionInput, ViewRepresentationInput,
};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::{HiveDetectedFormat, HiveStorageFormat};
use sail_catalog::lakehouse::{
    LakehouseResolvedTable, RegisteredFileTable, ResolveLakehouseTableRequest,
    StagedTableReplacement, resolve_lakehouse_table_status,
};
use sail_catalog::provider::{
    AlterTableOptions, CatalogFilePartition, CatalogProvider, CreateDatabaseOptions,
    CreateTableColumnOptions, CreateTableMetadataRequirement, CreateTableMode, CreateTableOptions,
    CreateViewColumnOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions,
    DropViewOptions, LakeSourceCreateMetadataMode, Namespace, PartitionFileFormat,
    StageTableOptions, TablePublication,
};
use sail_catalog::utils::quote_namespace_if_needed;
use sail_common_datafusion::catalog::{
    DatabaseStatus, LakehouseOperation, ReplacementAuthority, TableColumnStatus, TableKind,
    TableReplacement, TableStatus, identity_partition_fields,
};
use tokio::sync::OnceCell;

use crate::data_type::{arrow_to_glue_type, glue_type_to_arrow};
use crate::{hive, iceberg, managed_table};

fn normalize_location_for_comparison(location: &str) -> String {
    let trimmed = location.trim().trim_end_matches('/');
    if let Some(path) = trimmed.strip_prefix("file://") {
        format!("file://{}", path.trim_end_matches('/'))
    } else if trimmed.starts_with('/') {
        format!("file://{trimmed}")
    } else {
        trimmed.to_string()
    }
}

/// Configuration for AWS Glue Data Catalog.
#[derive(Debug, Clone, Default)]
pub struct GlueCatalogConfig {
    /// AWS Glue Data Catalog ID. If not set, AWS uses the caller's account ID.
    pub catalog_id: Option<String>,
    /// AWS region (e.g., "us-east-1"). If not set, uses default from credential chain.
    pub region: Option<String>,
    /// Custom endpoint URL (optional). Useful for VPC endpoints or local development.
    pub endpoint_url: Option<String>,
}

/// An AWS Glue Data Catalog provider.
pub struct GlueCatalogProvider {
    name: String,
    config: GlueCatalogConfig,
    credentials: Option<Credentials>,
    client: OnceCell<Client>,
}

impl GlueCatalogProvider {
    pub fn new(name: String, config: GlueCatalogConfig) -> Self {
        Self {
            name,
            config,
            credentials: None,
            client: OnceCell::new(),
        }
    }

    #[doc(hidden)]
    pub fn new_with_static_credentials(
        name: String,
        config: GlueCatalogConfig,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    ) -> Self {
        Self {
            name,
            config,
            credentials: Some(Credentials::new(
                access_key_id,
                secret_access_key,
                session_token,
                None,
                "sail-glue-catalog-config",
            )),
            client: OnceCell::new(),
        }
    }

    pub(super) async fn get_client(&self) -> CatalogResult<&Client> {
        self.client
            .get_or_try_init(|| async {
                let mut config_loader = aws_config::defaults(BehaviorVersion::latest());

                if let Some(region) = &self.config.region {
                    config_loader = config_loader.region(Region::new(region.clone()));
                }

                if let Some(endpoint) = &self.config.endpoint_url {
                    config_loader = config_loader.endpoint_url(endpoint);
                }

                if let Some(credentials) = &self.credentials {
                    config_loader = config_loader.credentials_provider(credentials.clone());
                }

                let sdk_config = config_loader.load().await;
                Ok(Client::new(&sdk_config))
            })
            .await
    }

    pub(super) fn has_custom_endpoint(&self) -> bool {
        self.config.endpoint_url.is_some()
    }

    /// Returns the configured AWS Glue Data Catalog ID.
    pub(super) fn catalog_id(&self) -> Option<String> {
        self.config.catalog_id.clone()
    }

    pub(super) fn database_name(database: &Namespace) -> CatalogResult<String> {
        if database.tail.is_empty() {
            Ok(database.head.to_string())
        } else {
            Err(CatalogError::InvalidArgument(format!(
                "Glue catalog does not support multi-level database names: {}",
                quote_namespace_if_needed(database)
            )))
        }
    }

    fn database_to_status(
        &self,
        db: &aws_sdk_glue::types::Database,
    ) -> CatalogResult<DatabaseStatus> {
        let name = db.name();
        let properties: Vec<(String, String)> = db
            .parameters()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();

        Ok(DatabaseStatus {
            catalog: self.name.clone(),
            database: vec![name.to_string()],
            comment: db.description().map(|s| s.to_string()),
            location: db.location_uri().map(|s| s.to_string()),
            properties,
        })
    }

    async fn fetch_table(&self, database: &Namespace, table: &str) -> CatalogResult<Table> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .get_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(table)
            .send()
            .await;

        match result {
            Ok(output) => {
                let tbl = output
                    .table
                    .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?;

                // Reject views - they should be accessed via get_view
                if matches!(tbl.table_type(), Some(t) if t == "VIRTUAL_VIEW") {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }

                Ok(tbl)
            }
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to get table: {service_err}"
                    )))
                }
            }
        }
    }

    fn table_to_status(
        &self,
        database: &Namespace,
        table: &aws_sdk_glue::types::Table,
    ) -> CatalogResult<TableStatus> {
        let table_name = table.name().to_string();
        let comment = table.description().map(|s| s.to_string());

        // Get storage descriptor info
        let storage = table.storage_descriptor();

        // Extract location
        let location = storage.and_then(|sd| sd.location()).map(|s| s.to_string());

        let format = if iceberg::is_iceberg_parameters(table.parameters()) {
            "iceberg".to_string()
        } else if let Some(provider) = table_provider_format(table.parameters()) {
            provider
        } else {
            hive_storage_format(storage)
        };

        // Extract columns from storage descriptor
        let mut columns: Vec<TableColumnStatus> = storage
            .map(|sd| sd.columns())
            .unwrap_or_default()
            .iter()
            .filter_map(|col| {
                let name = col.name().to_string();
                let type_str = col.r#type()?;
                let data_type = glue_type_to_arrow(type_str).ok()?;
                Some(TableColumnStatus {
                    metadata: Default::default(),
                    name,
                    data_type,
                    nullable: true, // Glue doesn't track nullability
                    comment: col.comment().map(|s| s.to_string()),
                    default: col
                        .parameters()
                        .and_then(|p| p.get("CURRENT_DEFAULT"))
                        .cloned(),
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                })
            })
            .collect();

        // Extract partition keys
        let partition_keys: Vec<String> = table
            .partition_keys()
            .iter()
            .map(|pk| pk.name().to_string())
            .collect();

        // Add partition columns
        for pk in table.partition_keys() {
            if let Some(type_str) = pk.r#type()
                && let Ok(data_type) = glue_type_to_arrow(type_str)
            {
                columns.push(TableColumnStatus {
                    metadata: Default::default(),
                    name: pk.name().to_string(),
                    data_type,
                    nullable: true,
                    comment: pk.comment().map(|s| s.to_string()),
                    default: pk
                        .parameters()
                        .and_then(|p| p.get("CURRENT_DEFAULT"))
                        .cloned(),
                    generated_always_as: None,
                    identity: None,
                    is_partition: true,
                    is_bucket: false,
                    is_cluster: false,
                });
            }
        }

        // Extract properties
        let properties: Vec<(String, String)> = table
            .parameters()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();

        Ok(TableStatus {
            catalog: Some(self.name.clone()),
            database: database.clone().into(),
            name: table_name,
            kind: TableKind::Table {
                columns,
                comment,
                constraints: vec![],
                location,
                format,
                partition_by: identity_partition_fields(&partition_keys),
                sort_by: vec![],
                bucket_by: None,
                properties,
                is_external: true,
            },
            catalog_metadata: vec![],
        })
    }

    fn view_to_status(
        &self,
        database: &Namespace,
        table: &aws_sdk_glue::types::Table,
    ) -> CatalogResult<TableStatus> {
        let view_name = table.name().to_string();
        let comment = table.description().map(|s| s.to_string());

        // Glue Data Catalog views keep their SQL in `ViewDefinition`. Views created
        // by Athena, Hive or Spark (for example on EMR or in Glue ETL jobs) only
        // set the table-level `ViewOriginalText`, so fall back to it.
        let definition = table
            .view_definition()
            .and_then(|vd| vd.representations().first())
            .and_then(|rep| rep.view_original_text())
            .filter(|text| !text.is_empty())
            .or_else(|| table.view_original_text())
            .filter(|text| !text.is_empty())
            .ok_or_else(|| CatalogError::External("View has no definition".to_string()))?
            .to_string();

        let storage = table.storage_descriptor();
        let columns: Vec<TableColumnStatus> = storage
            .map(|sd| sd.columns())
            .unwrap_or_default()
            .iter()
            .filter_map(|col| {
                let name = col.name().to_string();
                let type_str = col.r#type()?;
                let data_type = glue_type_to_arrow(type_str).ok()?;
                Some(TableColumnStatus {
                    metadata: Default::default(),
                    name,
                    data_type,
                    nullable: true,
                    comment: col.comment().map(|s| s.to_string()),
                    default: col
                        .parameters()
                        .and_then(|p| p.get("CURRENT_DEFAULT"))
                        .cloned(),
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                })
            })
            .collect();

        let properties: Vec<(String, String)> = table
            .parameters()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();

        Ok(TableStatus {
            catalog: Some(self.name.clone()),
            database: database.clone().into(),
            name: view_name,
            kind: TableKind::View {
                definition,
                columns,
                comment,
                properties,
            },
            catalog_metadata: vec![],
        })
    }

    fn table_input_with_parameters(
        table: &Table,
        parameters: HashMap<String, String>,
    ) -> CatalogResult<TableInput> {
        TableInput::builder()
            .name(table.name())
            .set_description(table.description.clone())
            .set_owner(table.owner.clone())
            .set_last_access_time(table.last_access_time)
            .set_last_analyzed_time(table.last_analyzed_time)
            .retention(table.retention)
            .set_storage_descriptor(table.storage_descriptor.clone())
            .set_partition_keys(table.partition_keys.clone())
            .set_view_original_text(table.view_original_text.clone())
            .set_view_expanded_text(table.view_expanded_text.clone())
            .set_table_type(table.table_type.clone())
            .set_parameters(Some(parameters))
            .set_target_table(table.target_table.clone())
            .build()
            .map_err(|e| {
                CatalogError::InvalidArgument(format!("Failed to build table update input: {e}"))
            })
    }

    /// Builds Glue columns from CreateViewColumnOptions.
    fn build_view_columns(
        columns: Vec<CreateViewColumnOptions>,
    ) -> CatalogResult<Vec<aws_sdk_glue::types::Column>> {
        columns
            .into_iter()
            .map(|col| {
                let glue_type = arrow_to_glue_type(&col.data_type)?;
                aws_sdk_glue::types::Column::builder()
                    .name(&col.name)
                    .r#type(glue_type)
                    .set_comment(col.comment.clone())
                    .build()
                    .map_err(|e| CatalogError::External(format!("Failed to build column: {e}")))
            })
            .collect()
    }

    /// Builds a Glue TableInput for a view.
    fn build_view_input(
        view_name: &str,
        columns: Vec<aws_sdk_glue::types::Column>,
        definition: &str,
        comment: Option<&str>,
        properties: Vec<(String, String)>,
    ) -> CatalogResult<TableInput> {
        let parameters: Option<HashMap<String, String>> = if properties.is_empty() {
            None
        } else {
            Some(properties.into_iter().collect())
        };

        let storage_descriptor = StorageDescriptor::builder()
            .set_columns(Some(columns))
            .build();

        let view_representation = ViewRepresentationInput::builder()
            .view_original_text(definition)
            .build();

        let view_definition = ViewDefinitionInput::builder()
            .representations(view_representation)
            .build();

        let mut builder = TableInput::builder()
            .name(view_name)
            .table_type("VIRTUAL_VIEW")
            .view_definition(view_definition)
            .storage_descriptor(storage_descriptor);

        if let Some(desc) = comment {
            builder = builder.description(desc);
        }

        if let Some(params) = parameters {
            builder = builder.set_parameters(Some(params));
        }

        builder
            .build()
            .map_err(|e| CatalogError::InvalidArgument(format!("Failed to build view input: {e}")))
    }
}

fn hive_storage_format(storage: Option<&StorageDescriptor>) -> String {
    HiveDetectedFormat::detect(
        storage
            .and_then(|sd| sd.serde_info())
            .and_then(|si| si.serialization_library()),
        storage.and_then(|sd| sd.input_format()),
        storage.and_then(|sd| sd.output_format()),
    )
    .as_str()
    .to_string()
}

fn csv_read_options(storage: Option<&StorageDescriptor>) -> Vec<(String, String)> {
    let serde = storage.and_then(|sd| sd.serde_info());
    let csv_parameters = serde
        .filter(|serde| {
            serde
                .serialization_library()
                .is_none_or(|s| s == "org.apache.hadoop.hive.serde2.OpenCSVSerde")
        })
        .and_then(|serde| serde.parameters());
    [
        ("separatorChar", "delimiter"),
        ("quoteChar", "quote"),
        ("escapeChar", "escape"),
    ]
    .into_iter()
    .filter_map(|(property, option)| {
        csv_parameters?
            .get(property)
            .map(|value| (option.to_string(), value.clone()))
    })
    .collect()
}

fn registered_file_partition(partition: Partition) -> CatalogFilePartition {
    let storage = partition.storage_descriptor();
    let serde = storage
        .and_then(|sd| sd.serde_info())
        .and_then(|s| s.serialization_library());
    let input = storage.and_then(|sd| sd.input_format());
    let output = storage.and_then(|sd| sd.output_format());
    let text = HiveStorageFormat::textfile();
    let format = if serde.is_none() && input.is_none() && output.is_none() {
        PartitionFileFormat::Inherit
    } else if serde.is_none()
        && input.is_none_or(|i| i == text.input_format)
        && output.is_none_or(|o| o == text.output_format)
    {
        PartitionFileFormat::HiveText
    } else {
        PartitionFileFormat::Explicit(hive_storage_format(storage))
    };
    CatalogFilePartition {
        read_options: csv_read_options(storage),
        format,
        location: partition
            .storage_descriptor
            .and_then(|sd| sd.location)
            .map(sail_catalog::hive_format::file_source_location),
        values: partition.values.unwrap_or_default(),
    }
}

fn table_provider_format(parameters: Option<&HashMap<String, String>>) -> Option<String> {
    let provider = parameters?
        .get(hive::SPARK_DATASOURCE_PROVIDER_KEY)?
        .trim()
        .to_ascii_lowercase();
    Some(provider)
}

#[async_trait::async_trait]
impl CatalogProvider for GlueCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;

        let parameters: Option<HashMap<String, String>> = if properties.is_empty() {
            None
        } else {
            Some(properties.into_iter().collect())
        };

        let mut database_input = aws_sdk_glue::types::DatabaseInput::builder().name(&database_name);

        if let Some(desc) = &comment {
            database_input = database_input.description(desc);
        }
        if let Some(loc) = &location {
            database_input = database_input.location_uri(loc);
        }
        if let Some(params) = parameters {
            database_input = database_input.set_parameters(Some(params));
        }

        let database_input = database_input.build().map_err(|e| {
            CatalogError::InvalidArgument(format!("Failed to build database input: {e}"))
        })?;

        let result = client
            .create_database()
            .set_catalog_id(self.catalog_id())
            .database_input(database_input)
            .send()
            .await;

        match result {
            Ok(_) => self.get_database(database).await,
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_already_exists_exception() {
                    if if_not_exists {
                        self.get_database(database).await
                    } else {
                        Err(CatalogError::AlreadyExists(
                            CatalogObject::Database,
                            database_name,
                        ))
                    }
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to create database: {service_err}"
                    )))
                }
            }
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .get_database()
            .set_catalog_id(self.catalog_id())
            .name(&database_name)
            .send()
            .await;

        match result {
            Ok(output) => {
                let db = output.database().ok_or_else(|| {
                    CatalogError::External("Database response is empty".to_string())
                })?;
                self.database_to_status(db)
            }
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        database_name,
                    ))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to get database: {service_err}"
                    )))
                }
            }
        }
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let client = self.get_client().await?;

        let mut databases = Vec::new();
        let mut paginator = client
            .get_databases()
            .set_catalog_id(self.catalog_id())
            .into_paginator()
            .send();

        while let Some(page) = paginator
            .next()
            .await
            .transpose()
            .map_err(|e| CatalogError::External(format!("Failed to list databases: {e}")))?
        {
            for db in page.database_list() {
                let status = self.database_to_status(db)?;
                if let Some(p) = prefix {
                    let database_namespace = Namespace::try_from(status.database.clone())
                        .map_err(|e| CatalogError::External(format!("Invalid namespace: {e}")))?;
                    if !p.is_parent_of(&database_namespace) && p != &database_namespace {
                        continue;
                    }
                }
                databases.push(status);
            }
        }

        Ok(databases)
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let DropDatabaseOptions {
            if_exists,
            cascade: _, // Glue requires database to be empty; cascade not directly supported
        } = options;

        let result = client
            .delete_database()
            .set_catalog_id(self.catalog_id())
            .name(&database_name)
            .send()
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    if if_exists {
                        Ok(())
                    } else {
                        Err(CatalogError::NotFound(
                            CatalogObject::Database,
                            database_name,
                        ))
                    }
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to delete database: {service_err}"
                    )))
                }
            }
        }
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let client = self.get_client().await?;
        let format_lower = options.format.to_lowercase();

        if format_lower == "iceberg" {
            iceberg::create_iceberg_table(self, client, database, table, options).await
        } else {
            hive::create_hive_table(self, client, database, table, options).await
        }
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        if options.format.eq_ignore_ascii_case("iceberg") {
            iceberg::validate_iceberg_create_table_options(options, options.is_write_precondition)?;
        } else {
            hive::validate_hive_create_table_options(options)?;
        }
        if options.format.eq_ignore_ascii_case("iceberg") && !options.is_write_precondition {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            })
        } else if options.format.eq_ignore_ascii_case("delta") && !options.is_write_precondition {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::PathManaged,
            })
        } else {
            Ok(CreateTableMetadataRequirement::None)
        }
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let StageTableOptions::Definition(options) = options else {
            return Err(CatalogError::UnsupportedCapability(
                "file-table migration or shallow clone in the Glue catalog".into(),
            ));
        };
        if !options.format.eq_ignore_ascii_case("iceberg")
            || !(options.mode.is_replace() || options.mode == CreateTableMode::Create)
            || options.bucket_by.is_some()
            || !options.constraints.is_empty()
            || options
                .columns
                .iter()
                .any(|column| column.generated_always_as.is_some() || column.identity.is_some())
        {
            return Err(CatalogError::NotSupported(
                "Glue Iceberg replacement options".into(),
            ));
        }
        iceberg::validate_iceberg_create_table_options(&options, true)?;
        let database_name = Self::database_name(database)?;
        self.get_database(database).await?;
        let client = self.get_client().await?;

        let mut catalog_table = vec![self.name.clone()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());

        let result = client
            .get_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(table)
            .send()
            .await;

        let (existing, location, properties, metadata_location, execution) = match result {
            Ok(output) => {
                let glue_table = output
                    .table()
                    .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?;
                if glue_table.table_type().unwrap_or_default() == "VIRTUAL_VIEW" {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::View,
                        table.to_string(),
                    ));
                }
                if !options.mode.is_replace() {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                if !iceberg::is_iceberg_parameters(glue_table.parameters()) {
                    return Err(CatalogError::NotSupported(
                        "replacement requires the same lakehouse table format".into(),
                    ));
                }
                let existing_location = glue_table
                    .storage_descriptor()
                    .and_then(|sd| sd.location())
                    .map(ToString::to_string)
                    .ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no location".into(),
                        )
                    })?;
                if options.location.as_ref().is_some_and(|location| {
                    normalize_location_for_comparison(location)
                        != normalize_location_for_comparison(&existing_location)
                }) {
                    return Err(CatalogError::NotSupported(
                        "relocating an Iceberg table during replacement".into(),
                    ));
                }
                let existing_metadata_location = glue_table
                    .parameters()
                    .and_then(|parameters| {
                        sail_common_datafusion::catalog::managed::metadata_location_value(
                            parameters
                                .iter()
                                .map(|(key, value)| (key.as_str(), value.as_str())),
                        )
                        .map(ToString::to_string)
                    })
                    .ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no metadata location".into(),
                        )
                    })?;
                let status = self.table_to_status(database, glue_table)?;
                let properties = match &status.kind {
                    TableKind::Table { properties, .. } => properties.clone(),
                    _ => vec![],
                };
                let execution = resolve_lakehouse_table_status(
                    self.name.clone(),
                    catalog_table.clone(),
                    &status,
                    LakehouseOperation::Write,
                    &self.lakehouse_capabilities(),
                )
                .execution;
                (
                    true,
                    existing_location,
                    properties,
                    Some(existing_metadata_location),
                    execution,
                )
            }
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if !service_err.is_entity_not_found_exception() {
                    return Err(CatalogError::External(format!(
                        "Failed to get table for replacement: {service_err}"
                    )));
                }
                if options.mode.replace_requires_existing() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                let location = options.location.clone().ok_or_else(|| {
                    CatalogError::InvalidArgument(
                        "Location is required for Iceberg tables".to_string(),
                    )
                })?;
                let execution = sail_catalog::lakehouse::plan_lakehouse_create_from_requirement(
                    self.name.clone(),
                    catalog_table.clone(),
                    &options,
                    CreateTableMetadataRequirement::LakeSource {
                        mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                    },
                    &self.lakehouse_capabilities(),
                )
                .table
                .execution
                .for_operation(LakehouseOperation::Write);
                (false, location, vec![], None, execution)
            }
        };

        let mut property_updates = options.properties;
        if let Some(comment) = options.comment {
            property_updates.push(("comment".to_string(), comment));
        }

        Ok(Some(StagedTableReplacement::without_credentials(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority: ReplacementAuthority::IcebergMetadataLocationCas {
                    metadata_location,
                    execution,
                },
                require_existing: options.mode.replace_requires_existing(),
                existing,
                columns: options
                    .columns
                    .into_iter()
                    .map(|mut column| {
                        if let Some(comment) = column.comment {
                            column.metadata.entry("comment".into()).or_insert(comment);
                        }
                        if let Some(default) = column.default {
                            column
                                .metadata
                                .entry(
                                    sail_common_datafusion::column_features::ColumnFeatureKey::CurrentDefault
                                        .as_str()
                                        .into(),
                                )
                                .or_insert(default);
                        }
                        (
                            column.name,
                            column.data_type,
                            column.nullable,
                            column.metadata,
                        )
                    })
                    .collect(),
                location,
                format: options.format,
                partition_by: options.partition_by,
                sort_by: options.sort_by,
                properties,
                property_updates,
                is_external: options.is_external,
            },
        )))
    }

    async fn publish_table_replacement(
        &self,
        replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        publication.await?;
        let ReplacementAuthority::IcebergMetadataLocationCas {
            metadata_location: expected_metadata_location,
            ..
        } = replacement.authority
        else {
            return Err(CatalogError::UnsupportedCapability(
                "Glue replacement requires metadata-location CAS authority".into(),
            ));
        };
        let [_, namespace @ .., table] = replacement.catalog_table.as_slice() else {
            return Err(CatalogError::InvalidArgument(
                "invalid replacement identity".into(),
            ));
        };
        let database = Namespace::try_from(namespace)?;
        let database_name = Self::database_name(&database)?;
        let client = self.get_client().await?;
        let columns: Vec<CreateTableColumnOptions> = replacement
            .columns
            .into_iter()
            .map(|(name, data_type, nullable, metadata)| {
                let comment = metadata.get("comment").cloned();
                let default = metadata
                    .get(
                        sail_common_datafusion::column_features::ColumnFeatureKey::CurrentDefault
                            .as_str(),
                    )
                    .cloned();
                CreateTableColumnOptions {
                    name,
                    data_type,
                    nullable,
                    comment,
                    default,
                    generated_always_as: None,
                    identity: None,
                    metadata,
                }
            })
            .collect();
        let new_metadata_location =
            sail_common_datafusion::catalog::managed::metadata_location_value(
                replacement
                    .properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
            .ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "Missing target metadata location for Iceberg replacement".into(),
                )
            })?
            .to_string();
        let comment = replacement
            .properties
            .iter()
            .rev()
            .find(|(key, _)| key == "comment")
            .map(|(_, value)| value.clone());
        let table_input = iceberg::build_iceberg_table_input(
            table,
            columns,
            replacement.location,
            comment,
            replacement.properties,
        )?;

        if replacement.existing {
            let expected = expected_metadata_location.ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "Missing expected metadata location for existing Iceberg replacement".into(),
                )
            })?;
            let result = client
                .get_table()
                .set_catalog_id(self.catalog_id())
                .database_name(&database_name)
                .name(table)
                .send()
                .await;
            let table_value = match result {
                Ok(output) => output
                    .table()
                    .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?
                    .clone(),
                Err(sdk_err) => {
                    let service_err = sdk_err.into_service_error();
                    if service_err.is_entity_not_found_exception() {
                        return Err(CatalogError::Conflict(format!(
                            "Cannot replace Iceberg table '{database_name}.{table}' because it was dropped"
                        )));
                    }
                    return Err(CatalogError::External(format!(
                        "Failed to get table for replacement: {service_err}"
                    )));
                }
            };
            if table_value.table_type().unwrap_or_default() == "VIRTUAL_VIEW"
                || !iceberg::is_iceberg_parameters(table_value.parameters())
            {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{database_name}.{table}' because the catalog entry is no longer an Iceberg table"
                )));
            }
            let current = table_value.parameters().and_then(|parameters| {
                sail_common_datafusion::catalog::managed::metadata_location_value(
                    parameters
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                )
                .map(ToString::to_string)
            });
            if current.as_deref() != Some(expected.as_str()) {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{database_name}.{table}' because base metadata location '{expected}' does not match current Glue metadata location '{}'",
                    current.unwrap_or_else(|| "<none>".to_string())
                )));
            }
            let mut update_table = client
                .update_table()
                .set_catalog_id(self.catalog_id())
                .database_name(&database_name)
                .table_input(table_input);
            if let Some(version_id) = table_value.version_id() {
                update_table = update_table.version_id(version_id.to_string());
            }
            match update_table.send().await {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    let service_err = sdk_err.into_service_error();
                    let readback = client
                        .get_table()
                        .set_catalog_id(self.catalog_id())
                        .database_name(&database_name)
                        .name(table)
                        .send()
                        .await;
                    match readback {
                        Ok(output) => {
                            let observed = output.table().and_then(|tbl| {
                                tbl.parameters().and_then(|parameters| {
                                    sail_common_datafusion::catalog::managed::metadata_location_value(
                                        parameters
                                            .iter()
                                            .map(|(key, value)| (key.as_str(), value.as_str())),
                                    )
                                    .map(ToString::to_string)
                                })
                            });
                            if observed.as_deref() == Some(new_metadata_location.as_str()) {
                                Ok(())
                            } else if observed.as_deref() == Some(expected.as_str()) {
                                if service_err.is_concurrent_modification_exception() {
                                    Err(CatalogError::Conflict(format!(
                                        "Concurrent Glue replacement for table '{database_name}.{table}': {service_err}"
                                    )))
                                } else {
                                    Err(CatalogError::External(format!(
                                        "Failed to replace Glue table: {service_err}"
                                    )))
                                }
                            } else {
                                Err(CatalogError::CommitStateUnknown(
                                    format!(
                                        "Could not confirm Glue replacement for '{database_name}.{table}': update failed ({service_err}) and readback observed metadata location '{}'",
                                        observed.unwrap_or_else(|| "<none>".to_string())
                                    )
                                    .into(),
                                ))
                            }
                        }
                        Err(readback_err)
                            if readback_err
                                .as_service_error()
                                .is_some_and(|e| e.is_entity_not_found_exception()) =>
                        {
                            Err(CatalogError::CommitStateUnknown(
                                format!(
                                    "Could not confirm Glue replacement for '{database_name}.{table}': update failed ({service_err}) and table was not found on readback"
                                )
                                .into(),
                            ))
                        }
                        Err(readback_err) => Err(CatalogError::CommitStateUnknown(
                            format!(
                                "Could not confirm Glue replacement for '{database_name}.{table}': update failed ({service_err}) and readback failed ({readback_err})"
                            )
                            .into(),
                        )),
                    }
                }
            }
        } else {
            let result = client
                .create_table()
                .set_catalog_id(self.catalog_id())
                .database_name(&database_name)
                .table_input(table_input)
                .send()
                .await;
            match result {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    let service_err = sdk_err.into_service_error();
                    let readback = client
                        .get_table()
                        .set_catalog_id(self.catalog_id())
                        .database_name(&database_name)
                        .name(table)
                        .send()
                        .await;
                    match readback {
                        Ok(output) => {
                            let observed = output.table().and_then(|tbl| {
                                tbl.parameters().and_then(|parameters| {
                                    sail_common_datafusion::catalog::managed::metadata_location_value(
                                        parameters
                                            .iter()
                                            .map(|(key, value)| (key.as_str(), value.as_str())),
                                    )
                                    .map(ToString::to_string)
                                })
                            });
                            if observed.as_deref() == Some(new_metadata_location.as_str()) {
                                Ok(())
                            } else {
                                Err(CatalogError::CommitStateUnknown(
                                    format!(
                                        "Could not confirm Glue table creation for '{database_name}.{table}': create failed ({service_err}) and readback observed metadata location '{}'",
                                        observed.unwrap_or_else(|| "<none>".to_string())
                                    )
                                    .into(),
                                ))
                            }
                        }
                        Err(readback_err)
                            if readback_err
                                .as_service_error()
                                .is_some_and(|e| e.is_entity_not_found_exception()) =>
                        {
                            Err(CatalogError::External(format!(
                                "Failed to create Glue Iceberg table: {service_err}"
                            )))
                        }
                        Err(readback_err) => Err(CatalogError::CommitStateUnknown(
                            format!(
                                "Could not confirm Glue table creation for '{database_name}.{table}': create failed ({service_err}) and readback failed ({readback_err})"
                            )
                            .into(),
                        )),
                    }
                }
            }
        }
    }

    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>> {
        if partition_values.is_empty() {
            return Ok(None);
        }
        let client = self.get_client().await?;
        let database = Self::database_name(database)?;
        if let Some(values) = partition_values.iter().cloned().collect::<Option<Vec<_>>>() {
            let response = client
                .get_partition()
                .set_catalog_id(self.catalog_id())
                .database_name(database)
                .table_name(table)
                .set_partition_values(Some(values))
                .send()
                .await;
            return match response {
                Ok(page) => {
                    let partition = page.partition.ok_or_else(|| {
                        CatalogError::External("Empty Glue partition response".into())
                    })?;
                    Ok(Some(vec![registered_file_partition(partition)]))
                }
                Err(error)
                    if error
                        .as_service_error()
                        .is_some_and(|e| e.is_entity_not_found_exception()) =>
                {
                    Ok(Some(vec![]))
                }
                Err(error) => Err(CatalogError::External(format!(
                    "Failed to get Glue partition: {error}"
                ))),
            };
        }
        let mut pages = client
            .get_partitions()
            .set_catalog_id(self.catalog_id())
            .database_name(database)
            .table_name(table)
            .exclude_column_schema(true)
            .into_paginator()
            .send();
        let mut partitions = Vec::new();
        while let Some(page) =
            pages.next().await.transpose().map_err(|e| {
                CatalogError::External(format!("Failed to list Glue partitions: {e}"))
            })?
        {
            for partition in page.partitions.unwrap_or_default() {
                if partition.values().len() != partition_values.len() {
                    return Err(CatalogError::InvalidArgument(
                        "Glue partition value count does not match its columns".into(),
                    ));
                }
                if partition_values
                    .iter()
                    .zip(partition.values())
                    .all(|(key, value)| key.as_ref().is_none_or(|v| v == value))
                {
                    partitions.push(registered_file_partition(partition));
                }
            }
        }
        Ok(Some(partitions))
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.table_to_status(database, &self.fetch_table(database, table).await?)
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let table = self.fetch_table(database, table).await?;
        let status = self.table_to_status(database, &table)?;
        let mut resolved = resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            &status,
            request.operation,
            &self.lakehouse_capabilities(),
        );
        if !table.partition_keys().is_empty() && !iceberg::is_iceberg_parameters(table.parameters())
        {
            resolved.registered_file_table = Some(RegisteredFileTable {
                read_options: csv_read_options(table.storage_descriptor()),
                infer_reader_from_partitions: table_provider_format(table.parameters())
                    .is_none_or(|provider| HiveStorageFormat::from_format(&provider).is_ok()),
            });
        }
        Ok((status, resolved))
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let mut tables = Vec::new();
        let mut paginator = client
            .get_tables()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .into_paginator()
            .send();

        while let Some(page) = paginator
            .next()
            .await
            .transpose()
            .map_err(|e| CatalogError::External(format!("Failed to list tables: {e}")))?
        {
            for tbl in page.table_list() {
                // Filter out views - they should be listed via list_views
                if tbl.table_type().unwrap_or_default() == "VIRTUAL_VIEW" {
                    continue;
                }
                tables.push(self.table_to_status(database, tbl)?);
            }
        }

        Ok(tables)
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let DropTableOptions { if_exists, purge } = options;

        if purge {
            return Err(CatalogError::NotSupported(
                "AWS Glue catalog does not support PURGE".to_string(),
            ));
        }

        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .delete_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(table)
            .send()
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() && if_exists {
                    Ok(())
                } else if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to drop table: {service_err}"
                    )))
                }
            }
        }
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.alter_table_atomically(database, table, vec![options])
            .await
    }

    fn validate_alter_table(&self, options: &AlterTableOptions) -> CatalogResult<()> {
        match options {
            AlterTableOptions::AlterColumnType {
                name, data_type, ..
            } => {
                managed_table::validate_column_path(name)?;
                arrow_to_glue_type(data_type).map(|_| ())
            }
            AlterTableOptions::AlterColumnDefault { name, .. } => {
                managed_table::validate_column_path(name)
            }
            _ => Ok(()),
        }
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;
        let result = client
            .get_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(table)
            .send()
            .await;
        let table_value = match result {
            Ok(output) => output
                .table()
                .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?
                .clone(),
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                return Err(CatalogError::External(format!(
                    "Failed to get table for update: {service_err}"
                )));
            }
        };

        let parameters = table_value.parameters().cloned().unwrap_or_default();
        let mut table_input = Self::table_input_with_parameters(&table_value, parameters)?;
        for options in options {
            managed_table::apply_alter_table_input(
                &database_name,
                table,
                &mut table_input,
                options,
            )?;
        }
        let mut update_table = client
            .update_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .table_input(table_input);
        if let Some(version_id) = table_value.version_id() {
            // TODO: Promote Glue optimistic version conflicts and Lake Formation
            // governance/credential modes into typed lakehouse commit outcomes.
            update_table = update_table.version_id(version_id.to_string());
        }
        let result = update_table.send().await;

        match result {
            Ok(_) => Ok(()),
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ))
                } else if service_err.is_concurrent_modification_exception() {
                    Err(CatalogError::Conflict(format!(
                        "Concurrent Glue update for table '{}.{}': {service_err}",
                        database_name, table
                    )))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to update table: {service_err}"
                    )))
                }
            }
        }
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let CreateViewOptions {
            columns,
            definition,
            if_not_exists,
            replace,
            comment,
            properties,
        } = options;

        if replace {
            return Err(CatalogError::NotSupported(
                "AWS Glue catalog does not support REPLACE for views".to_string(),
            ));
        }

        let glue_columns = Self::build_view_columns(columns)?;
        let view_input = Self::build_view_input(
            view,
            glue_columns,
            &definition,
            comment.as_deref(),
            properties,
        )?;

        let result = client
            .create_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .table_input(view_input)
            .send()
            .await;

        match result {
            Ok(_) => self.get_view(database, view).await,
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_already_exists_exception() {
                    if if_not_exists {
                        self.get_view(database, view).await
                    } else {
                        Err(CatalogError::AlreadyExists(
                            CatalogObject::View,
                            view.to_string(),
                        ))
                    }
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to create view: {service_err}"
                    )))
                }
            }
        }
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .get_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(view)
            .send()
            .await;

        match result {
            Ok(output) => {
                let tbl = output
                    .table()
                    .ok_or_else(|| CatalogError::External("View response is empty".to_string()))?;

                let table_type = tbl.table_type().unwrap_or_default();
                if table_type != "VIRTUAL_VIEW" {
                    return Err(CatalogError::NotFound(
                        CatalogObject::View,
                        view.to_string(),
                    ));
                }

                self.view_to_status(database, tbl)
            }
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::View,
                        view.to_string(),
                    ))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to get view: {service_err}"
                    )))
                }
            }
        }
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let mut views = Vec::new();
        let mut paginator = client
            .get_tables()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .into_paginator()
            .send();

        while let Some(page) = paginator
            .next()
            .await
            .transpose()
            .map_err(|e| CatalogError::External(format!("Failed to list views: {e}")))?
        {
            for tbl in page.table_list() {
                if tbl.table_type().unwrap_or_default() == "VIRTUAL_VIEW" {
                    views.push(self.view_to_status(database, tbl)?);
                }
            }
        }

        Ok(views)
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let DropViewOptions { if_exists } = options;

        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .delete_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(view)
            .send()
            .await;

        match result {
            Ok(_) => Ok(()),
            Err(sdk_err) => {
                let service_err = sdk_err.into_service_error();
                if service_err.is_entity_not_found_exception() && if_exists {
                    Ok(())
                } else if service_err.is_entity_not_found_exception() {
                    Err(CatalogError::NotFound(
                        CatalogObject::View,
                        view.to_string(),
                    ))
                } else {
                    Err(CatalogError::External(format!(
                        "Failed to drop view: {service_err}"
                    )))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::panic, clippy::unwrap_used)]

    use std::collections::HashMap;

    use aws_sdk_glue::types::{SerDeInfo, StorageDescriptor, Table};
    use sail_common_datafusion::catalog::TableKind;

    use super::{GlueCatalogConfig, GlueCatalogProvider};
    use crate::hive;

    #[test]
    fn table_to_status_prefers_delta_provider_over_parquet_storage() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let storage = StorageDescriptor::builder()
            .input_format("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
            .output_format("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat")
            .serde_info(
                SerDeInfo::builder()
                    .serialization_library(
                        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    )
                    .build(),
            )
            .location("s3://bucket/delta_t")
            .build();
        let table = Table::builder()
            .name("delta_t")
            .storage_descriptor(storage)
            .set_parameters(Some(HashMap::from([(
                hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                "delta".to_string(),
            )])))
            .build()
            .unwrap();

        let status = provider
            .table_to_status(&vec!["db".to_string()].try_into().unwrap(), &table)
            .unwrap();
        let TableKind::Table { format, .. } = status.kind else {
            panic!("expected table");
        };
        assert_eq!(format, "delta");
    }

    fn view_column() -> aws_sdk_glue::types::Column {
        aws_sdk_glue::types::Column::builder()
            .name("id")
            .r#type("int")
            .build()
            .unwrap()
    }

    #[test]
    fn view_to_status_reads_view_original_text_for_hive_views() {
        // Views created by Spark or Hive (for example on EMR or Glue ETL) keep
        // their SQL in ViewOriginalText and have no ViewDefinition.
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let table = Table::builder()
            .name("hive_view")
            .table_type("VIRTUAL_VIEW")
            .view_original_text("SELECT 1 AS id")
            .view_expanded_text("SELECT 1 AS `id`")
            .storage_descriptor(StorageDescriptor::builder().columns(view_column()).build())
            .build()
            .unwrap();

        let status = provider
            .view_to_status(&vec!["db".to_string()].try_into().unwrap(), &table)
            .unwrap();
        let TableKind::View { definition, .. } = status.kind else {
            panic!("expected view");
        };
        assert_eq!(definition, "SELECT 1 AS id");
    }

    #[test]
    fn view_to_status_falls_back_when_view_definition_text_is_empty() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let table = Table::builder()
            .name("hive_view")
            .table_type("VIRTUAL_VIEW")
            .view_definition(
                aws_sdk_glue::types::ViewDefinition::builder()
                    .representations(
                        aws_sdk_glue::types::ViewRepresentation::builder()
                            .view_original_text("")
                            .build(),
                    )
                    .build(),
            )
            .view_original_text("SELECT 1 AS id")
            .storage_descriptor(StorageDescriptor::builder().columns(view_column()).build())
            .build()
            .unwrap();

        let status = provider
            .view_to_status(&vec!["db".to_string()].try_into().unwrap(), &table)
            .unwrap();
        let TableKind::View { definition, .. } = status.kind else {
            panic!("expected view");
        };
        assert_eq!(definition, "SELECT 1 AS id");
    }

    #[test]
    fn view_to_status_accepts_athena_views() {
        // Views created in Amazon Athena store a base64-encoded Presto view in
        // ViewOriginalText and have no ViewDefinition.
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let table = Table::builder()
            .name("athena_view")
            .table_type("VIRTUAL_VIEW")
            .view_original_text(
                "/* Presto View: eyJvcmlnaW5hbFNxbCI6IlNFTEVDVCAxIEFTIGlkIiwiY2F0YWxvZyI6ImF3c2RhdGFjYXRhbG9nIiwic2NoZW1hIjoic2FsZXMiLCJjb2x1bW5zIjpbeyJuYW1lIjoiaWQiLCJ0eXBlIjoiaW50ZWdlciJ9XX0= */",
            )
            .view_expanded_text("/* Presto View */")
            .set_parameters(Some(HashMap::from([(
                "presto_view".to_string(),
                "true".to_string(),
            )])))
            .storage_descriptor(StorageDescriptor::builder().columns(view_column()).build())
            .build()
            .unwrap();

        if let Err(e) = provider.view_to_status(&vec!["db".to_string()].try_into().unwrap(), &table)
        {
            panic!("Athena view should be readable: {e}");
        }
    }
}
