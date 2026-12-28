// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_sdk_glue::Client;
use aws_sdk_glue::config::Region;
use aws_sdk_glue::error::DisplayErrorContext;
use aws_sdk_glue::types::{
    Partition, PartitionInput, PartitionValueList, SerDeInfo, StorageDescriptor, Table, TableInput,
};
use datafusion_common::parquet_config::DFTimeUnit;
use datafusion_common::parsers::CompressionTypeVariant;
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::{HiveCatalogFormat, HiveDetectedFormat, HiveStorageFormat};
use sail_catalog::lakehouse::{
    LakehouseCapability, LakehouseCreatePlan, LakehouseCreateRequest, LakehouseResolvedTable,
    PublishIcebergTableRequest, RegisteredFileTable, ResolveLakehouseTableRequest,
    StagedTableReplacement, TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
    plan_lakehouse_create_from_requirement, resolve_lakehouse_table_status,
};
use sail_catalog::provider::{
    AlterTableOptions, CatalogFilePartition, CatalogProvider, CreateDatabaseOptions,
    CreateFilePartitionOptions, CreateTableColumnOptions, CreateTableMetadataRequirement,
    CreateTableOptions, CreateViewColumnOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, LakeSourceCreateMetadataMode, Namespace,
    PartitionFileFormat, PartitionTransform, StageTableOptions, TablePublication,
};
use sail_catalog::utils::quote_namespace_if_needed;
use sail_common_datafusion::catalog::{
    DatabaseStatus, LakehouseFormat, LakehouseOperation, ReplacementAuthority, TableColumnStatus,
    TableKind, TableReplacement, TableStatus, TableStorageCredentials, identity_partition_fields,
};
use tokio::sync::{OnceCell, OwnedMutexGuard};

use crate::data_type::{arrow_to_glue_type, glue_type_to_arrow};
use crate::{hive, iceberg, lake_formation, managed_table};

fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    s.get(..prefix.len())
        .filter(|head| head.eq_ignore_ascii_case(prefix))
        .map(|_| &s[prefix.len()..])
}

fn pack_glue_replacement_columns(
    columns: Vec<CreateTableColumnOptions>,
) -> Vec<(
    String,
    arrow::datatypes::DataType,
    bool,
    std::collections::BTreeMap<String, String>,
)> {
    use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeaturesBuilder};
    columns
        .into_iter()
        .map(|mut column| {
            if let Some(comment) = column.comment {
                column.metadata.entry("comment".into()).or_insert(comment);
            }
            if let Some(default) = column.default {
                column
                    .metadata
                    .entry(ColumnFeatureKey::CurrentDefault.as_str().into())
                    .or_insert(default);
            }
            if let Some(expr) = column.generated_always_as {
                column
                    .metadata
                    .entry(ColumnFeatureKey::GenerationExpression.as_str().into())
                    .or_insert(expr);
            }
            if let Some(identity) = &column.identity {
                for (k, v) in ColumnFeaturesBuilder::new().with_identity(identity).build() {
                    column.metadata.entry(k).or_insert(v);
                }
            }
            (
                column.name,
                column.data_type,
                column.nullable,
                column.metadata,
            )
        })
        .collect()
}

fn unpack_glue_replacement_columns(
    columns: Vec<(
        String,
        arrow::datatypes::DataType,
        bool,
        std::collections::BTreeMap<String, String>,
    )>,
) -> Vec<CreateTableColumnOptions> {
    use sail_common_datafusion::column_features::ColumnFeatures;
    columns
        .into_iter()
        .map(|(name, data_type, nullable, metadata)| {
            let features = ColumnFeatures::from_metadata_map(&metadata);
            let comment = features.comment();
            let default = features.current_default();
            let generated_always_as = features.generation_expression();
            let identity = features.identity();
            CreateTableColumnOptions {
                name,
                data_type,
                nullable,
                comment,
                default,
                generated_always_as,
                identity,
                metadata,
            }
        })
        .collect()
}

pub(crate) use sail_catalog::utils::normalize_location_for_comparison;

/// Configuration for AWS Glue Data Catalog.
#[derive(Debug, Clone, Default)]
pub struct GlueCatalogConfig {
    /// AWS Glue Data Catalog ID. If not set, AWS uses the caller's account ID.
    pub catalog_id: Option<String>,
    /// AWS region (e.g., "us-east-1"). If not set, uses default from credential chain.
    pub region: Option<String>,
    /// Custom endpoint URL (optional). Useful for VPC endpoints or local development.
    pub endpoint_url: Option<String>,
    /// Request temporary S3 credentials for tables registered with Lake Formation.
    pub vended_credentials: bool,
}

struct Clients {
    glue: Client,
    lake_formation: Option<aws_sdk_lakeformation::Client>,
}

// Omit `catalog_id` from the lock key because an omitted `catalog_id` aliases the
// caller's explicit AWS account ID; serializing by endpoint, region, and table name
// ensures both configurations coordinate on the same lock.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct TableLockKey {
    endpoint_url: Option<String>,
    region: Option<String>,
    database: String,
    table: String,
}

#[derive(Default)]
struct TableMutationLocks {
    locks: std::sync::Mutex<HashMap<TableLockKey, Weak<tokio::sync::Mutex<()>>>>,
}

impl TableMutationLocks {
    fn shared() -> Arc<Self> {
        static SHARED: OnceLock<Arc<TableMutationLocks>> = OnceLock::new();
        Arc::clone(SHARED.get_or_init(|| Arc::new(Self::default())))
    }

    fn get_or_insert(&self, key: TableLockKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() > 64 {
            guard.retain(|_, weak| weak.strong_count() > 0);
        }
        if let Some(existing) = guard.get(&key).and_then(Weak::upgrade) {
            return existing;
        }
        let mutex = Arc::new(tokio::sync::Mutex::new(()));
        guard.insert(key, Arc::downgrade(&mutex));
        mutex
    }

    async fn lock_one(&self, key: TableLockKey) -> OwnedMutexGuard<()> {
        self.get_or_insert(key).lock_owned().await
    }

    async fn lock_pair(
        &self,
        first: TableLockKey,
        second: TableLockKey,
    ) -> (OwnedMutexGuard<()>, Option<OwnedMutexGuard<()>>) {
        if first == second {
            return (self.lock_one(first).await, None);
        }
        let (low, high) = if first < second {
            (first, second)
        } else {
            (second, first)
        };
        let (low_lock, high_lock) = {
            let mut guard = self
                .locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.len() > 64 {
                guard.retain(|_, weak| weak.strong_count() > 0);
            }
            let low_lock = guard.get(&low).and_then(Weak::upgrade).unwrap_or_else(|| {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                guard.insert(low, Arc::downgrade(&mutex));
                mutex
            });
            let high_lock = guard.get(&high).and_then(Weak::upgrade).unwrap_or_else(|| {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                guard.insert(high, Arc::downgrade(&mutex));
                mutex
            });
            (low_lock, high_lock)
        };
        let low_guard = low_lock.lock_owned().await;
        let high_guard = high_lock.lock_owned().await;
        (low_guard, Some(high_guard))
    }
}

/// An AWS Glue Data Catalog provider.
pub struct GlueCatalogProvider {
    name: String,
    config: GlueCatalogConfig,
    credentials: Option<Credentials>,
    clients: OnceCell<Clients>,
    table_locks: Arc<TableMutationLocks>,
}

impl GlueCatalogProvider {
    pub fn new(name: String, config: GlueCatalogConfig) -> Self {
        Self {
            name,
            config,
            credentials: None,
            clients: OnceCell::new(),
            table_locks: TableMutationLocks::shared(),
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
            clients: OnceCell::new(),
            table_locks: TableMutationLocks::shared(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_isolated_locks(mut self) -> Self {
        self.table_locks = Arc::new(TableMutationLocks::default());
        self
    }

    fn table_lock_key(&self, client: &Client, database: &str, table: &str) -> TableLockKey {
        TableLockKey {
            endpoint_url: self
                .config
                .endpoint_url
                .as_deref()
                .map(|url| url.trim().trim_end_matches('/').to_ascii_lowercase()),
            region: client
                .config()
                .region()
                .map(|region| region.as_ref().trim().to_ascii_lowercase())
                .or_else(|| {
                    self.config
                        .region
                        .as_deref()
                        .map(|region| region.trim().to_ascii_lowercase())
                }),
            database: database.to_ascii_lowercase(),
            table: table.to_ascii_lowercase(),
        }
    }

    pub(crate) async fn lock_table(
        &self,
        database: &str,
        table: &str,
    ) -> CatalogResult<OwnedMutexGuard<()>> {
        let client = self.get_client().await?;
        let key = self.table_lock_key(client, database, table);
        Ok(self.table_locks.lock_one(key).await)
    }

    pub(crate) async fn lock_table_pair(
        &self,
        source_database: &str,
        source_table: &str,
        destination_database: &str,
        destination_table: &str,
    ) -> CatalogResult<(OwnedMutexGuard<()>, Option<OwnedMutexGuard<()>>)> {
        let client = self.get_client().await?;
        let source_key = self.table_lock_key(client, source_database, source_table);
        let destination_key = self.table_lock_key(client, destination_database, destination_table);
        Ok(self
            .table_locks
            .lock_pair(source_key, destination_key)
            .await)
    }

    pub(super) async fn get_client(&self) -> CatalogResult<&Client> {
        Ok(&self.clients().await.glue)
    }

    async fn clients(&self) -> &Clients {
        self.clients
            .get_or_init(|| async {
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
                Clients {
                    glue: Client::new(&sdk_config),
                    lake_formation: self
                        .config
                        .vended_credentials
                        .then(|| aws_sdk_lakeformation::Client::new(&sdk_config)),
                }
            })
            .await
    }

    fn credential_update(&self, status: &TableStatus) -> TableStorageCredentialsUpdate {
        if !self.config.vended_credentials {
            return TableStorageCredentialsUpdate::NotLoaded;
        }
        let Some(resolution) = status
            .catalog_metadata_value(lake_formation::RESOLUTION)
            .and_then(|value| value.parse().ok())
        else {
            // A cached listing without a GetTable result cannot revoke a newer binding.
            return TableStorageCredentialsUpdate::NotLoaded;
        };
        TableStorageCredentialsUpdate::ResolvedById {
            table_id: status
                .catalog_metadata_value(lake_formation::TABLE_ARN)
                .map(str::to_string),
            resolution,
        }
    }

    /// Returns the configured AWS Glue Data Catalog ID.
    pub(super) fn catalog_id(&self) -> Option<String> {
        self.config.catalog_id.clone()
    }

    pub(super) fn database_name(database: &Namespace) -> CatalogResult<String> {
        if database.tail.is_empty() {
            Ok(database.head.to_string())
        } else {
            Err(CatalogError::InvalidNamespace(format!(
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

    /// Check for a missing database before writing discoverable Iceberg metadata.
    /// Glue can authorize table creation independently of GetDatabase.
    async fn check_iceberg_create_database(&self, database: &Namespace) -> CatalogResult<()> {
        match self.get_database(database).await {
            Err(error @ CatalogError::NotFound(CatalogObject::Database, _)) => Err(error),
            _ => Ok(()),
        }
    }

    pub(super) async fn fetch_database(
        &self,
        database: &Namespace,
    ) -> CatalogResult<aws_sdk_glue::types::Database> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;

        let result = client
            .get_database()
            .set_catalog_id(self.catalog_id())
            .name(&database_name)
            .send()
            .await;

        match result {
            Ok(output) => output
                .database
                .ok_or_else(|| CatalogError::External("Database response is empty".to_string())),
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

    async fn list_matching_partitions<T, F: Future<Output = CatalogResult<T>>>(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
        expression: Option<String>,
        mut project: impl FnMut(Partition) -> F,
    ) -> CatalogResult<Vec<T>> {
        let client = self.get_client().await?;
        let database_name = Self::database_name(database)?;
        if let Some(values) = partition_values.iter().cloned().collect::<Option<Vec<_>>>() {
            let response = client
                .get_partition()
                .set_catalog_id(self.catalog_id())
                .database_name(database_name)
                .table_name(table)
                .set_partition_values(Some(values))
                .send()
                .await;
            return match response {
                Ok(page) => {
                    let partition = page.partition.ok_or_else(|| {
                        CatalogError::External("Empty Glue partition response".into())
                    })?;
                    Ok(vec![project(partition).await?])
                }
                Err(error)
                    if error
                        .as_service_error()
                        .is_some_and(|e| e.is_entity_not_found_exception()) =>
                {
                    Ok(vec![])
                }
                Err(error) => Err(CatalogError::External(format!(
                    "Failed to get Glue partition: {error}"
                ))),
            };
        }
        let request = client
            .get_partitions()
            .set_catalog_id(self.catalog_id())
            .database_name(database_name)
            .table_name(table)
            .exclude_column_schema(true);
        let mut pages = request
            .clone()
            .set_expression(expression.clone())
            .into_paginator()
            .send();
        let mut partitions = Vec::new();
        let mut first_page = true;
        while let Some(page) = pages.next().await {
            let page = match page {
                // Glue can reject a syntactically simple key, e.g. a reserved word.
                // Only retry the first page so previously returned rows cannot repeat.
                Err(e)
                    if first_page
                        && expression.is_some()
                        && e.as_service_error()
                            .is_some_and(|e| e.is_invalid_input_exception()) =>
                {
                    first_page = false;
                    pages = request.clone().into_paginator().send();
                    continue;
                }
                Err(e) => {
                    return Err(CatalogError::External(format!(
                        "Failed to list Glue partitions: {e}"
                    )));
                }
                Ok(page) => page,
            };
            first_page = false;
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
                    partitions.push(project(partition).await?);
                }
            }
        }
        Ok(partitions)
    }

    pub(super) async fn fetch_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Table> {
        let database_name = Self::database_name(database)?;
        let client = self.get_client().await?;
        fetch_glue_table(client, self.catalog_id(), &database_name, table).await
    }

    pub(super) async fn resolved_table_status(
        &self,
        database: &Namespace,
        table: &Table,
        resolution: u64,
    ) -> CatalogResult<TableStatus> {
        let mut status = self.table_to_status(database, table)?;
        if !self.config.vended_credentials {
            return Ok(status);
        }
        status.catalog_metadata.push((
            lake_formation::RESOLUTION.to_string(),
            resolution.to_string(),
        ));
        if table.is_registered_with_lake_formation()
            && let TableKind::Table {
                location: Some(location),
                format,
                ..
            } = &status.kind
            && lake_formation::validated_location(
                location,
                &LakehouseFormat::from_format_name(format),
            )?
            .is_some()
        {
            // A database link can have the same name as its target, even across regions.
            let target_database = if table.target_table().and_then(|t| t.region()).is_none() {
                self.fetch_database(database).await?.target_database
            } else {
                None
            };
            let arn = lake_formation::table_arn(
                table,
                target_database.as_ref(),
                &database.head,
                self.config.catalog_id.as_deref(),
                self.get_client()
                    .await?
                    .config()
                    .region()
                    .map(Region::as_ref),
            )?;
            status
                .catalog_metadata
                .push((lake_formation::TABLE_ARN.to_string(), arn));
        }
        Ok(status)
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

        // Extract location. Spark data source tables store their actual data directory
        // in the SerDe `path` parameter and may populate `StorageDescriptor.Location`
        // with a `-__PLACEHOLDER__` path.
        let is_iceberg = iceberg::is_iceberg_parameters(table.parameters());
        let location = raw_table_location(table).map(|s| {
            if is_iceberg {
                s.to_string()
            } else {
                sail_catalog::hive_format::file_source_location(s.to_string())
            }
        });

        let format = table_format(table);

        // Extract partition keys
        let partition_keys: Vec<String> = table
            .partition_keys()
            .iter()
            .map(|pk| pk.name().to_string())
            .collect();

        // Extract columns from storage descriptor, skipping duplicates of partition keys.
        let mut columns: Vec<TableColumnStatus> = storage
            .map(|sd| sd.columns())
            .unwrap_or_default()
            .iter()
            .filter(|col| !is_iceberg || !iceberg::is_historical_column(col))
            .filter(|col| {
                !partition_keys
                    .iter()
                    .any(|pk| pk.eq_ignore_ascii_case(col.name()))
            })
            .filter_map(|col| {
                let name = col.name().to_string();
                let type_str = col.r#type().filter(|s| !s.is_empty()).unwrap_or("string");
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

        // Add partition columns in partition key order.
        for pk in table.partition_keys() {
            let type_str = pk.r#type().filter(|s| !s.is_empty()).unwrap_or("string");
            let data_type = glue_type_to_arrow(type_str)?;
            columns.push(TableColumnStatus {
                metadata: sail_catalog::data_type::hive::partition_column_metadata(type_str),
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

        // Extract properties and Spark datasource SerDe file options.
        let mut properties: Vec<(String, String)> = table
            .parameters()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        // Expose only the authoritative pointer to generic catalog resolution. Other
        // spellings remain ordinary Glue parameters when the Java pointer is present.
        if is_iceberg
            && table
                .parameters()
                .is_some_and(|p| p.contains_key("metadata_location"))
        {
            properties.retain(|(key, _)| {
                key == "metadata_location"
                    || !sail_common_datafusion::catalog::managed::is_metadata_location_key(
                        key.trim(),
                    )
            });
        }
        if let Some(serde_params) = storage
            .and_then(|sd| sd.serde_info())
            .and_then(|si| si.parameters())
        {
            for (key, value) in serde_params {
                let lower = key.to_ascii_lowercase();
                if matches!(
                    lower.as_str(),
                    "pathglobfilter"
                        | "path_glob_filter"
                        | "recursivefilelookup"
                        | "basepath"
                        | "timezone"
                        | "partitionoverwritemode"
                        | "partition_overwrite_mode"
                ) {
                    let option = format!("option.{key}");
                    let is_glob_filter =
                        matches!(lower.as_str(), "pathglobfilter" | "path_glob_filter");
                    let is_partition_overwrite_mode = matches!(
                        lower.as_str(),
                        "partitionoverwritemode" | "partition_overwrite_mode"
                    );
                    let has_existing = properties.iter().any(|(k, _)| {
                        k.eq_ignore_ascii_case(&option)
                            || (is_glob_filter
                                && (k.eq_ignore_ascii_case("option.pathGlobFilter")
                                    || k.eq_ignore_ascii_case("option.path_glob_filter")))
                            || (is_partition_overwrite_mode
                                && (k.eq_ignore_ascii_case("option.partitionOverwriteMode")
                                    || k.eq_ignore_ascii_case("option.partition_overwrite_mode")))
                    });
                    if !has_existing {
                        properties.push((option, value.clone()));
                    }
                }
            }
        }

        if is_csv_format(&format) {
            for (key, value) in csv_read_options(storage, table.parameters(), true) {
                let option = format!("option.{key}");
                let has_existing = properties
                    .iter()
                    .any(|(k, _)| csv_table_property_matches_option(k, &key));
                if !has_existing {
                    properties.push((option, value));
                }
            }
        }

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
                resolution_context: None,
                definition,
                columns,
                comment,
                properties,
            },
            catalog_metadata: vec![],
        })
    }

    pub(super) fn table_input(table: &Table) -> CatalogResult<TableInput> {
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
            .set_parameters(table.parameters.clone())
            .set_federated_table(table.federated_table.clone())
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
    ///
    /// Uses Hive and Spark compatible view fields (`ViewOriginalText`, `ViewExpandedText`,
    /// and `StorageDescriptor`) without `ViewDefinition`, because AWS Glue rejects
    /// defining `StorageDescriptor` on validated Glue views.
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

        let serde_info = SerDeInfo::builder()
            .serialization_library(HiveStorageFormat::textfile().serde_library)
            .build();

        let storage_descriptor = StorageDescriptor::builder()
            .set_columns(Some(columns))
            .serde_info(serde_info)
            .build();

        let mut builder = TableInput::builder()
            .name(view_name)
            .table_type("VIRTUAL_VIEW")
            .view_original_text(definition)
            .view_expanded_text(definition)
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
    if lazy_simple_placeholder(storage) == Some(LazySimplePlaceholder::SequenceFile) {
        return "sequencefile".to_string();
    }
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

fn canonical_csv_option_name(key: &str) -> Option<&'static str> {
    match key.to_ascii_lowercase().as_str() {
        "delimiter" | "sep" => Some("delimiter"),
        "quote" => Some("quote"),
        "escape" => Some("escape"),
        "header" => Some("header"),
        "nullvalue" | "null_value" => Some("nullValue"),
        "compression" | "codec" => Some("compression"),
        "multiline" | "multi_line" => Some("multiLine"),
        "comment" => Some("comment"),
        "linesep" | "line_sep" | "terminator" => Some("lineSep"),
        "nullregex" | "null_regex" => Some("nullRegex"),
        "inferschema" | "infer_schema" => Some("inferSchema"),
        "schemainfermaxrecords" | "schema_infer_max_records" => Some("schemaInferMaxRecords"),
        "allowtruncatedrows" | "allow_truncated_rows" => Some("allowTruncatedRows"),
        "mode" => Some("mode"),
        _ => None,
    }
}

fn is_csv_writer_compatible_option(key: &str) -> bool {
    matches!(
        canonical_csv_option_name(key),
        Some(
            "delimiter"
                | "quote"
                | "escape"
                | "header"
                | "nullValue"
                | "nullRegex"
                | "lineSep"
                | "comment"
                | "compression"
        )
    )
}

fn parse_bool_option(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

fn normalize_quote_option(value: &str) -> &str {
    if value.is_empty() { "\"" } else { value }
}

fn normalize_csv_line_sep_option(value: &str) -> &str {
    if value.is_empty() || value == "\n" {
        "\n"
    } else {
        value
    }
}

fn normalize_compression_option(value: &str) -> String {
    let trimmed = value.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "" | "none" | "uncompressed" => "UNCOMPRESSED".to_string(),
        "gz" | "gzip" => "GZIP".to_string(),
        "bz2" | "bzip2" => "BZIP2".to_string(),
        "zst" | "zstd" => "ZSTD".to_string(),
        "xz" => "XZ".to_string(),
        _ => trimmed.to_ascii_uppercase(),
    }
}

fn csv_table_property_matches_option(property_key: &str, option_key: &str) -> bool {
    let Some(prop_option) = strip_ascii_prefix_ignore_case(property_key, "option.") else {
        return false;
    };
    if prop_option.eq_ignore_ascii_case(option_key) {
        return true;
    }
    match (
        canonical_csv_option_name(prop_option),
        canonical_csv_option_name(option_key),
    ) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

fn upsert_option(options: &mut Vec<(String, String)>, key: String, value: String) {
    if let Some((_, existing)) = options
        .iter_mut()
        .find(|(k, _)| k.eq_ignore_ascii_case(&key))
    {
        *existing = value;
    } else {
        options.push((key, value));
    }
}

fn is_lazy_simple_serde(lib: &str) -> bool {
    lib == "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
        || lib == "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerde"
}

fn csv_option_value_matches(key: &str, writer_val: Option<&str>, partition_val: &str) -> bool {
    if key.eq_ignore_ascii_case("header") {
        writer_val.is_some_and(
            |v| match (parse_bool_option(v), parse_bool_option(partition_val)) {
                (Some(a), Some(b)) => a == b,
                _ => v.trim().eq_ignore_ascii_case(partition_val.trim()),
            },
        )
    } else if key.eq_ignore_ascii_case("quote") {
        writer_val
            .is_some_and(|v| normalize_quote_option(v) == normalize_quote_option(partition_val))
    } else if key.eq_ignore_ascii_case("lineSep") {
        writer_val.is_some_and(|v| {
            normalize_csv_line_sep_option(v) == normalize_csv_line_sep_option(partition_val)
        })
    } else if key.eq_ignore_ascii_case("compression") {
        writer_val.is_some_and(|v| {
            normalize_compression_option(v) == normalize_compression_option(partition_val)
        })
    } else {
        writer_val == Some(partition_val)
    }
}

fn csv_table_option_overrides(
    table_parameters: Option<&HashMap<String, String>>,
) -> Vec<(String, String)> {
    let Some(params) = table_parameters else {
        return vec![];
    };
    let mut overrides: Vec<(String, String)> = Vec::new();
    for (key, value) in params {
        if let Some(opt) = strip_ascii_prefix_ignore_case(key, "option.")
            && let Some(canonical) = canonical_csv_option_name(opt)
        {
            upsert_option(&mut overrides, canonical.to_string(), value.clone());
        }
    }
    overrides
}

fn effective_csv_read_options(
    storage: Option<&StorageDescriptor>,
    parameters: Option<&HashMap<String, String>>,
    overrides: &[(String, String)],
) -> Vec<(String, String)> {
    let mut options = csv_read_options(storage, parameters, true);
    for (key, value) in overrides {
        upsert_option(&mut options, key.clone(), value.clone());
    }
    options
}

pub(super) fn table_read_options_match(
    format: &str,
    expected: &TableInput,
    actual: &Table,
) -> bool {
    let planned = table_read_options(
        format,
        expected.parameters().into_iter().flatten(),
        expected.storage_descriptor(),
    );
    let stored = table_read_options(
        format,
        actual.parameters().into_iter().flatten(),
        actual.storage_descriptor(),
    );
    planned.is_some()
        && planned == stored
        && (format != "csv" || csv_table_options_match(expected, actual))
}

// Compare file selection and decoding, ignoring write-only properties. Reject
// conflicting aliases instead of letting HashMap iteration order select one.
pub(super) fn table_read_options<'a>(
    format: &str,
    parameters: impl IntoIterator<Item = (&'a String, &'a String)>,
    storage: Option<&StorageDescriptor>,
) -> Option<HashMap<&'static str, String>> {
    let mut options = HashMap::new();
    for (key, value) in parameters {
        let Some(key) = strip_ascii_prefix_ignore_case(key, "option.") else {
            continue;
        };
        let (key, value) = match (format, key.to_ascii_lowercase().as_str()) {
            (_, "pathglobfilter" | "path_glob_filter") => ("pathGlobFilter", value.clone()),
            ("parquet", "coerceint96" | "coerce_int96") if !value.is_empty() => {
                ("coerceInt96", value.parse::<DFTimeUnit>().ok()?.to_string())
            }
            ("json", "compression" | "codec") => (
                "compression",
                value.parse::<CompressionTypeVariant>().ok()?.to_string(),
            ),
            ("json", "schemainfermaxrecords" | "schema_infer_max_records") => (
                "schemaInferMaxRecords",
                value.parse::<usize>().ok()?.to_string(),
            ),
            ("json", "dropfieldifallnull" | "drop_field_if_all_null") => {
                ("dropFieldIfAllNull", value.to_ascii_lowercase())
            }
            ("text" | "textfile", "linesep" | "line_sep" | "terminator") => {
                ("lineSep", value.clone())
            }
            ("text" | "textfile", "wholetext" | "whole_text") => {
                ("wholeText", value.to_ascii_lowercase())
            }
            _ => continue,
        };
        if options.get(key).is_some_and(|prev| prev != &value) {
            return None;
        }
        options.insert(key, value);
    }
    // Spark datasource tables can also supply the glob through SerDe parameters.
    if !options.contains_key("pathGlobFilter")
        && let Some(params) = storage
            .and_then(|sd| sd.serde_info())
            .and_then(|serde| serde.parameters())
    {
        for (key, pattern) in params {
            if (key.eq_ignore_ascii_case("pathGlobFilter")
                || key.eq_ignore_ascii_case("path_glob_filter"))
                && options
                    .insert("pathGlobFilter", pattern.clone())
                    .is_some_and(|prev| prev != *pattern)
            {
                return None;
            }
        }
    }
    options.retain(|key, value| match *key {
        "wholeText" | "dropFieldIfAllNull" => value != "false",
        "pathGlobFilter" | "lineSep" | "compression" => !value.is_empty(),
        _ => true,
    });
    Some(options)
}

fn csv_table_options_match(expected: &TableInput, actual: &Table) -> bool {
    let options = |storage: Option<&StorageDescriptor>,
                   parameters: Option<&HashMap<String, String>>| {
        effective_csv_read_options(storage, parameters, &csv_table_option_overrides(parameters))
    };
    let planned = options(expected.storage_descriptor(), expected.parameters());
    let stored = options(actual.storage_descriptor(), actual.parameters());
    planned.len() == stored.len()
        && planned.iter().all(|(key, value)| {
            let actual = stored
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str());
            csv_option_value_matches(key, actual, value)
        })
}

fn serde_key_canonical_csv_option(serde_key: &str) -> Option<&'static str> {
    match serde_key {
        "separatorChar" | "field.delim" => Some("delimiter"),
        "quoteChar" => Some("quote"),
        "escapeChar" | "escape.delim" => Some("escape"),
        other => canonical_csv_option_name(other),
    }
}

fn csv_read_options(
    storage: Option<&StorageDescriptor>,
    table_parameters: Option<&HashMap<String, String>>,
    is_csv_table: bool,
) -> Vec<(String, String)> {
    let serde = storage.and_then(|sd| sd.serde_info());
    let serde_lib = serde
        .and_then(|si| si.serialization_library())
        .filter(|s| !s.is_empty());
    let serde_params = serde.and_then(|si| si.parameters());

    let mut options = Vec::new();
    let is_open_csv = serde_lib.is_none_or(|s| s == "org.apache.hadoop.hive.serde2.OpenCSVSerde");

    if let Some(params) = serde_params {
        if is_open_csv {
            for (property, option) in [
                ("separatorChar", "delimiter"),
                ("quoteChar", "quote"),
                ("escapeChar", "escape"),
            ] {
                if let Some(value) = params.get(property) {
                    options.push((option.to_string(), value.clone()));
                }
            }
        }
        if is_csv_table {
            for (property, option) in [
                ("delimiter", "delimiter"),
                ("sep", "delimiter"),
                ("quote", "quote"),
                ("escape", "escape"),
                ("header", "header"),
                ("nullValue", "nullValue"),
                ("null_value", "nullValue"),
                ("compression", "compression"),
                ("codec", "compression"),
                ("multiLine", "multiLine"),
                ("multi_line", "multiLine"),
                ("comment", "comment"),
                ("lineSep", "lineSep"),
                ("line_sep", "lineSep"),
                ("terminator", "lineSep"),
                ("nullRegex", "nullRegex"),
                ("null_regex", "nullRegex"),
                ("inferSchema", "inferSchema"),
                ("infer_schema", "inferSchema"),
                ("schemaInferMaxRecords", "schemaInferMaxRecords"),
                ("schema_infer_max_records", "schemaInferMaxRecords"),
                ("allowTruncatedRows", "allowTruncatedRows"),
                ("allow_truncated_rows", "allowTruncatedRows"),
                ("mode", "mode"),
            ] {
                if let Some((_, value)) = params
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(property))
                    && !options.iter().any(|(k, _)| k.eq_ignore_ascii_case(option))
                {
                    options.push((option.to_string(), value.clone()));
                }
            }
        }
    }

    if is_csv_table
        && let Some(params) = table_parameters
        && let Some(skip_header) = params.get("skip.header.line.count")
        && !options
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("header"))
        && !params
            .keys()
            .any(|k| csv_table_property_matches_option(k, "header"))
    {
        let trimmed = skip_header.trim();
        if !trimmed.is_empty() {
            match trimmed.parse::<usize>() {
                Ok(0) => options.push(("header".to_string(), "false".to_string())),
                Ok(1) => options.push(("header".to_string(), "true".to_string())),
                _ => options.push((
                    "header".to_string(),
                    format!("unsupported skip.header.line.count={trimmed}"),
                )),
            }
        }
    }

    options
}

fn storage_uses_lazy_simple_serde(storage: Option<&StorageDescriptor>) -> bool {
    let serde = storage.and_then(|sd| sd.serde_info());
    let serde_lib = serde
        .and_then(|si| si.serialization_library())
        .filter(|s| !s.is_empty());
    if serde_lib.is_some_and(is_lazy_simple_serde) {
        return true;
    }
    serde_lib.is_none()
        && serde.and_then(|si| si.parameters()).is_some_and(|params| {
            params.contains_key("field.delim")
                || params.contains_key("escape.delim")
                || params.contains_key("serialization.null.format")
        })
}

const SEQUENCE_FILE_INPUT_FORMAT: &str = "org.apache.hadoop.mapred.SequenceFileInputFormat";
const SEQUENCE_FILE_OUTPUT_FORMAT: &str = "org.apache.hadoop.mapred.SequenceFileOutputFormat";
const HIVE_SEQUENCE_FILE_OUTPUT_FORMAT: &str =
    "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat";

#[derive(Clone, Copy, PartialEq, Eq)]
enum LazySimplePlaceholder {
    Text,
    SequenceFile,
}

fn lazy_simple_placeholder(storage: Option<&StorageDescriptor>) -> Option<LazySimplePlaceholder> {
    let storage = storage?;
    if !is_lazy_simple_serde(storage.serde_info()?.serialization_library()?) {
        return None;
    }
    let input = storage.input_format().filter(|s| !s.is_empty());
    let output = storage.output_format().filter(|s| !s.is_empty());
    let text = HiveStorageFormat::textfile();
    if input.is_none_or(|i| i == text.input_format)
        && output.is_none_or(|o| o == text.output_format)
    {
        Some(LazySimplePlaceholder::Text)
    } else if input.is_none_or(|i| i == SEQUENCE_FILE_INPUT_FORMAT)
        && matches!(
            output,
            None | Some(SEQUENCE_FILE_OUTPUT_FORMAT | HIVE_SEQUENCE_FILE_OUTPUT_FORMAT)
        )
    {
        Some(LazySimplePlaceholder::SequenceFile)
    } else {
        None
    }
}

struct SparkTableFormat {
    provider: String,
    placeholder: Option<LazySimplePlaceholder>,
}

fn spark_table_format(table: &Table) -> Option<SparkTableFormat> {
    Some(SparkTableFormat {
        provider: canonical_file_format(&table_provider_format(table.parameters())?),
        placeholder: lazy_simple_placeholder(table.storage_descriptor()),
    })
}

/// Glue compares typed keys using its own coercions. Push only simple string
/// equalities and always recheck the original registered values locally.
fn partition_filter_expression(
    columns: &[arrow::datatypes::Field],
    values: &[Option<String>],
) -> Option<String> {
    use sail_catalog::data_type::hive::CHAR_VARCHAR_TYPE_STRING;
    use sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME;

    const MAX_EXPRESSION_LENGTH: usize = 2048;
    let mut expression = String::new();
    for (column, value) in columns.iter().zip(values) {
        let Some(value) = value else { continue };
        let name = column.name();
        if !column.data_type().is_string()
            || column.metadata().contains_key(CHAR_VARCHAR_TYPE_STRING)
            || !name.starts_with(|c: char| c.is_ascii_alphabetic())
            || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            || value == DEFAULT_PARTITION_NAME
            || value.is_empty()
            || !value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
        {
            continue;
        }
        let separator = if expression.is_empty() { "" } else { " AND " };
        if expression.len() + separator.len() + name.len() + value.len() + 5
            <= MAX_EXPRESSION_LENGTH
        {
            expression.push_str(separator);
            expression.push_str(&format!("{name} = '{value}'"));
        }
    }
    (!expression.is_empty()).then_some(expression)
}

fn registered_file_partition(
    partition: Partition,
    spark_table: Option<&SparkTableFormat>,
) -> CatalogFilePartition {
    let storage = partition.storage_descriptor();
    let serde = storage
        .and_then(|sd| sd.serde_info())
        .and_then(|s| s.serialization_library())
        .filter(|s| !s.is_empty());
    let input = storage
        .and_then(|sd| sd.input_format())
        .filter(|s| !s.is_empty());
    let output = storage
        .and_then(|sd| sd.output_format())
        .filter(|s| !s.is_empty());
    let text = HiveStorageFormat::textfile();
    let format = if serde.is_none() && input.is_none() && output.is_none() {
        if storage_uses_lazy_simple_serde(storage) {
            PartitionFileFormat::HiveLazySimple
        } else {
            PartitionFileFormat::Inherit
        }
    } else if serde.is_none()
        && input.is_none_or(|i| i == text.input_format)
        && output.is_none_or(|o| o == text.output_format)
    {
        if let Some(classification) = table_classification_format(partition.parameters()) {
            if classification == "csv" && storage_uses_lazy_simple_serde(storage) {
                PartitionFileFormat::Explicit("LazySimpleSerDe".to_string())
            } else {
                PartitionFileFormat::Explicit(classification)
            }
        } else if storage_uses_lazy_simple_serde(storage) {
            PartitionFileFormat::HiveLazySimple
        } else {
            PartitionFileFormat::HiveText
        }
    } else if let Some(placeholder) = lazy_simple_placeholder(storage) {
        let classification = table_classification_format(partition.parameters());
        let inherits = spark_table.is_some_and(|table| {
            table.placeholder == Some(placeholder)
                || (placeholder == LazySimplePlaceholder::SequenceFile
                    && classification.as_ref() == Some(&table.provider))
        });
        if placeholder == LazySimplePlaceholder::SequenceFile && !inherits {
            PartitionFileFormat::Explicit("sequencefile".to_string())
        } else if let Some(classification) = classification {
            if classification == "csv" && !inherits {
                PartitionFileFormat::Explicit("LazySimpleSerDe".to_string())
            } else {
                PartitionFileFormat::Explicit(classification)
            }
        } else if inherits {
            PartitionFileFormat::Inherit
        } else {
            PartitionFileFormat::HiveLazySimple
        }
    } else {
        let detected = hive_storage_format(storage);
        if matches!(detected.as_str(), "textfile" | "unknown")
            && let Some(classification) = table_classification_format(partition.parameters())
        {
            if classification == "csv" && storage_uses_lazy_simple_serde(storage) {
                PartitionFileFormat::Explicit("LazySimpleSerDe".to_string())
            } else {
                PartitionFileFormat::Explicit(classification)
            }
        } else {
            PartitionFileFormat::Explicit(detected)
        }
    };
    let allow_csv_options = matches!(
        &format,
        PartitionFileFormat::Inherit | PartitionFileFormat::HiveText
    ) || matches!(&format, PartitionFileFormat::Explicit(fmt) if is_csv_format(fmt));
    CatalogFilePartition {
        time_zone: sail_catalog::hive_format::partition_time_zone(
            storage
                .and_then(|sd| sd.serde_info())
                .and_then(|serde| serde.parameters()),
        ),
        read_options: csv_read_options(storage, partition.parameters(), allow_csv_options),
        format,
        location: partition
            .storage_descriptor
            .and_then(|sd| sd.location)
            .filter(|s| !s.is_empty())
            .map(sail_catalog::hive_format::file_source_location),
        values: partition.values.unwrap_or_default(),
    }
}

pub(crate) fn table_provider_format(
    parameters: Option<&HashMap<String, String>>,
) -> Option<String> {
    let provider = parameters?
        .get(hive::SPARK_DATASOURCE_PROVIDER_KEY)?
        .trim()
        .to_ascii_lowercase();
    if provider.is_empty() || provider == "hive" {
        None
    } else {
        Some(provider)
    }
}

fn table_classification_format(parameters: Option<&HashMap<String, String>>) -> Option<String> {
    let classification = parameters?
        .get("classification")?
        .trim()
        .to_ascii_lowercase();
    match classification.as_str() {
        "csv" | "json" | "parquet" | "avro" | "orc" => Some(classification),
        _ => None,
    }
}

fn is_csv_format(format: &str) -> bool {
    canonical_file_format(format) == "csv"
}

fn is_file_provider_for_partition_inference(provider: &str) -> bool {
    HiveCatalogFormat::from_format(provider)
        .is_ok_and(|f| !matches!(f.logical_format, "delta" | "iceberg"))
}

pub(crate) fn raw_table_location(table: &Table) -> Option<&str> {
    let storage = table.storage_descriptor();
    let serde_path = storage
        .and_then(|sd| sd.serde_info())
        .and_then(|si| si.parameters())
        .and_then(|params| {
            params
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| v.as_str())
        })
        .filter(|s| !s.is_empty());
    let sd_location = storage
        .and_then(|sd| sd.location())
        .filter(|s| !s.is_empty());
    let is_spark_datasource = !iceberg::is_iceberg_parameters(table.parameters())
        && table_provider_format(table.parameters()).is_some();
    if is_spark_datasource {
        serde_path.or(sd_location)
    } else {
        sd_location
            .filter(|loc| !loc.ends_with("-__PLACEHOLDER__"))
            .or(serde_path)
            .or(sd_location)
    }
}

pub(crate) fn table_format(table: &Table) -> String {
    if iceberg::is_iceberg_parameters(table.parameters()) {
        "iceberg".to_string()
    } else if let Some(provider) = table_provider_format(table.parameters()) {
        provider
    } else {
        let detected = hive_storage_format(table.storage_descriptor());
        if matches!(detected.as_str(), "textfile" | "unknown")
            && let Some(classification) = table_classification_format(table.parameters())
        {
            if classification == "csv" && storage_uses_lazy_simple_serde(table.storage_descriptor())
            {
                "LazySimpleSerDe".to_string()
            } else {
                classification
            }
        } else {
            detected
        }
    }
}

fn canonical_file_format(format: &str) -> String {
    match HiveCatalogFormat::from_format(format) {
        Ok(HiveCatalogFormat {
            logical_format: "textfile",
            ..
        }) => "text".to_string(),
        Ok(info) => info.logical_format.to_string(),
        Err(_) => format.trim().to_ascii_lowercase(),
    }
}

#[expect(clippy::too_many_arguments)]
async fn verify_concurrent_partition(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
    values: &[String],
    spark_table: Option<&SparkTableFormat>,
    expected_table_format: &str,
    table_csv_options: &[(String, String)],
    expected_options: Option<&[(String, String)]>,
    expected_location: Option<&str>,
) -> CatalogResult<()> {
    let winning = client
        .get_partition()
        .set_catalog_id(catalog_id)
        .database_name(database_name)
        .table_name(table)
        .set_partition_values(Some(values.to_vec()))
        .send()
        .await
        .map_err(|sdk_err| {
            CatalogError::External(format!(
                "Failed to verify existing Glue partition {:?} after AlreadyExistsException: {}",
                values,
                DisplayErrorContext(&sdk_err)
            ))
        })?
        .partition
        .ok_or_else(|| {
            CatalogError::External(format!(
                "Existing Glue partition {:?} returned empty descriptor after AlreadyExistsException",
                values
            ))
        })?;
    let winning_raw_location = winning
        .storage_descriptor()
        .and_then(|sd| sd.location())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let registered = registered_file_partition(winning, spark_table);
    let winning_format = canonical_file_format(&registered.format.resolve(expected_table_format));
    if winning_format != expected_table_format {
        return Err(CatalogError::External(format!(
            "Concurrent Glue partition {:?} was registered with incompatible format '{}' (expected '{}')",
            values, winning_format, expected_table_format
        )));
    }
    if winning_format == "csv"
        && let Some(expected_options) = expected_options
    {
        let mut effective_options = table_csv_options.to_vec();
        for (key, value) in &registered.read_options {
            upsert_option(&mut effective_options, key.clone(), value.clone());
        }
        fn find_csv_option<'a>(
            options: &'a [(String, String)],
            canonical: &str,
        ) -> Option<&'a str> {
            options
                .iter()
                .rev()
                .find(|(k, _)| canonical_csv_option_name(k) == Some(canonical))
                .map(|(_, v)| v.as_str())
        }
        let effective_null_value = find_csv_option(&effective_options, "nullValue").unwrap_or("");
        let effective_null_regex = find_csv_option(&effective_options, "nullRegex").unwrap_or("");
        let writer_null_value = find_csv_option(expected_options, "nullValue").unwrap_or("");
        if !effective_null_value.is_empty() && !effective_null_regex.is_empty() {
            return Err(CatalogError::External(format!(
                "Concurrent Glue partition {:?} sets both CSV 'nullValue' ('{effective_null_value}') \
                and 'nullRegex' ('{effective_null_regex}')",
                values
            )));
        }
        let has_active_null_regex = !effective_null_regex.is_empty();
        if has_active_null_regex {
            let regex = regex::Regex::new(effective_null_regex).map_err(|e| {
                CatalogError::External(format!(
                    "Concurrent Glue partition {:?} has invalid CSV option 'nullRegex' '{effective_null_regex}': {e}",
                    values
                ))
            })?;
            if !regex.is_match(writer_null_value) {
                return Err(CatalogError::External(format!(
                    "Concurrent Glue partition {:?} was registered with incompatible option 'nullRegex' \
                    (partition expects nullRegex '{effective_null_regex}', writer uses nullValue '{writer_null_value}')",
                    values
                )));
            }
        }
        for (key, partition_val) in &effective_options {
            if !is_csv_writer_compatible_option(key) {
                continue;
            }
            let canonical = canonical_csv_option_name(key);
            if canonical == Some("nullRegex")
                || (has_active_null_regex && canonical == Some("nullValue"))
            {
                continue;
            }
            let lookup_key = canonical.unwrap_or(key.as_str());
            let writer_val = expected_options
                .iter()
                .rev()
                .find(|(k, _)| {
                    canonical.map_or_else(
                        || k.eq_ignore_ascii_case(key),
                        |c| canonical_csv_option_name(k) == Some(c),
                    )
                })
                .map(|(_, v)| v.as_str());
            if !csv_option_value_matches(lookup_key, writer_val, partition_val) {
                return Err(CatalogError::External(format!(
                    "Concurrent Glue partition {:?} was registered with incompatible option '{}' \
                    (partition expects '{}', writer uses '{}')",
                    values,
                    lookup_key,
                    partition_val,
                    writer_val.unwrap_or("<unset>")
                )));
            }
        }
    }
    if let Some(expected_location) = expected_location {
        let Some(actual_location) = winning_raw_location.as_deref() else {
            return Err(CatalogError::External(format!(
                "Concurrent Glue partition {:?} has no storage location (expected '{}')",
                values, expected_location
            )));
        };
        if normalize_location_for_comparison(actual_location)
            != normalize_location_for_comparison(expected_location)
        {
            return Err(CatalogError::External(format!(
                "Concurrent Glue partition {:?} was registered at '{}' instead of '{}'",
                values, actual_location, expected_location
            )));
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl CatalogProvider for GlueCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn vended_credentials_enabled(&self) -> bool {
        self.config.vended_credentials
    }

    async fn get_table_storage_credentials(
        &self,
        _database: &Namespace,
        _table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        if !self.config.vended_credentials {
            return Ok(None);
        }
        let Some(client) = &self.clients().await.lake_formation else {
            return Ok(None);
        };
        lake_formation::fetch(client, request).await
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![
            LakehouseCapability::CatalogManagedCreate,
            LakehouseCapability::RequireEmptyManagedLocation,
            LakehouseCapability::CredentialVending,
            LakehouseCapability::IcebergTableDisplay,
            LakehouseCapability::IcebergPointerGarbageCollection,
        ]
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
        self.database_to_status(&self.fetch_database(database).await?)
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
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?;
        let format_lower = options.format.to_lowercase();

        if format_lower == "iceberg" {
            iceberg::create_iceberg_table(self, client, database, table, options, lock).await
        } else {
            hive::create_hive_table(self, client, database, table, options, lock).await
        }
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let is_write_precondition = options.is_write_precondition;
        let status = self.create_table(database, table, options).await?;
        let update = if is_write_precondition {
            self.credential_update(&status)
        } else {
            TableStorageCredentialsUpdate::NotLoaded
        };
        Ok((status, update))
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

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        _table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        if matches!(
            requirement,
            CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated
            }
        ) {
            self.check_iceberg_create_database(database).await?;
        }
        Ok(plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        ))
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
        let is_iceberg = options.format.eq_ignore_ascii_case("iceberg");
        let is_delta = options.format.eq_ignore_ascii_case("delta");
        if !(is_iceberg || is_delta)
            || options.bucket_by.is_some()
            || !options.constraints.is_empty()
            || (is_iceberg
                && options.columns.iter().any(|column| {
                    column.generated_always_as.is_some() || column.identity.is_some()
                }))
            || (is_delta && (!options.mode.is_replace() || !options.sort_by.is_empty()))
        {
            return Err(CatalogError::NotSupported(
                "AWS Glue catalog does not support REPLACE with these options".into(),
            ));
        }
        if is_delta
            && options.partition_by.iter().any(|field| {
                field.transform.is_some() && field.transform != Some(PartitionTransform::Identity)
            })
        {
            return Err(CatalogError::NotSupported(
                "Partition transforms are only supported for Iceberg tables (use format: 'iceberg')"
                    .to_string(),
            ));
        }
        if is_iceberg {
            iceberg::validate_iceberg_create_table_options(&options, true)?;
        }
        let database_name = Self::database_name(database)?;
        self.check_iceberg_create_database(database).await?;
        let client = self.get_client().await?;

        let mut catalog_table = vec![self.name.clone()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());

        let resolution = lake_formation::next_resolution();
        let result = client
            .get_table()
            .set_catalog_id(self.catalog_id())
            .database_name(&database_name)
            .name(table)
            .send()
            .await;

        let mut initial_credentials = TableStorageCredentialsUpdate::NotLoaded;
        if is_delta {
            let (existing, location, properties, expected_version, execution, is_external) =
                match result {
                    Ok(output) => {
                        let glue_table = output.table().ok_or_else(|| {
                            CatalogError::External("Table response is empty".to_string())
                        })?;
                        if glue_table.table_type().unwrap_or_default() == "VIRTUAL_VIEW" {
                            return Err(CatalogError::AlreadyExists(
                                CatalogObject::View,
                                table.to_string(),
                            ));
                        }
                        if !table_format(glue_table).eq_ignore_ascii_case("delta") {
                            return Err(CatalogError::NotSupported(format!(
                                "AWS Glue catalog does not support REPLACE of existing '{}' table with 'delta'",
                                table_format(glue_table)
                            )));
                        }
                        let existing_raw_location = raw_table_location(glue_table)
                            .map(ToString::to_string)
                            .ok_or_else(|| {
                                CatalogError::InvalidArgument(
                                    "Existing Delta table has no location".into(),
                                )
                            })?;
                        let existing_location = sail_catalog::hive_format::file_source_location(
                            existing_raw_location.clone(),
                        );
                        if options.location.as_ref().is_some_and(|location| {
                            let normalized_requested = normalize_location_for_comparison(location);
                            let normalized_requested_raw = normalize_location_for_comparison(
                                &sail_catalog::hive_format::hadoop_storage_location(
                                    location.clone(),
                                ),
                            );
                            let normalized_existing =
                                normalize_location_for_comparison(&existing_location);
                            let normalized_existing_raw =
                                normalize_location_for_comparison(&existing_raw_location);
                            normalized_requested != normalized_existing
                                && normalized_requested != normalized_existing_raw
                                && normalized_requested_raw != normalized_existing_raw
                        }) {
                            return Err(CatalogError::NotSupported(
                                "relocating an existing table during replacement".into(),
                            ));
                        }
                        let expected_version = glue_table.version_id().map(ToString::to_string);
                        let status = self
                            .resolved_table_status(database, glue_table, resolution)
                            .await?;
                        initial_credentials = self.credential_update(&status);
                        let properties = match &status.kind {
                            TableKind::Table { properties, .. } => properties.clone(),
                            _ => vec![],
                        };
                        let is_external = match glue_table.table_type().filter(|s| !s.is_empty()) {
                            Some(table_type) => table_type.eq_ignore_ascii_case("EXTERNAL_TABLE"),
                            None => options.is_external,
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
                            expected_version,
                            execution,
                            is_external,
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
                        let raw_location = options.location.clone().ok_or_else(|| {
                            CatalogError::InvalidArgument(
                                "Location is required for Delta tables".to_string(),
                            )
                        })?;
                        let location =
                            sail_catalog::hive_format::file_source_location(raw_location);
                        let mut execution_options = options.clone();
                        execution_options.location = Some(location.clone());
                        let execution =
                            sail_catalog::lakehouse::plan_lakehouse_create_from_requirement(
                                self.name.clone(),
                                catalog_table.clone(),
                                &execution_options,
                                CreateTableMetadataRequirement::LakeSource {
                                    mode: LakeSourceCreateMetadataMode::PathManaged,
                                },
                                &self.lakehouse_capabilities(),
                            )
                            .table
                            .execution
                            .for_operation(LakehouseOperation::Write);
                        (
                            false,
                            location,
                            vec![],
                            None,
                            execution,
                            options.is_external,
                        )
                    }
                };

            if properties
                .iter()
                .chain(&options.properties)
                .any(|(key, _)| {
                    sail_common_datafusion::catalog::delta::is_delta_coordinated_property(key)
                })
            {
                return Err(CatalogError::UnsupportedCapability(
                    "replacement of a catalog-coordinated Delta table".into(),
                ));
            }

            return Ok(Some(StagedTableReplacement::new(
                TableReplacement {
                    migration_backup: None,
                    catalog_table,
                    authority: ReplacementAuthority::DeltaCatalogMetadataSync {
                        expected_version,
                        execution,
                    },
                    require_existing: options.mode.replace_requires_existing(),
                    existing,
                    columns: pack_glue_replacement_columns(options.columns),
                    comment: options.comment,
                    location,
                    format: options.format,
                    partition_by: options.partition_by,
                    sort_by: options.sort_by,
                    cluster_by: options.cluster_by,
                    properties,
                    property_updates: options.properties,
                    is_external,
                },
                initial_credentials,
            )));
        }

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
                let existing_metadata_location = iceberg::observed_metadata_location(glue_table)
                    .ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no metadata location".into(),
                        )
                    })?;
                let status = self
                    .resolved_table_status(database, glue_table, resolution)
                    .await?;
                initial_credentials = self.credential_update(&status);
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
                .for_operation(if !options.mode.is_replace() {
                    LakehouseOperation::Create
                } else {
                    LakehouseOperation::Write
                });
                (false, location, vec![], None, execution)
            }
        };

        let mut property_updates = options.properties;
        if let Some(comment) = options.comment {
            property_updates.push(("comment".to_string(), comment));
        }

        Ok(Some(StagedTableReplacement::new(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority: ReplacementAuthority::IcebergMetadataLocationCas {
                    metadata_location,
                    ignore_if_exists: options.mode.ignore_if_exists(),
                    execution,
                },
                require_existing: options.mode.replace_requires_existing(),
                existing,
                columns: pack_glue_replacement_columns(options.columns),
                comment: None,
                location,
                format: options.format,
                partition_by: options.partition_by,
                sort_by: options.sort_by,
                cluster_by: None,
                properties,
                property_updates,
                is_external: options.is_external,
            },
            initial_credentials,
        )))
    }

    async fn publish_table_replacement(
        &self,
        mut replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        let ReplacementAuthority::DeltaCatalogMetadataSync {
            expected_version, ..
        } = &replacement.authority
        else {
            return Err(CatalogError::UnsupportedCapability(
                "AWS Glue replacement requires Delta metadata sync authority".into(),
            ));
        };
        let expected_version = expected_version.clone();
        let [_, namespace @ .., table] = replacement.catalog_table.as_slice() else {
            return Err(CatalogError::InvalidArgument(
                "invalid replacement identity".into(),
            ));
        };
        let table = table.clone();
        let database = Namespace::try_from(namespace)?;
        let database_name = Self::database_name(&database)?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();

        let format_info = HiveCatalogFormat::from_format("delta")?;
        let storage_location =
            sail_catalog::hive_format::hadoop_storage_location(replacement.location.clone());
        let build_delta_table_input = move |replacement: &TableReplacement, table_name: &str| {
            let columns = unpack_glue_replacement_columns(replacement.columns.clone());
            let partition_by: Vec<String> = replacement
                .partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect();
            let comment = replacement.comment.clone().or_else(|| {
                replacement
                    .properties
                    .iter()
                    .rev()
                    .find(|(key, _)| key.eq_ignore_ascii_case("comment"))
                    .map(|(_, value)| value.clone())
            });
            let properties: Vec<(String, String)> = replacement
                .properties
                .iter()
                .filter(|(key, _)| !key.eq_ignore_ascii_case("comment"))
                .cloned()
                .collect();
            let (regular_columns, partition_columns) =
                hive::build_glue_columns(columns, &partition_by)?;
            let storage_descriptor = hive::build_storage_descriptor(
                regular_columns,
                &format_info.storage_format,
                Some(storage_location.as_str()),
                hive::uses_spark_datasource_provider(format_info.logical_format),
            );
            hive::build_table_input(
                table_name,
                storage_descriptor,
                partition_columns,
                comment.as_deref(),
                properties,
                format_info.logical_format,
                replacement.is_external,
            )
        };

        let mut table_input = build_delta_table_input(&replacement, &table)?;
        let storage_location_for_check =
            sail_catalog::hive_format::hadoop_storage_location(replacement.location.clone());

        // Run publication and Glue catalog synchronization in an owned task so caller
        // cancellation after storage commits does not drop the pending Glue mutation.
        tokio::spawn(async move {
            if replacement.existing {
                // Re-verify catalog preconditions before committing `_delta_log`.
                let existing_table = match client
                    .get_table()
                    .set_catalog_id(catalog_id.clone())
                    .database_name(&database_name)
                    .name(&table)
                    .send()
                    .await
                {
                    Ok(output) => output
                        .table()
                        .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?
                        .clone(),
                    Err(sdk_err) => {
                        let service_err = sdk_err.into_service_error();
                        if service_err.is_entity_not_found_exception() {
                            return Err(CatalogError::Conflict(format!(
                                "Cannot replace Delta table '{database_name}.{table}' because it was dropped"
                            )));
                        }
                        return Err(CatalogError::External(format!(
                            "Failed to verify Glue table before replacement: {service_err}"
                        )));
                    }
                };
                if existing_table.table_type().unwrap_or_default() == "VIRTUAL_VIEW"
                    || !table_format(&existing_table).eq_ignore_ascii_case("delta")
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot replace Delta table '{database_name}.{table}' because the catalog entry is no longer a Delta table"
                    )));
                }
                if raw_table_location(&existing_table).map(normalize_location_for_comparison)
                    != Some(normalize_location_for_comparison(&storage_location_for_check))
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot replace Delta table '{database_name}.{table}' because the table location changed"
                    )));
                }
                if let Some(expected) = expected_version.as_deref()
                    && existing_table.version_id() != Some(expected)
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot replace Delta table '{database_name}.{table}' because it was concurrently modified in Glue"
                    )));
                }

                // Commit to `_delta_log` atomically. If this fails, Glue is untouched.
                if let Some(metadata) = publication.await? {
                    replacement.apply_published_metadata(metadata);
                    table_input = build_delta_table_input(&replacement, &table).map_err(|err| {
                        CatalogError::CommitStateUnknown(
                            format!(
                                "Delta log commit succeeded for '{database_name}.{table}', \
                                 but building AWS Glue table metadata failed: {err}"
                            )
                            .into(),
                        )
                    })?;
                }

                if let Some(existing_type) = existing_table.table_type().filter(|s| !s.is_empty()) {
                    table_input.table_type = Some(existing_type.to_string());
                }

                let mut update = client
                    .update_table()
                    .set_catalog_id(catalog_id.clone())
                    .database_name(&database_name)
                    .skip_archive(true)
                    .table_input(table_input);
                if let Some(version_id) = existing_table.version_id() {
                    update = update.version_id(version_id.to_string());
                }
                return match update
                    .customize()
                    .config_override(crate::no_retry_config())
                    .send()
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(sdk_err) => Err(CatalogError::CommitStateUnknown(
                        format!(
                            "Delta log commit succeeded for '{database_name}.{table}', \
                             but updating AWS Glue catalog metadata failed: {}",
                            DisplayErrorContext(&sdk_err)
                        )
                        .into(),
                    )),
                };
            }

            // Check the raw entry, including views. A concurrent creator may already own this path.
            match client
                .get_table()
                .set_catalog_id(catalog_id.clone())
                .database_name(&database_name)
                .name(&table)
                .send()
                .await
            {
                Ok(_) => {
                    return Err(CatalogError::Conflict(format!(
                        "Table '{database_name}.{table}' was concurrently created"
                    )));
                }
                Err(err)
                    if err
                        .as_service_error()
                        .is_some_and(|e| e.is_entity_not_found_exception()) => {}
                Err(err) => {
                    return Err(CatalogError::External(format!(
                        "Failed to verify Glue table before replacement: {}",
                        DisplayErrorContext(&err)
                    )));
                }
            }
            if let Some(metadata) = publication.await? {
                replacement.apply_published_metadata(metadata);
                table_input = build_delta_table_input(&replacement, &table).map_err(|err| {
                    CatalogError::CommitStateUnknown(
                        format!(
                            "Delta log commit succeeded for '{database_name}.{table}', \
                             but building AWS Glue table metadata failed: {err}"
                        )
                        .into(),
                    )
                })?;
            }
            match client
                .create_table()
                .set_catalog_id(catalog_id.clone())
                .database_name(&database_name)
                .table_input(table_input)
                .customize()
                .config_override(crate::no_retry_config())
                .send()
                .await
            {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    let detail = DisplayErrorContext(&sdk_err).to_string();
                    let service_err = sdk_err.as_service_error();
                    if service_err.is_some_and(|e| e.is_already_exists_exception()) {
                        Err(CatalogError::Conflict(format!(
                            "Table '{database_name}.{table}' was concurrently created"
                        )))
                    } else if service_err.is_some_and(|e| {
                        e.is_invalid_input_exception() || e.is_entity_not_found_exception()
                    }) {
                        Err(CatalogError::External(format!(
                            "Failed to create Glue Delta table '{database_name}.{table}': {detail}"
                        )))
                    } else {
                        match client
                            .get_table()
                            .set_catalog_id(catalog_id)
                            .database_name(&database_name)
                            .name(&table)
                            .send()
                            .await
                        {
                            Err(readback_err)
                                if readback_err
                                    .as_service_error()
                                    .is_some_and(|e| e.is_entity_not_found_exception()) =>
                            {
                                Err(CatalogError::External(format!(
                                    "Failed to create Glue Delta table '{database_name}.{table}': {detail}"
                                )))
                            }
                            _ => Err(CatalogError::CommitStateUnknown(
                                format!(
                                    "Could not confirm Glue Delta table creation for '{database_name}.{table}': {detail}"
                                )
                                .into(),
                            )),
                        }
                    }
                }
            }
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn publish_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?;
        iceberg::publish_iceberg_table(self, client, database, table, request, lock).await
    }

    fn tracks_file_partitions(&self) -> bool {
        true
    }

    async fn list_file_partition_values(
        &self,
        database: &Namespace,
        table: &str,
        partition_columns: &[arrow::datatypes::Field],
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<Vec<String>>>> {
        if partition_values.is_empty() {
            return Ok(None);
        }
        let expression = partition_filter_expression(partition_columns, partition_values);
        self.list_matching_partitions(database, table, partition_values, expression, |partition| {
            std::future::ready(Ok(partition.values.unwrap_or_default()))
        })
        .await
        .map(Some)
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
        let cached_spark_table = &OnceCell::new();
        self.list_matching_partitions(
            database,
            table,
            partition_values,
            None,
            |partition| async move {
                let spark_table =
                    if lazy_simple_placeholder(partition.storage_descriptor()).is_some() {
                        cached_spark_table
                            .get_or_try_init(|| async {
                                let glue_table = self.fetch_table(database, table).await?;
                                Ok::<_, CatalogError>(spark_table_format(&glue_table))
                            })
                            .await?
                            .as_ref()
                    } else {
                        None
                    };
                Ok(registered_file_partition(partition, spark_table))
            },
        )
        .await
        .map(Some)
    }

    async fn create_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<CreateFilePartitionOptions>,
        if_not_exists: bool,
        expected_table: Option<CreateTableOptions>,
    ) -> CatalogResult<()> {
        if partitions.is_empty() {
            return Ok(());
        }
        // AWS Glue BatchCreatePartition accepts at most 100 partitions per request.
        const BATCH_SIZE: usize = 100;
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();
        let table_name = table.to_string();

        tokio::spawn(async move {
            let _lock = lock;
            let glue_table =
                fetch_glue_table(&client, catalog_id.clone(), &database_name, &table_name).await?;
            // A concurrent writer can replace the table after the post-create lookup.
            // Validate the descriptor we actually use to build the partition inputs.
            if let Some(options) = expected_table {
                let (expected, format) = hive::hive_table_input(&table_name, options)?;
                hive::validate_partition_target(&glue_table, &expected, format)?;
            }
            let spark_table = spark_table_format(&glue_table);
            let expected_table_format = canonical_file_format(&table_format(&glue_table));
            let csv_option_overrides = if expected_table_format == "csv" {
                csv_table_option_overrides(glue_table.parameters())
            } else {
                vec![]
            };
            let table_csv_options = if expected_table_format == "csv" {
                effective_csv_read_options(
                    glue_table.storage_descriptor(),
                    glue_table.parameters(),
                    &csv_option_overrides,
                )
            } else {
                vec![]
            };
            let mut base_sd = glue_table
                .storage_descriptor
                .unwrap_or_else(|| StorageDescriptor::builder().build());
            if !csv_option_overrides.is_empty()
                && let Some(serde) = base_sd.serde_info.as_mut()
            {
                let is_open_csv = serde
                    .serialization_library()
                    .is_some_and(|s| s == "org.apache.hadoop.hive.serde2.OpenCSVSerde");
                if let Some(params) = serde.parameters.as_mut() {
                    // Drop CSV SerDe parameters that are overridden by table `option.*` properties so
                    // newly registered partitions do not re-assert stale SerDe options on subsequent reads.
                    params.retain(|k, _| {
                        serde_key_canonical_csv_option(k).is_none_or(|canonical| {
                            !csv_option_overrides
                                .iter()
                                .any(|(ov, _)| ov.eq_ignore_ascii_case(canonical))
                        })
                    });
                }
                if is_open_csv {
                    // Record effective OpenCSVSerde parameters so external Hive/Athena readers see
                    // the delimiter, quote, and escape characters actually used by the writer.
                    for (canonical, serde_key) in [
                        ("delimiter", "separatorChar"),
                        ("quote", "quoteChar"),
                        ("escape", "escapeChar"),
                    ] {
                        if let Some((_, value)) = csv_option_overrides
                            .iter()
                            .rev()
                            .find(|(ov, _)| ov.eq_ignore_ascii_case(canonical))
                            && !value.is_empty()
                        {
                            serde
                                .parameters
                                .get_or_insert_with(HashMap::new)
                                .insert(serde_key.to_string(), value.clone());
                        }
                    }
                }
            }
            let partition_parameters = glue_table
                .parameters
                .as_ref()
                .and_then(|params| params.get("classification"))
                .map(|classification| {
                    // A new partition contains files written by the Spark provider.
                    let format = spark_table
                        .as_ref()
                        .map_or(classification, |table| &table.provider);
                    HashMap::from([("classification".to_string(), format.clone())])
                });

            let mut expected_locations: HashMap<Vec<String>, Option<String>> =
                HashMap::with_capacity(partitions.len());
            let mut expected_options_by_values: HashMap<Vec<String>, Vec<(String, String)>> =
                HashMap::with_capacity(partitions.len());
            let inputs: Vec<PartitionInput> = partitions
                .into_iter()
                .map(|partition| {
                    expected_locations.insert(partition.values.clone(), partition.location.clone());
                    if !partition.expected_options.is_empty() {
                        expected_options_by_values
                            .insert(partition.values.clone(), partition.expected_options);
                    }
                    let mut sd = base_sd.clone();
                    if let Some(location) = partition.location {
                        if let Some(serde) = sd.serde_info.as_mut()
                            && let Some(params) = serde.parameters.as_mut()
                        {
                            let path_keys: Vec<String> = params
                                .keys()
                                .filter(|k| k.eq_ignore_ascii_case("path"))
                                .cloned()
                                .collect();
                            for key in path_keys {
                                params.insert(key, location.clone());
                            }
                        }
                        sd.location = Some(location);
                    }
                    PartitionInput::builder()
                        .set_values(Some(partition.values))
                        .storage_descriptor(sd)
                        .set_parameters(partition_parameters.clone())
                        .build()
                })
                .collect();

            for chunk in inputs.chunks(BATCH_SIZE) {
                let output = client
                    .batch_create_partition()
                    .set_catalog_id(catalog_id.clone())
                    .database_name(&database_name)
                    .table_name(&table_name)
                    .set_partition_input_list(Some(chunk.to_vec()))
                    .send()
                    .await
                    .map_err(|sdk_err| {
                        CatalogError::External(format!(
                            "Failed to create Glue partitions: {}",
                            DisplayErrorContext(&sdk_err)
                        ))
                    })?;

                for error in output.errors() {
                    let code = error
                        .error_detail()
                        .and_then(|detail| detail.error_code())
                        .unwrap_or_default();
                    if if_not_exists && code == "AlreadyExistsException" {
                        let values = error.partition_values();
                        verify_concurrent_partition(
                            &client,
                            catalog_id.clone(),
                            &database_name,
                            &table_name,
                            values,
                            spark_table.as_ref(),
                            &expected_table_format,
                            &table_csv_options,
                            expected_options_by_values.get(values).map(Vec::as_slice),
                            expected_locations
                                .get(values)
                                .and_then(|loc| loc.as_deref()),
                        )
                        .await?;
                        continue;
                    }
                    let message = error
                        .error_detail()
                        .and_then(|detail| detail.error_message())
                        .unwrap_or("unknown error");
                    return Err(CatalogError::External(format!(
                        "Failed to create Glue partition {:?} ({code}): {message}",
                        error.partition_values()
                    )));
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
    }

    async fn drop_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        if partition_values.is_empty() {
            return Ok(());
        }
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();
        let table_name = table.to_string();
        tokio::spawn(async move {
            let _lock = lock;
            drop_glue_partitions(
                &client,
                catalog_id,
                &database_name,
                &table_name,
                partition_values,
                if_exists,
            )
            .await
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let resolution = lake_formation::next_resolution();
        self.resolved_table_status(
            database,
            &self.fetch_table(database, table).await?,
            resolution,
        )
        .await
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        let resolution = lake_formation::next_resolution();
        let table = self.fetch_table(database, table).await?;
        let status = self
            .resolved_table_status(database, &table, resolution)
            .await?;
        let mut resolved = self
            .resolve_lakehouse_table(database, table.name(), &status, request)
            .await?;
        if !table.partition_keys().is_empty() && !iceberg::is_iceberg_parameters(table.parameters())
        {
            let is_csv_table = matches!(
                &status.kind,
                TableKind::Table { format, .. } if is_csv_format(format)
            );
            resolved.registered_file_table = Some(RegisteredFileTable {
                read_options: csv_read_options(
                    table.storage_descriptor(),
                    table.parameters(),
                    is_csv_table,
                ),
                infer_reader_from_partitions: table_provider_format(table.parameters())
                    .is_none_or(|provider| is_file_provider_for_partition_inference(&provider)),
            });
        }
        Ok((status, resolved))
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        // GetTables does not reliably report IsRegisteredWithLakeFormation.
        // Defer the authoritative lookup until a listing needs storage access.
        // https://docs.aws.amazon.com/lake-formation/latest/dg/limitations.html
        let refreshed;
        let status = if self.config.vended_credentials
            && status
                .catalog_metadata_value(lake_formation::REGISTRATION_UNKNOWN)
                .is_some()
        {
            refreshed = self.get_table(database, table).await?;
            // The caller chose a reader and will display the location from GetTables.
            // Do not hydrate that listing with metadata from a different table.
            if status.kind.location() != refreshed.kind.location()
                || status.kind.format() != refreshed.kind.format()
            {
                return Err(CatalogError::StaleMetadata(format!(
                    "Glue table {table} changed location or format since it was listed"
                )));
            }
            &refreshed
        } else {
            status
        };
        let mut resolved = resolve_lakehouse_table_status(
            self.get_name(),
            request.catalog_table,
            status,
            request.operation,
            &self.lakehouse_capabilities(),
        );
        resolved.initial_credentials = self.credential_update(status);
        Ok(resolved)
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
                let mut status = self.table_to_status(database, tbl)?;
                if self.config.vended_credentials
                    && raw_table_location(tbl).is_some_and(lake_formation::is_s3_location)
                {
                    status.catalog_metadata.push((
                        lake_formation::REGISTRATION_UNKNOWN.to_string(),
                        "true".to_string(),
                    ));
                }
                tables.push(status);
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

        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();
        let table_name = table.to_string();

        tokio::spawn(async move {
            let _lock = lock;
            let result = client
                .delete_table()
                .set_catalog_id(catalog_id)
                .database_name(&database_name)
                .name(&table_name)
                .send()
                .await;

            match result {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    let service_err = sdk_err.into_service_error();
                    if service_err.is_entity_not_found_exception() && if_exists {
                        Ok(())
                    } else if service_err.is_entity_not_found_exception() {
                        Err(CatalogError::NotFound(CatalogObject::Table, table_name))
                    } else {
                        Err(CatalogError::External(format!(
                            "Failed to drop table: {service_err}"
                        )))
                    }
                }
            }
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        crate::rename::rename_glue_table(
            self,
            database,
            table,
            destination_database,
            destination_table,
        )
        .await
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

    fn validate_alter_table(
        &self,
        _format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        match options {
            AlterTableOptions::AlterColumnType {
                name, data_type, ..
            } => {
                managed_table::validate_column_type_path(name)?;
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
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, table).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();
        let table_name = table.to_string();

        // Keep the per-table mutation lock inside a completion-preserving task so caller
        // cancellation cannot release the lock while an in-flight UpdateTable may still apply.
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
                    .ok_or_else(|| CatalogError::External("Table response is empty".to_string()))?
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

            let expected_metadata_location = iceberg::observed_metadata_location(&table_value);
            let mut table_input = Self::table_input(&table_value)?;
            for option in options {
                managed_table::apply_alter_table_input(
                    &database_name,
                    &table_name,
                    &mut table_input,
                    option,
                )?;
            }
            let is_iceberg = iceberg::is_iceberg_parameters(table_input.parameters());
            let new_metadata_location = table_input
                .parameters()
                .and_then(iceberg::glue_metadata_location)
                .map(str::to_owned);
            let metadata_location_changed = is_iceberg
                && new_metadata_location.is_some()
                && new_metadata_location != expected_metadata_location;
            let mut update_table = client
                .update_table()
                .set_catalog_id(catalog_id.clone())
                .database_name(&database_name)
                .table_input(table_input);
            if is_iceberg {
                update_table = update_table.skip_archive(true);
            }
            if let Some(version_id) = table_value.version_id() {
                // TODO: Promote Glue optimistic version conflicts and Lake Formation
                // governance/credential modes into typed lakehouse commit outcomes.
                update_table = update_table.version_id(version_id.to_string());
            }
            let result = if metadata_location_changed {
                update_table
                    .customize()
                    .config_override(crate::no_retry_config())
                    .send()
                    .await
            } else {
                update_table.send().await
            };

            match result {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    if metadata_location_changed
                        && let Some(target) = new_metadata_location.as_deref()
                    {
                        return iceberg::publication_failure(
                            catalog_id,
                            &client,
                            &database_name,
                            &table_name,
                            target,
                            sdk_err,
                            CatalogObject::Table,
                        )
                        .await;
                    }
                    let service_err = sdk_err.into_service_error();
                    if service_err.is_entity_not_found_exception() {
                        Err(CatalogError::NotFound(CatalogObject::Table, table_name))
                    } else if service_err.is_concurrent_modification_exception() {
                        Err(CatalogError::Conflict(format!(
                            "Concurrent Glue update for table '{database_name}.{table_name}': {service_err}",
                        )))
                    } else {
                        Err(CatalogError::External(format!(
                            "Failed to update table: {service_err}"
                        )))
                    }
                }
            }
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, view).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();

        let CreateViewOptions {
            resolution_context: _,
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

        let result = tokio::spawn(async move {
            let _lock = lock;
            client
                .create_table()
                .set_catalog_id(catalog_id)
                .database_name(&database_name)
                .table_input(view_input)
                .send()
                .await
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?;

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

        let database_name = Self::database_name(database)?;
        let lock = self.lock_table(&database_name, view).await?;
        let client = self.get_client().await?.clone();
        let catalog_id = self.catalog_id();
        let view_name = view.to_string();

        tokio::spawn(async move {
            let _lock = lock;
            let result = client
                .delete_table()
                .set_catalog_id(catalog_id)
                .database_name(&database_name)
                .name(&view_name)
                .send()
                .await;

            match result {
                Ok(_) => Ok(()),
                Err(sdk_err) => {
                    let service_err = sdk_err.into_service_error();
                    if service_err.is_entity_not_found_exception() && if_exists {
                        Ok(())
                    } else if service_err.is_entity_not_found_exception() {
                        Err(CatalogError::NotFound(CatalogObject::View, view_name))
                    } else {
                        Err(CatalogError::External(format!(
                            "Failed to drop view: {service_err}"
                        )))
                    }
                }
            }
        })
        .await
        .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
    }
}

async fn fetch_glue_table(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
) -> CatalogResult<Table> {
    let result = client
        .get_table()
        .set_catalog_id(catalog_id)
        .database_name(database_name)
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

pub(crate) async fn drop_glue_partitions(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
    partition_values: Vec<Vec<String>>,
    if_exists: bool,
) -> CatalogResult<()> {
    if partition_values.is_empty() {
        return Ok(());
    }
    // AWS Glue BatchDeletePartition accepts at most 25 partitions per request.
    const BATCH_SIZE: usize = 25;

    let items: Vec<PartitionValueList> = partition_values
        .into_iter()
        .map(|values| {
            PartitionValueList::builder()
                .set_values(Some(values))
                .build()
                .map_err(|e| {
                    CatalogError::InvalidArgument(format!(
                        "Failed to build Glue partition value list: {e}"
                    ))
                })
        })
        .collect::<CatalogResult<Vec<_>>>()?;

    for chunk in items.chunks(BATCH_SIZE) {
        let output = client
            .batch_delete_partition()
            .set_catalog_id(catalog_id.clone())
            .database_name(database_name)
            .table_name(table)
            .set_partitions_to_delete(Some(chunk.to_vec()))
            .send()
            .await
            .map_err(|sdk_err| {
                CatalogError::External(format!(
                    "Failed to drop Glue partitions: {}",
                    DisplayErrorContext(&sdk_err)
                ))
            })?;

        for error in output.errors() {
            let code = error
                .error_detail()
                .and_then(|detail| detail.error_code())
                .unwrap_or_default();
            if if_exists && code == "EntityNotFoundException" {
                continue;
            }
            let message = error
                .error_detail()
                .and_then(|detail| detail.error_message())
                .unwrap_or("unknown error");
            return Err(CatalogError::External(format!(
                "Failed to drop Glue partition {:?} ({code}): {message}",
                error.partition_values()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::panic, clippy::unwrap_used)]

    use std::collections::HashMap;

    use aws_sdk_glue::types::{SerDeInfo, StorageDescriptor, Table};
    use sail_common_datafusion::catalog::TableKind;

    use super::{GlueCatalogConfig, GlueCatalogProvider};
    use crate::hive;

    #[tokio::test]
    async fn only_resolved_tables_can_clear_a_credential_binding() {
        use super::TableStorageCredentialsUpdate;

        let provider = GlueCatalogProvider::new(
            "glue".to_string(),
            GlueCatalogConfig {
                vended_credentials: true,
                ..Default::default()
            },
        );
        let database = vec!["db".to_string()].try_into().unwrap();
        let table = Table::builder()
            .name("items")
            .parameters("table_type", "ICEBERG")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .location("file:///items")
                    .build(),
            )
            .build()
            .unwrap();
        let listed = provider.table_to_status(&database, &table).unwrap();
        assert!(matches!(
            provider.credential_update(&listed),
            TableStorageCredentialsUpdate::NotLoaded
        ));
        let resolved = provider
            .resolved_table_status(&database, &table, 2)
            .await
            .unwrap();
        assert!(matches!(
            provider.credential_update(&resolved),
            TableStorageCredentialsUpdate::ResolvedById {
                table_id: None,
                resolution: 2
            }
        ));
    }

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

    #[test]
    fn table_to_status_rejects_lazy_simple_csv_and_handles_open_csv_and_serde_path() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let lazy_storage = StorageDescriptor::builder()
            .columns(view_column())
            .columns(
                aws_sdk_glue::types::Column::builder()
                    .name("p")
                    .r#type("string")
                    .build()
                    .unwrap(),
            )
            .input_format("org.apache.hadoop.mapred.TextInputFormat")
            .output_format("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
            .serde_info(
                SerDeInfo::builder()
                    .serialization_library("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
                    .set_parameters(Some(HashMap::from([
                        ("field.delim".to_string(), "|".to_string()),
                        (
                            "serialization.null.format".to_string(),
                            "MISSING".to_string(),
                        ),
                        ("path".to_string(), "s3://bucket/crawler%20csv".to_string()),
                    ])))
                    .build(),
            )
            .build();
        let lazy_table = Table::builder()
            .name("crawler_csv")
            .storage_descriptor(lazy_storage)
            .partition_keys(
                aws_sdk_glue::types::Column::builder()
                    .name("p")
                    .build()
                    .unwrap(),
            )
            .set_parameters(Some(HashMap::from([
                (
                    hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                    "hive".to_string(),
                ),
                ("classification".to_string(), "csv".to_string()),
                ("skip.header.line.count".to_string(), "1".to_string()),
            ])))
            .build()
            .unwrap();

        let status = provider
            .table_to_status(&vec!["db".to_string()].try_into().unwrap(), &lazy_table)
            .unwrap();
        let TableKind::Table {
            format,
            location,
            columns,
            partition_by,
            ..
        } = status.kind
        else {
            panic!("expected table");
        };
        assert_eq!(format, "LazySimpleSerDe");
        assert_eq!(location.as_deref(), Some("s3://bucket/crawler%2520csv"));
        assert_eq!(
            columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "p"]
        );
        assert_eq!(
            partition_by
                .iter()
                .map(|p| p.column.as_str())
                .collect::<Vec<_>>(),
            vec!["p"]
        );

        let open_csv_storage = StorageDescriptor::builder()
            .columns(view_column())
            .input_format("org.apache.hadoop.mapred.TextInputFormat")
            .output_format("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
            .serde_info(
                SerDeInfo::builder()
                    .serialization_library("org.apache.hadoop.hive.serde2.OpenCSVSerde")
                    .set_parameters(Some(HashMap::from([
                        ("separatorChar".to_string(), "|".to_string()),
                        ("path".to_string(), "file:/tmp/has%20pct".to_string()),
                    ])))
                    .build(),
            )
            .build();
        let open_csv_table = Table::builder()
            .name("open_csv")
            .storage_descriptor(open_csv_storage)
            .set_parameters(Some(HashMap::from([
                (
                    hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                    "hive".to_string(),
                ),
                ("classification".to_string(), "csv".to_string()),
                ("skip.header.line.count".to_string(), "1".to_string()),
            ])))
            .build()
            .unwrap();

        let status = provider
            .table_to_status(&vec!["db".to_string()].try_into().unwrap(), &open_csv_table)
            .unwrap();
        let TableKind::Table {
            format, location, ..
        } = status.kind
        else {
            panic!("expected table");
        };
        assert_eq!(format, "csv");
        assert_eq!(location.as_deref(), Some("file:/tmp/has%2520pct"));
        let options = super::csv_read_options(
            open_csv_table.storage_descriptor(),
            open_csv_table.parameters(),
            true,
        );
        assert!(options.contains(&("delimiter".to_string(), "|".to_string())));
        assert!(options.contains(&("header".to_string(), "true".to_string())));
    }

    #[test]
    fn registered_file_partition_rejects_lazy_simple_csv_and_ignores_empty_strings() {
        let partition = aws_sdk_glue::types::Partition::builder()
            .values("2025")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .location("")
                    .input_format("org.apache.hadoop.mapred.TextInputFormat")
                    .serde_info(
                        SerDeInfo::builder()
                            .serialization_library(
                                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                            )
                            .set_parameters(Some(HashMap::from([(
                                "field.delim".to_string(),
                                ";".to_string(),
                            )])))
                            .build(),
                    )
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                "classification".to_string(),
                "csv".to_string(),
            )])))
            .build();
        let registered = super::registered_file_partition(partition, None);
        assert_eq!(registered.values, vec!["2025".to_string()]);
        assert_eq!(registered.location, None);
        assert_eq!(registered.format.resolve("parquet"), "LazySimpleSerDe");
    }

    #[test]
    fn table_to_status_prefers_spark_serde_path_over_placeholder_location() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let storage = StorageDescriptor::builder()
            .columns(view_column())
            .location("s3://bucket/warehouse/db.db/my_tbl-__PLACEHOLDER__")
            .serde_info(
                SerDeInfo::builder()
                    .set_parameters(Some(HashMap::from([(
                        "path".to_string(),
                        "s3://bucket/real_data/my_tbl".to_string(),
                    )])))
                    .build(),
            )
            .build();
        let table = Table::builder()
            .name("my_tbl")
            .storage_descriptor(storage)
            .set_parameters(Some(HashMap::from([(
                hive::SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
                "parquet".to_string(),
            )])))
            .build()
            .unwrap();

        let status = provider
            .table_to_status(&vec!["db".to_string()].try_into().unwrap(), &table)
            .unwrap();
        let TableKind::Table { location, .. } = status.kind else {
            panic!("expected table");
        };
        assert_eq!(location.as_deref(), Some("s3://bucket/real_data/my_tbl"));
    }

    #[test]
    fn csv_read_options_maps_explicit_zero_header_count_to_false() {
        let params = HashMap::from([("skip.header.line.count".to_string(), "0".to_string())]);
        let options = super::csv_read_options(None, Some(&params), true);
        assert!(options.contains(&("header".to_string(), "false".to_string())));

        let multi = HashMap::from([("skip.header.line.count".to_string(), "2".to_string())]);
        let options = super::csv_read_options(None, Some(&multi), true);
        assert!(options.contains(&(
            "header".to_string(),
            "unsupported skip.header.line.count=2".to_string(),
        )));

        let overridden = HashMap::from([
            ("skip.header.line.count".to_string(), "2".to_string()),
            ("option.header".to_string(), "true".to_string()),
        ]);
        let options = super::csv_read_options(None, Some(&overridden), true);
        assert!(
            !options
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("header"))
        );
    }

    #[test]
    fn registered_lazy_simple_partition_does_not_resolve_as_json() {
        let partition = aws_sdk_glue::types::Partition::builder()
            .values("1")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .location("s3://bucket/t/p=1")
                    .input_format("org.apache.hadoop.mapred.TextInputFormat")
                    .output_format("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
                    .serde_info(
                        SerDeInfo::builder()
                            .serialization_library(
                                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                            )
                            .build(),
                    )
                    .build(),
            )
            .build();
        let registered = super::registered_file_partition(partition.clone(), None);
        assert_eq!(registered.format.resolve("csv"), "LazySimpleSerDe");
        assert_eq!(registered.format.resolve("json"), "text");
        assert_eq!(registered.format.resolve("parquet"), "text");

        let inherited = super::registered_file_partition(
            partition,
            Some(&super::SparkTableFormat {
                provider: "json".into(),
                placeholder: Some(super::LazySimplePlaceholder::Text),
            }),
        );
        assert_eq!(inherited.format.resolve("json"), "json");
        assert_eq!(inherited.format.resolve("csv"), "csv");
    }

    #[test]
    fn normalize_location_for_comparison_handles_s3_aliases() {
        assert_eq!(
            super::normalize_location_for_comparison("s3://My-Bucket/t/p=1/"),
            super::normalize_location_for_comparison("s3a://my-bucket/t/p=1")
        );
        assert_eq!(
            super::normalize_location_for_comparison("s3n://bucket/a/b"),
            super::normalize_location_for_comparison("s3://bucket/a/b/")
        );
        assert_eq!(
            super::normalize_location_for_comparison("FILE:/tmp/s=café/"),
            super::normalize_location_for_comparison("file://LOCALHOST/tmp/s=café")
        );
        assert_eq!(
            super::normalize_location_for_comparison("file:///tp/s=café"),
            "file:///tp/s=café"
        );
        assert_eq!(
            super::normalize_location_for_comparison("/a中文测试"),
            "file:///a中文测试"
        );
        assert!(!super::csv_table_property_matches_option(
            "属性名称123",
            "delimiter"
        ));
        assert_eq!(super::normalize_compression_option("gz"), "GZIP");
        assert_eq!(super::normalize_compression_option("bz2"), "BZIP2");
        assert_eq!(super::normalize_compression_option("zst"), "ZSTD");
        assert_eq!(super::parse_bool_option("1"), Some(true));
        assert_eq!(super::parse_bool_option("0"), Some(false));
        assert_eq!(super::normalize_quote_option(""), "\"");
    }

    #[test]
    fn registered_csv_placeholder_partition_inherits_when_parent_uses_placeholder() {
        let partition = aws_sdk_glue::types::Partition::builder()
            .values("1")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .location("file:///tmp/t/p=1")
                    .input_format("org.apache.hadoop.mapred.TextInputFormat")
                    .output_format("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
                    .serde_info(
                        SerDeInfo::builder()
                            .serialization_library(
                                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                            )
                            .build(),
                    )
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                "classification".to_string(),
                "csv".to_string(),
            )])))
            .build();

        let rejected = super::registered_file_partition(partition.clone(), None);
        assert_eq!(rejected.format.resolve("csv"), "LazySimpleSerDe");

        let inherited = super::registered_file_partition(
            partition,
            Some(&super::SparkTableFormat {
                provider: "csv".into(),
                placeholder: Some(super::LazySimplePlaceholder::Text),
            }),
        );
        assert_eq!(inherited.format.resolve("csv"), "csv");
    }

    #[test]
    fn raw_table_location_preserves_literal_percent_while_status_escapes_it() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let table = Table::builder()
            .name("t")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .columns(view_column())
                    .location("file:///tmp/literal%20root")
                    .serde_info(
                        SerDeInfo::builder()
                            .set_parameters(Some(HashMap::from([(
                                "partitionOverwriteMode".to_string(),
                                "dynamic".to_string(),
                            )])))
                            .build(),
                    )
                    .build(),
            )
            .build()
            .unwrap();
        assert_eq!(
            super::raw_table_location(&table),
            Some("file:///tmp/literal%20root")
        );
        let status = provider
            .table_to_status(
                &super::Namespace::try_from(vec!["db".to_string()]).unwrap(),
                &table,
            )
            .unwrap();
        let TableKind::Table {
            location,
            properties,
            ..
        } = status.kind
        else {
            panic!("expected table status");
        };
        assert_eq!(location.as_deref(), Some("file:///tmp/literal%2520root"));
        assert!(properties.contains(&(
            "option.partitionOverwriteMode".to_string(),
            "dynamic".to_string(),
        )));
    }

    #[test]
    fn table_to_status_preserves_iceberg_url_without_double_escaping() {
        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let table = Table::builder()
            .name("ice_t")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .columns(view_column())
                    .location("file:///tmp/space%20here")
                    .build(),
            )
            .set_parameters(Some(HashMap::from([(
                "table_type".to_string(),
                "ICEBERG".to_string(),
            )])))
            .build()
            .unwrap();
        let status = provider
            .table_to_status(
                &super::Namespace::try_from(vec!["db".to_string()]).unwrap(),
                &table,
            )
            .unwrap();
        let TableKind::Table { location, .. } = status.kind else {
            panic!("expected table status");
        };
        assert_eq!(location.as_deref(), Some("file:///tmp/space%20here"));
    }

    #[test]
    fn build_view_input_uses_hive_view_fields_without_view_definition() {
        let input = GlueCatalogProvider::build_view_input(
            "my_view",
            vec![view_column()],
            "SELECT 1 AS id",
            Some("view comment"),
            vec![("owner".to_string(), "alice".to_string())],
        )
        .unwrap();

        assert_eq!(input.name(), "my_view");
        assert_eq!(input.table_type(), Some("VIRTUAL_VIEW"));
        assert_eq!(input.view_original_text(), Some("SELECT 1 AS id"));
        assert_eq!(input.view_expanded_text(), Some("SELECT 1 AS id"));
        assert!(input.view_definition().is_none());
        let sd = input.storage_descriptor().unwrap();
        assert_eq!(
            sd.serde_info().and_then(|s| s.serialization_library()),
            Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
        );
        assert_eq!(input.description(), Some("view comment"));
        assert_eq!(
            input.parameters().and_then(|p| p.get("owner")),
            Some(&"alice".to_string())
        );
    }

    #[test]
    fn registered_sequence_file_placeholder_partition_inherits_or_rejects() {
        for output in [
            super::SEQUENCE_FILE_OUTPUT_FORMAT,
            super::HIVE_SEQUENCE_FILE_OUTPUT_FORMAT,
        ] {
            let partition = aws_sdk_glue::types::Partition::builder()
                .values("1")
                .storage_descriptor(
                    StorageDescriptor::builder()
                        .location("file:///tmp/t/p=1")
                        .input_format("org.apache.hadoop.mapred.SequenceFileInputFormat")
                        .output_format(output)
                        .serde_info(
                            SerDeInfo::builder()
                                .serialization_library(
                                    "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                                )
                                .build(),
                        )
                        .build(),
                )
                .build();

            assert_eq!(
                super::hive_storage_format(partition.storage_descriptor()),
                "sequencefile"
            );
            let inherited = super::registered_file_partition(
                partition.clone(),
                Some(&super::SparkTableFormat {
                    provider: "json".into(),
                    placeholder: Some(super::LazySimplePlaceholder::SequenceFile),
                }),
            );
            assert_eq!(inherited.format.resolve("json"), "json");

            let rejected = super::registered_file_partition(partition, None);
            assert_eq!(rejected.format.resolve("json"), "sequencefile");
        }
    }

    #[test]
    fn iceberg_table_resolves_metadata_location_cas_for_maintenance() {
        use sail_catalog::provider::CatalogProvider;

        let provider = GlueCatalogProvider::new("glue".to_string(), GlueCatalogConfig::default());
        let metadata_location = "s3://bucket/db/items/metadata/00001-uuid.metadata.json";
        let table = Table::builder()
            .name("items")
            .table_type("EXTERNAL_TABLE")
            .storage_descriptor(
                StorageDescriptor::builder()
                    .location("s3://bucket/db/items")
                    .build(),
            )
            .parameters("table_type", "ICEBERG")
            .parameters("metadata_location", metadata_location)
            .build()
            .unwrap();
        let database = super::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let status = provider.table_to_status(&database, &table).unwrap();
        let resolved = super::resolve_lakehouse_table_status(
            provider.get_name(),
            vec!["glue".into(), "db".into(), "items".into()],
            &status,
            sail_common_datafusion::catalog::LakehouseOperation::Maintenance,
            &provider.lakehouse_capabilities(),
        );
        assert_eq!(
            resolved.execution.format,
            sail_common_datafusion::catalog::LakehouseFormat::Iceberg
        );
        assert_eq!(
            resolved.execution.commit,
            sail_common_datafusion::catalog::CommitAuthority::IcebergMetadataLocationCas
        );
        assert_eq!(
            resolved.execution.pointer,
            sail_common_datafusion::catalog::MetadataPointerAuthority::CatalogPropertyCas
        );
        assert_eq!(
            sail_common_datafusion::catalog::managed::metadata_location_value(
                resolved
                    .status
                    .display_properties
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
            ),
            Some(metadata_location)
        );
    }

    #[test]
    fn glue_delta_replacement_column_packing_roundtrip() {
        use sail_catalog::provider::CreateTableColumnOptions;
        let cols = vec![
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: Some("row id".into()),
                default: None,
                generated_always_as: None,
                identity: Some(
                    sail_common_datafusion::catalog::CatalogTableColumnIdentity {
                        start: 1,
                        step: 1,
                        allow_explicit_insert: false,
                        high_water_mark: None,
                    },
                ),
            },
            CreateTableColumnOptions {
                metadata: Default::default(),
                name: "val".into(),
                data_type: arrow::datatypes::DataType::Utf8,
                nullable: true,
                comment: Some("value col".into()),
                default: Some("'init'".into()),
                generated_always_as: None,
                identity: None,
            },
        ];
        let packed = super::pack_glue_replacement_columns(cols);
        let unpacked = super::unpack_glue_replacement_columns(packed);
        assert_eq!(unpacked.len(), 2);
        assert_eq!(unpacked[0].comment.as_deref(), Some("row id"));
        assert_eq!(
            unpacked[0].identity.as_ref().map(|i| (i.start, i.step)),
            Some((1, 1))
        );
        assert_eq!(unpacked[1].comment.as_deref(), Some("value col"));
        assert_eq!(unpacked[1].default.as_deref(), Some("'init'"));
    }

    type MockGlueHandler = std::sync::Arc<dyn Fn(&str, &str) -> (u16, String) + Send + Sync>;

    async fn start_mock_glue_server(
        handler: MockGlueHandler,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use std::sync::Arc;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let mut header_end = None;
                    let mut content_len = 0usize;
                    loop {
                        let n = match socket.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                        if header_end.is_none()
                            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        {
                            header_end = Some(pos + 4);
                            let headers_str = String::from_utf8_lossy(&buf[..pos]);
                            for line in headers_str.lines() {
                                if let Some((k, v)) = line.split_once(':')
                                    && k.trim().eq_ignore_ascii_case("content-length")
                                {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                        if let Some(end) = header_end
                            && buf.len() >= end + content_len
                        {
                            break;
                        }
                    }
                    let end = header_end.unwrap();
                    let headers_str = String::from_utf8_lossy(&buf[..end]);
                    let target = headers_str
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("x-amz-target")
                                .then(|| v.trim().to_string())
                        })
                        .unwrap_or_default();
                    let body = String::from_utf8_lossy(&buf[end..end + content_len]).to_string();
                    let (status, resp_body) = handler(&target, &body);
                    let response = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn glue_delta_replacement_stage_publish_conflict_and_unknown_state() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        use sail_catalog::error::CatalogError;
        use sail_catalog::provider::{
            CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
            StageTableOptions,
        };

        #[derive(Default)]
        struct State {
            table_exists: bool,
            table_provider: String,
            table_location: String,
            version_id: String,
            fail_update_table: bool,
            fail_create_already_exists: bool,
            last_update_body: Option<String>,
            last_create_body: Option<String>,
        }

        let state = Arc::new(Mutex::new(State {
            table_exists: true,
            table_provider: "delta".into(),
            table_location: "s3://bucket/db/t".into(),
            version_id: "ver-1".into(),
            ..Default::default()
        }));
        let state_cb = Arc::clone(&state);
        let (endpoint, server_handle) = start_mock_glue_server(Arc::new(move |target, body| {
            let mut st = state_cb.lock().unwrap();
            match target {
                "AWSGlue.GetDatabase" => (
                    200,
                    r#"{"Database":{"Name":"db","LocationUri":"s3://bucket/db"}}"#.into(),
                ),
                "AWSGlue.GetTable" => {
                    if !st.table_exists {
                        (
                            400,
                            r#"{"__type":"EntityNotFoundException","message":"Table t not found."}"#.into(),
                        )
                    } else {
                        (
                            200,
                            format!(
                                r#"{{"Table":{{"Name":"t","DatabaseName":"db","TableType":"EXTERNAL_TABLE","VersionId":"{}","Parameters":{{"spark.sql.sources.provider":"{}","EXTERNAL":"TRUE"}},"StorageDescriptor":{{"Location":"{}","Columns":[{{"Name":"id","Type":"int"}}]}}}}}}"#,
                                st.version_id, st.table_provider, st.table_location
                            ),
                        )
                    }
                }
                "AWSGlue.UpdateTable" => {
                    st.last_update_body = Some(body.to_string());
                    if st.fail_update_table {
                        (
                            500,
                            r#"{"__type":"InternalServiceException","message":"injected update timeout"}"#.into(),
                        )
                    } else {
                        st.version_id = "ver-2".into();
                        (200, "{}".into())
                    }
                }
                "AWSGlue.CreateTable" => {
                    st.last_create_body = Some(body.to_string());
                    if st.fail_create_already_exists {
                        (
                            400,
                            r#"{"__type":"AlreadyExistsException","message":"Table already exists."}"#.into(),
                        )
                    } else {
                        st.table_exists = true;
                        (200, "{}".into())
                    }
                }
                other => (500, format!(r#"{{"message":"unexpected target {other}"}}"#)),
            }
        }))
        .await;

        let config = GlueCatalogConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            ..Default::default()
        };
        let provider = GlueCatalogProvider::new_with_static_credentials(
            "glue".into(),
            config,
            "test".into(),
            "test".into(),
            None,
        );
        let db = super::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let make_opts = |mode: CreateTableMode, location: &str| CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: Some("id col".into()),
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: Some("replaced".into()),
            constraints: vec![],
            location: Some(location.into()),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![("custom".into(), "yes".into())],
            is_external: true,
            is_write_precondition: false,
        };

        // 1. Reject relocating an existing Delta table.
        let relocate_err = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(
                    CreateTableMode::Replace,
                    "s3://bucket/db/other",
                )),
            )
            .await
            .unwrap_err();
        assert!(matches!(relocate_err, CatalogError::NotSupported(_)));

        // 2. Reject replacing a non-Delta table with Delta.
        state.lock().unwrap().table_provider = "parquet".into();
        let format_err = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(CreateTableMode::Replace, "s3://bucket/db/t")),
            )
            .await
            .unwrap_err();
        assert!(matches!(format_err, CatalogError::NotSupported(_)));
        state.lock().unwrap().table_provider = "delta".into();

        // 3. Stage existing Delta replacement captures version_id.
        let staged = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(CreateTableMode::Replace, "s3://bucket/db/t")),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(staged.replacement.existing);
        assert!(matches!(
            staged.replacement.authority,
            sail_common_datafusion::catalog::ReplacementAuthority::DeltaCatalogMetadataSync {
                expected_version: Some(ref v),
                ..
            } if v == "ver-1"
        ));

        // 4. Concurrent version_id mismatch fails with Conflict BEFORE running publication.
        state.lock().unwrap().version_id = "ver-concurrent".into();
        let pub_called = Arc::new(AtomicBool::new(false));
        let pub_called_clone = Arc::clone(&pub_called);
        let conflict = provider
            .publish_table_replacement(
                staged.replacement.clone(),
                Box::pin(async move {
                    pub_called_clone.store(true, Ordering::SeqCst);
                    Ok(None)
                }),
            )
            .await
            .unwrap_err();
        assert!(matches!(conflict, CatalogError::Conflict(_)));
        assert!(!pub_called.load(Ordering::SeqCst));

        // 5. UpdateTable failure after publication succeeds returns CommitStateUnknown.
        state.lock().unwrap().version_id = "ver-1".into();
        state.lock().unwrap().fail_update_table = true;
        let unknown = provider
            .publish_table_replacement(staged.replacement.clone(), Box::pin(async { Ok(None) }))
            .await
            .unwrap_err();
        assert!(matches!(unknown, CatalogError::CommitStateUnknown(_)));

        // 6. Successful publish applies finalized publication metadata and sends UpdateTable with VersionId and SkipArchive=true.
        state.lock().unwrap().fail_update_table = false;
        let finalized_columns = staged.replacement.columns.clone();
        let finalized_partitions = staged.replacement.partition_by.clone();
        provider
            .publish_table_replacement(
                staged.replacement,
                Box::pin(async move {
                    Ok(Some(
                        sail_common_datafusion::catalog::TableReplacementMetadata {
                            columns: finalized_columns,
                            comment: None,
                            partition_by: finalized_partitions,
                            properties: vec![
                                ("delta.enableInCommitTimestamps".into(), "true".into()),
                                (
                                    "delta.inCommitTimestampEnablementVersion".into(),
                                    "3".into(),
                                ),
                                (
                                    "delta.inCommitTimestampEnablementTimestamp".into(),
                                    "1700000000123".into(),
                                ),
                            ],
                        },
                    ))
                }),
            )
            .await
            .unwrap();
        let update_body = state.lock().unwrap().last_update_body.clone().unwrap();
        assert!(update_body.contains("\"VersionId\":\"ver-1\""));
        assert!(update_body.contains("\"SkipArchive\":true"));
        assert!(update_body.contains("\"delta.inCommitTimestampEnablementVersion\":\"3\""));
        assert!(
            update_body
                .contains("\"delta.inCommitTimestampEnablementTimestamp\":\"1700000000123\"")
        );

        // 7. Missing table: REPLACE fails with NotFound; CREATE OR REPLACE stages and handles AlreadyExists -> Conflict.
        state.lock().unwrap().table_exists = false;
        let not_found = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(CreateTableMode::Replace, "s3://bucket/db/t")),
            )
            .await
            .unwrap_err();
        assert!(matches!(not_found, CatalogError::NotFound(_, _)));

        let staged_missing = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(
                    CreateTableMode::CreateOrReplace,
                    "s3://bucket/db/t",
                )),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(!staged_missing.replacement.existing);
        // A name that appeared during preparation must prevent storage publication.
        state.lock().unwrap().table_exists = true;
        let called = Arc::clone(&pub_called);
        let preflight = provider
            .publish_table_replacement(
                staged_missing.replacement.clone(),
                Box::pin(async move {
                    called.store(true, Ordering::SeqCst);
                    Ok(None)
                }),
            )
            .await
            .unwrap_err();
        assert!(matches!(preflight, CatalogError::Conflict(_)));
        assert!(!pub_called.load(Ordering::SeqCst));
        assert!(state.lock().unwrap().last_create_body.is_none());
        state.lock().unwrap().table_exists = false;
        // Registration without a storage change retains the ordinary CreateTable conflict.
        state.lock().unwrap().fail_create_already_exists = true;
        let create_conflict = provider
            .publish_table_replacement(staged_missing.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap_err();
        assert!(matches!(create_conflict, CatalogError::Conflict(_)));

        server_handle.abort();
    }

    #[tokio::test]
    async fn glue_delta_replacement_uses_serde_path_and_preserves_table_type() {
        use std::sync::{Arc, Mutex};

        use sail_catalog::error::CatalogError;
        use sail_catalog::provider::{
            CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
            StageTableOptions,
        };

        #[derive(Default)]
        struct State {
            table_type: String,
            sd_location: Option<String>,
            serde_path: Option<String>,
            version_id: String,
            last_update_body: Option<String>,
        }

        let state = Arc::new(Mutex::new(State {
            table_type: "EXTERNAL_TABLE".into(),
            sd_location: Some("s3://bucket/db/t-__PLACEHOLDER__".into()),
            serde_path: Some("s3://bucket/real-path".into()),
            version_id: "ver-1".into(),
            last_update_body: None,
        }));
        let state_cb = Arc::clone(&state);
        let (endpoint, server_handle) = start_mock_glue_server(Arc::new(move |target, body| {
            let mut st = state_cb.lock().unwrap();
            match target {
                "AWSGlue.GetDatabase" => (
                    200,
                    r#"{"Database":{"Name":"db","LocationUri":"s3://bucket/db"}}"#.into(),
                ),
                "AWSGlue.GetTable" => {
                    let loc_field = st
                        .sd_location
                        .as_deref()
                        .map(|loc| format!(r#""Location":"{loc}","#))
                        .unwrap_or_default();
                    let serde_field = st
                        .serde_path
                        .as_deref()
                        .map(|path| format!(r#""SerdeInfo":{{"Parameters":{{"path":"{path}"}}}},"#))
                        .unwrap_or_default();
                    (
                        200,
                        format!(
                            r#"{{"Table":{{"Name":"t","DatabaseName":"db","TableType":"{}","VersionId":"{}","Parameters":{{"spark.sql.sources.provider":"delta"}},"StorageDescriptor":{{{loc_field}{serde_field}"Columns":[{{"Name":"id","Type":"int"}}]}}}}}}"#,
                            st.table_type, st.version_id
                        ),
                    )
                }
                "AWSGlue.UpdateTable" => {
                    st.last_update_body = Some(body.to_string());
                    st.version_id = format!("{}-next", st.version_id);
                    (200, "{}".into())
                }
                other => (500, format!(r#"{{"message":"unexpected target {other}"}}"#)),
            }
        }))
        .await;

        let config = GlueCatalogConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            ..Default::default()
        };
        let provider = GlueCatalogProvider::new_with_static_credentials(
            "glue".into(),
            config,
            "test".into(),
            "test".into(),
            None,
        );
        let db = super::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let make_opts = |location: Option<&str>, is_external: bool| CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            constraints: vec![],
            location: location.map(ToString::to_string),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Replace,
            properties: vec![],
            is_external,
            is_write_precondition: false,
        };

        // 1. Placeholder StorageDescriptor.Location + SerDeInfo.Parameters["path"]:
        //    staging resolves real path, preserves EXTERNAL_TABLE even when is_external=false.
        let staged = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(Some("s3://bucket/real-path"), false)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged.replacement.location, "s3://bucket/real-path");
        assert!(staged.replacement.is_external);
        provider
            .publish_table_replacement(staged.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap();
        let update_body = state.lock().unwrap().last_update_body.clone().unwrap();
        assert!(update_body.contains(r#""TableType":"EXTERNAL_TABLE""#));
        assert!(update_body.contains(r#""Location":"s3://bucket/real-path""#));

        // Relocating away from SerDeInfo.Parameters["path"] still fails with NotSupported.
        let relocate_err = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(Some("s3://bucket/other-path"), true)),
            )
            .await
            .unwrap_err();
        assert!(matches!(relocate_err, CatalogError::NotSupported(_)));

        // 2. Absent StorageDescriptor.Location + SerDeInfo.Parameters["path"] on MANAGED_TABLE:
        //    repeating the same LOCATION (is_external=true) preserves MANAGED_TABLE.
        {
            let mut st = state.lock().unwrap();
            st.table_type = "MANAGED_TABLE".into();
            st.sd_location = None;
            st.serde_path = Some("s3://bucket/real-path".into());
            st.last_update_body = None;
        }
        let staged_managed = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(Some("s3a://bucket/real-path/"), true)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged_managed.replacement.location, "s3://bucket/real-path");
        assert!(!staged_managed.replacement.is_external);
        provider
            .publish_table_replacement(staged_managed.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap();
        let update_body = state.lock().unwrap().last_update_body.clone().unwrap();
        assert!(update_body.contains(r#""TableType":"MANAGED_TABLE""#));
        assert!(update_body.contains(r#""Location":"s3://bucket/real-path""#));

        server_handle.abort();
    }

    #[tokio::test]
    async fn glue_delta_replacement_preserves_literal_percent_hash_question_locations() {
        use std::sync::{Arc, Mutex};

        use sail_catalog::error::CatalogError;
        use sail_catalog::provider::{
            CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
            StageTableOptions,
        };

        let raw_path = "s3://bucket/literal%20root/a#1?x=2/t";
        let escaped_url = sail_catalog::hive_format::file_source_location(raw_path.to_string());
        assert_eq!(escaped_url, "s3://bucket/literal%2520root/a%231%3Fx=2/t");

        #[derive(Default)]
        struct State {
            table_exists: bool,
            version_id: String,
            last_update_body: Option<String>,
            last_create_body: Option<String>,
        }

        let state = Arc::new(Mutex::new(State {
            table_exists: true,
            version_id: "ver-1".into(),
            last_update_body: None,
            last_create_body: None,
        }));
        let state_cb = Arc::clone(&state);
        let raw_path_owned = raw_path.to_string();
        let (endpoint, server_handle) = start_mock_glue_server(Arc::new(move |target, body| {
            let mut st = state_cb.lock().unwrap();
            match target {
                "AWSGlue.GetDatabase" => (
                    200,
                    r#"{"Database":{"Name":"db","LocationUri":"s3://bucket/db"}}"#.into(),
                ),
                "AWSGlue.GetTable" if !st.table_exists => (
                    400,
                    r#"{"__type":"EntityNotFoundException","message":"Table t not found."}"#.into(),
                ),
                "AWSGlue.GetTable" => (
                    200,
                    format!(
                        r#"{{"Table":{{"Name":"t","DatabaseName":"db","TableType":"EXTERNAL_TABLE","VersionId":"{}","Parameters":{{"spark.sql.sources.provider":"delta"}},"StorageDescriptor":{{"Location":"{}","SerdeInfo":{{"Parameters":{{"path":"{}"}}}},"Columns":[{{"Name":"id","Type":"int"}}]}}}}}}"#,
                        st.version_id, raw_path_owned, raw_path_owned
                    ),
                ),
                "AWSGlue.UpdateTable" => {
                    st.last_update_body = Some(body.to_string());
                    st.version_id = format!("{}-next", st.version_id);
                    (200, "{}".into())
                }
                "AWSGlue.CreateTable" => {
                    st.last_create_body = Some(body.to_string());
                    st.table_exists = true;
                    (200, "{}".into())
                }
                other => (500, format!(r#"{{"message":"unexpected target {other}"}}"#)),
            }
        }))
        .await;

        let config = GlueCatalogConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            ..Default::default()
        };
        let provider = GlueCatalogProvider::new_with_static_credentials(
            "glue".into(),
            config,
            "test".into(),
            "test".into(),
            None,
        );
        let db = super::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let make_opts = |location: Option<&str>| CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            constraints: vec![],
            location: location.map(ToString::to_string),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Replace,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };

        // 1. Omitted LOCATION: command.rs/write.rs pass `file_source_location` from TableStatus.
        let staged_omitted = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(Some(&escaped_url))),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged_omitted.replacement.location, escaped_url);
        provider
            .publish_table_replacement(staged_omitted.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap();
        let update_body = state.lock().unwrap().last_update_body.clone().unwrap();
        assert!(
            update_body.contains(&format!(r#""Location":"{raw_path}""#)),
            "expected raw Location in UpdateTable body, got: {update_body}"
        );
        assert!(
            update_body.contains(&format!(r#""path":"{raw_path}""#)),
            "expected raw SerdeInfo path in UpdateTable body, got: {update_body}"
        );

        // 2. Explicit LOCATION matching raw Glue path (literal `%20`, `#`, `?`).
        state.lock().unwrap().last_update_body = None;
        let staged_explicit = provider
            .stage_table_replacement(&db, "t", StageTableOptions::from(make_opts(Some(raw_path))))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(staged_explicit.replacement.location, escaped_url);
        provider
            .publish_table_replacement(staged_explicit.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap();
        let update_body = state.lock().unwrap().last_update_body.clone().unwrap();
        assert!(
            update_body.contains(&format!(r#""Location":"{raw_path}""#)),
            "expected raw Location in UpdateTable body, got: {update_body}"
        );
        assert!(
            update_body.contains(&format!(r#""path":"{raw_path}""#)),
            "expected raw SerdeInfo path in UpdateTable body, got: {update_body}"
        );

        // 3. Relocating to a decoded-space path (not matching literal `%20`) is still rejected.
        let relocate_err = provider
            .stage_table_replacement(
                &db,
                "t",
                StageTableOptions::from(make_opts(Some("s3://bucket/literal root/a#1?x=2/t"))),
            )
            .await
            .unwrap_err();
        assert!(matches!(relocate_err, CatalogError::NotSupported(_)));

        // 4. Missing table CREATE OR REPLACE escapes raw LOCATION to canonical file-source URL
        //    for both replacement and execution context, and writes raw Hadoop path to Glue.
        state.lock().unwrap().table_exists = false;
        let mut missing_opts = make_opts(Some(raw_path));
        missing_opts.mode = CreateTableMode::CreateOrReplace;
        missing_opts.is_external = true;
        let staged_missing = provider
            .stage_table_replacement(&db, "t", StageTableOptions::from(missing_opts))
            .await
            .unwrap()
            .unwrap();
        assert!(!staged_missing.replacement.existing);
        assert_eq!(staged_missing.replacement.location, escaped_url);
        assert_eq!(
            staged_missing
                .replacement
                .authority
                .execution()
                .and_then(|exec| exec.table_identity.table_uri.as_deref()),
            Some(escaped_url.as_str())
        );
        provider
            .publish_table_replacement(staged_missing.replacement, Box::pin(async { Ok(None) }))
            .await
            .unwrap();
        let create_body = state.lock().unwrap().last_create_body.clone().unwrap();
        assert!(
            create_body.contains(&format!(r#""Location":"{raw_path}""#)),
            "expected raw Location in CreateTable body, got: {create_body}"
        );
        assert!(
            create_body.contains(&format!(r#""path":"{raw_path}""#)),
            "expected raw SerdeInfo path in CreateTable body, got: {create_body}"
        );

        server_handle.abort();
    }

    #[tokio::test]
    async fn glue_delta_replacement_finalization_outlives_caller_cancellation() {
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use sail_catalog::provider::{
            CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
            StageTableOptions,
        };
        use tokio::sync::Barrier;

        let update_done = Arc::new(tokio::sync::Notify::new());
        let update_done_cb = Arc::clone(&update_done);
        let updated = Arc::new(Mutex::new(false));
        let updated_cb = Arc::clone(&updated);
        let (endpoint, server_handle) = start_mock_glue_server(Arc::new(move |target, _body| {
            match target {
                "AWSGlue.GetDatabase" => (
                    200,
                    r#"{"Database":{"Name":"db","LocationUri":"s3://bucket/db"}}"#.into(),
                ),
                "AWSGlue.GetTable" => (
                    200,
                    r#"{"Table":{"Name":"t","DatabaseName":"db","TableType":"EXTERNAL_TABLE","VersionId":"ver-1","Parameters":{"spark.sql.sources.provider":"delta"},"StorageDescriptor":{"Location":"s3://bucket/db/t","Columns":[{"Name":"id","Type":"int"}]}}}"#.into(),
                ),
                "AWSGlue.UpdateTable" => {
                    *updated_cb.lock().unwrap() = true;
                    update_done_cb.notify_one();
                    (200, "{}".into())
                }
                other => (500, format!(r#"{{"message":"unexpected target {other}"}}"#)),
            }
        }))
        .await;

        let config = GlueCatalogConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            ..Default::default()
        };
        let provider = Arc::new(GlueCatalogProvider::new_with_static_credentials(
            "glue".into(),
            config,
            "test".into(),
            "test".into(),
            None,
        ));
        let db = super::Namespace::try_from(vec!["db".to_string()]).unwrap();
        let opts = CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                metadata: Default::default(),
                name: "id".into(),
                data_type: arrow::datatypes::DataType::Int64,
                nullable: false,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
            }],
            comment: None,
            constraints: vec![],
            location: Some("s3://bucket/db/t".into()),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Replace,
            properties: vec![],
            is_external: true,
            is_write_precondition: false,
        };
        let staged = provider
            .stage_table_replacement(&db, "t", StageTableOptions::from(opts))
            .await
            .unwrap()
            .unwrap();

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let caller = {
            let provider = Arc::clone(&provider);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                provider
                    .publish_table_replacement(
                        staged.replacement,
                        Box::pin(async move {
                            entered.wait().await;
                            release.wait().await;
                            Ok(None)
                        }),
                    )
                    .await
            })
        };
        entered.wait().await;
        caller.abort();
        let join_err = caller.await.unwrap_err();
        assert!(join_err.is_cancelled());

        // Detached finalization task must still complete UpdateTable after publication finishes.
        let notified = update_done.notified();
        release.wait().await;
        tokio::time::timeout(Duration::from_secs(5), notified)
            .await
            .unwrap();
        assert!(*updated.lock().unwrap());
        server_handle.abort();
    }
}
