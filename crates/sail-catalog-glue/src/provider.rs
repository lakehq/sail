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
    CreateFilePartitionOptions, CreateTableMetadataRequirement, CreateTableOptions,
    CreateViewColumnOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions,
    DropViewOptions, LakeSourceCreateMetadataMode, Namespace, PartitionFileFormat,
    StageTableOptions,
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

pub(crate) fn normalize_location_for_comparison(location: &str) -> String {
    let trimmed = location.trim().trim_end_matches('/');
    if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "file://") {
        if let Some(after_host) = strip_ascii_prefix_ignore_case(rest, "localhost/") {
            format!("file:///{}", after_host.trim_end_matches('/'))
        } else {
            format!("file://{}", rest.trim_end_matches('/'))
        }
    } else if let Some(path) = strip_ascii_prefix_ignore_case(trimmed, "file:/") {
        format!(
            "file:///{}",
            path.trim_start_matches('/').trim_end_matches('/')
        )
    } else if trimmed.starts_with('/') {
        format!("file://{trimmed}")
    } else if let Some((scheme, rest)) = trimmed.split_once("://") {
        let canonical_scheme = match scheme.to_ascii_lowercase().as_str() {
            "s3" | "s3a" | "s3n" => "s3".to_string(),
            "gs" | "gcs" => "gs".to_string(),
            "abfs" | "abfss" => "abfss".to_string(),
            other => other.to_string(),
        };
        if let Some((authority, path)) = rest.split_once('/') {
            format!(
                "{canonical_scheme}://{}/{}",
                authority.to_ascii_lowercase(),
                path.trim_end_matches('/')
            )
        } else {
            format!("{canonical_scheme}://{}", rest.to_ascii_lowercase())
        }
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

    pub(super) async fn fetch_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Table> {
        let database_name = Self::database_name(database)?;
        let client = self.get_client().await?;
        fetch_glue_table(client, self.catalog_id(), &database_name, table).await
    }

    async fn resolved_table_status(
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
        if !options.format.eq_ignore_ascii_case("iceberg")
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
            initial_credentials,
        )))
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
                    let spark_table =
                        if lazy_simple_placeholder(partition.storage_descriptor()).is_some() {
                            let glue_table = self.fetch_table(database, table).await?;
                            spark_table_format(&glue_table)
                        } else {
                            None
                        };
                    let registered = registered_file_partition(partition, spark_table.as_ref());
                    Ok(Some(vec![registered]))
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
            .database_name(database_name)
            .table_name(table)
            .exclude_column_schema(true)
            .into_paginator()
            .send();
        let mut partitions = Vec::new();
        let mut cached_spark_table = None;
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
                    let spark_table =
                        if lazy_simple_placeholder(partition.storage_descriptor()).is_some() {
                            if cached_spark_table.is_none() {
                                let glue_table = self.fetch_table(database, table).await?;
                                cached_spark_table = Some(spark_table_format(&glue_table));
                            }
                            cached_spark_table.as_ref().and_then(Option::as_ref)
                        } else {
                            None
                        };
                    let registered = registered_file_partition(partition, spark_table);
                    partitions.push(registered);
                }
            }
        }
        Ok(Some(partitions))
    }

    async fn create_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<CreateFilePartitionOptions>,
        if_not_exists: bool,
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
            // TODO: Carry the planned table format and partition keys into partition registration
            // and reject descriptor changes before registering partitions against a replaced table.
            let glue_table =
                fetch_glue_table(&client, catalog_id.clone(), &database_name, &table_name).await?;
            let spark_table = spark_table_format(&glue_table);
            let expected_table_format = canonical_file_format(&table_format(&glue_table));
            let csv_option_overrides = if expected_table_format == "csv" {
                csv_table_option_overrides(glue_table.parameters())
            } else {
                vec![]
            };
            let table_csv_options = if expected_table_format == "csv" {
                let mut opts = csv_read_options(
                    glue_table.storage_descriptor(),
                    glue_table.parameters(),
                    true,
                );
                for (key, value) in &csv_option_overrides {
                    upsert_option(&mut opts, key.clone(), value.clone());
                }
                opts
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
}
