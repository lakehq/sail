// SPDX-License-Identifier: Apache-2.0

pub mod cache;
pub(crate) mod files;
pub mod metadata_loader;

use std::sync::Arc;

pub use cache::IcebergMetadataCache;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
pub use metadata_loader::find_latest_metadata_file;
use url::Url;

use crate::datasource::scan::IcebergScan;
use crate::io::{StoreContext, allow_http_store_redirect, is_onelake_location};
use crate::operations::Transaction;
use crate::options::r#gen::IcebergReadOptions;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::{PartitionSpec, Schema, Snapshot, TableMetadata};
use crate::table::cache::{CacheLookup, IcebergCacheContext};

/// High-level representation of an Iceberg table backed by ObjectStore + metadata.
pub struct Table {
    table_url: Url,
    store_ctx: StoreContext,
    metadata_location: String,
    metadata: TableMetadata,
}

impl Table {
    /// Load table metadata and IO context using the provided execution session.
    pub async fn load(ctx: &dyn Session, table_url: Url) -> Result<Self> {
        Self::load_with_session(ctx, table_url, None).await
    }

    /// Load table metadata from an explicit metadata location using session-scoped caches.
    pub async fn load_with_session(
        ctx: &dyn Session,
        table_url: Url,
        metadata_location: Option<String>,
    ) -> Result<Self> {
        Self::load_with_session_for_table(ctx, table_url, metadata_location, None).await
    }

    pub(crate) async fn load_with_session_for_table(
        ctx: &dyn Session,
        table_url: Url,
        metadata_location: Option<String>,
        catalog_table: Option<(&str, &[String])>,
    ) -> Result<Self> {
        let cache_ctx = IcebergCacheContext::from_session(ctx, &table_url)
            .map(|cache_ctx| cache_ctx.with_catalog_table(catalog_table));
        Self::load_internal(
            ctx.runtime_env().as_ref(),
            table_url,
            metadata_location,
            cache_ctx,
        )
        .await
    }

    /// Load table metadata from an explicit metadata location using task-scoped caches.
    pub async fn load_with_task_context(
        ctx: &TaskContext,
        table_url: Url,
        metadata_location: Option<String>,
    ) -> Result<Self> {
        Self::load_with_task_context_for_table(ctx, table_url, metadata_location, None).await
    }

    pub(crate) async fn load_with_task_context_for_table(
        ctx: &TaskContext,
        table_url: Url,
        metadata_location: Option<String>,
        catalog_table: Option<(&str, &[String])>,
    ) -> Result<Self> {
        let cache_ctx = IcebergCacheContext::from_task_context(ctx, &table_url)
            .map(|cache_ctx| cache_ctx.with_catalog_table(catalog_table));
        Self::load_internal(
            ctx.runtime_env().as_ref(),
            table_url,
            metadata_location,
            cache_ctx,
        )
        .await
    }

    /// Load table metadata from an explicit metadata location when one is provided.
    pub async fn load_with_metadata_location(
        runtime: &datafusion::execution::runtime_env::RuntimeEnv,
        table_url: Url,
        metadata_location: Option<String>,
    ) -> Result<Self> {
        Self::load_internal(runtime, table_url, metadata_location, None).await
    }

    async fn load_internal(
        runtime: &datafusion::execution::runtime_env::RuntimeEnv,
        table_url: Url,
        metadata_location: Option<String>,
        cache_ctx: Option<Arc<IcebergCacheContext>>,
    ) -> Result<Self> {
        log::trace!(
            "Loading Iceberg table: table_url={}, metadata_location={:?}",
            table_url,
            metadata_location,
        );
        let object_store = runtime
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let store_ctx = StoreContext::new(object_store.clone(), &table_url)?
            .with_registry(Arc::clone(&runtime.object_store_registry))
            .with_cache(cache_ctx.clone());
        let (metadata_file, metadata_location, fingerprint, listing_cache_valid) =
            match metadata_location {
                Some(location) => {
                    let metadata_file =
                        metadata_loader::metadata_location_to_object_path_string(&location)?;
                    let metadata_location = if crate::utils::parse_absolute_url(&location).is_some()
                    {
                        location
                    } else {
                        metadata_loader::table_metadata_location(&table_url, &metadata_file)?
                    };
                    (metadata_file, metadata_location, None, true)
                }
                None => {
                    let metadata_prefix =
                        crate::utils::url_to_object_path(&table_url)?.join("metadata");
                    let pre_list_policy = cache_ctx
                        .as_ref()
                        .map(|ctx| ctx.sample_listing_policy(&metadata_prefix));
                    let latest = metadata_loader::find_latest_metadata_file_with_fingerprint(
                        &object_store,
                        &table_url,
                    )
                    .await?;
                    let listing_cache_valid = match (cache_ctx.as_ref(), pre_list_policy) {
                        (Some(ctx), Some((pre_list_version, pre_list_policy))) => ctx
                            .validate_listing_policy(
                                &metadata_prefix,
                                pre_list_version,
                                &pre_list_policy,
                            ),
                        _ => true,
                    };
                    let metadata_location =
                        metadata_loader::table_metadata_location(&table_url, &latest.path)?;
                    (
                        latest.path,
                        metadata_location,
                        Some(latest.fingerprint),
                        listing_cache_valid,
                    )
                }
            };
        log::trace!("Found Iceberg metadata file at {}", metadata_location);

        let metadata_cache_ctx = if listing_cache_valid {
            cache_ctx.as_ref().and_then(|ctx| {
                match crate::utils::parse_absolute_url(&metadata_location) {
                    Some(url) => ctx.for_store_url(&url),
                    None => Some(Arc::clone(ctx)),
                }
            })
        } else {
            None
        };
        let metadata_object_path = object_store::path::Path::parse(&metadata_file)?;

        let metadata = match metadata_cache_ctx {
            Some(ref meta_cache) => match meta_cache.lookup_table_metadata(
                &metadata_location,
                &metadata_object_path,
                fingerprint.clone(),
            ) {
                CacheLookup::Hit(cached) => Arc::unwrap_or_clone(cached),
                CacheLookup::Miss(guard) => {
                    let (metadata_data, get_meta) =
                        metadata_loader::load_registered_metadata_with_meta(
                            runtime,
                            &object_store,
                            Some(&metadata_location),
                            &metadata_file,
                        )
                        .await?;
                    let parsed =
                        Arc::new(TableMetadata::from_json(&metadata_data).map_err(|e| {
                            log::trace!("Failed to parse table metadata: {:?}", e);
                            DataFusionError::External(Box::new(e))
                        })?);
                    let fingerprint_matches = fingerprint
                        .as_ref()
                        .is_none_or(|listed| listed.matches_get_meta(&get_meta));
                    if fingerprint_matches {
                        meta_cache.store_table_metadata(guard, Arc::clone(&parsed));
                    }
                    Arc::unwrap_or_clone(parsed)
                }
            },
            None => {
                let metadata_data = metadata_loader::load_registered_metadata(
                    runtime,
                    &object_store,
                    Some(&metadata_location),
                    &metadata_file,
                )
                .await?;
                TableMetadata::from_json(&metadata_data).map_err(|e| {
                    log::trace!("Failed to parse table metadata: {:?}", e);
                    DataFusionError::External(Box::new(e))
                })?
            }
        };

        let (table_url, store_ctx) = match metadata_root_override(&table_url, &metadata.location) {
            Some(metadata_url) => {
                log::debug!(
                    "Using Iceberg metadata root {} for catalog location {}",
                    metadata_url,
                    table_url,
                );
                let store = runtime
                    .object_store_registry
                    .get_store(&metadata_url)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let rebound_cache = cache_ctx
                    .as_ref()
                    .and_then(|ctx| ctx.for_store_url(&metadata_url));
                let store_ctx = StoreContext::new(store, &metadata_url)?
                    .with_registry(Arc::clone(&runtime.object_store_registry))
                    .with_cache(rebound_cache);
                (metadata_url, store_ctx)
            }
            None => (table_url, store_ctx),
        };

        Ok(Self {
            table_url,
            store_ctx,
            metadata_location,
            metadata,
        })
    }

    /// Return the canonical table URL.
    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    /// Access the object-store context for this table.
    pub fn store_context(&self) -> &StoreContext {
        &self.store_ctx
    }

    /// Access the loaded table metadata.
    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    /// Return the metadata file used to load this table.
    pub fn metadata_location(&self) -> &str {
        &self.metadata_location
    }

    /// Prepare scan components (schema, snapshot, partition specs) for the given options.
    pub fn scan_state(
        &self,
        options: &IcebergReadOptions,
    ) -> Result<(Schema, Snapshot, Vec<PartitionSpec>)> {
        let (schema, snapshot) = self.select_snapshot(options)?;
        Ok((schema, snapshot, self.metadata.partition_specs.clone()))
    }

    /// Resolve an explicit snapshot ID for metadata table time travel, or `None` for the current
    /// table snapshot.
    pub(crate) fn resolve_metadata_snapshot_id(
        &self,
        options: &IcebergReadOptions,
    ) -> Result<Option<i64>> {
        if !options.has_snapshot_selector() {
            return Ok(None);
        }
        let (_, snapshot) = self.select_snapshot(options)?;
        Ok(Some(snapshot.snapshot_id()))
    }

    /// Build an Iceberg table scan that reflects the requested snapshot options.
    pub fn new_scan(&self, options: &IcebergReadOptions) -> Result<IcebergScan> {
        if options.start_snapshot_id.is_none()
            && self.metadata.current_snapshot().is_none()
            && !options.has_snapshot_selector()
        {
            let schema = self.metadata.current_schema().cloned().ok_or_else(|| {
                DataFusionError::Plan("No current schema found in table metadata".to_string())
            })?;
            let mut read_scan = IcebergScan::new_empty(
                self.table_url.to_string(),
                schema,
                self.metadata.partition_specs.clone(),
                self.metadata.default_spec_id,
            )?;
            read_scan.set_table_metadata(&self.metadata)?;
            return Ok(read_scan
                .with_metadata_as_data_read(options.metadata_as_data_read)
                .with_identifier_fields_rely(options.identifier_fields_rely));
        }
        let (schema, snapshot, partition_specs) = self.scan_state(options)?;
        let mut read_scan = IcebergScan::new(
            self.table_url.to_string(),
            schema,
            snapshot,
            partition_specs,
            self.metadata.default_spec_id,
        )?;
        read_scan.set_table_metadata(&self.metadata)?;
        if let Some(start) = options.start_snapshot_id {
            // The lazy manifest reader can only scan one snapshot, and incremental appends
            // can return multiple rows for the same identifier across snapshots.
            return read_scan.with_incremental_appends(start, &self.metadata);
        }
        Ok(read_scan
            .with_metadata_as_data_read(options.metadata_as_data_read)
            .with_identifier_fields_rely(options.identifier_fields_rely))
    }

    /// Create a Transaction anchored at the current snapshot, if one exists.
    pub fn new_transaction(&self) -> Option<Transaction> {
        self.metadata.current_snapshot().cloned().map(|snapshot| {
            Transaction::new(
                self.table_url.to_string(),
                snapshot,
                self.metadata.last_sequence_number,
            )
        })
    }

    fn incremental_end_snapshot(
        &self,
        options: &IcebergReadOptions,
        snapshot_id: Option<i64>,
    ) -> Result<&Snapshot> {
        let by_id = |id| {
            self.metadata
                .snapshots
                .iter()
                .find(|s| s.snapshot_id() == id)
        };
        // Spark resolves a branch selector before planning the scan. It only checks that
        // the named snapshot exists here, even if the reference is a tag.
        if let Some(branch) = options.branch.as_deref()
            && branch != MAIN_BRANCH
            && self
                .metadata
                .refs
                .get(branch)
                .and_then(|r| by_id(r.snapshot_id))
                .is_none()
        {
            return plan_err!("Cannot use branch (does not exist): {branch}");
        }
        if let Some(version) = &options.version_as_of {
            let time_travel = if let Some(id) = snapshot_id {
                if by_id(id).is_none() {
                    return plan_err!("Cannot find snapshot with ID {id}");
                }
                true
            } else if version == MAIN_BRANCH && self.metadata.current_snapshot().is_some() {
                // Older metadata can represent main with just current-snapshot-id.
                false
            } else {
                let reference = self.metadata.refs.get(version).ok_or_else(|| {
                    plan_datafusion_err!(
                        "Cannot find matching snapshot ID or reference name for version {version}"
                    )
                })?;
                !reference.is_branch()
            };
            if time_travel {
                return plan_err!("Cannot use time travel in incremental scan");
            }
        }

        // Only the explicit end ID changes the default endpoint, even for a branch read.
        match options.end_snapshot_id {
            Some(id) => {
                by_id(id).ok_or_else(|| plan_datafusion_err!("Cannot find the end snapshot: {id}"))
            }
            None => self.metadata.current_snapshot().ok_or_else(|| {
                plan_datafusion_err!("End snapshot is not set and table has no current snapshot")
            }),
        }
    }

    fn select_snapshot(&self, options: &IcebergReadOptions) -> Result<(Schema, Snapshot)> {
        let snapshot_id = options.snapshot_id.or_else(|| {
            options
                .version_as_of
                .as_deref()
                .and_then(|version| version.parse::<i64>().ok())
        });
        let (chosen_snapshot, use_snapshot_schema) = if options.start_snapshot_id.is_some() {
            (
                self.incremental_end_snapshot(options, snapshot_id)?.clone(),
                false,
            )
        } else if let Some(id) = snapshot_id {
            (
                self.metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id() == id)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!("Snapshot with id {} not found", id))
                    })?,
                true,
            )
        } else if let Some(ref_name) = options
            .branch
            .as_deref()
            .or(options.tag.as_deref())
            .or(options.use_ref.as_deref())
            .or(options.version_as_of.as_deref())
        {
            if options.tag.is_some() && ref_name == MAIN_BRANCH {
                return Err(DataFusionError::Plan(format!(
                    "Iceberg ref {ref_name} is not a tag"
                )));
            }
            let (sid, use_snapshot_schema) = if ref_name == MAIN_BRANCH {
                (
                    self.metadata.current_snapshot_id.ok_or_else(|| {
                        DataFusionError::Plan(
                            "Iceberg table metadata is missing current snapshot id".to_string(),
                        )
                    })?,
                    false,
                )
            } else {
                let reference = self.metadata.refs.get(ref_name).ok_or_else(|| {
                    DataFusionError::Plan(format!("Unknown Iceberg ref: {}", ref_name))
                })?;
                if options.branch.is_some() && !reference.is_branch() {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg ref {ref_name} is not a branch"
                    )));
                }
                if options.tag.is_some() && reference.is_branch() {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg ref {ref_name} is not a tag"
                    )));
                }
                (reference.snapshot_id, !reference.is_branch())
            };
            (
                self.metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id() == sid)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Snapshot for ref {} (id={}) not found",
                            ref_name, sid
                        ))
                    })?,
                use_snapshot_schema,
            )
        } else if let Some(ts_ms) = options.timestamp_as_of {
            (find_snapshot_by_ts(&self.metadata, ts_ms)?.clone(), true)
        } else {
            (
                self.metadata.current_snapshot().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current snapshot found in table metadata".to_string())
                })?,
                false,
            )
        };

        let schema = if use_snapshot_schema {
            if let Some(schema_id) = chosen_snapshot.schema_id() {
                self.metadata
                    .schemas
                    .iter()
                    .find(|s| s.schema_id() == schema_id)
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Schema with id {} not found for chosen snapshot",
                            schema_id
                        ))
                    })?
            } else {
                self.metadata.current_schema().cloned().ok_or_else(|| {
                    DataFusionError::Plan("No current schema found in table metadata".to_string())
                })?
            }
        } else {
            self.metadata.current_schema().cloned().ok_or_else(|| {
                DataFusionError::Plan("No current schema found in table metadata".to_string())
            })?
        };

        Ok((schema, chosen_snapshot))
    }
}

fn find_snapshot_by_ts(meta: &TableMetadata, ts_ms: i64) -> Result<&Snapshot> {
    // A snapshot may have been created on a different branch before publication on main.
    let entry = meta
        .snapshot_log
        .iter()
        .rfind(|entry| entry.timestamp_ms <= ts_ms)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "No Iceberg snapshot exists at or before timestamp {ts_ms} in the snapshot-log"
            ))
        })?;
    meta.snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id() == entry.snapshot_id)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Snapshot with id {} referenced by the snapshot-log was not found",
                entry.snapshot_id
            ))
        })
}

/// OneLake can replace friendly names with IDs in the authority or path.
/// Other stores retain the catalog root for path-only and cross-scheme changes.
pub(crate) fn metadata_root_override(table_url: &Url, metadata_location: &str) -> Option<Url> {
    let metadata_url = sail_data_source::parse_absolute_directory_url(metadata_location)?;
    if !allow_http_store_redirect(table_url, &metadata_url) {
        return None;
    }
    let onelake = is_onelake_location(table_url) && is_onelake_location(&metadata_url);
    if metadata_url.authority() != table_url.authority() {
        return (onelake || metadata_url.scheme() == table_url.scheme()).then_some(metadata_url);
    }
    if !onelake {
        return None;
    }
    let catalog_path = crate::utils::url_to_object_path(table_url).ok()?;
    let metadata_path = crate::utils::url_to_object_path(&metadata_url).ok()?;
    (catalog_path != metadata_path).then_some(metadata_url)
}

#[cfg(test)]
mod tests {
    use datafusion::common::{DataFusionError, Result};
    use url::Url;

    use super::metadata_root_override;

    fn url(raw: &str) -> Result<Url> {
        Url::parse(raw).map_err(|e| DataFusionError::External(Box::new(e)))
    }

    #[test]
    fn metadata_location_on_another_authority_becomes_the_table_root() -> Result<()> {
        let location = "abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/raw/t";
        for catalog in [
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/raw/t/",
            "https://onelake.dfs.fabric.microsoft.com/workspace/item.Lakehouse/Tables/raw/t/",
        ] {
            assert_eq!(
                metadata_root_override(&url(catalog)?, location),
                Some(url(
                    "abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/raw/t/"
                )?)
            );
        }
        Ok(())
    }

    #[test]
    fn onelake_metadata_root_can_change_within_the_same_authority() -> Result<()> {
        for (catalog, location) in [
            (
                "https://onelake.dfs.fabric.microsoft.com/workspace/item.Lakehouse/Tables/raw/t/",
                "https://onelake.dfs.fabric.microsoft.com/8f0c/3a1d/Tables/raw/t",
            ),
            (
                "https://onelake.dfs.fabric.microsoft.com/8f0c/item.Lakehouse/Tables/raw/t/",
                "https://onelake.dfs.fabric.microsoft.com/8f0c/3a1d/Tables/raw/t",
            ),
            (
                "abfss://8f0c@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/raw/t/",
                "abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/raw/t",
            ),
        ] {
            assert_eq!(
                metadata_root_override(&url(catalog)?, location),
                Some(url(&format!("{location}/"))?)
            );
        }
        Ok(())
    }

    #[test]
    fn equivalent_onelake_paths_keep_the_catalog_root() -> Result<()> {
        let catalog = url("https://onelake.dfs.fabric.microsoft.com/%77orkspace/item/Tables/t")?;
        let location = "https://onelake.dfs.fabric.microsoft.com/workspace/item/Tables/t/";
        assert_eq!(metadata_root_override(&catalog, location), None);
        Ok(())
    }

    #[test]
    fn cross_scheme_metadata_root_requires_two_onelake_locations() -> Result<()> {
        let https =
            "https://onelake.dfs.fabric.microsoft.com/workspace/item.Lakehouse/Tables/raw/t/";
        let abfss = "abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/raw/t";
        for (catalog, location) in [
            (https, "abfss://container@account.dfs.core.windows.net/t"),
            ("https://example.com/t/", abfss),
            (https, "s3://onelake.blob.fabric.microsoft.com/t"),
        ] {
            assert_eq!(metadata_root_override(&url(catalog)?, location), None);
        }
        Ok(())
    }

    #[test]
    fn metadata_location_on_the_same_authority_keeps_the_table_url() -> Result<()> {
        let table_url = url("s3://bucket/warehouse/db/t/")?;
        for location in ["s3://bucket/old/db/t", "s3://bucket/warehouse/db/t"] {
            assert_eq!(metadata_root_override(&table_url, location), None);
        }
        Ok(())
    }

    #[test]
    fn metadata_location_with_another_scheme_keeps_the_table_url() -> Result<()> {
        let table_url = url("s3://bucket/db/t/")?;
        for location in ["s3a://other/db/t", "db/t"] {
            assert_eq!(metadata_root_override(&table_url, location), None);
        }
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn load_with_session_caches_remote_metadata_and_detects_overwrites() -> Result<()> {
        use std::sync::Arc;

        use bytes::Bytes;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{ObjectStore, ObjectStoreExt};

        use super::{IcebergMetadataCache, Table};
        use crate::io::test_store::TestStore;

        fn metadata_json(location: &str, last_sequence_number: i64, extra_prop: &str) -> Bytes {
            let value = serde_json::json!({
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
                "location": location,
                "last-sequence-number": last_sequence_number,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
                }],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {"marker": extra_prop}
            });
            Bytes::from(serde_json::to_vec(&value).expect("serialize metadata"))
        }

        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = Arc::new(TestStore::new(Arc::clone(&inner)));
        let mut config = SessionConfig::new();
        config.set_extension(Arc::new(IcebergMetadataCache::new(Some(60), Some(64))));
        let ctx = SessionContext::new_with_config(config);
        ctx.register_object_store(
            &url("s3://bucket/")?,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let state = ctx.state();

        // 1. Explicit UUID-named metadata_location caches and avoids repeated object-store GETs.
        let uuid_table_url = url("s3://bucket/warehouse/db/t_uuid/")?;
        // A custom directory can start with a key segment resembling a URL scheme.
        let uuid_meta_obj = "team:archive/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let uuid_meta_loc = format!("s3://bucket/{uuid_meta_obj}");
        inner
            .put(
                &ObjectPath::from(uuid_meta_obj),
                metadata_json("s3://bucket/warehouse/db/t_uuid", 1, "v1").into(),
            )
            .await?;

        let t1 =
            Table::load_with_session(&state, uuid_table_url.clone(), Some(uuid_meta_loc.clone()))
                .await?;
        let t2 = Table::load_with_session(&state, uuid_table_url, Some(uuid_meta_loc)).await?;
        assert_eq!(t1.metadata().last_sequence_number, 1);
        assert_eq!(t2.metadata().last_sequence_number, 1);
        assert_eq!(
            store
                .gets
                .lock()
                .expect("gets lock")
                .get(uuid_meta_obj)
                .copied()
                .unwrap_or(0),
            1
        );

        // 2. Listed Hadoop-style v1.metadata.json hits cache via fingerprint and invalidates on overwrite.
        let listed_table_url = url("s3://bucket/warehouse/db/t_listed/")?;
        let v1_meta_obj = "warehouse/db/t_listed/metadata/v1.metadata.json";
        inner
            .put(
                &ObjectPath::from(v1_meta_obj),
                metadata_json("s3://bucket/warehouse/db/t_listed", 1, "first").into(),
            )
            .await?;

        let first = Table::load_with_session(&state, listed_table_url.clone(), None).await?;
        let second = Table::load_with_session(&state, listed_table_url.clone(), None).await?;
        assert_eq!(first.metadata().last_sequence_number, 1);
        assert_eq!(second.metadata().last_sequence_number, 1);
        assert_eq!(
            store
                .gets
                .lock()
                .expect("gets lock")
                .get(v1_meta_obj)
                .copied()
                .unwrap_or(0),
            1
        );

        // Overwrite v1.metadata.json with a different size/etag/content and verify fresh load.
        inner
            .put(
                &ObjectPath::from(v1_meta_obj),
                metadata_json("s3://bucket/warehouse/db/t_listed", 2, "second-overwritten").into(),
            )
            .await?;
        let third = Table::load_with_session(&state, listed_table_url, None).await?;
        assert_eq!(third.metadata().last_sequence_number, 2);
        assert_eq!(
            third
                .metadata()
                .properties
                .get("marker")
                .map(String::as_str),
            Some("second-overwritten")
        );
        assert_eq!(
            store
                .gets
                .lock()
                .expect("gets lock")
                .get(v1_meta_obj)
                .copied()
                .unwrap_or(0),
            2
        );

        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn load_with_session_skips_cache_store_when_get_fingerprint_differs_from_list()
    -> Result<()> {
        use std::fmt;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use bytes::Bytes;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use futures::stream::BoxStream;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
            ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        };

        use super::cache::{CacheLookup, FileFingerprint, IcebergCacheContext};
        use super::{IcebergMetadataCache, Table};

        fn metadata_json(location: &str, last_sequence_number: i64, marker: &str) -> Bytes {
            let value = serde_json::json!({
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
                "location": location,
                "last-sequence-number": last_sequence_number,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
                }],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {"marker": marker}
            });
            Bytes::from(serde_json::to_vec(&value).expect("serialize metadata"))
        }

        #[derive(Debug)]
        struct OverwriteBeforeFirstGetStore {
            inner: Arc<InMemory>,
            target_path: ObjectPath,
            replacement: Bytes,
            overwritten: AtomicBool,
        }

        impl fmt::Display for OverwriteBeforeFirstGetStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "OverwriteBeforeFirstGetStore")
            }
        }

        #[async_trait]
        impl ObjectStore for OverwriteBeforeFirstGetStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &ObjectPath,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                if location == &self.target_path && !self.overwritten.swap(true, Ordering::SeqCst) {
                    self.inner
                        .put(&self.target_path, self.replacement.clone().into())
                        .await?;
                }
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let table_url = url("s3://bucket/warehouse/db/t_toctou/")?;
        let v1_path = ObjectPath::from("warehouse/db/t_toctou/metadata/v1.metadata.json");
        let v1_loc = "s3://bucket/warehouse/db/t_toctou/metadata/v1.metadata.json";
        let inner = Arc::new(InMemory::new());
        inner
            .put(
                &v1_path,
                metadata_json("s3://bucket/warehouse/db/t_toctou", 1, "listed-v1").into(),
            )
            .await?;
        let listed_meta = inner.head(&v1_path).await?;
        let listed_fp = FileFingerprint::from_meta(&listed_meta);

        let store = Arc::new(OverwriteBeforeFirstGetStore {
            inner: Arc::clone(&inner),
            target_path: v1_path.clone(),
            replacement: metadata_json(
                "s3://bucket/warehouse/db/t_toctou",
                2,
                "overwritten-before-get",
            ),
            overwritten: AtomicBool::new(false),
        });

        let mut config = SessionConfig::new();
        config.set_extension(Arc::new(IcebergMetadataCache::new(Some(60), Some(64))));
        let ctx = SessionContext::new_with_config(config);
        ctx.register_object_store(&url("s3://bucket/")?, store as Arc<dyn ObjectStore>);
        let state = ctx.state();

        let loaded = Table::load_with_session(&state, table_url.clone(), None).await?;
        assert_eq!(loaded.metadata().last_sequence_number, 2);
        assert_eq!(
            loaded
                .metadata()
                .properties
                .get("marker")
                .map(String::as_str),
            Some("overwritten-before-get")
        );

        // The mismatched GET result must NOT have been cached under the stale listed fingerprint.
        let cache_ctx = IcebergCacheContext::from_session(&state, &table_url).expect("cache ctx");
        assert!(matches!(
            cache_ctx.lookup_table_metadata(v1_loc, &v1_path, Some(listed_fp)),
            CacheLookup::Miss(_)
        ));
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::expect_used)]
    async fn load_with_session_caches_when_list_has_subsec_timestamp_and_get_has_whole_second()
    -> Result<()> {
        use std::fmt;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;
        use bytes::Bytes;
        use chrono::{TimeZone, Utc};
        use datafusion::prelude::{SessionConfig, SessionContext};
        use futures::StreamExt;
        use futures::stream::BoxStream;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
            ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        };

        use super::{IcebergMetadataCache, Table};

        fn metadata_json(location: &str, last_sequence_number: i64) -> Bytes {
            let value = serde_json::json!({
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
                "location": location,
                "last-sequence-number": last_sequence_number,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
                }],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": {}
            });
            Bytes::from(serde_json::to_vec(&value).expect("serialize metadata"))
        }

        #[derive(Debug)]
        struct SubsecListWholeSecGetStore {
            inner: Arc<InMemory>,
            gets: AtomicUsize,
        }

        impl fmt::Display for SubsecListWholeSecGetStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "SubsecListWholeSecGetStore")
            }
        }

        #[async_trait]
        impl ObjectStore for SubsecListWholeSecGetStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &ObjectPath,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.gets.fetch_add(1, Ordering::SeqCst);
                let mut res = self.inner.get_opts(location, options).await?;
                res.meta.last_modified = Utc
                    .timestamp_opt(res.meta.last_modified.timestamp(), 0)
                    .single()
                    .expect("whole-second timestamp");
                Ok(res)
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner
                    .list(prefix)
                    .map(|item| {
                        item.map(|mut meta| {
                            meta.last_modified = Utc
                                .timestamp_opt(meta.last_modified.timestamp(), 789_000_000)
                                .single()
                                .expect("sub-second timestamp");
                            meta
                        })
                    })
                    .boxed()
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                let mut res = self.inner.list_with_delimiter(prefix).await?;
                for meta in &mut res.objects {
                    meta.last_modified = Utc
                        .timestamp_opt(meta.last_modified.timestamp(), 789_000_000)
                        .single()
                        .expect("sub-second timestamp");
                }
                Ok(res)
            }

            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let table_url = url("s3://bucket/warehouse/db/t_subsec/")?;
        let v1_path = ObjectPath::from("warehouse/db/t_subsec/metadata/v1.metadata.json");
        let inner = Arc::new(InMemory::new());
        inner
            .put(
                &v1_path,
                metadata_json("s3://bucket/warehouse/db/t_subsec", 7).into(),
            )
            .await?;

        let store = Arc::new(SubsecListWholeSecGetStore {
            inner: Arc::clone(&inner),
            gets: AtomicUsize::new(0),
        });

        let mut config = SessionConfig::new();
        config.set_extension(Arc::new(IcebergMetadataCache::new(Some(60), Some(64))));
        let ctx = SessionContext::new_with_config(config);
        ctx.register_object_store(
            &url("s3://bucket/")?,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let state = ctx.state();

        let first = Table::load_with_session(&state, table_url.clone(), None).await?;
        let second = Table::load_with_session(&state, table_url, None).await?;
        assert_eq!(first.metadata().last_sequence_number, 7);
        assert_eq!(second.metadata().last_sequence_number, 7);
        assert_eq!(
            store.gets.load(Ordering::SeqCst),
            1,
            "second load must hit cache even when list() has sub-second timestamp and get() has whole-second timestamp"
        );
        Ok(())
    }
}
