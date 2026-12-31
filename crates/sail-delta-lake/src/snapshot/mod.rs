// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::array::{ArrayRef, StructArray};
use datafusion::arrow::datatypes::{
    Field, FieldRef, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::arrow::record_batch::RecordBatch;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::ObjectStoreExt;
use once_cell::sync::OnceCell;
use url::Url;

use crate::checkpoint::{
    HeaderLoadMode, ReplayedTableState, latest_replayable_version, load_replayed_table_header,
    load_replayed_table_state,
};
use crate::delta_log::LogStore;
use crate::delta_log::segment_files::ReplayedTableHeader;
use crate::schema::{
    PhysicalPartitionColumn, arrow_field_physical_name, arrow_schema_reorder_partitions,
    effective_column_mapping_mode_arrow, protocol_supports_type_widening,
    schema_contains_type_widening_metadata, validate_type_widening_metadata,
};
pub use crate::snapshot::stats::SnapshotPruningStats;
use crate::spec::checksum::DeletionVectorChecksumStats;
use crate::spec::fields::{
    FIELD_NAME_MODIFICATION_TIME, FIELD_NAME_PARTITION_VALUES_PARSED, FIELD_NAME_PATH,
    FIELD_NAME_SIZE, FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES,
    STATS_FIELD_NULL_COUNT, STATS_FIELD_NUM_RECORDS,
};
use crate::spec::{
    Add, ColumnMappingMode, CommitConflictError, DeletedRecordCountsHistogram,
    DeltaError as DeltaTableError, DeltaResult, DomainMetadata, FileSizeHistogram, Metadata,
    Protocol, ROW_TRACKING_DOMAIN_NAME, Remove, SchemaRef, StructType, TableFeature,
    TableProperties, Transaction, TransactionError, VersionChecksum, checksum_path,
    contains_timestampntz, contains_variant, deletion_vectors_readable, deletion_vectors_writable,
    parse_row_id_high_water_mark,
};
use crate::table::{
    ChangeDataFeedSupport, ChangeDataFeedToken, ColumnMappingToken, DeletionVectorToken,
};

pub(crate) mod cache;
mod config;
pub(crate) mod materialize;
mod metadata_aggregate;
mod stats;

pub use config::DeltaSnapshotConfig;
pub(crate) use config::{
    CatalogManagedCommitFile, CatalogManagedCommitSet, catalog_managed_commit_file_name,
    catalog_managed_commit_path, catalog_managed_commit_version,
};
pub(crate) use metadata_aggregate::{GroupedCountMetadata, GroupedCountMetadataRow};

pub struct DeltaSnapshot {
    version: i64,
    table_url: Url,
    config: DeltaSnapshotConfig,
    protocol: Protocol,
    metadata: Metadata,
    table_properties: TableProperties,
    arrow_schema: SchemaRef,
    adds: Arc<Vec<Add>>,
    removes: Arc<Vec<Remove>>,
    app_txns: Arc<HashMap<String, Transaction>>,
    domain_metadata: Arc<HashMap<String, DomainMetadata>>,
    commit_timestamps: Arc<BTreeMap<i64, i64>>,
    files_batch: OnceCell<RecordBatch>,
    version_checksum: OnceCell<Option<Arc<VersionChecksum>>>,
    /// Whether `adds` and `removes` were materialized from a full log replay.
    files_loaded: bool,
    /// Whether `protocol`, `metadata`, and `domain_metadata` were loaded from the
    /// authoritative Delta log (rather than a `.crc` checksum fast path).
    authoritative_header: bool,
}

impl std::fmt::Debug for DeltaSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaSnapshot")
            .field("version", &self.version)
            .field("table_url", &self.table_url)
            .field("require_files", &self.config.require_files)
            .field("adds_len", &self.adds.len())
            .field("removes_len", &self.removes.len())
            .finish()
    }
}

impl Clone for DeltaSnapshot {
    fn clone(&self) -> Self {
        let files_batch = OnceCell::new();
        if let Some(batch) = self.files_batch.get() {
            let _ = files_batch.set(batch.clone());
        }
        let version_checksum = OnceCell::new();
        if let Some(checksum) = self.version_checksum.get() {
            let _ = version_checksum.set(checksum.clone());
        }
        Self {
            version: self.version,
            table_url: self.table_url.clone(),
            config: self.config.clone(),
            protocol: self.protocol.clone(),
            metadata: self.metadata.clone(),
            table_properties: self.table_properties.clone(),
            arrow_schema: Arc::clone(&self.arrow_schema),
            adds: Arc::clone(&self.adds),
            removes: Arc::clone(&self.removes),
            app_txns: Arc::clone(&self.app_txns),
            domain_metadata: Arc::clone(&self.domain_metadata),
            commit_timestamps: Arc::clone(&self.commit_timestamps),
            files_batch,
            version_checksum,
            files_loaded: self.files_loaded,
            authoritative_header: self.authoritative_header,
        }
    }
}

impl DeltaSnapshot {
    pub(crate) fn from_metadata_only_parts(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        version: i64,
        protocol: Protocol,
        metadata: Metadata,
        txns: HashMap<String, Transaction>,
        domain_metadata: HashMap<String, DomainMetadata>,
        commit_timestamps: BTreeMap<i64, i64>,
    ) -> DeltaResult<Self> {
        let arrow_schema = Arc::new(metadata.parse_schema_arrow()?);
        let table_properties = TableProperties::from(metadata.configuration().iter());

        Ok(Self {
            version,
            table_url: log_store.config().location.clone(),
            config,
            protocol,
            metadata,
            table_properties,
            arrow_schema,
            adds: Arc::new(Vec::new()),
            removes: Arc::new(Vec::new()),
            app_txns: Arc::new(txns),
            domain_metadata: Arc::new(domain_metadata),
            commit_timestamps: Arc::new(commit_timestamps),
            files_batch: OnceCell::new(),
            version_checksum: OnceCell::new(),
            files_loaded: false,
            authoritative_header: false,
        })
    }

    pub(crate) async fn try_new(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        version: Option<i64>,
        replay_hint: Option<&ReplayedTableHeader>,
    ) -> DeltaResult<Self> {
        let header_mode = if config.require_transactions {
            HeaderLoadMode::AuthoritativeLogOnly
        } else {
            HeaderLoadMode::AllowChecksumFastPath
        };
        Self::try_new_with_header_mode(log_store, config, version, replay_hint, header_mode).await
    }

    /// Loads a snapshot without consulting `.crc` checksum fast paths.
    /// When `config.require_files == false`, validates the authoritative log segment and
    /// replays only header actions (protocol, metadata, transactions, domain metadata, timestamps).
    /// When `config.require_files == true`, performs full state replay.
    pub(crate) async fn try_new_authoritative(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        version: Option<i64>,
    ) -> DeltaResult<Self> {
        Self::try_new_with_header_mode(
            log_store,
            config,
            version,
            None,
            HeaderLoadMode::AuthoritativeLogOnly,
        )
        .await
    }

    async fn try_new_with_header_mode(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        version: Option<i64>,
        replay_hint: Option<&ReplayedTableHeader>,
        header_mode: HeaderLoadMode,
    ) -> DeltaResult<Self> {
        let target_version = match version {
            Some(v) => v,
            None => {
                if let Some(version) = config
                    .catalog_managed_commits
                    .as_ref()
                    .and_then(|commits| commits.latest_replay_version())
                {
                    version
                } else {
                    match latest_replayable_version(log_store).await {
                        Ok(v) => v,
                        Err(crate::spec::DeltaError::MissingVersion) => {
                            return Err(DeltaTableError::MissingDeltaLog);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        };

        // A hint of a later version does not describe the target version.
        let replay_hint = replay_hint.filter(|hint| hint.version <= target_version);
        if !config.require_files {
            let header = load_replayed_table_header(
                target_version,
                log_store,
                replay_hint,
                config.catalog_managed_commits.as_ref(),
                header_mode,
            )
            .await;
            // A checksum can deserialize successfully but contain an unusable schema.
            // Treat conversion failures like other fast-path failures.
            match header.and_then(|header| {
                header
                    .map(|replayed| {
                        Self::from_replayed_header(
                            log_store,
                            config.clone(),
                            replayed,
                            header_mode == HeaderLoadMode::AuthoritativeLogOnly,
                        )
                    })
                    .transpose()
            }) {
                Ok(Some(snapshot)) => return Ok(snapshot),
                Ok(None) => {}
                Err(err) if header_mode == HeaderLoadMode::AuthoritativeLogOnly => {
                    return Err(err);
                }
                Err(err) => {
                    debug!(
                        "Failed to load table header fast-path for version {}: {}; falling back to full replay",
                        target_version, err
                    );
                }
            }
        }

        let replayed = load_replayed_table_state(
            target_version,
            log_store,
            config.catalog_managed_commits.as_ref(),
        )
        .await?;
        Self::from_replayed_state(log_store, config, replayed)
    }

    fn replayed_schema(metadata: &Metadata) -> DeltaResult<(ArrowSchemaRef, TableProperties)> {
        let properties = TableProperties::from(metadata.configuration().iter());
        let schema = metadata.parse_schema()?;
        if matches!(
            properties.column_mapping_mode,
            Some(ColumnMappingMode::Name | ColumnMappingMode::Id)
        ) {
            crate::schema::mapping::validate_mapped_schema(&schema)?;
        }
        Ok((Arc::new(ArrowSchema::try_from(&schema)?), properties))
    }

    fn from_replayed_state(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        replayed: ReplayedTableState,
    ) -> DeltaResult<Self> {
        Self::from_replayed_parts(
            log_store,
            config,
            replayed.version,
            replayed.protocol,
            replayed.metadata,
            replayed.adds,
            replayed.removes,
            replayed.txns,
            replayed.domain_metadata,
            replayed.commit_timestamps,
        )
    }

    fn from_replayed_header(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        replayed: ReplayedTableHeader,
        authoritative_header: bool,
    ) -> DeltaResult<Self> {
        let (arrow_schema, table_properties) = Self::replayed_schema(&replayed.metadata)?;
        let version_checksum = OnceCell::new();
        if let Some(checksum) = replayed.version_checksum {
            for column in replayed.metadata.partition_columns() {
                arrow_schema.field_with_name(column)?;
            }
            let _ = version_checksum.set(Some(checksum));
        }

        Ok(Self {
            version: replayed.version,
            table_url: log_store.config().location.clone(),
            config,
            protocol: replayed.protocol,
            metadata: replayed.metadata,
            table_properties,
            arrow_schema,
            adds: Arc::new(Vec::new()),
            removes: Arc::new(Vec::new()),
            app_txns: replayed.txns,
            domain_metadata: replayed.domain_metadata,
            commit_timestamps: replayed.commit_timestamps,
            files_batch: OnceCell::new(),
            version_checksum,
            files_loaded: false,
            authoritative_header,
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn from_replayed_parts(
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
        version: i64,
        protocol: Protocol,
        metadata: Metadata,
        adds: Vec<Add>,
        removes: Vec<Remove>,
        txns: HashMap<String, Transaction>,
        domain_metadata: Vec<DomainMetadata>,
        commit_timestamps: BTreeMap<i64, i64>,
    ) -> DeltaResult<Self> {
        let (arrow_schema, table_properties) = Self::replayed_schema(&metadata)?;

        Ok(Self {
            version,
            table_url: log_store.config().location.clone(),
            config,
            protocol,
            metadata,
            table_properties,
            arrow_schema,
            adds: Arc::new(adds),
            removes: Arc::new(removes),
            app_txns: Arc::new(txns),
            domain_metadata: Arc::new(
                domain_metadata
                    .into_iter()
                    .map(|domain| (domain.domain.clone(), domain))
                    .collect(),
            ),
            commit_timestamps: Arc::new(commit_timestamps),
            files_batch: OnceCell::new(),
            version_checksum: OnceCell::new(),
            files_loaded: true,
            authoritative_header: true,
        })
    }

    pub(crate) fn replay_hint(&self) -> ReplayedTableHeader {
        ReplayedTableHeader {
            version: self.version,
            protocol: self.protocol.clone(),
            metadata: self.metadata.clone(),
            txns: Arc::clone(&self.app_txns),
            domain_metadata: Arc::clone(&self.domain_metadata),
            commit_timestamps: Arc::clone(&self.commit_timestamps),
            version_checksum: None,
        }
    }

    pub async fn update(
        &mut self,
        log_store: &dyn LogStore,
        target_version: Option<u64>,
    ) -> DeltaResult<()> {
        let target_version = match target_version {
            Some(v) => i64::try_from(v)
                .map_err(|_| DeltaTableError::generic("target version overflows i64"))?,
            None => {
                if let Some(version) = self
                    .config
                    .catalog_managed_commits
                    .as_ref()
                    .and_then(|commits| commits.latest_replay_version())
                {
                    version
                } else {
                    log_store.get_latest_version(self.version()).await?
                }
            }
        };

        if target_version == self.version() {
            return Ok(());
        }
        if target_version < self.version() {
            return Err(DeltaTableError::generic("Cannot downgrade snapshot"));
        }

        let replay_hint = (!self.config.require_files).then(|| self.replay_hint());
        *self = Self::try_new(
            log_store,
            self.config.clone(),
            Some(target_version),
            replay_hint.as_ref(),
        )
        .await?;
        Ok(())
    }

    pub fn version(&self) -> i64 {
        self.version
    }

    pub fn version_timestamp(&self, version: i64) -> Option<i64> {
        self.commit_timestamps.get(&version).copied()
    }

    pub fn in_commit_timestamps_enabled(&self) -> bool {
        self.protocol()
            .is_in_commit_timestamps_enabled(self.table_properties())
    }

    pub fn in_commit_timestamp_enablement(&self) -> Option<(i64, i64)> {
        self.in_commit_timestamps_enabled()
            .then(|| self.table_properties().in_commit_timestamp_enablement())
            .flatten()
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn schema(&self) -> &ArrowSchema {
        self.arrow_schema.as_ref()
    }

    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    pub fn protocol(&self) -> &Protocol {
        &self.protocol
    }

    pub fn domain_metadata(&self) -> &HashMap<String, DomainMetadata> {
        self.domain_metadata.as_ref()
    }

    pub(crate) fn app_txns(&self) -> &HashMap<String, Transaction> {
        self.app_txns.as_ref()
    }

    pub(crate) fn commit_timestamps(&self) -> &BTreeMap<i64, i64> {
        self.commit_timestamps.as_ref()
    }

    pub fn load_config(&self) -> &DeltaSnapshotConfig {
        &self.config
    }

    pub fn table_properties(&self) -> &TableProperties {
        &self.table_properties
    }

    pub fn config(&self) -> &TableProperties {
        self.table_properties()
    }

    pub fn column_mapping_mode(&self) -> ColumnMappingMode {
        self.table_properties
            .column_mapping_mode
            .unwrap_or(ColumnMappingMode::None)
    }

    pub fn effective_column_mapping_mode(&self) -> ColumnMappingMode {
        effective_column_mapping_mode_arrow(
            self.schema(),
            self.table_properties.column_mapping_mode,
        )
    }

    pub fn logical_arrow_schema(&self) -> DeltaResult<ArrowSchemaRef> {
        self.input_schema()
    }

    pub fn arrow_schema(&self) -> DeltaResult<ArrowSchemaRef> {
        arrow_schema_reorder_partitions(self.schema(), self.metadata().partition_columns(), true)
    }

    pub fn input_schema(&self) -> DeltaResult<ArrowSchemaRef> {
        arrow_schema_reorder_partitions(self.schema(), self.metadata().partition_columns(), false)
    }

    pub fn adds(&self) -> &[Add] {
        self.adds.as_ref()
    }

    pub(crate) fn shared_adds(&self) -> Arc<Vec<Add>> {
        Arc::clone(&self.adds)
    }

    pub fn removes(&self) -> &[Remove] {
        self.removes.as_ref()
    }

    pub fn ensure_data_read_supported(&self) -> DeltaResult<()> {
        if self.protocol().is_catalog_managed() && self.config.catalog_managed_commits.is_none() {
            return Err(DeltaTableError::Unsupported(
                "Reading catalog-managed Delta tables requires catalog commit replay context"
                    .to_string(),
            ));
        }

        crate::transaction::PROTOCOL
            .can_read_from_protocol(self.protocol())
            .map_err(map_read_protocol_error)?;

        let schema = StructType::try_from(self.schema())?;
        if contains_timestampntz(schema.fields())
            && !crate::transaction::PROTOCOL.supports_timestamp_ntz_schema(self.protocol())
        {
            return Err(DeltaTableError::Unsupported(
                "Delta schema contains timestamp_ntz requires the timestampNtz reader and writer features"
                    .to_string(),
            ));
        }
        if contains_variant(schema.fields())
            && !crate::transaction::PROTOCOL.supports_variant_schema(self.protocol())
        {
            return Err(DeltaTableError::Unsupported(
                "Delta schema contains Variant requires matching variantType or variantType-preview reader and writer features"
                    .to_string(),
            ));
        }
        let has_type_changes = schema_contains_type_widening_metadata(&schema);
        if has_type_changes && !protocol_supports_type_widening(self.protocol()) {
            return Err(DeltaTableError::Unsupported(
                "Reading this Delta table requires the typeWidening reader feature".to_string(),
            ));
        }
        if has_type_changes {
            validate_type_widening_metadata(&schema)?;
        }
        Ok(())
    }

    pub fn version_checksum(&self) -> Option<&VersionChecksum> {
        self.version_checksum.get().and_then(|opt| opt.as_deref())
    }

    /// Returns whether this snapshot's header (`protocol`, `metadata`, `domain_metadata`) was
    /// loaded from the authoritative Delta log rather than a `.crc` checksum fast path.
    pub fn has_authoritative_header(&self) -> bool {
        self.authoritative_header
    }

    /// Returns the cached `.crc` only if it was cross-checked against an authoritative
    /// Delta log snapshot (never an unvalidated `ExactChecksum`-only load).
    pub fn validated_version_checksum(&self) -> Option<&VersionChecksum> {
        self.authoritative_header
            .then(|| self.version_checksum())
            .flatten()
    }

    /// Checks the checksum against the log header, without replaying active files.
    /// A previous version can have the same protocol, metadata and domain metadata.
    pub(crate) async fn load_validated_checksum(
        &self,
        log_store: &dyn LogStore,
    ) -> Option<Arc<VersionChecksum>> {
        if !self.authoritative_header {
            return None;
        }
        if let Some(cached) = self.version_checksum.get() {
            return cached.clone();
        }
        if self
            .config
            .catalog_managed_commits
            .as_ref()
            .is_some_and(|commits| commits.commits.iter().any(|c| c.version <= self.version))
        {
            let _ = self.version_checksum.set(None);
            return None;
        }
        let store = log_store.object_store(None);
        let path = checksum_path(self.version);
        let bytes = match store.get(&path).await {
            Ok(result) => match result.bytes().await {
                Ok(bytes) => bytes,
                Err(err) => {
                    debug!(
                        "Failed to read version checksum bytes for version {}: {}",
                        self.version, err
                    );
                    return None;
                }
            },
            Err(object_store::Error::NotFound { .. }) => {
                let _ = self.version_checksum.set(None);
                return None;
            }
            Err(err) => {
                debug!(
                    "Failed to fetch version checksum for version {}: {}",
                    self.version, err
                );
                return None;
            }
        };
        let checksum: VersionChecksum = match serde_json::from_slice(&bytes) {
            Ok(checksum) => checksum,
            Err(err) => {
                debug!(
                    "Ignoring unreadable version checksum for version {}: {}",
                    self.version, err
                );
                let _ = self.version_checksum.set(None);
                return None;
            }
        };
        if !checksum.validate_invariants()
            || checksum.protocol != self.protocol
            || checksum.metadata != self.metadata
        {
            debug!(
                "Ignoring invalid or mismatched version checksum for version {}",
                self.version
            );
            let _ = self.version_checksum.set(None);
            return None;
        }
        if let Some(domains) = checksum.domain_metadata.clone() {
            let Some(parsed) = crate::spec::checksum::parse_checksum_domain_metadata(domains)
            else {
                debug!(
                    "Ignoring version checksum with invalid domainMetadata for version {}",
                    self.version
                );
                let _ = self.version_checksum.set(None);
                return None;
            };
            if parsed != *self.domain_metadata {
                debug!(
                    "Ignoring version checksum with mismatched domainMetadata for version {}",
                    self.version
                );
                let _ = self.version_checksum.set(None);
                return None;
            }
        }
        let checksum = Arc::new(checksum);
        let _ = self.version_checksum.set(Some(Arc::clone(&checksum)));
        Some(checksum)
    }

    /// Returns whether active files (`adds`/`removes`) were materialized from a full log replay.
    pub(crate) fn has_loaded_files(&self) -> bool {
        self.files_loaded
    }

    /// Returns the number of active files if known from loaded file state or a validated `.crc`.
    pub fn num_files_if_known(&self) -> Option<i64> {
        if self.files_loaded {
            i64::try_from(self.adds.len()).ok()
        } else {
            self.version_checksum().map(|c| c.num_files)
        }
    }

    /// Returns the total active file byte size if known from loaded file state or a validated `.crc`.
    pub fn table_size_bytes_if_known(&self) -> Option<i64> {
        if self.files_loaded {
            self.adds
                .iter()
                .try_fold(0i64, |acc, add| acc.checked_add(add.size))
        } else {
            self.version_checksum().map(|c| c.table_size_bytes)
        }
    }

    /// Returns the file size histogram if known from loaded file state or a validated `.crc`.
    pub fn file_size_histogram_if_known(&self) -> Option<FileSizeHistogram> {
        if self.files_loaded {
            FileSizeHistogram::from_file_sizes(self.adds.iter().map(|add| add.size))
        } else {
            self.version_checksum()
                .and_then(|c| c.file_size_histogram.clone())
        }
    }

    /// Returns the count of active deletion vectors if known from loaded file state or `.crc`.
    pub fn num_deletion_vectors_if_known(&self) -> Option<i64> {
        if self.files_loaded {
            if !deletion_vectors_readable(&self.protocol, &self.metadata) {
                return None;
            }
            let count = self
                .adds
                .iter()
                .filter(|add| add.deletion_vector.is_some())
                .count();
            i64::try_from(count).ok()
        } else {
            self.version_checksum()
                .and_then(|c| c.num_deletion_vectors_opt)
        }
    }

    /// Returns the count of records deleted via deletion vectors if known from loaded state or `.crc`.
    pub fn num_deleted_records_if_known(&self) -> Option<i64> {
        if self.files_loaded {
            if !deletion_vectors_readable(&self.protocol, &self.metadata) {
                return None;
            }
            self.adds.iter().try_fold(0i64, |acc, add| {
                let deleted = add
                    .deletion_vector
                    .as_ref()
                    .map(|dv| dv.cardinality)
                    .unwrap_or(0);
                (deleted >= 0).then(|| acc.checked_add(deleted)).flatten()
            })
        } else {
            self.version_checksum()
                .and_then(|c| c.num_deleted_records_opt)
        }
    }

    /// Returns the deleted record counts histogram if known from loaded state or `.crc`.
    pub fn deleted_record_counts_histogram_if_known(&self) -> Option<DeletedRecordCountsHistogram> {
        if self.files_loaded {
            if !deletion_vectors_readable(&self.protocol, &self.metadata) {
                return None;
            }
            DeletionVectorChecksumStats::from_adds(self.adds.iter())
                .map(|stats| stats.deleted_record_counts_histogram)
        } else {
            self.version_checksum()
                .and_then(|c| c.deleted_record_counts_histogram_opt.clone())
        }
    }

    fn has_unsupported_table_features(&self) -> bool {
        crate::transaction::PROTOCOL.has_unsupported_features(self.protocol())
    }

    pub fn build_version_checksum(
        &self,
        txn_id: Option<String>,
        in_commit_timestamp_opt: Option<i64>,
    ) -> DeltaResult<Option<VersionChecksum>> {
        if self.has_unsupported_table_features() {
            debug!(
                "Skipping version checksum for version {} because the protocol includes unsupported features",
                self.version()
            );
            return Ok(None);
        }
        if !self.files_loaded {
            return Ok(self.version_checksum().cloned().map(|mut checksum| {
                checksum.txn_id = txn_id;
                if in_commit_timestamp_opt.is_some() {
                    checksum.in_commit_timestamp_opt = in_commit_timestamp_opt;
                }
                checksum
            }));
        }

        let mut num_files: i64 = 0;
        let mut table_size_bytes: i64 = 0;
        let mut file_size_histogram = FileSizeHistogram::empty_default();

        for add in self.adds() {
            if add.size < 0 {
                return Err(DeltaTableError::generic(format!(
                    "Version checksum encountered negative file size: {}",
                    add.size
                )));
            }
            num_files = num_files
                .checked_add(1)
                .ok_or_else(|| DeltaTableError::generic("Version checksum file count overflow"))?;
            table_size_bytes = table_size_bytes
                .checked_add(add.size)
                .ok_or_else(|| DeltaTableError::generic("Version checksum table size overflow"))?;
            file_size_histogram.insert(add.size).ok_or_else(|| {
                DeltaTableError::generic("Version checksum file size histogram overflow")
            })?;
        }

        let dvs_readable = deletion_vectors_readable(&self.protocol, &self.metadata);
        let dvs_writable = deletion_vectors_writable(&self.protocol, &self.metadata);
        let has_active_dvs = self.adds().iter().any(|add| add.deletion_vector.is_some());
        let (
            num_deleted_records_opt,
            num_deletion_vectors_opt,
            deleted_record_counts_histogram_opt,
        ) = if dvs_writable || (dvs_readable && has_active_dvs) {
            let dv_stats = DeletionVectorChecksumStats::from_adds(self.adds().iter())
                    .ok_or_else(|| {
                        DeltaTableError::generic(
                            "Version checksum deletion vector statistics overflow or invalid cardinality",
                        )
                    })?;
            (
                Some(dv_stats.num_deleted_records),
                Some(dv_stats.num_deletion_vectors),
                Some(dv_stats.deleted_record_counts_histogram),
            )
        } else {
            (None, None, None)
        };

        let mut set_transactions = self.app_txns.values().cloned().collect::<Vec<_>>();
        set_transactions.sort_by(|left, right| {
            left.app_id
                .cmp(&right.app_id)
                .then(left.version.cmp(&right.version))
        });
        let domain_metadata = crate::spec::checksum::format_checksum_domain_metadata(
            &self.protocol,
            self.domain_metadata.values(),
        );

        Ok(Some(VersionChecksum {
            txn_id,
            table_size_bytes,
            num_files,
            num_deleted_records_opt,
            num_deletion_vectors_opt,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt,
            set_transactions: (!set_transactions.is_empty()).then_some(set_transactions),
            domain_metadata,
            metadata: self.metadata.clone(),
            protocol: self.protocol.clone(),
            file_size_histogram: Some(file_size_histogram),
            deleted_record_counts_histogram_opt,
            all_files: None,
        }))
    }

    pub fn physical_partition_columns(&self) -> Vec<PhysicalPartitionColumn> {
        let mode = self.effective_column_mapping_mode();
        self.metadata()
            .partition_columns()
            .iter()
            .map(|logical| {
                let physical = self
                    .schema()
                    .field_with_name(logical)
                    .map(|field| arrow_field_physical_name(field, mode).to_string())
                    .unwrap_or_else(|_| logical.clone());
                PhysicalPartitionColumn::new(logical, physical)
            })
            .collect()
    }

    pub fn files_batch(&self) -> DeltaResult<&RecordBatch> {
        self.files_batch.get_or_try_init(|| {
            if self.config.require_files {
                self.build_active_files_batch()
            } else {
                self.build_empty_files_batch()
            }
        })
    }

    pub(crate) fn files_batch_for_indices(&self, indices: &[usize]) -> DeltaResult<RecordBatch> {
        let batch = self.files_batch()?;
        if indices.len() == batch.num_rows()
            && indices.iter().enumerate().all(|(pos, &idx)| pos == idx)
        {
            return Ok(batch.clone());
        }
        let take_indices: datafusion::arrow::array::UInt32Array = indices
            .iter()
            .map(|&idx| {
                u32::try_from(idx)
                    .map_err(|_| DeltaTableError::generic("file batch index overflow"))
            })
            .collect::<DeltaResult<Vec<_>>>()?
            .into();
        Ok(datafusion::arrow::compute::take_record_batch(
            batch,
            &take_indices,
        )?)
    }

    pub(crate) fn add_indices_for_slice(&self, adds: &[Add]) -> Option<Vec<usize>> {
        if !self.files_loaded {
            return None;
        }
        let all = self.adds();
        if adds.is_empty() {
            return Some(Vec::new());
        }
        if std::ptr::eq(adds.as_ptr(), all.as_ptr()) && adds.len() == all.len() {
            return Some((0..all.len()).collect());
        }
        if adds.len() > all.len() {
            return None;
        }
        if all.len() <= 64 {
            let mut indices = Vec::with_capacity(adds.len());
            for add in adds {
                let idx = all.iter().position(|candidate| candidate == add)?;
                indices.push(idx);
            }
            return Some(indices);
        }
        let by_key: HashMap<crate::spec::LogicalFileKey, usize> = all
            .iter()
            .enumerate()
            .map(|(idx, add)| {
                (
                    crate::spec::logical_file_key(&add.path, add.deletion_vector.as_ref()),
                    idx,
                )
            })
            .collect();
        let mut indices = Vec::with_capacity(adds.len());
        for add in adds {
            let key = crate::spec::logical_file_key(&add.path, add.deletion_vector.as_ref());
            let &idx = by_key.get(&key)?;
            if all.get(idx)? != add {
                return None;
            }
            indices.push(idx);
        }
        Some(indices)
    }

    pub fn pruning_stats(&self) -> DeltaResult<SnapshotPruningStats<'_>> {
        SnapshotPruningStats::try_new(self.files_batch()?, self)
    }

    pub async fn all_tombstones(
        &self,
        log_store: &dyn LogStore,
    ) -> DeltaResult<impl Iterator<Item = Remove> + use<>> {
        Ok(self
            .tombstones(log_store)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter())
    }

    pub async fn unexpired_tombstones(
        &self,
        log_store: &dyn LogStore,
    ) -> DeltaResult<impl Iterator<Item = Remove> + use<>> {
        let retention_timestamp = Utc::now().timestamp_millis()
            - self
                .table_properties()
                .deleted_file_retention_duration()
                .as_millis() as i64;
        let tombstones = self.all_tombstones(log_store).await?.collect::<Vec<_>>();
        Ok(tombstones
            .into_iter()
            .filter(move |t| t.deletion_timestamp.unwrap_or(0) > retention_timestamp))
    }

    pub fn add_actions_table(&self, flatten: bool) -> Result<RecordBatch, DeltaTableError> {
        let actions = self.files_batch()?;
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();

        push_renamed_column(
            actions,
            FIELD_NAME_PATH,
            FIELD_NAME_PATH,
            &mut fields,
            &mut columns,
        )?;
        push_renamed_column(
            actions,
            FIELD_NAME_SIZE,
            "size_bytes",
            &mut fields,
            &mut columns,
        )?;
        push_renamed_column(
            actions,
            FIELD_NAME_MODIFICATION_TIME,
            "modification_time",
            &mut fields,
            &mut columns,
        )?;

        if let Some(stats) = struct_column(actions, FIELD_NAME_STATS_PARSED) {
            let (num_records, nullable) = required_struct_child(stats, STATS_FIELD_NUM_RECORDS)?;
            fields.push(Arc::new(Field::new(
                "num_records",
                num_records.data_type().clone(),
                nullable,
            )));
            columns.push(num_records);

            if let Some((null_count, nullable)) =
                optional_struct_child(stats, STATS_FIELD_NULL_COUNT)
            {
                fields.push(Arc::new(Field::new(
                    "null_count",
                    null_count.data_type().clone(),
                    nullable,
                )));
                columns.push(null_count);
            }
            if let Some((min_values, nullable)) =
                optional_struct_child(stats, STATS_FIELD_MIN_VALUES)
            {
                fields.push(Arc::new(Field::new(
                    "min",
                    min_values.data_type().clone(),
                    nullable,
                )));
                columns.push(min_values);
            }
            if let Some((max_values, nullable)) =
                optional_struct_child(stats, STATS_FIELD_MAX_VALUES)
            {
                fields.push(Arc::new(Field::new(
                    "max",
                    max_values.data_type().clone(),
                    nullable,
                )));
                columns.push(max_values);
            }
        }

        if !self.metadata().partition_columns().is_empty() {
            push_renamed_column(
                actions,
                FIELD_NAME_PARTITION_VALUES_PARSED,
                "partition",
                &mut fields,
                &mut columns,
            )?;
        }

        let result = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)?;
        if flatten {
            Ok(result.normalize(".", None)?)
        } else {
            Ok(result)
        }
    }

    pub(crate) fn tombstones(
        &self,
        _log_store: &dyn LogStore,
    ) -> BoxStream<'_, DeltaResult<Remove>> {
        futures::stream::iter(self.removes.iter().cloned().map(Ok::<_, DeltaTableError>)).boxed()
    }

    pub fn transaction_version(&self, app_id: impl ToString) -> DeltaResult<Option<i64>> {
        let Some(txn) = self.app_txns.get(&app_id.to_string()) else {
            return Ok(None);
        };
        if let Some(duration) = self.table_properties().set_transaction_retention_duration {
            let cutoff = crate::checkpoint::retention_cutoff_timestamp(
                Utc::now().timestamp_millis(),
                duration,
                "delta.setTransactionRetentionDuration",
            )?;
            if txn.last_updated.is_none_or(|updated| updated <= cutoff) {
                return Ok(None);
            }
        }
        Ok(Some(txn.version))
    }

    // ── Capability token verification ─────────────────────────────────────────

    /// Verify that Column Mapping is active and return a [`ColumnMappingToken`].
    ///
    /// # Errors
    /// Returns [`DeltaError`] if `delta.columnMapping.mode` is `none` (the default).
    pub fn verify_column_mapping(&self) -> DeltaResult<ColumnMappingToken> {
        let mode = self.effective_column_mapping_mode();
        if matches!(mode, ColumnMappingMode::None) {
            return Err(DeltaTableError::generic(
                "column mapping is not enabled on this table (delta.columnMapping.mode = none)",
            ));
        }
        Ok(ColumnMappingToken { mode })
    }

    /// Verify that Deletion Vectors are fully enabled for reads and writes and return a
    /// [`DeletionVectorToken`].
    ///
    /// # Errors
    /// Returns [`DeltaError`] if the protocol does not declare the `deletionVectors`
    /// reader and writer features, or if `delta.enableDeletionVectors` is not `true`.
    pub fn verify_deletion_vectors(&self) -> DeltaResult<DeletionVectorToken> {
        crate::table::features::require_reader_writer_feature(
            self,
            &TableFeature::DeletionVectors,
            "deletionVectors",
        )?;

        let enabled = self
            .metadata()
            .configuration()
            .get("delta.enableDeletionVectors")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        if enabled {
            Ok(DeletionVectorToken)
        } else {
            Err(DeltaTableError::generic(
                "Deletion Vectors are not enabled on this table \
                 (set delta.enableDeletionVectors = true)",
            ))
        }
    }

    /// Classify Change Data Feed protocol support for this snapshot.
    ///
    /// CDF spans both legacy protocol versions and the newer writer-feature model, so
    /// protocol support must be tracked separately from the current table property.
    pub fn change_data_feed_support(&self) -> ChangeDataFeedSupport {
        match self.protocol().min_writer_version() {
            0..=3 => ChangeDataFeedSupport::Unsupported,
            4..=6 => ChangeDataFeedSupport::Legacy,
            _ if self
                .protocol()
                .has_writer_feature(&TableFeature::ChangeDataFeed) =>
            {
                ChangeDataFeedSupport::WriterFeature
            }
            _ => ChangeDataFeedSupport::Unsupported,
        }
    }

    /// Verify that Change Data Feed is active on the current snapshot and return a
    /// [`ChangeDataFeedToken`].
    ///
    /// # Errors
    /// Returns [`DeltaError`] if the current protocol does not support CDF or if
    /// `delta.enableChangeDataFeed` is not `true` in the table properties.
    pub fn verify_change_data_feed(&self) -> DeltaResult<ChangeDataFeedToken> {
        match self.change_data_feed_support() {
            ChangeDataFeedSupport::Unsupported if self.protocol().min_writer_version() <= 3 => {
                return Err(DeltaTableError::generic(
                    "Change Data Feed requires protocol minWriterVersion >= 4",
                ));
            }
            ChangeDataFeedSupport::Unsupported => {
                return Err(DeltaTableError::generic(
                    "Change Data Feed requires the changeDataFeed writer feature on writer version >= 7",
                ));
            }
            ChangeDataFeedSupport::Legacy | ChangeDataFeedSupport::WriterFeature => {}
        }

        let enabled = self
            .metadata()
            .configuration()
            .get("delta.enableChangeDataFeed")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        if enabled {
            Ok(ChangeDataFeedToken)
        } else {
            Err(DeltaTableError::generic(
                "Change Data Feed is not enabled on this table \
                 (set delta.enableChangeDataFeed = true)",
            ))
        }
    }

    pub(crate) fn row_tracking_high_water_mark(&self) -> DeltaResult<Option<i64>> {
        let Some(domain) = self
            .domain_metadata()
            .get(ROW_TRACKING_DOMAIN_NAME)
            .filter(|domain| !domain.removed)
        else {
            return Ok(None);
        };
        parse_row_id_high_water_mark(domain).map(Some)
    }
}

fn push_renamed_column(
    batch: &RecordBatch,
    input_name: &str,
    output_name: &str,
    fields: &mut Vec<FieldRef>,
    columns: &mut Vec<ArrayRef>,
) -> DeltaResult<()> {
    let schema = batch.schema();
    let index = schema.index_of(input_name).map_err(|_| {
        DeltaTableError::schema(format!("column {input_name} not found in add actions"))
    })?;
    let field = schema.field(index);
    fields.push(Arc::new(Field::new(
        output_name,
        field.data_type().clone(),
        field.is_nullable(),
    )));
    columns.push(batch.column(index).clone());
    Ok(())
}

fn struct_column<'a>(batch: &'a RecordBatch, name: &str) -> Option<&'a StructArray> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<StructArray>())
}

fn required_struct_child(
    array: &StructArray,
    name: &str,
) -> Result<(ArrayRef, bool), DeltaTableError> {
    optional_struct_child(array, name)
        .ok_or_else(|| DeltaTableError::schema(format!("{name} field not found in struct column")))
}

fn optional_struct_child(array: &StructArray, name: &str) -> Option<(ArrayRef, bool)> {
    let column = array.column_by_name(name)?.clone();
    let nullable = array
        .fields()
        .iter()
        .find(|f| f.name() == name)
        .map(|f| f.is_nullable())
        .unwrap_or(true);
    Some((column, nullable))
}

fn map_read_protocol_error(err: TransactionError) -> DeltaTableError {
    match err {
        TransactionError::UnsupportedTableFeatures(features) => {
            DeltaTableError::Unsupported(format!(
                "Reading this Delta table requires unsupported reader features: [{}]",
                crate::spec::error::table_feature_names(&features)
            ))
        }
        TransactionError::CommitConflict(CommitConflictError::UnsupportedReaderVersion(
            version,
        )) => DeltaTableError::Unsupported(format!(
            "Sail Delta Lake does not support reader version {version}"
        )),
        other => DeltaTableError::Transaction(other),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use datafusion::common::ScalarValue;
    use datafusion::common::stats::Precision;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use once_cell::sync::OnceCell;
    use url::Url;

    use super::DeltaSnapshot;
    use crate::datasource::DeltaScanConfig;
    use crate::delta_log::{LogStoreRef, StorageConfig, default_logstore};
    use crate::logical::table_source::DeltaTableSource;
    use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig};
    use crate::spec::{
        Add, ColumnMappingMode, ColumnMetadataKey, DataType, DeletionVectorDescriptor,
        DomainMetadata, Metadata, MetadataValue, Protocol, StorageType, StructField, StructType,
        TableFeature, TableProperties,
    };
    use crate::table::ChangeDataFeedSupport;

    #[expect(clippy::unwrap_used)]
    fn test_metadata(
        configuration: impl IntoIterator<Item = (&'static str, &'static str)>,
    ) -> Metadata {
        Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            Vec::new(),
            0,
            configuration
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        )
        .unwrap()
    }

    fn test_metadata_with_schema(schema: StructType) -> crate::spec::DeltaResult<Metadata> {
        Metadata::try_new(None, None, schema, Vec::new(), 0, HashMap::new())
    }

    fn test_snapshot(
        protocol: Protocol,
        metadata: Metadata,
        domain_metadata: Vec<DomainMetadata>,
    ) -> DeltaSnapshot {
        test_snapshot_with_adds(protocol, metadata, domain_metadata, Vec::new())
    }

    #[expect(clippy::unwrap_used)]
    pub(super) fn test_snapshot_with_adds(
        protocol: Protocol,
        metadata: Metadata,
        domain_metadata: Vec<DomainMetadata>,
        adds: Vec<Add>,
    ) -> DeltaSnapshot {
        let table_properties = TableProperties::from(metadata.configuration().iter());
        DeltaSnapshot {
            version: 0,
            table_url: Url::parse("file:///tmp/test-table").unwrap(),
            config: DeltaSnapshotConfig::default(),
            protocol,
            metadata: metadata.clone(),
            table_properties,
            arrow_schema: Arc::new(metadata.parse_schema_arrow().unwrap()),
            adds: Arc::new(adds),
            removes: Arc::new(Vec::new()),
            app_txns: Arc::new(HashMap::new()),
            domain_metadata: Arc::new(
                domain_metadata
                    .into_iter()
                    .map(|domain| (domain.domain.clone(), domain))
                    .collect(),
            ),
            commit_timestamps: Arc::new(BTreeMap::new()),
            files_batch: OnceCell::new(),
            version_checksum: OnceCell::new(),
            files_loaded: true,
            authoritative_header: true,
        }
    }

    fn stats_add(path: &str, stats: Option<&str>, deletion_cardinality: Option<i64>) -> Add {
        Add {
            path: path.to_string(),
            partition_values: HashMap::new(),
            size: 10,
            modification_time: 0,
            data_change: true,
            stats: stats.map(str::to_string),
            deletion_vector: deletion_cardinality.map(|cardinality| DeletionVectorDescriptor {
                storage_type: StorageType::Inline,
                path_or_inline_dv: "encoded-dv".to_string(),
                offset: None,
                size_in_bytes: 1,
                cardinality,
            }),
            ..Default::default()
        }
    }

    #[expect(clippy::unwrap_used)]
    fn test_log_store() -> LogStoreRef {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        default_logstore(
            store.clone(),
            store,
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        )
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_subtract_deletion_vector_cardinality() {
        let snapshot = test_snapshot_with_adds(
            Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
            test_metadata([]),
            Vec::new(),
            vec![
                stats_add(
                    "plain.parquet",
                    Some(
                        r#"{"numRecords":5,"minValues":{"id":1},"maxValues":{"id":5},"nullCount":{"id":0}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "dv.parquet",
                    Some(
                        r#"{"numRecords":4,"tightBounds":false,"minValues":{"id":6},"maxValues":{"id":9},"nullCount":{"id":0}}"#,
                    ),
                    Some(1),
                ),
            ],
        );

        let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();

        assert_eq!(statistics.num_rows, Precision::Exact(8));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(18));
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
        assert!(matches!(
            statistics.column_statistics[0].min_value,
            Precision::Inexact(_)
        ));
        assert!(matches!(
            statistics.column_statistics[0].max_value,
            Precision::Inexact(_)
        ));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_reject_invalid_deletion_vector_cardinality() {
        let snapshot = test_snapshot_with_adds(
            Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
            test_metadata([]),
            Vec::new(),
            vec![stats_add(
                "invalid.parquet",
                Some(r#"{"numRecords":2,"nullCount":{"id":0}}"#),
                Some(3),
            )],
        );

        let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();

        assert_eq!(statistics.num_rows, Precision::Absent);
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Absent
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_require_complete_bounds_for_nonnull_files() {
        let snapshot = test_snapshot_with_adds(
            Protocol::new(1, 2, None, None),
            test_metadata([]),
            Vec::new(),
            vec![
                stats_add(
                    "bounded.parquet",
                    Some(
                        r#"{"numRecords":2,"minValues":{"id":10},"maxValues":{"id":20},"nullCount":{"id":0}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "missing-bounds.parquet",
                    Some(r#"{"numRecords":2,"nullCount":{"id":0}}"#),
                    None,
                ),
            ],
        );

        let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();

        assert_eq!(statistics.column_statistics[0].min_value, Precision::Absent);
        assert_eq!(statistics.column_statistics[0].max_value, Precision::Absent);
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_exclude_all_null_bounds_using_the_correct_row_count() {
        for (tight, null_count, deleted, expected_nulls, expected_min, expected_max) in [
            (true, 4, None, Precision::Exact(4), 5, 6),
            (true, 2, Some(2), Precision::Exact(2), 5, 6),
            (false, 4, Some(2), Precision::Exact(2), 5, 6),
            (false, 2, Some(2), Precision::Absent, -999, 999),
        ] {
            let stats = serde_json::json!({
                "numRecords": 4,
                "tightBounds": tight,
                "minValues": {"id": -999},
                "maxValues": {"id": 999},
                "nullCount": {"id": null_count},
            })
            .to_string();
            let snapshot = test_snapshot_with_adds(
                Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
                test_metadata_with_schema(
                    StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap(),
                )
                .unwrap(),
                Vec::new(),
                vec![
                    stats_add("nullable.parquet", Some(&stats), deleted),
                    stats_add(
                        "nonnull.parquet",
                        Some(
                            r#"{"numRecords":2,"minValues":{"id":5},"maxValues":{"id":6},"nullCount":{"id":0}}"#,
                        ),
                        None,
                    ),
                ],
            );
            let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();
            let id = &statistics.column_statistics[0];
            let bound = |value| {
                let value = ScalarValue::Int64(Some(value));
                if tight {
                    Precision::Exact(value)
                } else {
                    Precision::Inexact(value)
                }
            };
            assert_eq!(id.null_count, expected_nulls);
            assert_eq!(id.min_value, bound(expected_min));
            assert_eq!(id.max_value, bound(expected_max));
        }
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_ignore_fully_deleted_files() {
        let snapshot = test_snapshot_with_adds(
            Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
            test_metadata([]),
            Vec::new(),
            vec![
                stats_add(
                    "live.parquet",
                    Some(
                        r#"{"numRecords":2,"minValues":{"id":10},"maxValues":{"id":20},"nullCount":{"id":0}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "deleted.parquet",
                    Some(
                        r#"{"numRecords":2,"tightBounds":false,"minValues":{"id":-100},"maxValues":{"id":100}}"#,
                    ),
                    Some(2),
                ),
            ],
        );

        let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();
        let id = &statistics.column_statistics[0];

        assert_eq!(statistics.num_rows, Precision::Exact(2));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(10));
        assert_eq!(id.null_count, Precision::Exact(0));
        assert_eq!(id.min_value, Precision::Exact(ScalarValue::Int64(Some(10))));
        assert_eq!(id.max_value, Precision::Exact(ScalarValue::Int64(Some(20))));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn snapshot_statistics_derive_partition_column_values() {
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::not_null("id", DataType::LONG),
                StructField::nullable("region", DataType::STRING),
            ])
            .unwrap(),
            vec!["region".to_string()],
            0,
            HashMap::new(),
        )
        .unwrap();
        let mut west = stats_add(
            "region=west/part.parquet",
            Some(r#"{"numRecords":3,"nullCount":{"id":0}}"#),
            None,
        );
        west.partition_values = HashMap::from([("region".to_string(), Some("west".to_string()))]);
        let mut null_region = stats_add(
            "region=null/part.parquet",
            Some(r#"{"numRecords":2,"nullCount":{"id":0}}"#),
            None,
        );
        null_region.partition_values = HashMap::from([("region".to_string(), None)]);
        let snapshot = test_snapshot_with_adds(
            Protocol::new(1, 2, None, None),
            metadata,
            Vec::new(),
            vec![west, null_region],
        );

        let statistics = snapshot.pruning_stats().unwrap().statistics().unwrap();
        let region = &statistics.column_statistics[1];

        assert_eq!(region.null_count, Precision::Exact(2));
        assert_eq!(region.distinct_count, Precision::Inexact(1));
        assert_eq!(
            region.min_value,
            Precision::Exact(ScalarValue::Utf8(Some("west".to_string())))
        );
        assert_eq!(
            region.max_value,
            Precision::Exact(ScalarValue::Utf8(Some("west".to_string())))
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn selected_add_statistics_only_describe_the_selected_files() {
        let snapshot = test_snapshot_with_adds(
            Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
            test_metadata([]),
            Vec::new(),
            vec![
                stats_add(
                    "unselected.parquet",
                    Some(r#"{"numRecords":100,"nullCount":{"id":0}}"#),
                    None,
                ),
                stats_add(
                    "selected.parquet",
                    Some(r#"{"numRecords":5,"tightBounds":false,"nullCount":{"id":0}}"#),
                    Some(2),
                ),
            ],
        );

        let statistics = snapshot
            .datafusion_table_statistics_for_adds(&snapshot.adds()[1..])
            .unwrap();

        assert_eq!(statistics.num_rows, Precision::Exact(3));
        assert_eq!(statistics.total_byte_size, Precision::Inexact(6));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn grouped_count_metadata_splits_constant_and_residual_files() {
        let metadata = test_metadata_with_schema(
            StructType::try_new([StructField::nullable("provider", DataType::STRING)]).unwrap(),
        )
        .unwrap();
        let snapshot = test_snapshot_with_adds(
            Protocol::new(3, 7, Some(vec![TableFeature::DeletionVectors]), None),
            metadata,
            Vec::new(),
            vec![
                stats_add(
                    "constant.parquet",
                    Some(
                        r#"{"numRecords":10,"minValues":{"provider":"fb"},"maxValues":{"provider":"fb"},"nullCount":{"provider":0}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "constant-dv.parquet",
                    Some(
                        r#"{"numRecords":5,"tightBounds":false,"minValues":{"provider":"fb"},"maxValues":{"provider":"fb"},"nullCount":{"provider":0}}"#,
                    ),
                    Some(2),
                ),
                stats_add(
                    "mixed.parquet",
                    Some(
                        r#"{"numRecords":7,"minValues":{"provider":"fb"},"maxValues":{"provider":"yt"},"nullCount":{"provider":0}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "null.parquet",
                    Some(r#"{"numRecords":4,"nullCount":{"provider":4}}"#),
                    None,
                ),
                stats_add(
                    "wide-mixed-null.parquet",
                    Some(
                        r#"{"numRecords":3,"tightBounds":false,"minValues":{"provider":"fb"},"maxValues":{"provider":"fb"},"nullCount":{"provider":1}}"#,
                    ),
                    None,
                ),
                stats_add(
                    "deleted.parquet",
                    Some(r#"{"numRecords":2,"tightBounds":false}"#),
                    Some(2),
                ),
            ],
        );

        let metadata = snapshot
            .grouped_count_metadata(&["provider".to_string()], 10)
            .unwrap();

        assert_eq!(metadata.metadata_file_count, 4);
        assert_eq!(metadata.metadata_row_count, 17);
        assert_eq!(metadata.residual_file_indices, vec![2, 4]);
        assert_eq!(metadata.metadata_bytes, 40);
        assert_eq!(metadata.residual_bytes, 20);
        assert_eq!(metadata.rows.len(), 2);
        assert_eq!(
            metadata.rows[0].group_values,
            vec![ScalarValue::Utf8(Some("fb".to_string()))]
        );
        assert_eq!(metadata.rows[0].count, 13);
        assert_eq!(metadata.rows[1].group_values, vec![ScalarValue::Utf8(None)]);
        assert_eq!(metadata.rows[1].count, 4);

        let count = snapshot.grouped_count_metadata(&[], 1).unwrap();
        assert_eq!(count.rows[0].count, 27);
        assert!(count.rows[0].group_values.is_empty());
        assert!(count.residual_file_indices.is_empty());
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn grouped_count_metadata_uses_physical_partition_names() {
        let schema = StructType::try_new([StructField::not_null("provider", DataType::STRING)
            .with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-provider".to_string()),
                ),
            ])])
        .unwrap();
        let metadata = Metadata::try_new(
            None,
            None,
            schema,
            vec!["provider".to_string()],
            0,
            [("delta.columnMapping.mode".to_string(), "name".to_string())]
                .into_iter()
                .collect(),
        )
        .unwrap();
        let mut add = stats_add("partition.parquet", Some(r#"{"numRecords":5}"#), None);
        add.partition_values
            .insert("col-provider".to_string(), Some("fb".to_string()));
        let snapshot = test_snapshot_with_adds(
            Protocol::new(2, 5, None, None),
            metadata,
            Vec::new(),
            vec![add],
        );

        let metadata = snapshot
            .grouped_count_metadata(&["provider".to_string()], 10)
            .unwrap();

        assert_eq!(metadata.residual_file_indices, Vec::<usize>::new());
        assert_eq!(metadata.rows[0].count, 5);
        assert_eq!(
            metadata.rows[0].group_values,
            vec![ScalarValue::Utf8(Some("fb".to_string()))]
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn verify_column_mapping_uses_effective_mode_from_schema_annotations() {
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG).with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-0001".to_string()),
                ),
            ])])
            .unwrap(),
            Vec::new(),
            0,
            HashMap::new(),
        )
        .unwrap();
        let snapshot = test_snapshot(Protocol::new(1, 1, None, None), metadata, Vec::new());

        let token = snapshot.verify_column_mapping().unwrap();

        assert!(matches!(token.mode, ColumnMappingMode::Name));
    }

    #[test]
    fn verify_deletion_vectors_requires_property_and_feature_flags() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let enabled = test_snapshot(
            protocol.clone(),
            test_metadata([("delta.enableDeletionVectors", "true")]),
            Vec::new(),
        );
        assert!(enabled.verify_deletion_vectors().is_ok());

        let missing_reader_feature = test_snapshot(
            Protocol::new(1, 7, None, Some(vec![TableFeature::DeletionVectors])),
            test_metadata([("delta.enableDeletionVectors", "true")]),
            Vec::new(),
        );
        assert!(missing_reader_feature.verify_deletion_vectors().is_err());

        let disabled = test_snapshot(protocol, test_metadata([]), Vec::new());
        assert!(disabled.verify_deletion_vectors().is_err());
    }

    #[test]
    fn change_data_feed_support_distinguishes_protocol_modes() {
        let unsupported = test_snapshot(
            Protocol::new(1, 3, None, None),
            test_metadata([]),
            Vec::new(),
        );
        assert_eq!(
            unsupported.change_data_feed_support(),
            ChangeDataFeedSupport::Unsupported
        );

        let legacy = test_snapshot(
            Protocol::new(1, 4, None, None),
            test_metadata([]),
            Vec::new(),
        );
        assert_eq!(
            legacy.change_data_feed_support(),
            ChangeDataFeedSupport::Legacy
        );

        let missing_feature = test_snapshot(
            Protocol::new(1, 7, None, Some(vec![])),
            test_metadata([]),
            Vec::new(),
        );
        assert_eq!(
            missing_feature.change_data_feed_support(),
            ChangeDataFeedSupport::Unsupported
        );

        let writer_feature = test_snapshot(
            Protocol::new(1, 7, None, Some(vec![TableFeature::ChangeDataFeed])),
            test_metadata([]),
            Vec::new(),
        );
        assert_eq!(
            writer_feature.change_data_feed_support(),
            ChangeDataFeedSupport::WriterFeature
        );
    }

    #[test]
    fn verify_change_data_feed_respects_protocol_generation() {
        let unsupported_legacy = test_snapshot(
            Protocol::new(1, 3, None, None),
            test_metadata([("delta.enableChangeDataFeed", "true")]),
            Vec::new(),
        );
        assert!(unsupported_legacy.verify_change_data_feed().is_err());

        let supported_legacy = test_snapshot(
            Protocol::new(1, 4, None, None),
            test_metadata([("delta.enableChangeDataFeed", "true")]),
            Vec::new(),
        );
        assert!(supported_legacy.verify_change_data_feed().is_ok());

        let protocol_without_feature = Protocol::new(1, 7, None, Some(vec![]));
        let snapshot = test_snapshot(
            protocol_without_feature,
            test_metadata([("delta.enableChangeDataFeed", "true")]),
            Vec::new(),
        );
        assert!(snapshot.verify_change_data_feed().is_err());

        let protocol_with_feature =
            Protocol::new(1, 7, None, Some(vec![TableFeature::ChangeDataFeed]));
        let supported = test_snapshot(
            protocol_with_feature,
            test_metadata([("delta.enableChangeDataFeed", "true")]),
            Vec::new(),
        );
        assert!(supported.verify_change_data_feed().is_ok());
    }

    #[test]
    fn data_read_support_allows_writer_only_features() {
        let protocol = Protocol::new(
            1,
            7,
            None,
            Some(vec![
                TableFeature::RowTracking,
                TableFeature::DomainMetadata,
            ]),
        );
        let snapshot = test_snapshot(protocol, test_metadata([]), Vec::new());

        assert!(snapshot.ensure_data_read_supported().is_ok());
    }

    #[test]
    fn data_read_support_validates_schema_feature_matrix() -> crate::spec::DeltaResult<()> {
        let cases = [
            (
                "timestamp_ntz",
                StructField::nullable("event_time", DataType::TIMESTAMP_NTZ),
                TableFeature::TimestampWithoutTimezone,
                vec![TableFeature::TimestampWithoutTimezone],
                "schema contains timestamp_ntz requires the timestampNtz reader and writer features",
            ),
            (
                "Variant",
                StructField::nullable("payload", DataType::unshredded_variant()),
                TableFeature::VariantType,
                vec![TableFeature::VariantType, TableFeature::VariantTypePreview],
                "schema contains Variant requires matching variantType or variantType-preview reader and writer features",
            ),
        ];

        for (label, feature_field, required_feature, supported_features, expected_error) in cases {
            let metadata = test_metadata_with_schema(StructType::try_new([
                StructField::not_null("id", DataType::LONG),
                feature_field,
            ])?)?;
            let legacy = test_snapshot(
                Protocol::new(1, 2, None, None),
                metadata.clone(),
                Vec::new(),
            );
            let result = legacy.ensure_data_read_supported();
            assert!(
                matches!(
                    result,
                    Err(crate::spec::DeltaError::Unsupported(message))
                        if message.contains(expected_error)
                ),
                "a {label} schema without its protocol feature must be rejected"
            );

            for feature in supported_features {
                let supported = test_snapshot(
                    Protocol::new(3, 7, Some(vec![feature.clone()]), Some(vec![feature])),
                    metadata.clone(),
                    Vec::new(),
                );
                assert!(
                    supported.ensure_data_read_supported().is_ok(),
                    "{label} must accept its matching reader and writer feature"
                );
            }

            let missing_feature_cases = [
                (
                    "reader feature list",
                    Protocol::new(1, 7, None, Some(vec![required_feature.clone()])),
                ),
                (
                    "writer feature list",
                    Protocol::new(3, 7, Some(vec![required_feature]), Some(Vec::new())),
                ),
            ];
            for (missing_side, protocol) in missing_feature_cases {
                let result = test_snapshot(protocol, metadata.clone(), Vec::new())
                    .ensure_data_read_supported();
                assert!(
                    result.is_err(),
                    "{label} must be rejected without its {missing_side}"
                );
            }
        }

        Ok(())
    }

    #[test]
    fn data_read_support_rejects_catalog_managed_without_catalog_replay() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![TableFeature::CatalogManaged]),
        );
        let snapshot = test_snapshot(protocol, test_metadata([]), Vec::new());

        let result = snapshot.ensure_data_read_supported();
        assert!(matches!(
            result,
            Err(crate::spec::DeltaError::Unsupported(message))
                if message.contains("catalog commit replay context")
        ));
    }

    #[test]
    fn data_read_support_allows_catalog_managed_with_catalog_replay() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::CatalogManaged]),
            Some(vec![TableFeature::CatalogManaged]),
        );
        let mut snapshot = test_snapshot(protocol, test_metadata([]), Vec::new());
        snapshot.config.catalog_managed_commits = Some(CatalogManagedCommitSet {
            latest_table_version: 0,
            commits: Vec::new(),
        });

        assert!(snapshot.ensure_data_read_supported().is_ok());
    }

    #[test]
    fn delta_table_source_rejects_unsupported_reader_features() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::Unknown("mystery".to_string())]),
            Some(vec![
                TableFeature::AppendOnly,
                TableFeature::Unknown("mystery".to_string()),
            ]),
        );
        let snapshot = Arc::new(test_snapshot(protocol, test_metadata([]), Vec::new()));

        let result =
            DeltaTableSource::try_new(snapshot, test_log_store(), DeltaScanConfig::default());
        assert!(
            result.is_err(),
            "table source creation should reject unsupported reader features"
        );
        let err = match result {
            Err(err) => err,
            Ok(_) => return,
        };

        assert!(matches!(
            err,
            crate::spec::DeltaError::Unsupported(message)
                if message.contains("[mystery]") && !message.contains("Unknown(")
        ));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn version_checksum_includes_vacuum_protocol_check_feature() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::VacuumProtocolCheck]),
            Some(vec![TableFeature::VacuumProtocolCheck]),
        );
        let snapshot = test_snapshot(protocol.clone(), test_metadata([]), Vec::new());

        let checksum = snapshot.build_version_checksum(None, None).unwrap();
        assert_eq!(checksum.map(|checksum| checksum.protocol), Some(protocol));
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn try_new_authoritative_ignores_stray_crc_and_reads_v0_checkpoint() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        use uuid::Uuid;

        use crate::spec::Action;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        );
        let protocol = Protocol::new(1, 4, None, None);
        let metadata = test_metadata([]);
        let commit_bytes = format!(
            "{}
{}
",
            serde_json::to_string(&Action::Protocol(protocol.clone())).unwrap(),
            serde_json::to_string(&Action::Metadata(metadata.clone())).unwrap(),
        );
        let commit_path = Path::from("_delta_log/00000000000000000000.json");
        let crc_path = Path::from("_delta_log/00000000000000000000.crc");
        store
            .put(&commit_path, commit_bytes.clone().into())
            .await
            .unwrap();
        let initial = test_snapshot(protocol.clone(), metadata.clone(), Vec::new());
        let crc = initial.build_version_checksum(None, None).unwrap().unwrap();
        store
            .put(&crc_path, serde_json::to_vec(&crc).unwrap().into())
            .await
            .unwrap();

        // Delete 0000.json while leaving 0000.crc behind.
        store.delete(&commit_path).await.unwrap();

        let header_cfg = DeltaSnapshotConfig {
            require_files: false,
            require_transactions: false,
            ..Default::default()
        };
        // Non-authoritative try_new still takes the .crc fast path.
        let fast = DeltaSnapshot::try_new(log_store.as_ref(), header_cfg.clone(), Some(0), None)
            .await
            .unwrap();
        assert_eq!(fast.version(), 0);
        // Authoritative reload must reject stray 0000.crc for both Some(0) and None.
        assert!(
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), header_cfg.clone(), Some(0))
                .await
                .is_err()
        );
        assert!(
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), header_cfg.clone(), None)
                .await
                .is_err()
        );

        // Recreate 0000.json, materialize 0000.checkpoint.parquet, then delete 0000.json
        // and poison 0000.crc with stale metadata to verify the checkpoint is authoritative.
        store.put(&commit_path, commit_bytes.into()).await.unwrap();
        crate::checkpoint::create_checkpoint_for(0, log_store.as_ref(), Uuid::new_v4())
            .await
            .unwrap();
        store.delete(&commit_path).await.unwrap();
        let stale_metadata = metadata
            .clone()
            .with_description(Some("stale crc metadata".to_string()));
        let stale_snapshot = test_snapshot(protocol.clone(), stale_metadata, Vec::new());
        let stale_crc = stale_snapshot
            .build_version_checksum(None, None)
            .unwrap()
            .unwrap();
        store
            .put(&crc_path, serde_json::to_vec(&stale_crc).unwrap().into())
            .await
            .unwrap();

        let authoritative =
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), header_cfg, Some(0))
                .await
                .unwrap();
        assert_eq!(authoritative.version(), 0);
        assert_eq!(authoritative.protocol(), &protocol);
        assert_eq!(authoritative.metadata(), &metadata);
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn snapshot_reuses_validated_crc_for_accessors_and_statistics() {
        use object_store::ObjectStoreExt;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = default_logstore(
            store.clone(),
            store.clone(),
            &Url::parse("memory:///").unwrap(),
            &StorageConfig,
        );
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::DeletionVectors]),
            Some(vec![TableFeature::DeletionVectors]),
        );
        let metadata = test_metadata([("delta.enableDeletionVectors", "true")]);
        let add_plain = stats_add(
            "plain.parquet",
            Some(
                r#"{"numRecords":10,"minValues":{"id":1},"maxValues":{"id":10},"nullCount":{"id":0}}"#,
            ),
            None,
        );
        let add_dv = stats_add(
            "dv.parquet",
            Some(
                r#"{"numRecords":5,"tightBounds":false,"minValues":{"id":11},"maxValues":{"id":15},"nullCount":{"id":0}}"#,
            ),
            Some(2),
        );
        let commit_bytes = format!(
            "{}\n{}\n{}\n{}\n",
            serde_json::to_string(&crate::spec::Action::Protocol(protocol.clone())).unwrap(),
            serde_json::to_string(&crate::spec::Action::Metadata(metadata.clone())).unwrap(),
            serde_json::to_string(&crate::spec::Action::Add(add_plain.clone())).unwrap(),
            serde_json::to_string(&crate::spec::Action::Add(add_dv.clone())).unwrap(),
        );
        store
            .put(&crate::spec::commit_path(0), commit_bytes.into())
            .await
            .unwrap();

        let full_snapshot = test_snapshot_with_adds(
            protocol.clone(),
            metadata.clone(),
            Vec::new(),
            vec![add_plain.clone(), add_dv.clone()],
        );
        let crc = full_snapshot
            .build_version_checksum(Some("txn-0".to_string()), None)
            .unwrap()
            .unwrap();
        store
            .put(
                &crate::spec::checksum_path(0),
                serde_json::to_vec(&crc).unwrap().into(),
            )
            .await
            .unwrap();

        let header_cfg = DeltaSnapshotConfig {
            require_files: false,
            require_transactions: false,
            ..Default::default()
        };
        let header_snapshot =
            DeltaSnapshot::try_new(log_store.as_ref(), header_cfg.clone(), Some(0), None)
                .await
                .unwrap();
        assert!(!header_snapshot.has_authoritative_header());
        assert!(header_snapshot.version_checksum().is_some());
        assert!(header_snapshot.validated_version_checksum().is_none());
        assert!(
            header_snapshot
                .load_validated_checksum(log_store.as_ref())
                .await
                .is_none()
        );
        assert_eq!(header_snapshot.num_files_if_known(), Some(2));
        assert_eq!(header_snapshot.table_size_bytes_if_known(), Some(20));
        assert_eq!(header_snapshot.num_deletion_vectors_if_known(), Some(1));
        assert_eq!(header_snapshot.num_deleted_records_if_known(), Some(2));
        assert_eq!(
            header_snapshot
                .deleted_record_counts_histogram_if_known()
                .map(|h| h.deleted_record_counts),
            Some(vec![1, 1, 0, 0, 0, 0, 0, 0, 0, 0])
        );
        assert_eq!(
            header_snapshot
                .file_size_histogram_if_known()
                .map(|h| (h.file_counts[0], h.total_bytes[0])),
            Some((2, 20))
        );

        let mut crc_with_files = crc.clone();
        crc_with_files.all_files = Some(vec![add_plain, add_dv]);
        let empty_crc =
            test_snapshot_with_adds(protocol.clone(), metadata.clone(), Vec::new(), Vec::new())
                .build_version_checksum(None, None)
                .unwrap()
                .unwrap();

        // ExactChecksum-only snapshots are never treated as authoritative for DataFusion
        // statistics.
        assert!(header_snapshot.datafusion_table_statistics().is_none());
        assert!(
            header_snapshot
                .datafusion_table_statistics_from_checksum(&crc_with_files)
                .is_none()
        );
        assert!(
            header_snapshot
                .datafusion_table_statistics_from_checksum(&empty_crc)
                .is_none()
        );

        // Authoritative load + load_validated_checksum cross-checks protocol/metadata and enables
        // DataFusion statistics reuse when the CRC matches the authoritative Delta log.
        let authoritative =
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), header_cfg.clone(), Some(0))
                .await
                .unwrap();
        assert!(authoritative.has_authoritative_header());
        assert!(authoritative.version_checksum().is_none());
        assert!(authoritative.validated_version_checksum().is_none());
        assert!(authoritative.datafusion_table_statistics().is_none());
        let loaded = authoritative
            .load_validated_checksum(log_store.as_ref())
            .await;
        assert!(loaded.is_some());
        assert!(authoritative.validated_version_checksum().is_some());
        assert_eq!(authoritative.num_files_if_known(), Some(2));

        // Non-empty CRC without allFiles estimates row count from tableSizeBytes and schema width
        // so large Replay tables avoid falling back to a 1000-row CBO default.
        let crc_stats = authoritative.datafusion_table_statistics().unwrap();
        assert_eq!(crc_stats.num_rows, Precision::Inexact(1));
        assert_eq!(crc_stats.total_byte_size, Precision::Inexact(20));

        // Large tableSizeBytes without allFiles scales row estimate proportionally and subtracts
        // deleted records when present.
        let mut large_crc = authoritative.validated_version_checksum().unwrap().clone();
        large_crc.table_size_bytes = 100_000_000;
        large_crc.all_files = None;
        large_crc.num_deleted_records_opt = Some(100_000);
        let large_stats = authoritative
            .datafusion_table_statistics_from_checksum(&large_crc)
            .unwrap();
        assert!(
            matches!(large_stats.num_rows, Precision::Inexact(rows) if rows > 1_000_000),
            "expected Inexact(>1M) row estimate, got {:?}",
            large_stats.num_rows
        );

        // CRC with allFiles (Delta-Spark format) provides a logical row estimate.
        let all_files_stats = authoritative
            .datafusion_table_statistics_from_checksum(&crc_with_files)
            .unwrap();
        assert_eq!(all_files_stats.num_rows, Precision::Inexact(13));
        assert_eq!(all_files_stats.total_byte_size, Precision::Inexact(16));

        // Matching headers alone cannot prove that a table is empty.
        let empty_stats = authoritative
            .datafusion_table_statistics_from_checksum(&empty_crc)
            .unwrap();
        assert_eq!(empty_stats.num_rows, Precision::Inexact(0));
        assert_eq!(empty_stats.total_byte_size, Precision::Inexact(0));

        // Self-consistent stale CRC claiming numFiles=0, tableSizeBytes=0:
        // - ExactChecksum-only load must NOT be treated as empty or yield DataFusion statistics.
        // - Authoritative load must reject it during load_validated_checksum.
        let stale_metadata = metadata.clone().with_description(Some("stale".to_string()));
        let stale_empty_crc =
            test_snapshot_with_adds(protocol.clone(), stale_metadata, Vec::new(), Vec::new())
                .build_version_checksum(None, None)
                .unwrap()
                .unwrap();
        store
            .put(
                &crate::spec::checksum_path(0),
                serde_json::to_vec(&stale_empty_crc).unwrap().into(),
            )
            .await
            .unwrap();
        let fast_stale =
            DeltaSnapshot::try_new(log_store.as_ref(), header_cfg.clone(), Some(0), None)
                .await
                .unwrap();
        assert!(!fast_stale.has_authoritative_header());
        assert_eq!(fast_stale.num_files_if_known(), Some(0));
        assert!(fast_stale.validated_version_checksum().is_none());
        assert!(
            fast_stale
                .load_validated_checksum(log_store.as_ref())
                .await
                .is_none()
        );
        assert!(fast_stale.datafusion_table_statistics().is_none());
        assert!(
            fast_stale
                .datafusion_table_statistics_from_checksum(&stale_empty_crc)
                .is_none()
        );

        let authoritative_stale =
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), header_cfg.clone(), Some(0))
                .await
                .unwrap();
        assert!(authoritative_stale.has_authoritative_header());
        assert!(
            authoritative_stale
                .load_validated_checksum(log_store.as_ref())
                .await
                .is_none()
        );
        assert!(authoritative_stale.validated_version_checksum().is_none());
        assert!(authoritative_stale.datafusion_table_statistics().is_none());
        assert_eq!(authoritative_stale.num_files_if_known(), None);

        // A genuinely empty table still provides estimates on a header-only load.
        let empty_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let empty_log_store = default_logstore(
            empty_store.clone(),
            empty_store.clone(),
            &Url::parse("memory:///empty-table/").unwrap(),
            &StorageConfig,
        );
        let empty_commit_bytes = format!(
            "{}\n{}\n",
            serde_json::to_string(&crate::spec::Action::Protocol(protocol)).unwrap(),
            serde_json::to_string(&crate::spec::Action::Metadata(metadata)).unwrap(),
        );
        empty_store
            .put(&crate::spec::commit_path(0), empty_commit_bytes.into())
            .await
            .unwrap();
        empty_store
            .put(
                &crate::spec::checksum_path(0),
                serde_json::to_vec(&empty_crc).unwrap().into(),
            )
            .await
            .unwrap();
        let authoritative_empty =
            DeltaSnapshot::try_new_authoritative(empty_log_store.as_ref(), header_cfg, Some(0))
                .await
                .unwrap();
        assert!(
            authoritative_empty
                .load_validated_checksum(empty_log_store.as_ref())
                .await
                .is_some()
        );
        let authoritative_empty_stats = authoritative_empty.datafusion_table_statistics().unwrap();
        assert_eq!(authoritative_empty_stats.num_rows, Precision::Inexact(0));
        assert_eq!(
            authoritative_empty_stats.total_byte_size,
            Precision::Inexact(0)
        );
    }
}
