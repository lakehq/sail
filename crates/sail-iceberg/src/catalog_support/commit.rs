// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, PublishIcebergTableMode,
    PublishIcebergTableRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::iceberg::{ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE};
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, PREVIOUS_METADATA_LOCATION_KEY,
    existing_metadata_location_key, is_metadata_location_key,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, TableKind, TableStatus,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
};
use crate::spec::catalog::TableUpdate;
use crate::spec::{TableMetadata, TableRequirement};
use crate::table::metadata_loader::metadata_file_version_from_path;

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum CatalogCommitOutcome {
    Committed(CatalogCommittedTable),
    NotSupported,
    Conflict,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct CatalogCommittedTable {
    metadata_location: Option<String>,
    payload: Option<serde_json::Value>,
}

impl CatalogCommittedTable {
    fn from_payload(payload: Option<serde_json::Value>) -> Self {
        let metadata_location = payload
            .as_ref()
            .and_then(|payload| payload.get("metadata-location"))
            .and_then(serde_json::Value::as_str)
            .map(ToString::to_string);
        Self {
            metadata_location,
            payload,
        }
    }

    pub(crate) fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    pub(crate) fn payload(&self) -> Option<&serde_json::Value> {
        self.payload.as_ref()
    }
}

#[derive(Debug, Default)]
pub(crate) struct CatalogTableInfo {
    pub(crate) metadata_location: Option<String>,
    pub(crate) is_catalog_managed_iceberg_table: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum IcebergCatalogCommitMode {
    Filesystem,
    MetadataLocationCas,
    CatalogCommit,
    CompatibilityCatalogCommit,
}

impl IcebergCatalogCommitMode {
    pub(crate) fn resolve(
        context: Option<&LakehouseExecutionContext>,
        catalog_table_info: &CatalogTableInfo,
        table_properties: &[(String, String)],
    ) -> Result<Self> {
        if let Some(context) = context {
            if matches!(context.commit, CommitAuthority::Filesystem)
                && catalog_table_info.is_catalog_managed_iceberg_table
            {
                return Ok(Self::MetadataLocationCas);
            }
            return match context.commit {
                CommitAuthority::IcebergMetadataLocationCas => Ok(Self::MetadataLocationCas),
                CommitAuthority::IcebergRestCommit | CommitAuthority::VersionedCatalogCommit => {
                    Ok(Self::CatalogCommit)
                }
                CommitAuthority::Filesystem => Ok(Self::Filesystem),
                CommitAuthority::ReadOnly => plan_err!(
                    "Iceberg metadata commit is forbidden by the resolved read-only catalog authority"
                ),
                CommitAuthority::DeltaRatifiedCommit => plan_err!(
                    "Delta ratified commit authority cannot be used for an Iceberg metadata commit"
                ),
            };
        }

        if catalog_table_info.is_catalog_managed_iceberg_table
            || catalog_managed_iceberg_from_properties(table_properties)
        {
            Ok(Self::CompatibilityCatalogCommit)
        } else {
            Ok(Self::Filesystem)
        }
    }

    pub(crate) fn uses_catalog_metadata(self) -> bool {
        !matches!(self, Self::Filesystem)
    }

    pub(crate) fn uses_catalog_commit(self) -> bool {
        matches!(self, Self::CatalogCommit | Self::CompatibilityCatalogCommit)
    }

    pub(crate) fn uses_metadata_location_update(self) -> bool {
        matches!(
            self,
            Self::MetadataLocationCas | Self::CompatibilityCatalogCommit
        )
    }
}

pub(crate) async fn commit_catalog_updates(
    manager: &CatalogManager,
    catalog_table: &[String],
    lakehouse_table: &LakehouseExecutionContext,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<CatalogCommitOutcome> {
    let requirements = requirements
        .into_iter()
        .map(serde_json::to_value)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let updates = updates
        .into_iter()
        .map(serde_json::to_value)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    match manager
        .commit_lakehouse_table(
            catalog_table,
            LakehouseCommitRequest {
                context: lakehouse_table.clone(),
                format: "iceberg".to_string(),
                requirements,
                updates,
                payload: None,
            },
        )
        .await
    {
        Ok(outcome) => match outcome {
            LakehouseCommitOutcome::Committed { payload, .. } => Ok(
                CatalogCommitOutcome::Committed(CatalogCommittedTable::from_payload(payload)),
            ),
            LakehouseCommitOutcome::Noop { .. } => Ok(CatalogCommitOutcome::Committed(
                CatalogCommittedTable::from_payload(None),
            )),
            LakehouseCommitOutcome::RetryableConflict { message } => {
                log::warn!("Iceberg catalog commit conflict: {message}");
                Ok(CatalogCommitOutcome::Conflict)
            }
            LakehouseCommitOutcome::StateUnknown { message } => Err(DataFusionError::External(
                Box::new(CatalogError::CommitStateUnknown(message.into())),
            )),
            LakehouseCommitOutcome::Rejected { message } => Err(DataFusionError::External(
                Box::new(CatalogError::CommitRejected(message)),
            )),
        },
        Err(CatalogError::NotSupported(err) | CatalogError::UnsupportedCapability(err)) => {
            log::debug!("Iceberg catalog commit is not supported: {err}");
            Ok(CatalogCommitOutcome::NotSupported)
        }
        Err(CatalogError::Conflict(err)) => {
            log::warn!("Iceberg catalog commit conflict: {err}");
            Ok(CatalogCommitOutcome::Conflict)
        }
        Err(err) => Err(DataFusionError::External(Box::new(err))),
    }
}

pub(crate) struct IcebergCatalogCommitCoordinator<'a, C: SessionExtensionAccessor + ?Sized> {
    context: &'a C,
    catalog_table: &'a [String],
}

impl<'a, C: SessionExtensionAccessor + ?Sized> IcebergCatalogCommitCoordinator<'a, C> {
    pub(crate) fn new(context: &'a C, catalog_table: &'a [String]) -> Self {
        Self {
            context,
            catalog_table,
        }
    }

    pub(crate) async fn load_table_info(
        context: &C,
        catalog_table: &[String],
    ) -> Result<CatalogTableInfo> {
        let manager = match context.extension::<CatalogManager>() {
            Ok(manager) => manager,
            Err(err) => {
                log::debug!(
                    "Catalog manager unavailable while resolving Iceberg metadata location: {err}"
                );
                return Ok(CatalogTableInfo::default());
            }
        };
        match manager.get_table(catalog_table).await {
            Ok(status) => Ok(catalog_table_info_from_status(&status)),
            Err(CatalogError::NotFound(_, _)) | Err(CatalogError::NotSupported(_)) => {
                Ok(CatalogTableInfo::default())
            }
            Err(err) => Err(DataFusionError::External(Box::new(err))),
        }
    }

    pub(crate) async fn load_gc_table(
        context: &C,
        catalog_table: &[String],
    ) -> Result<sail_catalog::lakehouse::LakehouseResolvedTable> {
        use sail_catalog::lakehouse::ResolveLakehouseTableRequest;
        use sail_common_datafusion::catalog::{LakehouseFormat, LakehouseOperation};
        let manager = context.extension::<CatalogManager>()?;
        let mut resolved = manager
            .resolve_lakehouse_table(
                catalog_table,
                ResolveLakehouseTableRequest {
                    catalog_table: catalog_table.to_vec(),
                    operation: LakehouseOperation::Maintenance,
                    requested_format: Some(LakehouseFormat::Iceberg),
                    options: vec![],
                },
            )
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let supports_pointer_gc = manager
            .has_lakehouse_capability(
                catalog_table,
                LakehouseCapability::IcebergPointerGarbageCollection,
            )
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let properties = &mut resolved.status.display_properties;
        let supported = match resolved.execution.commit {
            CommitAuthority::Filesystem => {
                // An incomplete catalog registration can still have a pointer. Directory
                // discovery could select a newer, unpublished metadata file instead.
                let has_catalog_pointer = supports_pointer_gc
                    && properties
                        .iter()
                        .any(|(key, _)| is_metadata_location_key(key.trim()));
                !has_catalog_pointer && !catalog_managed_iceberg_from_properties(properties)
            }
            CommitAuthority::IcebergRestCommit => true,
            // A table property alone can select CAS even in a session-local catalog. Its
            // pointer may lag a path writer and cannot authorize deleting that writer's files.
            CommitAuthority::IcebergMetadataLocationCas => supports_pointer_gc,
            _ => false,
        };
        if !supported || resolved.execution.format != LakehouseFormat::Iceberg {
            return plan_err!(
                "Iceberg garbage collection supports only filesystem-authoritative tables, Iceberg REST catalogs, and pointer-authoritative registrations with catalog support for garbage collection"
            );
        }
        if resolved.execution.commit == CommitAuthority::IcebergMetadataLocationCas {
            normalize_catalog_gc_pointer(properties)?;
        }
        Ok(resolved)
    }

    pub(crate) async fn load_metadata_location(
        context: &C,
        catalog_table: &[String],
    ) -> Result<Option<String>> {
        Ok(Self::load_table_info(context, catalog_table)
            .await?
            .metadata_location)
    }

    pub(crate) async fn commit(
        &self,
        lakehouse_table: &LakehouseExecutionContext,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<CatalogCommitOutcome> {
        let manager = self.context.extension::<CatalogManager>()?;
        commit_catalog_updates(
            &manager,
            self.catalog_table,
            lakehouse_table,
            requirements,
            updates,
        )
        .await
    }

    pub(crate) async fn update_metadata_location(
        &self,
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
        metadata: Option<&TableMetadata>,
    ) -> Result<()> {
        let manager = self.context.extension::<CatalogManager>()?;
        let has_capability = |capability| {
            manager
                .has_lakehouse_capability(self.catalog_table, capability)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        };
        if let Some(metadata) = metadata
            && has_capability(LakehouseCapability::IcebergTableDisplay)?
        {
            return manager
                .publish_iceberg_table(
                    self.catalog_table,
                    PublishIcebergTableRequest {
                        mode: PublishIcebergTableMode::Update {
                            expected_metadata_location: previous_metadata_location
                                .map(str::to_owned),
                        },
                        metadata_location: new_metadata_location.to_owned(),
                        display: super::table_display(metadata)?,
                    },
                )
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }
        let options = metadata_location_update_options(
            existing_properties,
            previous_metadata_location,
            new_metadata_location,
        );
        if let Some(metadata) = metadata
            && has_capability(LakehouseCapability::IcebergSnapshotProperties)?
        {
            let [clear, set] = snapshot_property_updates(metadata);
            return manager
                .alter_table_atomically(self.catalog_table, vec![options, clear, set])
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }
        manager
            .alter_table(self.catalog_table, options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    /// Records a filesystem-authoritative commit in the catalog entry of the table.
    ///
    /// The versioned metadata file is the commit, and the catalog entry only mirrors its
    /// location, so the swap expects the location the entry records now. The write chose its
    /// version from a listing of the metadata directory made after it read the planned location,
    /// so an entry that still records the planned location never records a newer commit and is
    /// replaced, whatever it records. An entry that moved while the write ran to a newer metadata
    /// file in the metadata directory of this commit is left unchanged, so the entry never moves
    /// back from a newer commit. An entry that moved to a location outside that directory, or to
    /// no location, no longer describes the written table, so it is a conflict.
    pub(crate) async fn publish_filesystem_metadata_location(
        &self,
        planned_metadata_location: Option<&str>,
        new_metadata_location: &str,
        max_attempts: usize,
    ) -> Result<()> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let manager = self.context.extension::<CatalogManager>()?;
            let status = manager
                .get_table(self.catalog_table)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let properties = match status.kind {
                TableKind::Table { properties, .. } => properties,
                _ => vec![],
            };
            let recorded = metadata_location_from_properties(&properties);
            if recorded.as_deref() == Some(new_metadata_location) {
                return Ok(());
            }
            if recorded.as_deref() != planned_metadata_location {
                let Some(recorded) = recorded.as_deref().filter(|recorded| {
                    metadata_directory(recorded) == metadata_directory(new_metadata_location)
                }) else {
                    return Err(DataFusionError::External(Box::new(CatalogError::Conflict(
                        format!(
                            "the catalog entry records metadata location {} instead of a metadata file of the written table",
                            recorded.as_deref().unwrap_or("<none>")
                        ),
                    ))));
                };
                if metadata_file_version_from_path(recorded)
                    .zip(metadata_file_version_from_path(new_metadata_location))
                    .is_some_and(|(recorded, new)| recorded > new)
                {
                    return Ok(());
                }
            }
            match self
                .update_metadata_location(
                    &properties,
                    recorded.as_deref(),
                    new_metadata_location,
                    None,
                )
                .await
            {
                Err(error) if is_catalog_conflict(&error) && attempt < max_attempts => continue,
                result => return result,
            }
        }
    }

    pub(crate) async fn update_metadata_location_with_alter(
        &self,
        existing_properties: &[(String, String)],
        previous_metadata_location: &str,
        new_metadata_location: &str,
        changes: Vec<AlterTableOptions>,
    ) -> Result<()> {
        let manager = self.context.extension::<CatalogManager>()?;
        let mut options = vec![metadata_location_update_options(
            existing_properties,
            Some(previous_metadata_location),
            new_metadata_location,
        )];
        options.extend(changes);
        manager
            .alter_table_atomically(self.catalog_table, options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

fn normalize_catalog_gc_pointer(properties: &mut Vec<(String, String)>) -> Result<()> {
    // A Spark data-source registration can select CAS through metadata.* properties.
    // HiveCatalog and GlueCatalog require table_type before trusting the pointer.
    let mut table_types = properties
        .iter()
        .filter(|(key, _)| key.trim().eq_ignore_ascii_case(ICEBERG_TABLE_TYPE_KEY))
        .peekable();
    if table_types.peek().is_none()
        || table_types.any(|(_, value)| !value.eq_ignore_ascii_case(ICEBERG_TABLE_TYPE_VALUE))
    {
        return plan_err!("Iceberg catalog garbage collection requires table_type=ICEBERG");
    }
    let Some(pointer) = sail_catalog::lakehouse::iceberg_catalog_metadata_location(
        properties.iter().map(|(k, v)| (k.as_str(), v.as_str())),
    ) else {
        return plan_err!("Missing or ambiguous Iceberg metadata location for garbage collection");
    };
    // Reads, publication, and the post-commit refresh must all use this exact pointer.
    // Generic property lookup can otherwise prefer a stale metadata-location alias.
    let pointer = pointer.to_owned();
    properties.retain(|(key, _)| !is_metadata_location_key(key.trim()));
    properties.push((METADATA_LOCATION_UNDERSCORE_KEY.into(), pointer));
    Ok(())
}

fn metadata_location_update_options(
    existing_properties: &[(String, String)],
    previous_metadata_location: Option<&str>,
    new_metadata_location: &str,
) -> AlterTableOptions {
    let metadata_location_key = existing_metadata_location_key(existing_properties)
        .map(ToString::to_string)
        .unwrap_or_else(|| METADATA_LOCATION_UNDERSCORE_KEY.to_string());
    let mut properties = vec![(metadata_location_key, new_metadata_location.to_string())];
    if let Some(previous_metadata_location) = previous_metadata_location {
        properties.push((
            PREVIOUS_METADATA_LOCATION_KEY.to_string(),
            previous_metadata_location.to_string(),
        ));
    }
    AlterTableOptions::SetTableProperties { properties }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/6976e020b894f6a6777704df2b8c4458cb291ae9/hive-metastore/src/main/java/org/apache/iceberg/hive/HMSTablePropertyHelper.java#L199-L235
fn snapshot_property_updates(metadata: &TableMetadata) -> [AlterTableOptions; 2] {
    const ID: &str = "current-snapshot-id";
    const TIMESTAMP: &str = "current-snapshot-timestamp-ms";
    const SUMMARY: &str = "current-snapshot-summary";
    const MAX_HIVE_PROPERTY_SIZE: usize = 32_672;

    let mut properties = vec![(
        "snapshot-count".into(),
        metadata.snapshots.len().to_string(),
    )];
    if let Some(snapshot) = metadata.current_snapshot() {
        properties.push((ID.into(), snapshot.snapshot_id().to_string()));
        properties.push((TIMESTAMP.into(), snapshot.timestamp_ms().to_string()));
        // Java measures the serialized summary in UTF-16 code units and omits the operation.
        if let Ok(summary) = serde_json::to_string(&snapshot.summary().additional_properties)
            && summary.encode_utf16().count() <= MAX_HIVE_PROPERTY_SIZE
        {
            properties.push((SUMMARY.into(), summary));
        }
    }
    [
        AlterTableOptions::UnsetTableProperties {
            keys: vec![ID.into(), TIMESTAMP.into(), SUMMARY.into()],
            if_exists: true,
        },
        AlterTableOptions::SetTableProperties { properties },
    ]
}
// SPDX-SnippetEnd

fn metadata_directory(metadata_location: &str) -> Option<&str> {
    metadata_location
        .rsplit_once('/')
        .map(|(directory, _)| directory)
}

pub(crate) fn is_catalog_conflict(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(error)
        if matches!(error.downcast_ref::<CatalogError>(), Some(CatalogError::Conflict(_))))
}

pub(crate) fn catalog_table_info_from_status(status: &TableStatus) -> CatalogTableInfo {
    match &status.kind {
        TableKind::Table {
            format: _,
            properties,
            ..
        } => CatalogTableInfo {
            metadata_location: metadata_location_from_properties(properties),
            is_catalog_managed_iceberg_table: catalog_managed_iceberg_from_properties(properties),
        },
        _ => CatalogTableInfo::default(),
    }
}

pub(crate) fn catalog_requirements(
    table_meta: &TableMetadata,
    commit_requirements: &[TableRequirement],
    action_requirements: &[TableRequirement],
) -> Vec<TableRequirement> {
    let mut requirements = Vec::with_capacity(
        commit_requirements.len()
            + action_requirements.len()
            + usize::from(table_meta.table_uuid.is_some()),
    );
    requirements.extend_from_slice(commit_requirements);
    requirements.extend_from_slice(action_requirements);
    if let Some(uuid) = table_meta.table_uuid
        && !requirements
            .iter()
            .any(|requirement| matches!(requirement, TableRequirement::UuidMatch { uuid: u } if *u == uuid))
        {
            requirements.push(TableRequirement::UuidMatch { uuid });
        }
    requirements
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iceberg_context(commit: CommitAuthority) -> LakehouseExecutionContext {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            sail_common_datafusion::catalog::CatalogProviderId("test".to_string()),
            vec![
                "test".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
            sail_common_datafusion::catalog::CatalogTableIdentity {
                table_id: Some("items-id".to_string()),
                table_uri: Some("s3://bucket/items".to_string()),
            },
            sail_common_datafusion::catalog::LakehouseOperation::Maintenance,
            sail_common_datafusion::catalog::LakehouseFormat::Iceberg,
            sail_common_datafusion::catalog::LakehouseAuthority::PathManaged,
            sail_common_datafusion::catalog::ScanAuthority::ClientLakeSource,
        );
        context.commit = commit;
        context
    }

    #[test]
    fn catalog_gc_uses_the_validated_pointer_for_reads_and_updates() -> Result<()> {
        let mut properties = vec![
            ("TABLE_TYPE".into(), "Iceberg".into()),
            (" metadata-location ".into(), "stale".into()),
            ("METADATA_LOCATION".into(), "old".into()),
            ("metadata_location".into(), "current".into()),
        ];
        normalize_catalog_gc_pointer(&mut properties)?;
        assert_eq!(
            metadata_location_from_properties(&properties).as_deref(),
            Some("current")
        );
        assert_eq!(
            existing_metadata_location_key(&properties),
            Some(METADATA_LOCATION_UNDERSCORE_KEY)
        );
        Ok(())
    }

    #[test]
    fn committed_table_preserves_rest_commit_payload_metadata_location() {
        let payload = serde_json::json!({
            "metadata-location": "s3://bucket/table/metadata/00002-uuid.metadata.json",
            "metadata": {
                "table-uuid": "table-uuid"
            }
        });

        let committed = CatalogCommittedTable::from_payload(Some(payload.clone()));

        assert_eq!(
            committed.metadata_location(),
            Some("s3://bucket/table/metadata/00002-uuid.metadata.json")
        );
        assert_eq!(committed.payload(), Some(&payload));
    }

    #[test]
    fn incompatible_commit_authorities_never_fall_back_to_filesystem() -> Result<()> {
        for (authority, expected_message) in [
            (CommitAuthority::ReadOnly, "read-only catalog authority"),
            (
                CommitAuthority::DeltaRatifiedCommit,
                "Delta ratified commit authority",
            ),
        ] {
            let context = iceberg_context(authority);
            let Err(error) = IcebergCatalogCommitMode::resolve(
                Some(&context),
                &CatalogTableInfo::default(),
                &[],
            ) else {
                return plan_err!("incompatible authority unexpectedly allowed metadata commit");
            };
            assert!(error.to_string().contains(expected_message));
        }
        Ok(())
    }
}
