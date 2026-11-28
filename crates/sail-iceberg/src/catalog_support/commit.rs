// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::{DataFusionError, Result, plan_err};
use object_store::{ObjectStore, ObjectStoreExt};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{LakehouseCommitOutcome, LakehouseCommitRequest};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::managed::{
    METADATA_LOCATION_UNDERSCORE_KEY, PREVIOUS_METADATA_LOCATION_KEY,
    existing_metadata_location_key,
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
use crate::table::metadata_loader::{metadata_location_to_object_path, parse_metadata_file_name};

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

    pub(crate) async fn load_expiration_table(
        context: &C,
        catalog_table: &[String],
    ) -> Result<sail_catalog::lakehouse::LakehouseResolvedTable> {
        use sail_catalog::lakehouse::ResolveLakehouseTableRequest;
        use sail_common_datafusion::catalog::{LakehouseFormat, LakehouseOperation};
        let manager = context.extension::<CatalogManager>()?;
        let resolved = manager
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
        let supported = match resolved.execution.commit {
            CommitAuthority::Filesystem => {
                !catalog_managed_iceberg_from_properties(&resolved.status.display_properties)
            }
            CommitAuthority::IcebergRestCommit => true,
            _ => false,
        };
        if !supported || resolved.execution.format != LakehouseFormat::Iceberg {
            return plan_err!(
                "expire_snapshots supports only filesystem-authoritative tables and Iceberg REST catalogs; pointer-authoritative registrations (including Glue and HMS) are unsupported"
            );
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
                self.catalog_table,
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

    pub(crate) async fn update_metadata_location(
        &self,
        existing_properties: &[(String, String)],
        previous_metadata_location: Option<&str>,
        new_metadata_location: &str,
    ) -> Result<()> {
        let manager = self.context.extension::<CatalogManager>()?;
        manager
            .alter_table(
                self.catalog_table,
                metadata_location_update_options(
                    existing_properties,
                    previous_metadata_location,
                    new_metadata_location,
                ),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    /// Records a filesystem-authoritative commit in the catalog entry of the table.
    ///
    /// The versioned metadata file is the commit, and the catalog entry only mirrors its
    /// location. The swap therefore expects the location the entry records now, not the one seen
    /// when the write was planned. An entry that records an existing newer versioned metadata file
    /// of this table is left unchanged. An entry that moved while the write ran to a location
    /// outside the metadata directory of this commit, or to no location, no longer describes the
    /// written table, so it is a conflict.
    pub(crate) async fn publish_filesystem_metadata_location(
        &self,
        object_store: &Arc<dyn ObjectStore>,
        planned_metadata_location: Option<&str>,
        new_metadata_location: &str,
        max_attempts: usize,
    ) -> Result<()> {
        let new_version = versioned_metadata_file_version(new_metadata_location);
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
            let in_metadata_directory = recorded.as_deref().is_some_and(|recorded| {
                metadata_directory(recorded) == metadata_directory(new_metadata_location)
            });
            if recorded.as_deref() != planned_metadata_location && !in_metadata_directory {
                return Err(DataFusionError::External(Box::new(CatalogError::Conflict(
                    format!(
                        "the catalog entry records metadata location {} instead of a metadata file of the written table",
                        recorded.as_deref().unwrap_or("<none>")
                    ),
                ))));
            }
            if let Some(recorded) = recorded.as_deref()
                && in_metadata_directory
                && versioned_metadata_file_version(recorded)
                    .zip(new_version)
                    .is_some_and(|(recorded, new)| recorded > new)
                && metadata_file_exists(object_store, recorded).await?
            {
                return Ok(());
            }
            match self
                .update_metadata_location(&properties, recorded.as_deref(), new_metadata_location)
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

/// The version of a metadata file named `v<version>.metadata.json`, as written for path tables.
fn versioned_metadata_file_version(metadata_location: &str) -> Option<i32> {
    let file_name = metadata_location.rsplit('/').next()?;
    if !file_name.starts_with('v') {
        return None;
    }
    parse_metadata_file_name(file_name).map(|file| file.version)
}

async fn metadata_file_exists(
    object_store: &Arc<dyn ObjectStore>,
    metadata_location: &str,
) -> Result<bool> {
    match object_store
        .head(&metadata_location_to_object_path(metadata_location)?)
        .await
    {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => Err(DataFusionError::External(Box::new(e))),
    }
}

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
