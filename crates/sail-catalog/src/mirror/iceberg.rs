// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::catalog::{LakehouseOperation, ReplacementAuthority, TableReplacement};

use super::{
    MetadataMirrorCoordinator, MetadataMirrorPort, MirrorTableCreate, MirrorTableUpdate,
    MirrorWriteResult,
};
use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    LakehouseCapability, PublishIcebergTableMode, PublishIcebergTableRequest,
    StagedTableReplacement, TableStorageCredentialsUpdate, plan_lakehouse_create_from_requirement,
    resolve_lakehouse_table_status,
};
use crate::provider::{
    CreateTableMetadataRequirement, CreateTableMode, LakeSourceCreateMetadataMode, Namespace,
    StageTableOptions, TablePublication,
};

impl MetadataMirrorCoordinator {
    /// Stages an Iceberg metadata-location CAS replacement or creation for any
    /// metadata-mirror catalog (unifying HMS and AWS Glue).
    pub async fn stage_iceberg_replacement(
        catalog_name: &str,
        capabilities: &[LakehouseCapability],
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        if port.supports_native_replacement() {
            return port
                .stage_native_replacement(database, table, options)
                .await;
        }
        if !port.supports_iceberg_cas_replacement() {
            return Ok(None);
        }

        let StageTableOptions::Definition(options) = options else {
            return Err(CatalogError::UnsupportedCapability(format!(
                "file-table migration or shallow clone in the {catalog_name} catalog"
            )));
        };

        let mirror_caps = port.mirror_capabilities();
        let mode_allowed = mirror_caps.catalog_managed_create
            || options.mode.is_replace()
            || options.mode == CreateTableMode::Create;

        if !options.format.eq_ignore_ascii_case("iceberg")
            || !mode_allowed
            || options.bucket_by.is_some()
            || !options.constraints.is_empty()
            || options
                .columns
                .iter()
                .any(|column| column.generated_always_as.is_some() || column.identity.is_some())
        {
            return Err(CatalogError::NotSupported(format!(
                "{catalog_name} Iceberg replacement options"
            )));
        }

        port.validate_create_options(&options, true)?;
        port.ensure_database_exists(database).await?;

        let mut catalog_table = vec![catalog_name.to_string()];
        catalog_table.extend(Vec::<String>::from(database.clone()));
        catalog_table.push(table.to_string());

        let mut initial_credentials = TableStorageCredentialsUpdate::NotLoaded;
        let (existing, location, properties, metadata_location, execution) = match port
            .load_mirror_entry(database, table)
            .await?
        {
            Some(entry) => {
                if entry.is_view {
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
                if !entry.is_iceberg {
                    return Err(CatalogError::NotSupported(
                        "replacement requires the same lakehouse table format".into(),
                    ));
                }
                let existing_location =
                    entry.location().map(ToString::to_string).ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no location".into(),
                        )
                    })?;
                if options.location.as_ref().is_some_and(|location| {
                    Self::normalize_location_for_comparison(location)
                        != Self::normalize_location_for_comparison(&existing_location)
                }) {
                    return Err(CatalogError::NotSupported(
                        "relocating an Iceberg table during replacement".into(),
                    ));
                }
                let existing_metadata_location =
                    entry.observed_metadata_location.clone().ok_or_else(|| {
                        CatalogError::InvalidArgument(
                            "Existing Iceberg table has no metadata location".into(),
                        )
                    })?;
                let entry = port.hydrate_mirror_entry(database, table, entry).await?;
                let status = entry.status.as_ref().ok_or_else(|| {
                    CatalogError::Internal(
                        "Hydrated mirror entry is missing table status".to_string(),
                    )
                })?;
                initial_credentials = entry.initial_credentials.clone();
                let properties = entry.properties().to_vec();
                let execution = resolve_lakehouse_table_status(
                    catalog_name,
                    catalog_table.clone(),
                    status,
                    LakehouseOperation::Write,
                    capabilities,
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
            None => {
                if options.mode.replace_requires_existing() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                let location = options.location.clone().ok_or_else(|| {
                    CatalogError::InvalidArgument("replacement requires a table location".into())
                })?;
                let target_op = if mirror_caps.catalog_managed_create && !options.mode.is_replace()
                {
                    LakehouseOperation::Create
                } else {
                    LakehouseOperation::Write
                };
                let execution = plan_lakehouse_create_from_requirement(
                    catalog_name,
                    catalog_table.clone(),
                    &options,
                    CreateTableMetadataRequirement::LakeSource {
                        mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                    },
                    capabilities,
                )
                .table
                .execution
                .for_operation(target_op);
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
                    ignore_if_exists: mirror_caps.catalog_managed_create
                        && options.mode.ignore_if_exists(),
                    execution,
                },
                require_existing: options.mode.replace_requires_existing(),
                existing,
                columns: Self::pack_column_feature_metadata(options.columns),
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

    /// Publishes an Iceberg metadata pointer + display metadata through `port`'s thin
    /// create / CAS-update / load primitives with readback reconciliation (AWS Glue).
    pub async fn publish_iceberg_table(
        catalog_label: &str,
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        if !port.mirror_capabilities().iceberg_table_display {
            return Err(CatalogError::UnsupportedCapability(
                "Iceberg table publication".to_string(),
            ));
        }
        let PublishIcebergTableRequest {
            mode,
            metadata_location,
            display,
        } = request;
        match mode {
            PublishIcebergTableMode::Create { if_not_exists } => {
                let write_result = port
                    .create_mirror_entry(
                        database,
                        table,
                        MirrorTableCreate::IcebergDisplay {
                            metadata_location: metadata_location.clone(),
                            display,
                        },
                    )
                    .await?;
                let result = match write_result {
                    MirrorWriteResult::Applied => Ok(()),
                    MirrorWriteResult::Rejected(error) => Err(error),
                    MirrorWriteResult::Uncertain(error) => {
                        Self::reconcile_metadata_pointer_write(
                            port,
                            database,
                            table,
                            None,
                            &metadata_location,
                            error,
                        )
                        .await
                    }
                };
                match result {
                    Err(CatalogError::AlreadyExists(_, _)) if if_not_exists => {
                        match port.load_mirror_entry(database, table).await? {
                            Some(entry) if !entry.is_view => Ok(()),
                            Some(_) => Err(CatalogError::AlreadyExists(
                                CatalogObject::View,
                                table.to_string(),
                            )),
                            None => Err(CatalogError::NotFound(
                                CatalogObject::Table,
                                table.to_string(),
                            )),
                        }
                    }
                    other => other,
                }
            }
            PublishIcebergTableMode::Update {
                expected_metadata_location,
            } => {
                let Some(entry) = port.load_mirror_entry(database, table).await? else {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                };
                if entry.is_view || !entry.is_iceberg {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot update Iceberg table '{table}' because the catalog entry is no longer an Iceberg table"
                    )));
                }
                if let Some(expected) = expected_metadata_location.as_deref()
                    && entry.observed_metadata_location.as_deref() != Some(expected)
                {
                    return Err(CatalogError::Conflict(format!(
                        "Cannot commit catalog-managed table '{table}' because base metadata location '{expected}' does not match current {catalog_label} metadata location '{}'",
                        entry
                            .observed_metadata_location
                            .as_deref()
                            .unwrap_or("<none>")
                    )));
                }
                let write_result = port
                    .cas_update_mirror_entry(
                        database,
                        table,
                        &entry.revision,
                        MirrorTableUpdate::IcebergDisplay {
                            expected_metadata_location: entry.observed_metadata_location.clone(),
                            metadata_location: metadata_location.clone(),
                            display,
                            provider_snapshot: entry.provider_snapshot,
                        },
                    )
                    .await?;
                match write_result {
                    MirrorWriteResult::Applied => Ok(()),
                    MirrorWriteResult::Rejected(error) => Err(error),
                    MirrorWriteResult::Uncertain(error) => {
                        Self::reconcile_metadata_pointer_write(
                            port,
                            database,
                            table,
                            entry.observed_metadata_location.as_deref(),
                            &metadata_location,
                            error,
                        )
                        .await
                    }
                }
            }
        }
    }

    /// Publishes a staged Iceberg metadata-location CAS replacement (unifying HMS
    /// replacement create/update + readback reconciliation).
    pub async fn publish_table_replacement(
        port: &dyn MetadataMirrorPort,
        replacement: TableReplacement,
        publication: TablePublication,
    ) -> CatalogResult<()> {
        if !port.supports_iceberg_cas_publication() {
            return port
                .publish_native_replacement(replacement, publication)
                .await;
        }
        publication.await?;
        let ReplacementAuthority::IcebergMetadataLocationCas {
            metadata_location: expected_metadata_location,
            ..
        } = replacement.authority
        else {
            return Err(CatalogError::UnsupportedCapability(
                "replacement requires metadata-location CAS authority".into(),
            ));
        };
        let [_, namespace @ .., table] = replacement.catalog_table.as_slice() else {
            return Err(CatalogError::InvalidArgument(
                "invalid replacement identity".into(),
            ));
        };
        let database = Namespace::try_from(namespace)?;
        let columns = Self::unpack_column_feature_metadata(replacement.columns);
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

        if replacement.existing {
            let expected = expected_metadata_location.ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "Missing expected metadata location for existing Iceberg replacement".into(),
                )
            })?;
            let Some(entry) = port.load_mirror_entry(&database, table).await? else {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{table}' because it was dropped"
                )));
            };
            if entry.is_view || !entry.is_iceberg {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{table}' because the catalog entry is no longer an Iceberg table"
                )));
            }
            if entry.observed_metadata_location.as_deref() != Some(expected.as_str()) {
                return Err(CatalogError::Conflict(format!(
                    "Cannot replace Iceberg table '{table}' because base metadata location '{expected}' does not match current catalog metadata location '{}'",
                    entry
                        .observed_metadata_location
                        .as_deref()
                        .unwrap_or("<none>")
                )));
            }
            let write_result = port
                .cas_update_mirror_entry(
                    &database,
                    table,
                    &entry.revision,
                    MirrorTableUpdate::IcebergReplacement {
                        expected_metadata_location: expected.clone(),
                        new_metadata_location: new_metadata_location.clone(),
                        columns,
                        location: replacement.location,
                        properties: replacement.properties,
                    },
                )
                .await?;
            match write_result {
                MirrorWriteResult::Applied => Ok(()),
                MirrorWriteResult::Rejected(error) => Err(error),
                MirrorWriteResult::Uncertain(error) => {
                    Self::reconcile_metadata_pointer_write(
                        port,
                        &database,
                        table,
                        Some(expected.as_str()),
                        &new_metadata_location,
                        error,
                    )
                    .await
                }
            }
        } else {
            let comment = replacement
                .properties
                .iter()
                .rev()
                .find(|(key, _)| key == "comment")
                .map(|(_, value)| value.clone());
            let write_result = port
                .create_mirror_entry(
                    &database,
                    table,
                    MirrorTableCreate::IcebergReplacement {
                        columns,
                        location: replacement.location,
                        comment,
                        properties: replacement.properties,
                        metadata_location: new_metadata_location.clone(),
                    },
                )
                .await?;
            match write_result {
                MirrorWriteResult::Applied => Ok(()),
                MirrorWriteResult::Rejected(CatalogError::AlreadyExists(_, _)) => Err(
                    CatalogError::Conflict(format!("Table '{table}' was concurrently created")),
                ),
                MirrorWriteResult::Rejected(error) => Err(error),
                MirrorWriteResult::Uncertain(error) => {
                    Self::reconcile_metadata_pointer_write(
                        port,
                        &database,
                        table,
                        None,
                        &new_metadata_location,
                        error,
                    )
                    .await
                }
            }
        }
    }
}
