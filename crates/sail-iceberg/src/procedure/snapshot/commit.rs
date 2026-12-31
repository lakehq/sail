// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use object_store::path::Path;
use sail_common_datafusion::error::NonRetryableError;
use sail_common_datafusion::extension::SessionExtensionAccessor;

use super::operation::{PreparedSnapshotOperation, SnapshotOperation};
use crate::catalog_support::commit::{
    CatalogCommitOutcome, CatalogTableInfo, IcebergCatalogCommitCoordinator,
    IcebergCatalogCommitMode, catalog_requirements, is_catalog_conflict,
};
use crate::io::StoreContext;
use crate::lake_source::{
    catalog_managed_iceberg_from_properties, metadata_location_from_properties,
    resolve_iceberg_metadata_location,
};
use crate::operations::metadata_commit::{
    BaseMetadataCodec, MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome,
    PreviousMetadataFile, apply_snapshot_updates, validate_catalog_write_location,
    validate_rest_table_uuid,
};
use crate::operations::snapshot::CreatedPathCleanup;
use crate::procedure::cherrypick::CherryPick;
use crate::procedure::expire_snapshots::{Expiration, ExpireSnapshots};
use crate::procedure::rewrite_manifests::RewriteManifests;
use crate::procedure::rewrite_position_delete_files::RewritePositionDeleteFiles;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::{
    load_registered_metadata, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};
use crate::utils::metadata::metadata_files_from_version;

const MAX_PROCEDURE_COMMIT_RETRIES: usize = 5;

pub(crate) enum ProcedureCommitOperation {
    Stats(crate::procedure::stats::ComputeStats),
    Snapshot(SnapshotOperation),
    CherryPick(CherryPick),
    AddFiles(crate::procedure::add_files::AddFiles),
    RewriteManifests(RewriteManifests),
    RewritePositionDeleteFiles(RewritePositionDeleteFiles),
    ExpireSnapshots(ExpireSnapshots),
}

impl From<crate::procedure::add_files::AddFiles> for ProcedureCommitOperation {
    fn from(operation: crate::procedure::add_files::AddFiles) -> Self {
        Self::AddFiles(operation)
    }
}

impl From<crate::procedure::stats::ComputeStats> for ProcedureCommitOperation {
    fn from(operation: crate::procedure::stats::ComputeStats) -> Self {
        Self::Stats(operation)
    }
}

impl From<CherryPick> for ProcedureCommitOperation {
    fn from(source: CherryPick) -> Self {
        Self::CherryPick(source)
    }
}

impl From<ExpireSnapshots> for ProcedureCommitOperation {
    fn from(operation: ExpireSnapshots) -> Self {
        Self::ExpireSnapshots(operation)
    }
}

impl From<SnapshotOperation> for ProcedureCommitOperation {
    fn from(operation: SnapshotOperation) -> Self {
        Self::Snapshot(operation)
    }
}

impl From<RewriteManifests> for ProcedureCommitOperation {
    fn from(operation: RewriteManifests) -> Self {
        Self::RewriteManifests(operation)
    }
}

impl From<RewritePositionDeleteFiles> for ProcedureCommitOperation {
    fn from(operation: RewritePositionDeleteFiles) -> Self {
        Self::RewritePositionDeleteFiles(operation)
    }
}

pub(crate) async fn load_commit_metadata(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&sail_common_datafusion::catalog::LakehouseExecutionContext>,
) -> Result<(StoreContext, TableMetadata)> {
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let store_context =
        StoreContext::new(object_store.clone(), table_url)?.with_runtime(ctx.try_runtime_handle());
    let catalog_table = lakehouse_table.map(|context| context.catalog_table().to_vec());
    let catalog_info = match catalog_table.as_ref() {
        Some(table) => IcebergCatalogCommitCoordinator::load_table_info(ctx, table).await?,
        None => CatalogTableInfo::default(),
    };
    let commit_mode =
        IcebergCatalogCommitMode::resolve(lakehouse_table, &catalog_info, table_properties)?;
    let recorded_metadata_location = catalog_info
        .metadata_location
        .clone()
        .or_else(|| metadata_location_from_properties(table_properties));
    let metadata_location = if commit_mode.uses_catalog_metadata() {
        resolve_iceberg_metadata_location(
            lakehouse_table,
            recorded_metadata_location,
            catalog_info.is_catalog_managed_iceberg_table
                || catalog_managed_iceberg_from_properties(table_properties),
        )?
    } else {
        None
    };
    let metadata_file = match metadata_location.as_deref() {
        Some(location) => metadata_location_to_object_path_string(location)?,
        None => crate::table::find_latest_metadata_file(&object_store, table_url).await?,
    };
    let bytes = load_registered_metadata(
        &ctx.runtime_env(),
        &object_store,
        metadata_location.as_deref(),
        &metadata_file,
    )
    .await?;
    let metadata = TableMetadata::from_json(&bytes)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    validate_rest_table_uuid(lakehouse_table, &metadata)?;
    if commit_mode == IcebergCatalogCommitMode::CatalogCommit
        && let Some((_, store)) = procedure_metadata_root(ctx, table_url, &metadata)?
    {
        return Ok((store, metadata));
    }
    Ok((store_context, metadata))
}

fn procedure_metadata_root(
    ctx: &TaskContext,
    table_url: &url::Url,
    metadata: &TableMetadata,
) -> Result<Option<(url::Url, StoreContext)>> {
    let Some(root) = crate::table::metadata_root_on_other_authority(table_url, &metadata.location)
    else {
        return Ok(None);
    };
    let store = ctx.runtime_env().object_store_registry.get_store(&root)?;
    let context = StoreContext::new(store, &root)?.with_runtime(ctx.try_runtime_handle());
    Ok(Some((root, context)))
}

pub(crate) async fn commit_snapshot_operation(
    ctx: &TaskContext,
    table_url: &url::Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&sail_common_datafusion::catalog::LakehouseExecutionContext>,
    operation: impl Into<ProcedureCommitOperation>,
    output_schema: datafusion::arrow::datatypes::SchemaRef,
) -> Result<RecordBatch> {
    let mut operation = operation.into();
    let is_expiration = matches!(&operation, ProcedureCommitOperation::ExpireSnapshots(_));
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let store_context =
        StoreContext::new(object_store.clone(), table_url)?.with_runtime(ctx.try_runtime_handle());
    let catalog_table = lakehouse_table.map(|context| context.catalog_table().to_vec());

    let mut initial_catalog = None;
    let mut initial_uuid = None;
    let mut rebound_root = None;
    for attempt in 1..=MAX_PROCEDURE_COMMIT_RETRIES {
        let strict_catalog = if is_expiration {
            match catalog_table.as_ref() {
                Some(table) => {
                    Some(IcebergCatalogCommitCoordinator::load_gc_table(ctx, table).await?)
                }
                None => None,
            }
        } else {
            None
        };
        if let Some(fresh) = strict_catalog.as_ref() {
            if let Some(initial) = initial_catalog.as_ref() {
                validate_expiration_binding(initial, fresh)?;
            } else {
                if let Some(planned) = lakehouse_table {
                    validate_expiration_context(planned, &fresh.execution)?;
                }
                initial_catalog = Some(fresh.clone());
            }
        }
        let active_context = strict_catalog
            .as_ref()
            .map(|table| &table.execution)
            .or(lakehouse_table);
        if let ProcedureCommitOperation::ExpireSnapshots(operation) = &operation
            && operation.clean_expired_metadata()
            && active_context.is_some_and(|context| {
                matches!(
                    context.commit,
                    sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                )
            })
        {
            // REST schema/spec removal cannot protect concurrently staged snapshots.
            return plan_err!("clean_expired_metadata=true is not supported for REST tables");
        }
        let catalog_info = match strict_catalog.as_ref() {
            Some(table) => CatalogTableInfo {
                metadata_location: metadata_location_from_properties(
                    &table.status.display_properties,
                ),
                is_catalog_managed_iceberg_table: catalog_managed_iceberg_from_properties(
                    &table.status.display_properties,
                ) || !matches!(
                    table.execution.commit,
                    sail_common_datafusion::catalog::CommitAuthority::Filesystem
                ),
            },
            None => match catalog_table.as_ref() {
                Some(table) => IcebergCatalogCommitCoordinator::load_table_info(ctx, table).await?,
                None => CatalogTableInfo::default(),
            },
        };
        let commit_mode =
            IcebergCatalogCommitMode::resolve(active_context, &catalog_info, table_properties)?;
        if is_expiration
            && matches!(
                commit_mode,
                IcebergCatalogCommitMode::CompatibilityCatalogCommit
            )
        {
            return plan_err!("expire_snapshots requires an explicit publication capability");
        }
        let recorded_metadata_location = catalog_info.metadata_location.clone().or_else(|| {
            (!is_expiration)
                .then(|| metadata_location_from_properties(table_properties))
                .flatten()
        });
        let metadata_location = if commit_mode.uses_catalog_metadata() {
            resolve_iceberg_metadata_location(
                active_context,
                recorded_metadata_location.clone(),
                catalog_info.is_catalog_managed_iceberg_table
                    || catalog_managed_iceberg_from_properties(table_properties),
            )?
        } else {
            // A filesystem catalog's pointer is a hint, not the publication authority.
            // In particular, retries must discover the winning metadata version.
            None
        };
        let metadata_file = match metadata_location.as_deref() {
            Some(location) if is_expiration => {
                crate::procedure::expire_snapshots::checked_metadata_pointer(
                    &store_context,
                    table_url,
                    location,
                )?
                .to_string()
            }
            Some(location) => metadata_location_to_object_path_string(location)?,
            None => crate::table::find_latest_metadata_file(&object_store, table_url).await?,
        };
        let bytes = load_registered_metadata(
            &ctx.runtime_env(),
            &object_store,
            metadata_location.as_deref(),
            &metadata_file,
        )
        .await?;
        let mut metadata = TableMetadata::from_json(&bytes)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if !is_expiration {
            validate_rest_table_uuid(active_context, &metadata)?;
        }
        if let Some(uuid) = initial_uuid {
            if metadata.table_uuid != uuid {
                return plan_err!("Iceberg table UUID changed during procedure retry");
            }
        } else {
            initial_uuid = Some(metadata.table_uuid);
        }
        // REST catalogs such as OneLake may display a friendly name while
        // metadata uses a GUID. Pin that root once so retries still detect moves.
        if attempt == 1 && !is_expiration && commit_mode == IcebergCatalogCommitMode::CatalogCommit
        {
            rebound_root = procedure_metadata_root(ctx, table_url, &metadata)?;
        }
        let (table_url, store_context) = match &rebound_root {
            Some((url, store)) => (url, store.clone()),
            None => (table_url, store_context.clone()),
        };
        if !is_expiration && commit_mode.uses_catalog_metadata() {
            validate_catalog_write_location(table_url, &metadata)?;
        }
        if is_expiration {
            let location = crate::procedure::expire_snapshots::checked_path(
                &store_context,
                table_url,
                crate::procedure::expire_snapshots::strip_trailing_slashes(&metadata.location),
            )?;
            if location.as_ref().trim_end_matches('/')
                != store_context.prefix_path.as_ref().trim_end_matches('/')
            {
                return plan_err!("Iceberg table storage location changed before expiration");
            }
            if commit_mode.uses_catalog_metadata() && metadata.table_uuid.is_none() {
                return plan_err!("Catalog expiration requires a table UUID");
            }
            if let Some(id) =
                active_context.and_then(|context| context.table_identity.table_id.as_deref())
                && metadata.table_uuid.map(|uuid| uuid.to_string()).as_deref() != Some(id)
            {
                return plan_err!("Catalog UUID does not match expiration metadata");
            }
            // Legacy filesystem metadata may lack a UUID. Capture the identity that will
            // actually be published, rather than letting serialization initialize a clone.
            metadata.ensure_required_format_fields();
        }
        let mut expiration: Option<Expiration> = None;
        let mut staged_delete_cleanup: Option<CreatedPathCleanup> = None;
        let mut _staged_delete_guard = None;
        let prepared = match &mut operation {
            ProcedureCommitOperation::Stats(operation) => {
                operation
                    .prepare(
                        ctx,
                        &store_context,
                        table_url,
                        &metadata,
                        output_schema.clone(),
                    )
                    .await?
            }
            ProcedureCommitOperation::CherryPick(source) => {
                let snapshot = source.resolve(&metadata)?;
                // Retry the same source snapshot even if another writer reuses the WAP ID.
                *source = CherryPick::Snapshot(snapshot.snapshot_id);
                crate::procedure::cherrypick::prepare(
                    &store_context,
                    table_url,
                    &metadata,
                    snapshot,
                    output_schema.clone(),
                    commit_mode.uses_catalog_commit(),
                )
                .await?
            }
            ProcedureCommitOperation::AddFiles(operation) => {
                operation
                    .prepare(
                        ctx,
                        &store_context,
                        table_url,
                        &metadata,
                        crate::procedure::add_files::ImportOutput::AddFiles(output_schema.clone()),
                    )
                    .await?
            }
            ProcedureCommitOperation::ExpireSnapshots(operation) => {
                let prepared = operation
                    .prepare(ctx, &store_context, table_url, &metadata)
                    .await?;
                expiration = Some(prepared.expiration);
                PreparedSnapshotOperation {
                    changed: !prepared.updates.is_empty(),
                    requirements: prepared.requirements,
                    updates: prepared.updates,
                    staged_files: vec![],
                    output: crate::procedure::expire_snapshots::output(
                        output_schema.clone(),
                        [0; 6],
                    )?,
                }
            }
            ProcedureCommitOperation::Snapshot(operation) => {
                operation.prepare(table_url, &metadata, output_schema.clone())?
            }
            ProcedureCommitOperation::RewriteManifests(operation) => {
                let prepared = operation
                    .prepare(&store_context, table_url, &metadata, output_schema.clone())
                    .await?;
                PreparedSnapshotOperation {
                    changed: !prepared.updates.is_empty(),
                    requirements: prepared.requirements,
                    updates: prepared.updates,
                    staged_files: prepared.manifests,
                    output: prepared.output,
                }
            }
            ProcedureCommitOperation::RewritePositionDeleteFiles(operation) => {
                let prepared = operation
                    .prepare(
                        ctx,
                        &store_context,
                        table_url,
                        &metadata,
                        output_schema.clone(),
                    )
                    .await?;
                staged_delete_cleanup = Some(prepared.cleanup);
                _staged_delete_guard = Some(prepared.cleanup_guard);
                prepared.operation
            }
        };
        if !prepared.changed {
            return Ok(prepared.output);
        }

        let mut requirements = catalog_requirements(&metadata, &prepared.requirements, &[]);
        let mut updates = prepared.updates.clone();
        let catalog_commit = if commit_mode.uses_catalog_commit() {
            let table = catalog_table.as_ref().ok_or_else(|| {
                DataFusionError::Internal(
                    "missing catalog table for Iceberg procedure commit".to_string(),
                )
            })?;
            let context = active_context.ok_or_else(|| {
                DataFusionError::Internal(
                    "missing lakehouse context for Iceberg procedure commit".to_string(),
                )
            })?;
            Some((table, context))
        } else {
            None
        };
        if let (Some(_), ProcedureCommitOperation::Stats(stats)) = (&catalog_commit, &operation) {
            stats.guard_catalog_commit(&metadata, &mut requirements, &mut updates);
        }
        let mut cleanup = if matches!(&operation, ProcedureCommitOperation::Stats(_)) {
            stage_files(&store_context, &prepared.staged_files, |path| {
                store_context.statistics_object(ctx, path)
            })
            .await?
        } else if let Some(cleanup) = staged_delete_cleanup.take() {
            cleanup
        } else {
            stage_manifests(&store_context, &prepared.staged_files).await?
        };
        let mut use_metadata_location_fallback = commit_mode.uses_metadata_location_update();
        if let Some((table, context)) = catalog_commit {
            cleanup.publication_started();
            let result = IcebergCatalogCommitCoordinator::new(ctx, table)
                .commit(context, requirements, updates)
                .await;
            let outcome = match result {
                Ok(outcome) => outcome,
                Err(DataFusionError::External(error))
                    if matches!(
                        error.downcast_ref::<sail_catalog::error::CatalogError>(),
                        Some(sail_catalog::error::CatalogError::CommitRejected(_))
                    ) =>
                {
                    cleanup.cleanup().await;
                    // A task retry would resolve the procedure arguments again
                    // and could publish a different snapshot for the same WAP ID.
                    return Err(NonRetryableError::wrap(DataFusionError::External(error)));
                }
                Err(error) => return Err(error),
            };
            match outcome {
                CatalogCommitOutcome::Committed(committed) => {
                    if is_expiration {
                        validate_expiration_response(
                            &committed,
                            &metadata,
                            &prepared.updates,
                            metadata_location.as_deref(),
                            &store_context,
                            table_url,
                        )?;
                    }
                    cleanup.disarm();
                    return finish_expiration(
                        ctx,
                        table_url,
                        table_properties,
                        lakehouse_table,
                        &store_context,
                        expiration,
                        strict_catalog.as_ref(),
                        prepared.output,
                    )
                    .await;
                }
                CatalogCommitOutcome::Conflict => {
                    cleanup.cleanup().await;
                    if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                        continue;
                    }
                    return Err(procedure_commit_conflict());
                }
                CatalogCommitOutcome::NotSupported
                    if matches!(
                        commit_mode,
                        IcebergCatalogCommitMode::CompatibilityCatalogCommit
                    ) =>
                {
                    cleanup.publication_did_not_happen();
                    use_metadata_location_fallback = true;
                }
                CatalogCommitOutcome::NotSupported => {
                    cleanup.cleanup().await;
                    return plan_err!(
                        "Iceberg catalog commit is not supported by the resolved catalog authority"
                    );
                }
            }
        }

        // These checks cannot publish. Await cleanup on failure rather than relying on Drop.
        let local_preparation = async {
            let base_codec = BaseMetadataCodec::capture(Some(&metadata))?;
            let current_version = metadata_file_version_from_path(&metadata_file).unwrap_or(0);
            let next_version = current_version.checked_add(1).ok_or_else(|| {
                DataFusionError::Execution("Iceberg metadata version overflow".into())
            })?;
            if !use_metadata_location_fallback
                && !metadata_files_from_version(&store_context, next_version)
                    .await?
                    .is_empty()
            {
                return Ok(None);
            }
            apply_snapshot_updates(
                table_url,
                &mut metadata,
                &prepared.updates,
                metadata_location.as_deref().map_or(
                    PreviousMetadataFile::ObjectPath(&metadata_file),
                    PreviousMetadataFile::CatalogLocation,
                ),
            )?;
            let style = if use_metadata_location_fallback {
                MetadataFileStyle::Unique
            } else {
                MetadataFileStyle::Versioned(base_codec)
            };
            MetadataFileCommit::prepare_update(table_url, &mut metadata, next_version, style)
                .map(Some)
        }
        .await;
        let (prepared_metadata, expired) = match local_preparation {
            Ok(Some(prepared_metadata)) => prepared_metadata,
            Ok(None) => {
                cleanup.cleanup().await;
                if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                    continue;
                }
                return Err(procedure_commit_conflict());
            }
            Err(error) => {
                cleanup.cleanup().await;
                return Err(error);
            }
        };
        // A versioned metadata Create can itself publish, even if its acknowledgement is lost.
        if !use_metadata_location_fallback {
            cleanup.publication_started();
        }
        match prepared_metadata.write(&store_context).await {
            Ok(MetadataWriteOutcome::Written) => {
                if use_metadata_location_fallback {
                    cleanup.register_at(
                        std::sync::Arc::clone(prepared_metadata.target_store(&store_context)),
                        prepared_metadata.path().clone(),
                    );
                }
            }
            Ok(MetadataWriteOutcome::Conflict) => {
                cleanup.cleanup().await;
                if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                    continue;
                }
                return Err(procedure_commit_conflict());
            }
            Err(error) => {
                if use_metadata_location_fallback {
                    cleanup.cleanup().await;
                }
                return Err(error);
            }
        }
        cleanup.publication_started();
        if let Some(table) = catalog_table.as_ref()
            && (use_metadata_location_fallback
                || matches!(commit_mode, IcebergCatalogCommitMode::Filesystem))
            && let Err(error) = IcebergCatalogCommitCoordinator::new(ctx, table)
                .update_metadata_location(
                    strict_catalog
                        .as_ref()
                        .map(|table| table.status.display_properties.as_slice())
                        .unwrap_or(table_properties),
                    recorded_metadata_location.as_deref(),
                    prepared_metadata.location(),
                    use_metadata_location_fallback.then_some(&metadata),
                )
                .await
        {
            // A unique metadata file is not published until its pointer CAS succeeds.
            // All other errors (including unknown commit state) preserve every artifact.
            if use_metadata_location_fallback && is_catalog_conflict(&error) {
                cleanup.cleanup().await;
                if attempt < MAX_PROCEDURE_COMMIT_RETRIES {
                    continue;
                }
                return Err(procedure_commit_conflict());
            }
            return Err(prepared_metadata.catalog_publication_error(error));
        }
        cleanup.disarm();
        if prepared_metadata.write_hint(&store_context).await {
            expired.delete(&store_context).await;
        }
        return finish_expiration(
            ctx,
            table_url,
            table_properties,
            lakehouse_table,
            &store_context,
            expiration,
            strict_catalog.as_ref(),
            prepared.output,
        )
        .await;
    }
    Err(procedure_commit_conflict())
}

async fn finish_expiration(
    ctx: &TaskContext,
    url: &url::Url,
    properties: &[(String, String)],
    table: Option<&sail_common_datafusion::catalog::LakehouseExecutionContext>,
    store: &StoreContext,
    expiration: Option<Expiration>,
    expected_catalog: Option<&sail_catalog::lakehouse::LakehouseResolvedTable>,
    output: RecordBatch,
) -> Result<RecordBatch> {
    match expiration {
        None => Ok(output),
        Some(expiration) => {
            let current = async {
                let fresh_store = ctx
                    .runtime_env()
                    .object_store_registry
                    .get_store(url)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                if !std::sync::Arc::ptr_eq(&fresh_store, &store.base) {
                    return plan_err!("Iceberg object-store access changed after expiration");
                }
                let pointer = if let Some(expected) = expected_catalog {
                    let fresh = IcebergCatalogCommitCoordinator::load_gc_table(
                        ctx,
                        &expected.execution.catalog_table,
                    )
                    .await?;
                    validate_expiration_binding(expected, &fresh)?;
                    if matches!(
                        fresh.execution.commit,
                        sail_common_datafusion::catalog::CommitAuthority::Filesystem
                    ) {
                        None
                    } else {
                        let pointer =
                            metadata_location_from_properties(&fresh.status.display_properties)
                                .ok_or_else(|| {
                                    DataFusionError::Execution(
                                "Missing authoritative Iceberg metadata pointer after expiration"
                                    .into(),
                            )
                                })?;
                        Some(pointer)
                    }
                } else {
                    let mode = IcebergCatalogCommitMode::resolve(
                        table,
                        &CatalogTableInfo::default(),
                        properties,
                    )?;
                    if !matches!(mode, IcebergCatalogCommitMode::Filesystem) {
                        return plan_err!(
                            "Iceberg expiration has no authoritative catalog binding"
                        );
                    }
                    None
                };
                let file = match pointer.as_deref() {
                    Some(location) => crate::procedure::expire_snapshots::checked_metadata_pointer(
                        store, url, location,
                    )?
                    .to_string(),
                    None => crate::table::find_latest_metadata_file(&store.base, url).await?,
                };
                let bytes = load_registered_metadata(
                    &ctx.runtime_env(),
                    &store.base,
                    pointer.as_deref(),
                    &file,
                )
                .await?;
                TableMetadata::from_json(&bytes)
                    .map_err(|error| DataFusionError::External(Box::new(error)))
            }
            .await;
            expiration
                .finish(ctx, store, url, current, output.schema())
                .await
        }
    }
}

fn validate_expiration_context(
    expected: &sail_common_datafusion::catalog::LakehouseExecutionContext,
    fresh: &sail_common_datafusion::catalog::LakehouseExecutionContext,
) -> Result<()> {
    if expected.catalog_provider_id != fresh.catalog_provider_id
        || expected.catalog_table != fresh.catalog_table
        || !crate::procedure::table::same_table_identity(
            &expected.table_identity,
            &fresh.table_identity,
        )
        || expected.authority != fresh.authority
        || expected.pointer != fresh.pointer
        || expected.commit != fresh.commit
        || expected.format != fresh.format
        || expected.versioned_catalog != fresh.versioned_catalog
        || expected.governance != fresh.governance
    {
        return plan_err!("Iceberg expiration catalog binding or authority changed");
    }
    Ok(())
}

fn validate_expiration_binding(
    expected: &sail_catalog::lakehouse::LakehouseResolvedTable,
    fresh: &sail_catalog::lakehouse::LakehouseResolvedTable,
) -> Result<()> {
    validate_expiration_context(&expected.execution, &fresh.execution)?;
    if expected
        .status
        .location
        .as_deref()
        .map(crate::procedure::expire_snapshots::strip_trailing_slashes)
        != fresh
            .status
            .location
            .as_deref()
            .map(crate::procedure::expire_snapshots::strip_trailing_slashes)
    {
        return plan_err!("Iceberg expiration catalog storage location changed");
    }
    Ok(())
}

fn validate_expiration_response(
    committed: &crate::catalog_support::commit::CatalogCommittedTable,
    base: &TableMetadata,
    updates: &[crate::spec::TableUpdate],
    previous: Option<&str>,
    store: &StoreContext,
    url: &url::Url,
) -> Result<()> {
    let validate = || -> Result<()> {
        let pointer = committed
            .metadata_location()
            .filter(|pointer| !pointer.is_empty())
            .ok_or_else(|| {
                DataFusionError::Execution("Missing expiration commit pointer".into())
            })?;
        crate::procedure::expire_snapshots::checked_metadata_pointer(store, url, pointer)?;
        if Some(pointer) == previous {
            return plan_err!("Expiration response did not publish a new metadata pointer");
        }
        let value = committed
            .payload()
            .and_then(|payload| payload.get("metadata"))
            .ok_or_else(|| {
                DataFusionError::Execution("Missing expiration commit metadata".into())
            })?;
        let current = TableMetadata::from_json(
            &serde_json::to_vec(value)
                .map_err(|error| DataFusionError::External(Box::new(error)))?,
        )
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        if current.table_uuid != base.table_uuid
            || !crate::procedure::expire_snapshots::same_table_location(
                &current.location,
                &base.location,
            )
        {
            return plan_err!("Expiration response changed the table identity");
        }
        use std::collections::HashSet;

        use crate::spec::TableUpdate;
        for update in updates {
            let applied = match update {
                TableUpdate::RemoveSnapshots { snapshot_ids } => {
                    let removed: HashSet<i64> = snapshot_ids.iter().copied().collect();
                    !current
                        .snapshots
                        .iter()
                        .any(|snapshot| removed.contains(&snapshot.snapshot_id))
                }
                TableUpdate::RemoveSnapshotRef { ref_name } => !current.refs.contains_key(ref_name),
                TableUpdate::RemoveStatistics { snapshot_id } => !current
                    .statistics
                    .iter()
                    .any(|file| file.snapshot_id == *snapshot_id),
                TableUpdate::RemovePartitionStatistics { snapshot_id } => !current
                    .partition_statistics
                    .iter()
                    .any(|file| file.snapshot_id == *snapshot_id),
                TableUpdate::RemoveSchemas { schema_ids } => {
                    let removed: HashSet<i32> = schema_ids.iter().copied().collect();
                    !current
                        .schemas
                        .iter()
                        .any(|schema| removed.contains(&schema.schema_id()))
                }
                TableUpdate::RemovePartitionSpecs { spec_ids } => {
                    let removed: HashSet<i32> = spec_ids.iter().copied().collect();
                    !current
                        .partition_specs
                        .iter()
                        .any(|spec| removed.contains(&spec.spec_id()))
                }
                _ => false,
            };
            if !applied {
                return plan_err!("Expiration response did not apply requested removals");
            }
        }
        Ok(())
    };
    validate().map_err(|error| {
        DataFusionError::External(Box::new(
            sail_catalog::error::CatalogError::CommitStateUnknown(
                format!("Unconfirmed expiration publication: {error}").into(),
            ),
        ))
    })
}

fn procedure_commit_conflict() -> DataFusionError {
    DataFusionError::Execution(format!(
        "Iceberg procedure commit failed after {MAX_PROCEDURE_COMMIT_RETRIES} retries due to concurrent metadata updates"
    ))
}

pub(crate) async fn stage_manifests(
    store: &StoreContext,
    files: &[(String, Vec<u8>)],
) -> Result<CreatedPathCleanup> {
    stage_files(store, files, |path| {
        let (base, object_path) = store.resolve(path)?;
        Ok((base.clone(), object_path))
    })
    .await
}

async fn stage_files(
    store: &StoreContext,
    files: &[(String, Vec<u8>)],
    resolve: impl Fn(&str) -> Result<(std::sync::Arc<dyn object_store::ObjectStore>, Path)>,
) -> Result<CreatedPathCleanup> {
    let mut cleanup = CreatedPathCleanup::new(store.clone());
    for (path, bytes) in files {
        let (base, path) = resolve(path)?;
        match base
            .put_opts(
                &path,
                bytes.clone().into(),
                object_store::PutOptions {
                    mode: object_store::PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => cleanup.register_at(base, path),
            Err(error) => {
                cleanup.cleanup().await;
                return Err(error.into());
            }
        }
    }
    Ok(cleanup)
}

#[cfg(test)]
mod catalog_tests;

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use datafusion::execution::TaskContext;
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;
    use crate::io::test_store::{PutFault, TestStore};
    use crate::procedure::rewrite_manifests::tests::{
        entry, operation, output_schema, rewrite_fixture,
    };
    use crate::spec::FormatVersion;

    #[tokio::test]
    async fn rest_procedure_uses_the_metadata_authority_and_detects_later_moves() -> Result<()> {
        let (_, ctx, _, mut metadata) = commit_fixture(None, false, false).await;
        let friendly = url::Url::parse(
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item.Lakehouse/Tables/t/",
        )
        .expect("catalog URL");
        let guid = url::Url::parse("abfss://8f0c@onelake.dfs.fabric.microsoft.com/3a1d/Tables/t/")
            .expect("metadata URL");
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        ctx.runtime_env()
            .register_object_store(&guid, store.clone());
        metadata.location = guid.to_string();
        metadata
            .properties
            .insert("write.metadata.path".into(), "custom".into());
        let (root, context) =
            procedure_metadata_root(&ctx, &friendly, &metadata)?.expect("rebound root");
        assert_eq!(root, guid);
        assert!(Arc::ptr_eq(&context.base, &store));
        validate_catalog_write_location(&root, &metadata)?;
        metadata.location = guid.join("../other/").expect("moved URL").to_string();
        assert!(validate_catalog_write_location(&root, &metadata).is_err());
        Ok(())
    }

    fn staged_files() -> Vec<(String, Vec<u8>)> {
        ["one.avro", "two.avro", "snap-list.avro"]
            .into_iter()
            .map(|name| (format!("metadata/{name}"), name.as_bytes().to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn failed_staging_cleans_only_successful_creates_and_preserves_primary_error() {
        for failed in 1..=3 {
            for cleanup_fails in [false, true] {
                let mut injected = TestStore::new(Arc::new(InMemory::new()));
                injected.reject_put_number = Some(failed);
                injected.reject_delete = cleanup_fails.then(|| "two.avro".into());
                let injected = Arc::new(injected);
                let url = url::Url::parse("memory://bucket/table/").expect("URL");
                let store = StoreContext::new(injected.clone(), &url).expect("store");
                let error = stage_manifests(&store, &staged_files())
                    .await
                    .err()
                    .expect("upload failure");
                assert!(error.to_string().contains("injected upload failure"));
                let deletes = injected.deletes.lock().expect("deletes").clone();
                assert_eq!(deletes.len(), failed - 1);
                assert!(
                    !deletes
                        .iter()
                        .any(|path| path.as_ref().ends_with("snap-list.avro"))
                );
                let remaining = injected
                    .inner
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list");
                assert_eq!(remaining.len(), usize::from(cleanup_fails && failed == 3));
                if cleanup_fails && failed == 3 {
                    assert!(remaining[0].location.as_ref().ends_with("two.avro"));
                }
            }
        }
    }

    #[tokio::test]
    async fn staging_create_collision_does_not_delete_the_existing_object() {
        let memory = Arc::new(InMemory::new());
        let injected = Arc::new(TestStore::new(memory.clone()));
        let url = url::Url::parse("memory://bucket/table/").expect("URL");
        let existing = Path::from("table/metadata/two.avro");
        memory
            .put(&existing, b"other writer".to_vec().into())
            .await
            .expect("existing");
        let store = StoreContext::new(injected.clone(), &url).expect("store");
        assert!(stage_manifests(&store, &staged_files()).await.is_err());
        assert_eq!(
            memory
                .get(&existing)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("bytes")
                .as_ref(),
            b"other writer"
        );
        assert_eq!(
            *injected.deletes.lock().expect("deletes"),
            vec![Path::from("table/metadata/one.avro")]
        );
    }

    #[tokio::test]
    async fn canceled_staging_cleans_acknowledged_paths_only() {
        let mut injected = TestStore::new(Arc::new(InMemory::new()));
        injected.fault = Some(("two.avro".into(), PutFault::Pause));
        let injected = Arc::new(injected);
        let store = StoreContext::new(
            injected.clone(),
            &url::Url::parse("memory://bucket/table/").expect("URL"),
        )
        .expect("store");
        let task = tokio::spawn(async move {
            let _cleanup = stage_manifests(&store, &staged_files()).await;
        });
        injected.paused.notified().await;
        task.abort();
        assert!(task.await.expect_err("canceled").is_cancelled());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if injected
                    .inner
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list")
                    .is_empty()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cleanup completed");
        assert_eq!(
            *injected.deletes.lock().expect("deletes"),
            vec![Path::from("table/metadata/one.avro")]
        );
    }

    pub(super) async fn commit_fixture(
        fault: Option<PutFault>,
        reject_list: bool,
        invalid_codec: bool,
    ) -> (Arc<TestStore>, TaskContext, url::Url, TableMetadata) {
        let (store, url, mut metadata, _) = rewrite_fixture(
            FormatVersion::V2,
            vec![
                (0, vec![entry(1, FormatVersion::V2)]),
                (0, vec![entry(2, FormatVersion::V2)]),
            ],
            false,
        )
        .await;
        if invalid_codec {
            metadata
                .properties
                .insert("write.metadata.compression-codec".into(), "invalid".into());
        }
        store
            .prefixed
            .put(
                &Path::from("metadata/v1.metadata.json"),
                metadata.to_json().expect("json").into(),
            )
            .await
            .expect("metadata");
        let mut injected = TestStore::new(store.base);
        injected.fault = fault.map(|fault| ("v2.metadata.json".into(), fault));
        injected.reject_list_after_put = reject_list;
        let injected = Arc::new(injected);
        let ctx = TaskContext::default();
        ctx.runtime_env()
            .register_object_store(&url, injected.clone());
        (injected, ctx, url, metadata)
    }

    #[tokio::test]
    async fn local_prepublication_failures_await_cleanup() {
        for invalid_codec in [false, true] {
            let (injected, ctx, url, _) = commit_fixture(None, !invalid_codec, invalid_codec).await;
            let before = injected
                .inner
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list");
            let error =
                commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema())
                    .await
                    .expect_err("local failure");
            assert!(
                error.to_string().contains(if invalid_codec {
                    "codec"
                } else {
                    "injected listing failure"
                }),
                "{error}"
            );
            assert_eq!(
                injected
                    .inner
                    .list(None)
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list"),
                before
            );
            assert_eq!(injected.deletes.lock().expect("deletes").len(), 2);
        }
    }

    #[tokio::test]
    async fn metadata_collision_without_readback_preserves_artifacts_and_is_terminal() {
        let (injected, ctx, url, _) = commit_fixture(Some(PutFault::Collision), false, false).await;
        let before = injected
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        let error = commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema())
            .await
            .expect_err("unresolved collision");
        assert!(error.to_string().contains("injected Create collision"));
        crate::io::test_store::assert_commit_retryability(&error, true);
        assert_eq!(injected.puts.load(Ordering::SeqCst), 3);
        let deletes = injected.deletes.lock().expect("deletes").clone();
        assert!(deletes.is_empty());
        assert!(
            deletes
                .iter()
                .all(|path| !path.as_ref().ends_with(".metadata.json"))
        );
        assert_eq!(
            injected
                .inner
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
                .len(),
            before.len() + 2
        );
    }

    #[tokio::test]
    async fn metadata_publication_errors_preserve_artifacts_including_lost_ack() {
        for fault in [PutFault::Reject, PutFault::LostAckUnreadable] {
            let (injected, ctx, url, before) = commit_fixture(Some(fault), false, false).await;
            let error =
                commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema())
                    .await
                    .expect_err("publication error");
            assert!(error.to_string().contains("injected"));
            crate::io::test_store::assert_commit_retryability(&error, true);
            let source = match &error {
                DataFusionError::External(source) => Some(source),
                _ => None,
            }
            .expect("external error");
            let unknown = source
                .downcast_ref::<sail_common_datafusion::error::CommitStateUnknownError>()
                .expect("typed unknown");
            let original = std::error::Error::source(unknown).expect("original error");
            assert!(original.is::<object_store::Error>());
            assert!(
                original
                    .source()
                    .expect("I/O source")
                    .is::<std::io::Error>()
            );
            assert_eq!(
                injected.puts.load(Ordering::SeqCst),
                3,
                "one publication attempt"
            );
            assert!(injected.deletes.lock().expect("deletes").is_empty());
            let store = StoreContext::new(injected.inner.clone(), &url).expect("store");
            let metadata = store
                .prefixed
                .get(&Path::from("metadata/v2.metadata.json"))
                .await;
            if matches!(fault, PutFault::LostAckUnreadable) {
                let metadata = TableMetadata::from_json(
                    &metadata
                        .expect("published metadata")
                        .bytes()
                        .await
                        .expect("bytes"),
                )
                .expect("metadata");
                assert_ne!(metadata.current_snapshot_id, before.current_snapshot_id);
                let files = crate::table::files::collect_live_files(&store, &metadata, 1, |file| {
                    Ok(Some(file.file_path))
                })
                .await
                .expect("published files are readable");
                assert_eq!(files.len(), 2);
            } else {
                assert!(metadata.is_err());
            }
        }
    }

    #[tokio::test]
    async fn exact_versioned_readback_publishes_once_and_preserves_rewritten_files() {
        let (injected, ctx, url, before) =
            commit_fixture(Some(PutFault::LostAck), false, false).await;
        let output = commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema())
            .await
            .expect("exact readback resolves publication");
        assert_eq!(output.num_rows(), 1);
        assert_eq!(injected.puts.load(Ordering::SeqCst), 5);
        assert!(injected.artifact_deletes(&url, 1).is_empty());
        let reader = StoreContext::new(injected.inner.clone(), &url).expect("reader");
        let bytes = reader
            .prefixed
            .get(&Path::from("metadata/v2.metadata.json"))
            .await
            .expect("published metadata")
            .bytes()
            .await
            .expect("bytes");
        let metadata = TableMetadata::from_json(&bytes).expect("metadata");
        assert_ne!(metadata.current_snapshot_id, before.current_snapshot_id);
        let files = crate::table::files::collect_live_files(&reader, &metadata, 1, |file| {
            Ok(Some(file.file_path))
        })
        .await
        .expect("readable files");
        assert_eq!(files.len(), 2);
    }

    #[tokio::test]
    async fn observed_versioned_create_survives_cross_codec_collision_and_listing_failure() {
        use sail_common_datafusion::error::CommitStateUnknownError;

        for listing_failure in [false, true] {
            let (injected, ctx, url, before) =
                commit_fixture(Some(PutFault::PauseAfterWrite), false, false).await;
            let reader_store =
                StoreContext::new(injected.inner.clone(), &url).expect("reader store");
            let task = tokio::spawn(async move {
                commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema()).await
            });
            injected.paused.notified().await;
            // Create has published, but the committer has not done its post-create listing.
            let own_path = Path::from("metadata/v2.metadata.json");
            let observed = reader_store
                .prefixed
                .get(&own_path)
                .await
                .expect("discoverable metadata")
                .bytes()
                .await
                .expect("metadata bytes");
            let metadata = TableMetadata::from_json(&observed).expect("reader metadata");
            assert_ne!(metadata.current_snapshot_id, before.current_snapshot_id);
            let files_before =
                crate::table::files::collect_live_files(&reader_store, &metadata, 1, |file| {
                    Ok(Some(file.file_path))
                })
                .await
                .expect("reader follows published manifests");
            assert_eq!(files_before.len(), 2);
            if listing_failure {
                injected.reject_list.store(true, Ordering::SeqCst);
            } else {
                let other_path = "metadata/v2.gz.metadata.json";
                let bytes = crate::table::metadata_loader::encode_metadata_file(
                    other_path,
                    &before.to_json().expect("metadata"),
                )
                .expect("gzip metadata");
                reader_store
                    .prefixed
                    .put_opts(
                        &Path::from(other_path),
                        bytes.into(),
                        object_store::PutOptions {
                            mode: object_store::PutMode::Create,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("competing codec publication");
            }
            injected.resume.notify_one();
            let error = task
                .await
                .expect("commit task")
                .expect_err("uncertain publication");
            assert!(
                matches!(&error, DataFusionError::External(source) if source.downcast_ref::<CommitStateUnknownError>().is_some()),
                "{error}"
            );
            crate::io::test_store::assert_commit_retryability(&error, true);
            assert_eq!(
                injected.puts.load(Ordering::SeqCst),
                3,
                "must not retry uncertain publication"
            );
            assert!(injected.deletes.lock().expect("deletes").is_empty());
            assert_eq!(
                reader_store
                    .prefixed
                    .get(&own_path)
                    .await
                    .expect("own metadata preserved")
                    .bytes()
                    .await
                    .expect("bytes"),
                observed
            );
            let files_after =
                crate::table::files::collect_live_files(&reader_store, &metadata, 1, |file| {
                    Ok(Some(file.file_path))
                })
                .await
                .expect("observed snapshot remains readable");
            assert_eq!(files_after, files_before);
        }
    }

    #[tokio::test]
    async fn canceled_metadata_publication_preserves_staged_manifests() {
        let (injected, ctx, url, _) = commit_fixture(Some(PutFault::Pause), false, false).await;
        let before = injected
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
            .len();
        let task = tokio::spawn(async move {
            commit_snapshot_operation(&ctx, &url, &[], None, operation(), output_schema()).await
        });
        injected.paused.notified().await;
        task.abort();
        assert!(task.await.expect_err("canceled").is_cancelled());
        tokio::task::yield_now().await;
        assert!(injected.deletes.lock().expect("deletes").is_empty());
        assert_eq!(
            injected
                .inner
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .expect("list")
                .len(),
            before + 2
        );
    }
}
