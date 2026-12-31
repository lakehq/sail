// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    CreateTableColumnOptions, CreateTableMode, CreateTableOptions, StageTableOptions,
};
use sail_common::runtime::HandleExt;
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, TableAccessCleanupGuard, TableKind, TableReplacement,
    canonical_storage_key,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureCall;
use sail_object_store::onelake_workspace;

use super::add_files::{AddFiles, ImportOutput, catalog_directory_url, supports_import_format};
use super::arguments::{
    optional_bool, optional_i32, optional_string, optional_string_map, required_string, table_name,
};
use super::descriptor::IcebergProcedureType;
use super::snapshot::operation::PreparedSnapshotOperation;
use super::snapshot::stage_manifests;
use crate::datasource::type_converter::arrow_schema_to_iceberg;
use crate::io::{StoreContext, is_onelake_location};
use crate::lake_source::create_table_partition_spec;
use crate::operations::bootstrap::empty_table_metadata;
use crate::operations::metadata_commit::{
    BaseMetadataCodec, MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome,
    apply_snapshot_actions,
};
use crate::schema_evolution::SchemaEvolver;
use crate::spec::TableMetadata;
use crate::spec::name_mapping::DEFAULT_SCHEMA_NAME_MAPPING;
use crate::table::metadata_loader::ensure_new_table_location;

mod registration;

fn catalog_error(error: CatalogError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

pub(crate) async fn execute(
    ctx: &Arc<TaskContext>,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    let invocation = &call.invocation;
    let migrate = match IcebergProcedureType::parse(&invocation.procedure.name) {
        Some(IcebergProcedureType::Migrate) => true,
        Some(IcebergProcedureType::Snapshot) => false,
        _ => return plan_err!("Expected a table migration procedure"),
    };
    let manager = ctx.extension::<CatalogManager>()?;
    let destination = table_name(&required_string(invocation, "table")?)?;
    let destination_catalog = destination
        .first()
        .ok_or_else(|| DataFusionError::Plan("Missing destination catalog".into()))?;
    let source = if migrate {
        destination.clone()
    } else {
        table_name(&required_string(invocation, "source_table")?)?
    };
    let parallelism = optional_i32(invocation, "parallelism")?.unwrap_or(1);
    if parallelism <= 0 {
        return plan_err!("Parallelism should be larger than 0");
    }
    let status = manager.get_table(&source).await.map_err(catalog_error)?;
    let TableKind::Table {
        columns,
        location: Some(source_location),
        format,
        bucket_by,
        properties,
        partition_by,
        comment,
        is_external,
        ..
    } = &status.kind
    else {
        return plan_err!("Migration source must be a stored file table");
    };
    if !supports_import_format(format) {
        return plan_err!("Unsupported migration source format: {format}");
    }
    if let Some(bucket) = bucket_by {
        return plan_err!(
            "Cannot create an Iceberg table from a bucketed source table: {} buckets, bucket columns: [{}]",
            bucket.num_buckets,
            bucket.columns.join(", ")
        );
    }
    if columns.is_empty() {
        return plan_err!("Migration requires an explicit source schema");
    }
    for column in columns {
        if column.default.is_some()
            || column.generated_always_as.is_some()
            || column.identity.is_some()
        {
            return plan_err!(
                "Cannot import column {} with a default, generation expression, or identity",
                column.name
            );
        }
    }
    for (key, value) in properties {
        let key = key.to_ascii_lowercase();
        if key == "transactional" && value.eq_ignore_ascii_case("true") {
            return plan_err!("Cannot import a transactional source table");
        }
        match key.as_str() {
            "option.basepath" => {
                return plan_err!("Migration does not support source option {key}");
            }
            "option.pathglobfilter" | "option.path_glob_filter" if !value.is_empty() => {
                return plan_err!("Migration does not support source option {key}");
            }
            "option.recursivefilelookup" if !value.eq_ignore_ascii_case("false") => {
                return plan_err!("Migration does not support source option {key}");
            }
            _ => {}
        }
    }
    let mut properties = properties.iter().cloned().collect::<BTreeMap<_, _>>();
    // A file table does not use Iceberg name mappings. Generate one for its
    // imported schema unless the procedure caller explicitly supplies one.
    for key in [
        DEFAULT_SCHEMA_NAME_MAPPING,
        "path",
        "transient_lastDdlTime",
        "serialization.format",
        "provider",
        "location",
    ] {
        properties.remove(key);
    }
    if !migrate {
        for key in [
            "write.metadata.path",
            "write.folder-storage.path",
            "write.object-storage.path",
            "write.data.path",
        ] {
            properties.remove(key);
        }
    }
    properties.extend(optional_string_map(invocation, "properties")?.unwrap_or_default());
    let source_url = catalog_directory_url(source_location.clone())?;
    let property_location = properties.remove("location");
    let location = if migrate {
        properties.insert("migrated".into(), "true".into());
        property_location
    } else {
        properties.insert("gc.enabled".into(), "false".into());
        properties.insert("snapshot".into(), "true".into());
        optional_string(invocation, "location")?.or(property_location)
    };
    let location = location
        .map(sail_data_source::resolve_table_url)
        .transpose()?
        .or_else(|| migrate.then(|| source_url.clone()));
    if let Some(url) = &location {
        check_location(migrate, &source_url, url)?;
    }
    // Spark file-table schemas place partition columns after the data columns, in spec order.
    let mut columns = columns.iter().collect::<Vec<_>>();
    columns.sort_by_cached_key(|column| partition_by.iter().position(|p| p.column == column.name));
    let iceberg_schema = SchemaEvolver::assign_schema_field_ids(&arrow_schema_to_iceberg(
        &Schema::new(columns.iter().map(|c| c.field()).collect::<Vec<_>>()),
    )?)?;
    for key in properties.keys() {
        if let Some(column) = key.strip_prefix("write.metadata.metrics.column.")
            && iceberg_schema.field_id_by_name(column).is_none()
        {
            return plan_err!("Invalid metrics config: column {column} does not exist");
        }
    }
    let spec = create_table_partition_spec(&iceberg_schema, partition_by)?;
    if let Some(comment) = comment {
        properties
            .entry("comment".into())
            .or_insert_with(|| comment.clone());
    }
    let properties = crate::lake_source::iceberg_table_properties_from_catalog_create(
        properties.into_iter().collect(),
    )?;

    let options = CreateTableOptions {
        columns: columns
            .iter()
            .map(|c| CreateTableColumnOptions {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                metadata: c.metadata.clone(),
                comment: c.comment.clone(),
                default: c.default.clone(),
                generated_always_as: c.generated_always_as.clone(),
                identity: c.identity.clone(),
            })
            .collect(),
        comment: comment.clone(),
        constraints: vec![],
        location: location.as_ref().map(ToString::to_string),
        format: "iceberg".into(),
        partition_by: partition_by.clone(),
        sort_by: vec![],
        bucket_by: None,
        cluster_by: None,
        mode: if migrate {
            CreateTableMode::Replace
        } else {
            CreateTableMode::Create
        },
        properties,
        is_external: !migrate || *is_external,
        is_write_precondition: false,
    };
    let backup = if migrate {
        let backup = optional_string(invocation, "backup_table_name")?
            .unwrap_or_else(|| format!("{}_BACKUP_", status.name));
        if backup.is_empty() || backup == status.name {
            return plan_err!("Invalid migration backup name: {backup}");
        }
        Some(backup)
    } else {
        None
    };
    let drop_backup = optional_bool(invocation, "drop_backup")?.unwrap_or(false);
    let registration = manager
        .catalog_capabilities(destination_catalog)
        .map_err(catalog_error)?
        .contains(&sail_catalog::lakehouse::LakehouseCapability::IcebergImportRegistration);
    let schema = invocation.procedure.schema();
    let output_schema = if migrate {
        ImportOutput::Migrate {
            schema,
            marks_backup_atomically: !registration && !drop_backup,
        }
    } else {
        ImportOutput::Snapshot(schema)
    };
    let ignore_missing = optional_bool(invocation, "ignore_missing_files")?.unwrap_or(false);
    if registration {
        let url =
            location.ok_or_else(|| DataFusionError::Plan("Missing import location".into()))?;
        let metadata = empty_table_metadata(&url, iceberg_schema, spec, &options.properties)?;
        let runtime = ctx.runtime_handle();
        let ctx = Arc::clone(ctx);
        return runtime
            .primary()
            .spawn_detached(async move {
                registration::import(
                    &ctx,
                    registration::Import {
                        destination,
                        source,
                        source_kind: status.kind,
                        backup,
                        drop_backup,
                        options,
                        url,
                        metadata,
                        parallelism,
                        ignore_missing,
                        output_schema,
                    },
                )
                .await
            })
            .await
            .map_err(|e| catalog_error(CatalogError::CommitStateUnknown(e.to_string().into())))?;
    }
    let stage = if let Some(name) = backup {
        StageTableOptions::IcebergMigration {
            definition: options,
            source: Box::new(status.kind),
            backup: sail_common_datafusion::catalog::MigrationBackup {
                name,
                retain: !drop_backup,
            },
        }
    } else {
        StageTableOptions::Definition(options)
    };
    let Some(mut staged) = manager
        .stage_table_replacement(&destination, stage)
        .await
        .map_err(catalog_error)?
    else {
        return Err(catalog_error(CatalogError::UnsupportedCapability(
            "atomic Iceberg table replacement".to_string(),
        )));
    };
    let cleanup = sail_catalog::storage_credentials::install_replacement_storage_credentials(
        ctx.as_ref(),
        &destination,
        &mut staged,
    )
    .await
    .map_err(catalog_error)?;
    let mut cleanup_guard = TableAccessCleanupGuard::new(cleanup);
    let replacement = staged.replacement;
    let url = catalog_directory_url(replacement.location.clone())?;
    if location.as_ref() != Some(&url) {
        check_location(migrate, &source_url, &url)?;
    }
    let metadata = if let Some(json) = replacement.authority.rest_metadata() {
        serde_json::from_str(json).map_err(|e| DataFusionError::External(Box::new(e)))?
    } else {
        empty_table_metadata(&url, iceberg_schema, spec, &replacement.property_updates)?
    };
    let (store, prepared) = prepare_import(
        ctx,
        &url,
        &metadata,
        &source,
        parallelism,
        ignore_missing,
        output_schema,
    )
    .await?;
    if let Some(execution) = replacement.authority.execution().cloned() {
        publish_rest_import(
            ctx,
            &store,
            replacement,
            execution,
            metadata,
            prepared,
            cleanup_guard,
        )
        .await
    } else {
        let result =
            publish_path_import(&manager, store, url, replacement, metadata, prepared).await;
        cleanup_guard.run_now();
        result
    }
}

async fn publish_rest_import(
    ctx: &Arc<TaskContext>,
    store: &StoreContext,
    replacement: TableReplacement,
    execution: LakehouseExecutionContext,
    metadata: TableMetadata,
    prepared: PreparedSnapshotOperation,
    mut access_cleanup: TableAccessCleanupGuard,
) -> Result<RecordBatch> {
    use crate::catalog_support::commit::{CatalogCommitOutcome, IcebergCatalogCommitCoordinator};
    let (requirements, mut updates) =
        crate::operations::replacement::rest_table_changes(&replacement, &metadata, &metadata)?;
    updates.extend(prepared.updates);
    let mut cleanup = stage_manifests(store, &prepared.staged_files).await?;
    let runtime = ctx.runtime_handle();
    let ctx = Arc::clone(ctx);
    let publish = async move {
        let coordinator =
            IcebergCatalogCommitCoordinator::new(ctx.as_ref(), &replacement.catalog_table);
        cleanup.publication_started();
        let result = match coordinator.commit(&execution, requirements, updates).await {
            Ok(CatalogCommitOutcome::Committed(response))
                if response.metadata_location().is_some() =>
            {
                Ok(())
            }
            Ok(CatalogCommitOutcome::Committed(_)) => {
                Err(catalog_error(CatalogError::CommitStateUnknown(
                    "Missing snapshot table commit response".to_string().into(),
                )))
            }
            Ok(CatalogCommitOutcome::Conflict | CatalogCommitOutcome::NotSupported) => {
                cleanup.cleanup().await;
                plan_err!("Catalog rejected snapshot table creation")
            }
            Err(error) => {
                if !is_unknown_commit(&error) {
                    cleanup.cleanup().await;
                }
                Err(error)
            }
        };
        access_cleanup.run_now();
        result
    };
    runtime
        .primary()
        .spawn_detached(publish)
        .await
        .map_err(|error| {
            catalog_error(CatalogError::CommitStateUnknown(error.to_string().into()))
        })??;
    Ok(prepared.output)
}

async fn publish_path_import(
    manager: &CatalogManager,
    store: StoreContext,
    url: url::Url,
    mut replacement: TableReplacement,
    mut metadata: TableMetadata,
    prepared: PreparedSnapshotOperation,
) -> Result<RecordBatch> {
    let batch = prepared.output;
    apply_snapshot_actions(&mut metadata, &prepared.updates)?;
    replacement.properties = metadata
        .properties
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let publication = MetadataFileCommit::prepare(
        &url,
        &metadata,
        1,
        MetadataFileStyle::Versioned(BaseMetadataCodec::capture(None)?),
    )?;
    manager
        .publish_table_replacement(
            replacement,
            Box::pin(async move {
                ensure_new_table_location(&store.base, &url).await?;
                let mut cleanup = stage_manifests(&store, &prepared.staged_files).await?;
                cleanup.publication_started();
                match publication.write(&store).await {
                    Ok(MetadataWriteOutcome::Written) => {
                        publication.write_hint(&store).await;
                    }
                    Ok(MetadataWriteOutcome::Conflict) => {
                        cleanup.cleanup().await;
                        return Err(CatalogError::Conflict(
                            "Iceberg metadata already exists".into(),
                        ));
                    }
                    Err(error) => {
                        return Err(CatalogError::CommitStateUnknown(error.to_string().into()));
                    }
                }
                Ok(None)
            }),
        )
        .await
        .map_err(catalog_error)?;
    Ok(batch)
}

async fn prepare_import(
    ctx: &TaskContext,
    url: &url::Url,
    metadata: &TableMetadata,
    source: &[String],
    parallelism: i32,
    ignore_missing: bool,
    output_schema: ImportOutput,
) -> Result<(StoreContext, PreparedSnapshotOperation)> {
    let store = StoreContext::new(ctx.runtime_env().object_store_registry.get_store(url)?, url)?
        .with_runtime(ctx.try_runtime_handle());
    let prepared = AddFiles::for_migration(source.to_vec(), parallelism as usize, ignore_missing)
        .prepare(ctx, &store, url, metadata, output_schema)
        .await?;
    Ok((store, prepared))
}

#[derive(Clone, Copy)]
pub(super) enum SourceScan {
    Snapshot,
    Direct,
    Recursive,
    HivePartitions,
}

// A workspace or item name and a GUID can refer to the same directory.
// Without a catalog mapping, check for overlap as if they do.
fn onelake_may_alias(left: &str, right: &str) -> bool {
    match (uuid::Uuid::try_parse(left), uuid::Uuid::try_parse(right)) {
        (Ok(left), Ok(right)) => left == right,
        (Err(_), Err(_)) => left.eq_ignore_ascii_case(right),
        _ => true,
    }
}

fn onelake_item_path<'a>(url: &url::Url, key: &'a str) -> Result<(&'a str, &'a str)> {
    // HTTPS keys include the workspace. ABFS and WASB bind it in the authority.
    let key = if url.scheme() == "https" {
        key.split_once('/').map_or("", |(_, rest)| rest)
    } else {
        key
    };
    if key.is_empty() {
        return plan_err!("Missing OneLake item for Iceberg metadata overlap check");
    }
    Ok(key.split_once('/').unwrap_or((key, "")))
}

// TODO: Protect retained backups on later changes to write.metadata.path and
// subsequent writes. The migrated table does not record the backup location
// or its external partitions, so this check currently only runs during import.
pub(super) fn check_metadata_location(
    scan: SourceScan,
    source_url: &url::Url,
    directory: &url::Url,
) -> Result<()> {
    // Source partitions can name the same physical store through scheme
    // aliases even when writes require an exact scheme match.
    let onelake = is_onelake_location(source_url) && is_onelake_location(directory);
    if !onelake && canonical_storage_key(source_url) != canonical_storage_key(directory) {
        return Ok(());
    }
    let (source, target) = if source_url.scheme() == "file" {
        (
            sail_data_source::canonical_local_path(source_url)?,
            sail_data_source::canonical_local_path(directory)?,
        )
    } else {
        // Match the decoded listing prefix and the literal remote manifest key.
        let prefix = object_store::path::Path::from_url_path(source_url.path())?;
        let target = crate::utils::url_to_object_path(directory)?;
        let (source, target) = if onelake {
            let (source_item, source) = onelake_item_path(source_url, prefix.as_ref())?;
            let (target_item, target) = onelake_item_path(directory, target.as_ref())?;
            if !onelake_may_alias(
                &onelake_workspace(source_url)?,
                &onelake_workspace(directory)?,
            ) || !onelake_may_alias(source_item, target_item)
            {
                return Ok(());
            }
            (source, target)
        } else {
            (prefix.as_ref(), target.as_ref())
        };
        (
            std::path::PathBuf::from(source),
            std::path::PathBuf::from(target),
        )
    };
    let overlaps = match scan {
        SourceScan::Snapshot => target.starts_with(&source) || source.starts_with(&target),
        SourceScan::Direct => source == target,
        SourceScan::Recursive | SourceScan::HivePartitions => {
            target.strip_prefix(&source).is_ok_and(|relative| {
                relative.iter().all(|part| {
                    let name = part.to_string_lossy();
                    !sail_data_source::listing::utils::is_hidden_path_name(&name)
                        && (matches!(scan, SourceScan::Recursive) || name.contains('='))
                })
            })
        }
    };
    if overlaps {
        return plan_err!("Iceberg metadata directory overlaps files read from the source table");
    }
    Ok(())
}

fn check_location(migrate: bool, source_url: &url::Url, url: &url::Url) -> Result<()> {
    if migrate {
        return Ok(());
    }
    // OneLake endpoint, workspace and item aliases can address the same directory.
    if is_onelake_location(source_url) && is_onelake_location(url) {
        check_metadata_location(SourceScan::Snapshot, source_url, url)?;
    }
    let overlaps = if source_url.as_str().starts_with(url.as_str())
        || url.as_str().starts_with(source_url.as_str())
    {
        true
    } else if source_url.scheme() == "file" && url.scheme() == "file" {
        let source = sail_data_source::canonical_local_path(source_url)?;
        let destination = sail_data_source::canonical_local_path(url)?;
        destination.starts_with(&source) || source.starts_with(&destination)
    } else {
        false
    };
    if overlaps {
        return plan_err!("Snapshot location overlaps the source table location");
    }
    Ok(())
}

fn is_unknown_commit(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(cause) if cause.downcast_ref::<CatalogError>().is_some_and(|error|matches!(error,CatalogError::CommitStateUnknown(_))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_overlap_uses_the_decoded_onelake_workspace()
    -> std::result::Result<(), url::ParseError> {
        let source =
            url::Url::parse("https://onelake.blob.fabric.microsoft.com/A%2520B/lake/src/")?;
        let nested = source.join("metadata/")?;
        assert!(check_metadata_location(SourceScan::Recursive, &source, &nested).is_err());
        let other =
            url::Url::parse("https://onelake.blob.fabric.microsoft.com/A%20B/lake/src/metadata/")?;
        assert!(check_metadata_location(SourceScan::Recursive, &source, &other).is_ok());
        Ok(())
    }

    #[test]
    fn snapshot_rejects_overlapping_onelake_workspace_aliases()
    -> std::result::Result<(), url::ParseError> {
        let source = url::Url::parse("https://onelake.blob.fabric.microsoft.com/Normal/lake/src/")?;
        let alias =
            url::Url::parse("https://onelake.blob.fabric.microsoft.com/%4Eormal/lake/src/")?;
        for target in [alias.clone(), alias.join("nested/")?, alias.join("../")?] {
            assert!(check_location(false, &source, &target).is_err());
        }
        assert!(check_location(false, &source, &alias.join("../sibling/")?).is_ok());
        assert!(check_location(true, &source, &alias).is_ok());
        Ok(())
    }

    #[test]
    fn snapshot_checks_onelake_workspace_and_item_guids() -> std::result::Result<(), url::ParseError>
    {
        let source = url::Url::parse(
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lake.Lakehouse/Files/src/",
        )?;
        let workspace = "00000000-0000-0000-0000-000000000001";
        let item = "00000000-0000-0000-0000-000000000002";
        for alias in [
            format!("{workspace}/lake.Lakehouse"),
            format!("ws/{item}"),
            format!("{workspace}/{item}"),
        ] {
            let target = url::Url::parse(&format!(
                "https://onelake.blob.fabric.microsoft.com/{alias}/Files/src/"
            ))?;
            assert!(check_metadata_location(SourceScan::Direct, &source, &target).is_err());
            assert!(check_location(false, &source, &target.join("metadata/")?).is_err());
            assert!(check_location(false, &target, &source.join("../")?).is_err());
            assert!(check_location(false, &source, &target.join("../sibling/")?).is_ok());
        }
        Ok(())
    }

    #[test]
    fn registered_partition_overlap_checks_onelake_endpoint_aliases()
    -> std::result::Result<(), url::ParseError> {
        let aliases = [
            "https://onelake.blob.fabric.microsoft.com/A%2520B/lake/part/",
            "https://onelake.dfs.fabric.microsoft.com/A%2520B/lake/part/",
            "abfss://A%2520B@onelake.dfs.fabric.microsoft.com/lake/part/",
            "wasbs://A%2520B@onelake.blob.fabric.microsoft.com/lake/part/",
        ];
        for source in aliases {
            let source = url::Url::parse(source)?;
            for target in aliases {
                let target = url::Url::parse(target)?;
                assert!(check_metadata_location(SourceScan::Direct, &source, &target).is_err());
                let nested = target.join("metadata/")?;
                assert!(check_metadata_location(SourceScan::Direct, &source, &nested).is_ok());
                assert!(check_location(false, &source, &nested).is_err());
                let sibling = target.join("../other/")?;
                assert!(check_location(false, &source, &sibling).is_ok());
            }
        }
        Ok(())
    }

    #[test]
    fn filtered_import_checks_storage_aliases() -> std::result::Result<(), url::ParseError> {
        let directory = url::Url::parse("s3://bucket/external/")?;
        for scheme in ["s3", "s3a", "s3n"] {
            let partition = url::Url::parse(&format!("{scheme}://bucket/external/"))?;
            assert!(check_metadata_location(SourceScan::Direct, &partition, &directory).is_err());
            let nested = directory.join("metadata/")?;
            assert!(check_metadata_location(SourceScan::Direct, &partition, &nested).is_ok());
            assert!(check_metadata_location(SourceScan::Recursive, &partition, &nested).is_err());
            let other = url::Url::parse(&format!("{scheme}://other/external/"))?;
            assert!(check_metadata_location(SourceScan::Direct, &other, &directory).is_ok());
        }
        Ok(())
    }
}
