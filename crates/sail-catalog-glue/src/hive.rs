// SPDX-License-Identifier: Apache-2.0

/// Hive-style table creation logic for AWS Glue Data Catalog.
use std::collections::HashMap;

use aws_sdk_glue::Client;
use aws_sdk_glue::error::{DisplayErrorContext, ProvideErrorMetadata};
use aws_sdk_glue::types::{
    Partition, PartitionInput, SerDeInfo, StorageDescriptor, Table, TableInput,
};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::hive_format::{HiveCatalogFormat, HiveStorageFormat};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableOptions, Namespace, PartitionTransform,
};
use sail_common_datafusion::catalog::{TableKind, TableStatus};
use tokio::sync::OwnedMutexGuard;

use crate::data_type::arrow_to_glue_type;
use crate::{GlueCatalogProvider, classify_definitive_mutation_error, no_retry_config};

enum HiveCreateOutcome {
    Created,
    Replaced { is_external: bool },
    AlreadyExists,
}

pub(crate) const SPARK_DATASOURCE_PROVIDER_KEY: &str = "spark.sql.sources.provider";
pub(crate) const SPARK_DATASOURCE_PATH_KEY: &str = "path";

pub(crate) fn uses_spark_datasource_provider(logical_format: &str) -> bool {
    logical_format.eq_ignore_ascii_case("delta") || logical_format.eq_ignore_ascii_case("text")
}

/// Creates a Hive-style table in AWS Glue using the TableInput API.
pub(crate) async fn create_hive_table(
    provider: &GlueCatalogProvider,
    client: &Client,
    database: &Namespace,
    table: &str,
    options: CreateTableOptions,
    lock: OwnedMutexGuard<()>,
) -> CatalogResult<TableStatus> {
    let database_name = GlueCatalogProvider::database_name(database)?;

    // Deferred IF NOT EXISTS is resolved to a strict create before publication.
    // A remaining CreateIfNotExists is an eager write precondition (e.g. append).
    let deferred = options.is_write_precondition
        && !options.mode.ignore_if_exists()
        && is_deferred_hive_format(&options.format)
        && (options.mode.is_replace()
            || !provider.vended_credentials_enabled()
            || !options
                .location
                .as_deref()
                .is_some_and(crate::lake_formation::is_s3_location));
    let mode = options.mode;
    let is_external = options.is_external;
    let (table_input, format_info) = hive_table_input(table, options)?;
    let expected_partitioned_table =
        (deferred && !table_input.partition_keys().is_empty()).then(|| table_input.clone());
    let catalog_id = provider.catalog_id();
    let client = client.clone();
    let db_name = database_name.clone();
    let table_name = table.to_string();
    let if_not_exists = mode.ignore_if_exists();
    let outcome = tokio::spawn(async move {
        let _lock = lock;
        if mode.is_replace() {
            let existing = client
                .get_table()
                .set_catalog_id(catalog_id.clone())
                .database_name(&db_name)
                .name(&table_name)
                .send()
                .await;
            match existing {
                Ok(output) => {
                    let is_external = replace_existing_hive_table(
                        catalog_id,
                        &client,
                        &db_name,
                        &table_name,
                        output.table(),
                        table_input,
                        is_external,
                    )
                    .await?;
                    return Ok(HiveCreateOutcome::Replaced { is_external });
                }
                Err(sdk_err) => {
                    if sdk_err
                        .as_service_error()
                        .is_some_and(|e| e.is_entity_not_found_exception())
                    {
                        if mode.replace_requires_existing() {
                            return Err(CatalogError::NotFound(CatalogObject::Table, table_name));
                        }
                    } else {
                        return Err(CatalogError::External(format!(
                            "Failed to get table during replace: {}",
                            DisplayErrorContext(&sdk_err)
                        )));
                    }
                }
            }
        }

        let create_request = client
            .create_table()
            .set_catalog_id(catalog_id)
            .database_name(&db_name)
            .table_input(table_input);
        let result = if deferred {
            // An SDK retry after a lost response can turn a successful create into
            // AlreadyExists and cause the file commit to roll back published data.
            create_request
                .customize()
                .config_override(no_retry_config())
                .send()
                .await
        } else {
            create_request.send().await
        };

        match result {
            Ok(_) => Ok(HiveCreateOutcome::Created),
            Err(err) if deferred => {
                // A create can still complete after a connection loss, even if a
                // subsequent GetTable returns EntityNotFound. Keep published files.
                Err(classify_definitive_mutation_error(
                    &err,
                    CatalogObject::Database,
                    &db_name,
                    &table_name,
                    "Failed to create table",
                )
                .unwrap_or_else(|| {
                    CatalogError::CommitStateUnknown(
                        format!(
                            "Could not confirm Glue table creation for '{db_name}.{table_name}': {}",
                            DisplayErrorContext(&err)
                        )
                        .into(),
                    )
                }))
            }
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_already_exists_exception()) =>
            {
                if if_not_exists {
                    Ok(HiveCreateOutcome::AlreadyExists)
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table_name,
                    ))
                }
            }
            Err(err) => Err(CatalogError::External(format!(
                "Failed to create table: {}",
                DisplayErrorContext(&err)
            ))),
        }
    })
    .await
    .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))??;

    // A replacement without LOCATION inherits the original table's ownership.
    // Keep the type sent to Glue even if another writer wins the next lookup.
    let committed_external = match outcome {
        HiveCreateOutcome::Replaced { is_external } => is_external,
        _ => is_external,
    };
    let mut status = match outcome {
        HiveCreateOutcome::Replaced { .. } => {
            provider.get_table(database, table).await.map_err(|e| {
                CatalogError::CommitStateUnknown(
                    format!(
                        "Glue table '{database_name}.{table}' was replaced, \
                    but post-replacement lookup failed: {e}"
                    )
                    .into(),
                )
            })
        }
        HiveCreateOutcome::Created if deferred => {
            let lookup = if let Some(expected) = expected_partitioned_table {
                lookup_partitioned_create(provider, database, table, &expected, format_info).await
            } else {
                provider.get_table(database, table).await
            };
            lookup.map_err(|e| {
                CatalogError::CommitStateUnknown(
                    format!(
                        "Glue table '{database_name}.{table}' was created, \
                        but post-creation lookup failed: {e}"
                    )
                    .into(),
                )
            })
        }
        HiveCreateOutcome::Created | HiveCreateOutcome::AlreadyExists => {
            provider.get_table(database, table).await
        }
    }?;
    if deferred && let TableKind::Table { is_external, .. } = &mut status.kind {
        *is_external = committed_external;
    }
    Ok(status)
}

async fn lookup_partitioned_create(
    provider: &GlueCatalogProvider,
    database: &Namespace,
    table: &str,
    expected: &TableInput,
    format: HiveCatalogFormat,
) -> CatalogResult<TableStatus> {
    // Retry the read once without replaying CreateTable. A failed lookup would
    // skip partition registration and leave the published files invisible.
    let resolution = crate::lake_formation::next_resolution();
    let actual = match provider.fetch_table(database, table).await {
        Ok(actual) => actual,
        Err(_) => provider.fetch_table(database, table).await?,
    };
    validate_partition_target(&actual, expected, format)?;
    provider
        .resolved_table_status(database, &actual, resolution)
        .await
}

pub(super) fn validate_partition_target(
    actual: &Table,
    expected: &TableInput,
    format: HiveCatalogFormat,
) -> CatalogResult<()> {
    let matches = expected
        .storage_descriptor()
        .zip(actual.storage_descriptor())
        .is_some_and(|(planned, stored)| {
            expected.table_type() == actual.table_type()
                && planned.location() == crate::provider::raw_table_location(actual)
                && HiveCatalogFormat::from_format(&crate::provider::table_format(actual)).ok()
                    == Some(format)
                && !columns_changed(planned.columns(), stored.columns())
                && !columns_changed(expected.partition_keys(), actual.partition_keys())
                && crate::provider::table_read_options_match(
                    format.logical_format,
                    expected,
                    actual,
                )
        });
    if !matches {
        return Err(CatalogError::Conflict(format!(
            "Glue table '{}' changed before partition registration",
            expected.name()
        )));
    }
    Ok(())
}

fn columns_changed(
    existing: &[aws_sdk_glue::types::Column],
    new: &[aws_sdk_glue::types::Column],
) -> bool {
    existing.len() != new.len()
        || existing.iter().zip(new.iter()).any(|(old_col, new_col)| {
            let old_type = old_col
                .r#type()
                .filter(|s| !s.is_empty())
                .unwrap_or("string");
            let new_type = new_col
                .r#type()
                .filter(|s| !s.is_empty())
                .unwrap_or("string");
            !old_col.name().eq_ignore_ascii_case(new_col.name())
                || !old_type.eq_ignore_ascii_case(new_type)
        })
}

async fn confirm_table_version_unchanged(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
    expected_version_id: Option<&str>,
    require_version_id: bool,
) -> bool {
    if require_version_id && expected_version_id.is_none() {
        return false;
    }
    let Ok(readback) = client
        .get_table()
        .set_catalog_id(catalog_id)
        .database_name(database_name)
        .name(table)
        .send()
        .await
    else {
        return false;
    };
    match expected_version_id {
        Some(expected) => readback.table().and_then(|t| t.version_id()) == Some(expected),
        None => readback.table().is_some(),
    }
}

async fn replace_existing_hive_table(
    catalog_id: Option<String>,
    client: &Client,
    database_name: &str,
    table: &str,
    existing_table: Option<&aws_sdk_glue::types::Table>,
    mut table_input: TableInput,
    is_external: bool,
) -> CatalogResult<bool> {
    let Some(existing_table) = existing_table else {
        return Err(CatalogError::External(format!(
            "Glue GetTable returned an empty table descriptor for '{database_name}.{table}'"
        )));
    };
    if existing_table.table_type().unwrap_or_default() == "VIRTUAL_VIEW" {
        return Err(CatalogError::AlreadyExists(
            CatalogObject::View,
            table.to_string(),
        ));
    }
    let existing_format = crate::provider::table_format(existing_table);
    if !is_deferred_hive_format(&existing_format) {
        return Err(CatalogError::NotSupported(format!(
            "replacing existing '{existing_format}' table in AWS Glue catalog"
        )));
    }
    if !is_external
        && let Some(existing_type) = existing_table.table_type().filter(|s| !s.is_empty())
    {
        table_input.table_type = Some(existing_type.to_string());
    }

    // When partition keys change (especially arity), AWS Glue requires deleting old
    // partitions under the previous PartitionKeys schema before UpdateTable. Snapshot
    // full Partition records so a rejected UpdateTable can restore them if the table
    // still exists at the expected version. AWS Glue has no atomic table-and-partition
    // replace API, so a concurrent table replace racing with pre-drop cannot be rolled
    // back safely and is reported as CommitStateUnknown.
    let mut pre_dropped_partitions: Vec<Partition> = Vec::new();
    if columns_changed(
        existing_table.partition_keys(),
        table_input.partition_keys(),
    ) {
        pre_dropped_partitions =
            list_glue_partitions(client, catalog_id.clone(), database_name, table).await?;
        if !pre_dropped_partitions.is_empty() {
            let old_values: Vec<Vec<String>> = pre_dropped_partitions
                .iter()
                .map(|p| p.values().to_vec())
                .collect();
            crate::provider::drop_glue_partitions(
                client,
                catalog_id.clone(),
                database_name,
                table,
                old_values,
                true,
            )
            .await
            .map_err(|e| {
                CatalogError::CommitStateUnknown(
                    format!(
                        "Failed to drop old Glue partitions before replacing \
                        '{database_name}.{table}': {e}"
                    )
                    .into(),
                )
            })?;
        }
    }

    let expected_version_id = existing_table.version_id().map(str::to_string);
    let committed_external = table_input.table_type() == Some("EXTERNAL_TABLE");
    let mut update = client
        .update_table()
        .set_catalog_id(catalog_id.clone())
        .database_name(database_name)
        .table_input(table_input);
    if let Some(version_id) = &expected_version_id {
        update = update.version_id(version_id.clone());
    }
    // Disable SDK automatic retries so a lost response after server-side commit
    // surfaces as a transport error and enters readback confirmation instead of
    // retrying with a stale version_id into ConcurrentModificationException.
    if let Err(sdk_err) = update
        .customize()
        .config_override(no_retry_config())
        .send()
        .await
    {
        return Err(handle_replace_update_error(
            client,
            catalog_id,
            database_name,
            table,
            expected_version_id.as_deref(),
            pre_dropped_partitions,
            sdk_err,
        )
        .await);
    }

    // Always list and drop any remaining partitions after UpdateTable succeeds,
    // including partitions concurrently registered between pre-drop and UpdateTable
    // (Glue CreatePartition does not increment Table.VersionId).
    //
    // NOTE (out of scope): AWS Glue has no atomic table-and-partition replace API
    // and CreatePartition does not support Table.VersionId fencing. If a concurrent
    // append registers a partition after UpdateTable succeeds and before this listing,
    // that partition can be dropped here. Coordinating table replacement with
    // concurrent partition mutations requires a table-level serialization or fencing
    // protocol across catalog writers, which is out of scope for this change.
    let old_partitions = list_glue_partitions(client, catalog_id.clone(), database_name, table)
        .await
        .map_err(|e| {
            CatalogError::CommitStateUnknown(
                format!(
                    "Glue table '{database_name}.{table}' was replaced, \
                    but existing partitions could not be listed: {e}"
                )
                .into(),
            )
        })?;
    let old_partition_values: Vec<Vec<String>> = old_partitions
        .into_iter()
        .map(|p| p.values().to_vec())
        .collect();
    if !old_partition_values.is_empty()
        && let Err(e) = crate::provider::drop_glue_partitions(
            client,
            catalog_id,
            database_name,
            table,
            old_partition_values,
            true,
        )
        .await
    {
        return Err(CatalogError::CommitStateUnknown(
            format!(
                "Glue table '{database_name}.{table}' was replaced, \
                but old partitions could not be dropped: {e}"
            )
            .into(),
        ));
    }

    Ok(committed_external)
}

async fn handle_replace_update_error<R: std::fmt::Debug>(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
    expected_version_id: Option<&str>,
    pre_dropped_partitions: Vec<Partition>,
    sdk_err: aws_sdk_glue::error::SdkError<
        aws_sdk_glue::operation::update_table::UpdateTableError,
        R,
    >,
) -> CatalogError {
    let err_detail = DisplayErrorContext(&sdk_err).to_string();
    let service_err = sdk_err.as_service_error();
    if service_err.is_some_and(|e| e.is_entity_not_found_exception()) {
        return CatalogError::External(format!(
            "Failed to update table during replace: {err_detail}"
        ));
    }
    if service_err.is_some_and(|e| e.is_concurrent_modification_exception()) {
        if !pre_dropped_partitions.is_empty() {
            return CatalogError::CommitStateUnknown(
                format!(
                    "Concurrent Glue update during table replace for \
                    '{database_name}.{table}' after pre-dropping old partitions: \
                    {err_detail}"
                )
                .into(),
            );
        }
        return CatalogError::Conflict(format!(
            "Concurrent Glue update during table replace for '{database_name}.{table}': {err_detail}"
        ));
    }
    let is_client_rejection = service_err.is_some_and(|e| {
        e.is_invalid_input_exception() || e.code() == Some("AccessDeniedException")
    });
    let version_unchanged = if is_client_rejection {
        false
    } else {
        confirm_table_version_unchanged(
            client,
            catalog_id.clone(),
            database_name,
            table,
            expected_version_id,
            true,
        )
        .await
    };
    if !is_client_rejection && !version_unchanged {
        return CatalogError::CommitStateUnknown(
            format!(
                "Could not confirm Glue table replace for '{database_name}.{table}': {err_detail}"
            )
            .into(),
        );
    }
    let err = CatalogError::External(format!(
        "Failed to update table during replace: {err_detail}"
    ));
    if !pre_dropped_partitions.is_empty() {
        // Confirm the table still exists at the pre-replace version before restoring
        // old partitions so a concurrent replace is never corrupted.
        let safe_to_restore = version_unchanged
            || confirm_table_version_unchanged(
                client,
                catalog_id.clone(),
                database_name,
                table,
                expected_version_id,
                false,
            )
            .await;
        if !safe_to_restore {
            return CatalogError::CommitStateUnknown(
                format!(
                    "Glue table replace failed ({err}), and table version \
                    could not be confirmed before restoring pre-dropped partitions"
                )
                .into(),
            );
        }
        if let Err(restore_err) = restore_glue_partitions(
            client,
            catalog_id,
            database_name,
            table,
            pre_dropped_partitions,
        )
        .await
        {
            return CatalogError::CommitStateUnknown(
                format!(
                    "Glue table replace failed ({err}), and previously dropped \
                    partitions could not be restored: {restore_err}"
                )
                .into(),
            );
        }
    }
    err
}

async fn list_glue_partitions(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
) -> CatalogResult<Vec<Partition>> {
    let mut partitions = Vec::new();
    let mut next_token: Option<String> = None;
    loop {
        let partitions_output = client
            .get_partitions()
            .set_catalog_id(catalog_id.clone())
            .database_name(database_name)
            .table_name(table)
            .set_next_token(next_token)
            .send()
            .await
            .map_err(|sdk_err| {
                CatalogError::External(format!(
                    "Failed to list existing Glue partitions during replace: {}",
                    DisplayErrorContext(&sdk_err)
                ))
            })?;
        partitions.extend(partitions_output.partitions.unwrap_or_default());
        next_token = partitions_output.next_token;
        if next_token.is_none() {
            break;
        }
    }
    Ok(partitions)
}

async fn restore_glue_partitions(
    client: &Client,
    catalog_id: Option<String>,
    database_name: &str,
    table: &str,
    partitions: Vec<Partition>,
) -> CatalogResult<()> {
    const BATCH_SIZE: usize = 100;
    let inputs: Vec<PartitionInput> = partitions
        .into_iter()
        .map(|partition| {
            PartitionInput::builder()
                .set_values(partition.values)
                .set_last_access_time(partition.last_access_time)
                .set_storage_descriptor(partition.storage_descriptor)
                .set_parameters(partition.parameters)
                .set_last_analyzed_time(partition.last_analyzed_time)
                .build()
        })
        .collect();
    for chunk in inputs.chunks(BATCH_SIZE) {
        let output = client
            .batch_create_partition()
            .set_catalog_id(catalog_id.clone())
            .database_name(database_name)
            .table_name(table)
            .set_partition_input_list(Some(chunk.to_vec()))
            .send()
            .await
            .map_err(|sdk_err| {
                CatalogError::External(format!(
                    "Failed to restore Glue partitions: {}",
                    DisplayErrorContext(&sdk_err)
                ))
            })?;
        for error in output.errors() {
            let code = error
                .error_detail()
                .and_then(|detail| detail.error_code())
                .unwrap_or_default();
            if code == "AlreadyExistsException" {
                continue;
            }
            let message = error
                .error_detail()
                .and_then(|detail| detail.error_message())
                .unwrap_or("unknown error");
            return Err(CatalogError::External(format!(
                "Failed to restore Glue partition {:?} ({code}): {message}",
                error.partition_values()
            )));
        }
    }
    Ok(())
}

fn is_deferred_hive_format(format: &str) -> bool {
    let normalized = format.trim().to_ascii_lowercase();
    !matches!(normalized.as_str(), "delta" | "iceberg")
        && HiveCatalogFormat::from_format(&normalized).is_ok()
}

/// Validates CreateTableOptions for Hive-style tables.
pub(crate) fn validate_hive_create_table_options(
    options: &CreateTableOptions,
) -> CatalogResult<()> {
    if options.mode.is_replace()
        && !(options.is_write_precondition && is_deferred_hive_format(&options.format))
    {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support REPLACE".to_string(),
        ));
    }
    let format = HiveCatalogFormat::from_format(&options.format)?;
    // Reject ambiguous input during planning, before publishing any files or table.
    if options.is_write_precondition
        && !options.partition_by.is_empty()
        && is_deferred_hive_format(&options.format)
        && crate::provider::table_read_options(
            format.logical_format,
            options.properties.iter().map(|(key, value)| (key, value)),
            None,
        )
        .is_none()
    {
        return Err(CatalogError::InvalidArgument(format!(
            "invalid or conflicting read options for partitioned {} table",
            format.logical_format
        )));
    }
    if !options.constraints.is_empty() {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support CONSTRAINT".to_string(),
        ));
    }
    if !options.sort_by.is_empty() {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support SORT BY".to_string(),
        ));
    }
    if options.bucket_by.is_some() {
        return Err(CatalogError::NotSupported(
            "AWS Glue catalog does not support BUCKET BY".to_string(),
        ));
    }

    if options
        .partition_by
        .iter()
        .any(|f| f.transform.is_some() && f.transform != Some(PartitionTransform::Identity))
    {
        return Err(CatalogError::NotSupported(
            "Partition transforms are only supported for Iceberg tables (use format: 'iceberg')"
                .to_string(),
        ));
    }

    Ok(())
}

/// Build the same Glue definition for creation and the subsequent partition guard.
pub(super) fn hive_table_input(
    table: &str,
    options: CreateTableOptions,
) -> CatalogResult<(TableInput, HiveCatalogFormat)> {
    validate_hive_create_table_options(&options)?;
    let format = HiveCatalogFormat::from_format(&options.format)?;
    let keys: Vec<_> = options
        .partition_by
        .into_iter()
        .map(|field| field.column)
        .collect();
    let (columns, partition_columns) = build_glue_columns(options.columns, &keys)?;
    let location = options
        .location
        .map(sail_catalog::hive_format::hadoop_storage_location);
    let storage = build_storage_descriptor(
        columns,
        &format.storage_format,
        location.as_deref(),
        uses_spark_datasource_provider(format.logical_format),
    );
    let input = build_table_input(
        table,
        storage,
        partition_columns,
        options.comment.as_deref(),
        options.properties,
        format.logical_format,
        options.is_external,
    )?;
    Ok((input, format))
}

/// Builds Glue columns from CreateTableColumnOptions, separating regular and partition columns.
/// Partition columns are ordered according to `partition_by` rather than input schema order.
pub(crate) fn build_glue_columns(
    columns: Vec<CreateTableColumnOptions>,
    partition_by: &[String],
) -> CatalogResult<(
    Vec<aws_sdk_glue::types::Column>,
    Vec<aws_sdk_glue::types::Column>,
)> {
    let mut partition_order = HashMap::with_capacity(partition_by.len());
    for (index, name) in partition_by.iter().enumerate() {
        let lower = name.to_lowercase();
        if partition_order.insert(lower, index).is_some() {
            return Err(CatalogError::InvalidArgument(format!(
                "Duplicate partition column: {name}"
            )));
        }
    }

    let mut regular_columns = Vec::new();
    let mut partition_slots: Vec<Option<aws_sdk_glue::types::Column>> =
        vec![None; partition_by.len()];

    for col in columns {
        let glue_type = arrow_to_glue_type(&col.data_type)?;
        let glue_col = aws_sdk_glue::types::Column::builder()
            .name(&col.name)
            .r#type(glue_type)
            .set_comment(col.comment.clone())
            .set_parameters(
                col.default
                    .as_ref()
                    .map(|value| HashMap::from([("CURRENT_DEFAULT".to_string(), value.clone())])),
            )
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to build column: {e}")))?;

        if let Some(&index) = partition_order.get(&col.name.to_lowercase()) {
            if partition_slots[index].is_some() {
                return Err(CatalogError::InvalidArgument(format!(
                    "Duplicate partition column: {}",
                    col.name
                )));
            }
            partition_slots[index] = Some(glue_col);
        } else {
            regular_columns.push(glue_col);
        }
    }

    let mut partition_columns = Vec::with_capacity(partition_by.len());
    for (name, slot) in partition_by.iter().zip(partition_slots) {
        let Some(column) = slot else {
            return Err(CatalogError::InvalidArgument(format!(
                "Partition column '{name}' not found in table schema"
            )));
        };
        partition_columns.push(column);
    }

    Ok((regular_columns, partition_columns))
}

/// Builds a Glue StorageDescriptor from column definitions and format info.
pub(crate) fn build_storage_descriptor(
    columns: Vec<aws_sdk_glue::types::Column>,
    format_info: &HiveStorageFormat,
    location: Option<&str>,
    set_serde_path: bool,
) -> StorageDescriptor {
    let mut serde_builder = SerDeInfo::builder().serialization_library(format_info.serde_library);
    if set_serde_path && let Some(loc) = location {
        serde_builder = serde_builder.parameters(SPARK_DATASOURCE_PATH_KEY, loc);
    }

    let serde_info = serde_builder.build();

    let mut builder = StorageDescriptor::builder()
        .set_columns(Some(columns))
        .input_format(format_info.input_format)
        .output_format(format_info.output_format)
        .serde_info(serde_info);

    if let Some(loc) = location {
        builder = builder.location(loc);
    }

    builder.build()
}

/// Builds a Glue TableInput from storage descriptor and metadata.
pub(crate) fn build_table_input(
    table_name: &str,
    storage_descriptor: StorageDescriptor,
    partition_columns: Vec<aws_sdk_glue::types::Column>,
    comment: Option<&str>,
    properties: Vec<(String, String)>,
    logical_format: &str,
    is_external: bool,
) -> CatalogResult<TableInput> {
    let mut parameters: HashMap<String, String> = properties.into_iter().collect();
    if uses_spark_datasource_provider(logical_format) {
        parameters.insert(
            SPARK_DATASOURCE_PROVIDER_KEY.to_string(),
            logical_format.to_ascii_lowercase(),
        );
    }

    let table_type = if is_external {
        "EXTERNAL_TABLE"
    } else {
        "MANAGED_TABLE"
    };
    let mut builder = TableInput::builder()
        .name(table_name)
        .table_type(table_type)
        .storage_descriptor(storage_descriptor);

    if let Some(desc) = comment {
        builder = builder.description(desc);
    }

    if !partition_columns.is_empty() {
        builder = builder.set_partition_keys(Some(partition_columns));
    }

    if !parameters.is_empty() {
        builder = builder.set_parameters(Some(parameters));
    }

    builder
        .build()
        .map_err(|e| CatalogError::InvalidArgument(format!("Failed to build table input: {e}")))
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use arrow::datatypes::DataType;
    use sail_catalog::provider::{
        CatalogPartitionField, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
    };

    use super::{build_glue_columns, validate_hive_create_table_options};

    fn column(name: &str, data_type: DataType) -> CreateTableColumnOptions {
        CreateTableColumnOptions {
            name: name.to_string(),
            data_type,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
            metadata: Default::default(),
        }
    }

    #[test]
    fn build_glue_columns_preserves_partition_by_order() {
        let columns = vec![
            column("p1", DataType::Int32),
            column("id", DataType::Int64),
            column("p2", DataType::Utf8),
        ];
        let (regular, partitions) =
            build_glue_columns(columns, &["p2".to_string(), "p1".to_string()]).unwrap();
        assert_eq!(regular.len(), 1);
        assert_eq!(regular[0].name(), "id");
        let names: Vec<&str> = partitions.iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["p2", "p1"]);
    }

    #[test]
    fn build_glue_columns_rejects_duplicate_and_missing_partitions() {
        let columns = vec![column("id", DataType::Int64), column("p", DataType::Utf8)];
        assert!(build_glue_columns(columns.clone(), &["p".into(), "P".into()]).is_err());
        assert!(build_glue_columns(columns, &["missing".into()]).is_err());
    }

    #[test]
    fn validate_hive_create_table_allows_replace_only_for_deferred_file_write_preconditions() {
        let base = CreateTableOptions {
            columns: vec![column("id", DataType::Int64)],
            comment: None,
            constraints: vec![],
            location: Some("file:///tmp/t".to_string()),
            format: "parquet".to_string(),
            partition_by: vec![CatalogPartitionField {
                column: "id".to_string(),
                transform: None,
            }],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::CreateOrReplace,
            properties: vec![],
            is_external: true,
            is_write_precondition: false,
        };
        assert!(validate_hive_create_table_options(&base).is_err());

        let mut precondition = base.clone();
        precondition.is_write_precondition = true;
        assert!(validate_hive_create_table_options(&precondition).is_ok());

        let mut delta_precondition = precondition;
        delta_precondition.format = "delta".to_string();
        assert!(validate_hive_create_table_options(&delta_precondition).is_err());
    }

    #[test]
    fn build_table_input_sets_table_type_from_is_external() {
        let sd = aws_sdk_glue::types::StorageDescriptor::builder().build();
        let external =
            super::build_table_input("t", sd.clone(), vec![], None, vec![], "parquet", true)
                .unwrap();
        assert_eq!(external.table_type(), Some("EXTERNAL_TABLE"));

        let managed =
            super::build_table_input("t", sd, vec![], None, vec![], "parquet", false).unwrap();
        assert_eq!(managed.table_type(), Some("MANAGED_TABLE"));
    }

    #[test]
    fn build_storage_descriptor_sets_serde_path_for_spark_datasource_provider() {
        let format = sail_catalog::hive_format::HiveStorageFormat::parquet();
        let delta_sd = super::build_storage_descriptor(
            vec![],
            &format,
            Some("s3://bucket/delta_tbl"),
            super::uses_spark_datasource_provider("delta"),
        );
        assert_eq!(delta_sd.location(), Some("s3://bucket/delta_tbl"));
        assert_eq!(
            delta_sd
                .serde_info()
                .and_then(|s| s.parameters())
                .and_then(|p| p.get(super::SPARK_DATASOURCE_PATH_KEY))
                .map(String::as_str),
            Some("s3://bucket/delta_tbl")
        );

        let parquet_sd = super::build_storage_descriptor(
            vec![],
            &format,
            Some("s3://bucket/parquet_tbl"),
            super::uses_spark_datasource_provider("parquet"),
        );
        assert_eq!(parquet_sd.location(), Some("s3://bucket/parquet_tbl"));
        assert!(
            parquet_sd
                .serde_info()
                .and_then(|s| s.parameters())
                .is_none()
        );
    }
}
