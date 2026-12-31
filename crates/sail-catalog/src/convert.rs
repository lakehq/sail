// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::TaskContext;
use sail_cache::scope::ListingCacheScope;
use sail_common::spec::CreateTableMode;
use sail_common_datafusion::catalog::{
    PartitionTransform, TableAccessCleanupGuard, TableColumnStatus, TableKind,
};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    ConvertSource, LakeSourceConvertToDeltaInfo, LakeSourceCreateTableColumn,
};

use crate::command::ConvertTarget;
use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{CreateTableColumnOptions, CreateTableOptions, StageTableOptions};
use crate::storage_credentials::install_replacement_storage_credentials;

fn create_column_to_lake_column(column: CreateTableColumnOptions) -> LakeSourceCreateTableColumn {
    LakeSourceCreateTableColumn {
        metadata: column.metadata,
        name: column.name,
        data_type: column.data_type,
        nullable: column.nullable,
        comment: column.comment,
        default: column.default,
        generated_always_as: column.generated_always_as,
        identity: column.identity,
    }
}

fn table_column_to_lake_column(column: &TableColumnStatus) -> LakeSourceCreateTableColumn {
    LakeSourceCreateTableColumn {
        metadata: column.metadata.clone(),
        name: column.name.clone(),
        data_type: column.data_type.clone(),
        nullable: column.nullable,
        comment: column.comment.clone(),
        default: column.default.clone(),
        generated_always_as: column.generated_always_as.clone(),
        identity: column.identity.clone(),
    }
}

fn validate_catalog_source(
    columns: &[TableColumnStatus],
    properties: &[(String, String)],
) -> CatalogResult<()> {
    for column in columns {
        if column.default.is_some()
            || column.generated_always_as.is_some()
            || column.identity.is_some()
        {
            return Err(CatalogError::NotSupported(format!(
                "CONVERT TO DELTA does not support column '{}' with a default, generation expression, or identity",
                column.name
            )));
        }
    }
    for (key, value) in properties {
        let lower = key.to_ascii_lowercase();
        if lower == "transactional" && value.eq_ignore_ascii_case("true") {
            return Err(CatalogError::NotSupported(
                "CONVERT TO DELTA does not support transactional source tables".into(),
            ));
        }
        if lower.starts_with("delta.constraints.") {
            return Err(CatalogError::NotSupported(format!(
                "CONVERT TO DELTA does not support Delta CHECK constraint property '{key}'"
            )));
        }
        match lower.as_str() {
            "option.basepath" => {
                return Err(CatalogError::NotSupported(format!(
                    "CONVERT TO DELTA does not support source option '{key}'"
                )));
            }
            "option.pathglobfilter" | "option.path_glob_filter" if !value.is_empty() => {
                return Err(CatalogError::NotSupported(format!(
                    "CONVERT TO DELTA does not support source option '{key}'"
                )));
            }
            "option.recursivefilelookup" if !value.eq_ignore_ascii_case("false") => {
                return Err(CatalogError::NotSupported(format!(
                    "CONVERT TO DELTA does not support source option '{key}'"
                )));
            }
            "option.modifiedbefore" | "option.modifiedafter" if !value.is_empty() => {
                return Err(CatalogError::NotSupported(format!(
                    "CONVERT TO DELTA does not support source option '{key}'"
                )));
            }
            "delta.columnmapping.mode" if !value.eq_ignore_ascii_case("none") => {
                return Err(CatalogError::NotSupported(
                    "CONVERT TO DELTA does not support tables with delta.columnMapping.mode enabled"
                        .into(),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn filter_catalog_properties(properties: &[(String, String)]) -> Vec<(String, String)> {
    properties
        .iter()
        .filter(|(key, _)| {
            !matches!(
                key.to_ascii_lowercase().as_str(),
                "path" | "provider" | "location" | "serialization.format" | "transient_lastddltime"
            )
        })
        .cloned()
        .collect()
}

pub(crate) async fn convert_to_delta(
    ctx: &TaskContext,
    manager: &CatalogManager,
    target: ConvertTarget,
    collect_stats: bool,
    partition_by: Vec<CreateTableColumnOptions>,
) -> CatalogResult<()> {
    let lake = ctx
        .extension::<DataSourceRegistry>()?
        .get_lake_source("delta")?;

    match target {
        ConvertTarget::Path { path, source } => {
            if source == ConvertSource::Iceberg && !partition_by.is_empty() {
                return Err(CatalogError::InvalidArgument(
                    "Partition schema cannot be specified when converting an Iceberg table".into(),
                ));
            }
            let info = LakeSourceConvertToDeltaInfo {
                source,
                path: path.clone(),
                collect_stats,
                partition_columns: partition_by
                    .into_iter()
                    .map(create_column_to_lake_column)
                    .collect(),
                table_columns: None,
                comment: None,
                properties: vec![],
            };
            let prepared = lake.prepare_convert_to_delta(ctx, info).await?;
            if prepared.already_delta {
                return Ok(());
            }
            let _cache_guard = ListingCacheScope::resolve(ctx)
                .map(|scope| scope.guard_locations(std::slice::from_ref(&path)));
            prepared.publish.await.map_err(map_publish_error)?;
            prepared.post_commit.await;
            Ok(())
        }
        ConvertTarget::Table(name) => {
            let status = manager.get_table(&name).await?;
            let TableKind::Table {
                columns,
                comment,
                constraints,
                location,
                format,
                partition_by: catalog_partition_by,
                bucket_by,
                properties,
                is_external,
                ..
            } = &status.kind
            else {
                return Err(CatalogError::NotSupported(
                    "CONVERT TO DELTA requires a stored Parquet or Iceberg table".into(),
                ));
            };

            if format.eq_ignore_ascii_case("delta") {
                return Ok(());
            }
            let source = if format.eq_ignore_ascii_case("parquet") {
                ConvertSource::Parquet
            } else if format.eq_ignore_ascii_case("iceberg") {
                ConvertSource::Iceberg
            } else {
                return Err(CatalogError::NotSupported(format!(
                    "CONVERT TO DELTA only supports Parquet and Iceberg tables, found '{format}'"
                )));
            };
            if bucket_by.is_some() {
                return Err(CatalogError::NotSupported(
                    "CONVERT TO DELTA does not support bucketed tables".into(),
                ));
            }
            if !constraints.is_empty() {
                return Err(CatalogError::NotSupported(
                    "CONVERT TO DELTA does not support tables with constraints".into(),
                ));
            }
            if !partition_by.is_empty() {
                return Err(CatalogError::InvalidArgument(
                    "Partition schema cannot be specified when converting a catalog table".into(),
                ));
            }
            validate_catalog_source(columns, properties)?;
            let location = location.clone().ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "CONVERT TO DELTA requires a table with a storage location".into(),
                )
            })?;

            // Iceberg's current schema, partition spec and properties come from the
            // snapshot. Do not copy catalog metadata pointers into the Delta table.
            let (columns, catalog_partition_by, properties) = match source {
                ConvertSource::Iceberg => (&[][..], &[][..], &[][..]),
                ConvertSource::Parquet => (
                    columns.as_slice(),
                    catalog_partition_by.as_slice(),
                    properties.as_slice(),
                ),
            };
            let mut resolved_partition_columns = Vec::with_capacity(catalog_partition_by.len());
            for part in catalog_partition_by {
                if !matches!(part.transform, None | Some(PartitionTransform::Identity)) {
                    return Err(CatalogError::NotSupported(format!(
                        "CONVERT TO DELTA does not support non-identity partition transform on '{}'",
                        part.column
                    )));
                }
                let col = columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(&part.column))
                    .ok_or_else(|| {
                        CatalogError::InvalidArgument(format!(
                            "Partition column '{}' not found in table schema",
                            part.column
                        ))
                    })?;
                resolved_partition_columns.push(table_column_to_lake_column(col));
            }

            let table_columns = (!columns.is_empty())
                .then(|| columns.iter().map(table_column_to_lake_column).collect());
            let filtered_properties = filter_catalog_properties(properties);
            let stage_options = CreateTableOptions {
                columns: vec![],
                comment: comment.clone(),
                constraints: vec![],
                location: Some(location.clone()),
                format: "delta".into(),
                partition_by: catalog_partition_by.to_vec(),
                cluster_by: None,
                sort_by: vec![],
                bucket_by: None,
                mode: CreateTableMode::Replace,
                properties: filtered_properties.clone(),
                is_external: *is_external,
                is_write_precondition: false,
            };
            let mut access_cleanups = TableAccessCleanupGuard::default();
            let Some(mut staged) = manager
                .stage_table_replacement(
                    &name,
                    StageTableOptions::DeltaConvert {
                        definition: stage_options,
                        source: Box::new(status.kind.clone()),
                    },
                )
                .await?
            else {
                return Err(CatalogError::UnsupportedCapability(
                    "atomic table replacement".to_string(),
                ));
            };
            let cleanup = install_replacement_storage_credentials(ctx, &name, &mut staged).await?;
            access_cleanups.extend(cleanup);
            let mut replacement = staged.replacement;

            let info = LakeSourceConvertToDeltaInfo {
                source,
                path: location.clone(),
                collect_stats,
                partition_columns: resolved_partition_columns,
                table_columns,
                comment: comment.clone(),
                properties: filtered_properties,
            };
            let prepared = lake.prepare_convert_to_delta(ctx, info).await?;
            let metadata = prepared.metadata;
            replacement.columns = metadata
                .schema
                .fields()
                .iter()
                .map(|field| {
                    (
                        field.name().clone(),
                        field.data_type().clone(),
                        field.is_nullable(),
                        field
                            .metadata()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    )
                })
                .collect();
            replacement.partition_by = metadata.partition_by.unwrap_or_default();
            replacement.properties = metadata.properties;

            let _cache_guard = ListingCacheScope::resolve(ctx)
                .map(|scope| scope.guard_locations(std::slice::from_ref(&location)));
            let publish = Box::pin(async move {
                prepared
                    .publish
                    .await
                    .map(|()| None)
                    .map_err(map_publish_error)
            });
            manager
                .publish_table_replacement(replacement, publish)
                .await?;
            prepared.post_commit.await;
            access_cleanups.run_now();
            Ok(())
        }
    }
}

fn map_publish_error(error: datafusion::common::DataFusionError) -> CatalogError {
    let mut cause: &(dyn std::error::Error + 'static) = &error;
    loop {
        if cause.is::<CommitStateUnknownError>() {
            return CatalogError::CommitStateUnknown(error.to_string().into());
        }
        match cause.source() {
            Some(source) => cause = source,
            None => return CatalogError::from(error),
        }
    }
}
