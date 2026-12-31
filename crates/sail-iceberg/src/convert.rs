// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use object_store::ObjectMeta;
use sail_common_datafusion::lakesource::{ConversionFile, ConversionSnapshot};
use url::Url;

use crate::datasource::type_converter::iceberg_schema_to_arrow;
use crate::spec::{
    DataContentType, DataFileFormat, MAIN_BRANCH, PrimitiveType, SchemaBuilder, Transform, Type,
};
use crate::table::files::collect_live_files;
use crate::table::metadata_loader::table_metadata_location;
use crate::table::{Table, find_latest_metadata_file};
use crate::utils::conversions::to_scalar;

pub(crate) async fn snapshot(ctx: &TaskContext, url: Url) -> Result<ConversionSnapshot> {
    let table = Table::load_with_task_context(ctx, url.clone(), None).await?;
    if table.table_url() != &url {
        return plan_err!("Iceberg metadata points to a different storage authority");
    }
    let metadata = table.metadata();
    let current = metadata.current_snapshot();
    if current.is_none()
        && (metadata.current_snapshot_id.is_some_and(|id| id != -1)
            || metadata.refs.contains_key(MAIN_BRANCH))
    {
        return plan_err!("Cannot find the current Iceberg snapshot");
    }
    let modified = current
        .map(|s| s.timestamp())
        .transpose()
        .map_err(DataFusionError::Plan)?;
    let schema = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Missing Iceberg schema"))?;
    let spec = metadata
        .default_partition_spec()
        .ok_or_else(|| plan_datafusion_err!("Missing Iceberg partition spec"))?;
    if metadata.partition_specs.len() != 1 {
        return plan_err!("CONVERT TO DELTA does not support Iceberg partition evolution");
    }
    if metadata
        .properties
        .contains_key(crate::spec::name_mapping::DEFAULT_SCHEMA_NAME_MAPPING)
    {
        return plan_err!("Cannot convert Iceberg tables with custom name mapping");
    }
    if metadata
        .properties
        .get("write.format.default")
        .is_some_and(|format| !format.eq_ignore_ascii_case("parquet"))
    {
        return plan_err!("CONVERT TO DELTA requires Parquet data files");
    }
    for field in SchemaBuilder::build_id_to_field_index(schema.as_struct()).values() {
        if field.initial_default.is_some() || field.write_default.is_some() {
            return plan_err!(
                "Cannot convert Iceberg column '{}' with defaults",
                field.name
            );
        }
        if field.id <= 0
            || matches!(
                field.field_type.as_ref(),
                Type::Primitive(
                    PrimitiveType::Unknown
                        | PrimitiveType::Time
                        | PrimitiveType::TimestampNs
                        | PrimitiveType::TimestamptzNs
                        | PrimitiveType::Uuid
                        | PrimitiveType::Variant
                        | PrimitiveType::Geometry { .. }
                        | PrimitiveType::Geography { .. }
                )
            )
        {
            return plan_err!(
                "Cannot convert Iceberg field '{}' (id {}, type {})",
                field.name,
                field.id,
                field.field_type
            );
        }
    }
    let mut partitions = Vec::new();
    for part in spec.fields() {
        if part.transform != Transform::Identity {
            return plan_err!(
                "CONVERT TO DELTA only supports identity Iceberg partitions, found '{}'",
                part.transform
            );
        }
        let id = part.source_id().map_err(DataFusionError::Plan)?;
        let source = schema
            .fields()
            .iter()
            .find(|field| field.id == id)
            .ok_or_else(|| {
                plan_datafusion_err!("Missing top-level Iceberg partition source {id}")
            })?;
        if matches!(
            source.field_type.as_ref(),
            Type::Primitive(PrimitiveType::Binary | PrimitiveType::Fixed(_))
        ) {
            return plan_err!("Cannot convert binary Iceberg partition '{}'", source.name);
        }
        partitions.push(source);
    }
    let store = table.store_context();
    let concurrency = ctx
        .session_config()
        .options()
        .execution
        .meta_fetch_concurrency
        .into();
    let files = collect_live_files(store, metadata, concurrency, |file| {
        if file.content != DataContentType::Data {
            return plan_err!(
                "Cannot convert Iceberg tables with row-level deletes; compact the table first"
            );
        }
        if file.file_format != DataFileFormat::Parquet || file.key_metadata.is_some() {
            return plan_err!("CONVERT TO DELTA requires unencrypted Parquet data files");
        }
        if file.partition_spec_id != spec.spec_id() || file.partition.len() != partitions.len() {
            return plan_err!("Iceberg file partition does not match the current spec");
        }
        if let Some(file_url) = crate::utils::parse_absolute_url(&file.file_path)
            && (file_url.scheme() != url.scheme() || file_url.authority() != url.authority())
        {
            return plan_err!("Iceberg data file is outside the table location");
        }
        let partition_values = file
            .partition
            .iter()
            .zip(&partitions)
            .map(|(literal, field)| match literal {
                Some(value) => to_scalar(value, &field.field_type),
                None => Ok(ScalarValue::Null),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(ConversionFile {
            meta: ObjectMeta {
                location: if file.file_path.starts_with('/') {
                    object_store::path::Path::parse(&file.file_path)?
                } else {
                    store.resolve_to_absolute_path(&file.file_path)?
                },
                size: file.file_size_in_bytes,
                last_modified: modified
                    .ok_or_else(|| plan_datafusion_err!("Missing Iceberg snapshot"))?,
                e_tag: None,
                version: None,
            },
            partition_values,
        }))
    })
    .await?;

    let base = Arc::clone(&store.base);
    let expected = table.metadata_location().to_owned();
    Ok(ConversionSnapshot {
        schema: Arc::new(iceberg_schema_to_arrow(schema)?),
        last_column_id: metadata.last_column_id.max(schema.highest_field_id()),
        partition_columns: partitions.iter().map(|field| field.name.clone()).collect(),
        properties: metadata
            .properties
            .iter()
            .filter(|(key, _)| !crate::properties::is_reserved_iceberg_table_property(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        files,
        verify: Box::pin(async move {
            // A schema-only commit can change metadata without changing the snapshot ID.
            let latest = find_latest_metadata_file(&base, &url).await?;
            if table_metadata_location(&url, &latest)? != expected {
                return plan_err!(
                    "Concurrent Iceberg modification during CONVERT TO DELTA; please retry"
                );
            }
            Ok(())
        }),
    })
}
