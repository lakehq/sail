// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::LakehouseCapability;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableMode, CreateTableOptions};
use sail_common_datafusion::catalog::iceberg::{
    ICEBERG_METADATA_LOCATION_UNDERSCORE_KEY, ICEBERG_TABLE_TYPE_KEY, ICEBERG_TABLE_TYPE_VALUE,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureCall;

use super::arguments::{required_string, table_name};
use crate::datasource::type_converter::iceberg_schema_to_arrow;
use crate::lake_source::partition_columns_from_table_metadata;
use crate::spec::TableMetadata;
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::snapshots::summary::{TOTAL_DATA_FILES, TOTAL_RECORDS};
use crate::table::metadata_loader::load_metadata_file_bytes;
use crate::utils::{
    file_url_from_absolute_path, get_object_store_from_context, parse_absolute_url,
};

pub(super) async fn execute(
    ctx: &Arc<TaskContext>,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    let manager = ctx.extension::<CatalogManager>()?;
    let destination = table_name(&required_string(&call.invocation, "table")?)?;
    let metadata_file = required_string(&call.invocation, "metadata_file")?;
    if metadata_file.is_empty() {
        return plan_err!("Cannot handle an empty argument metadata_file");
    }
    if destination.first() != Some(&call.catalog) {
        return plan_err!("Registration target must belong to the procedure catalog");
    }

    let catalog_error = |error: CatalogError| DataFusionError::External(Box::new(error));
    let schema = call.invocation.procedure.schema();
    if manager
        .catalog_capabilities(&call.catalog)
        .map_err(catalog_error)?
        .contains(&LakehouseCapability::IcebergRestCommit)
    {
        let snapshot = manager
            .register_iceberg_table(&destination, &metadata_file)
            .await
            .map_err(catalog_error)?;
        return registration_output(schema, snapshot.as_ref().map(|s| (s.id, &s.summary)));
    }

    let (url, location) = registration_location(metadata_file)?;
    let store = get_object_store_from_context(ctx, &url)?;
    let bytes = load_metadata_file_bytes(&store, &location).await?;
    let metadata = TableMetadata::from_json(&bytes)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let current_snapshot_id = metadata
        .refs
        .get(MAIN_BRANCH)
        .map(|reference| reference.snapshot_id)
        .or(metadata.current_snapshot_id)
        .filter(|id| *id != -1);
    let snapshot = match current_snapshot_id {
        Some(id) => {
            let snapshot = metadata
                .snapshots
                .iter()
                .find(|s| s.snapshot_id() == id)
                .ok_or_else(|| DataFusionError::Plan(format!("Missing Iceberg snapshot {id}")))?;
            Some((id, &snapshot.summary().additional_properties))
        }
        None => None,
    };
    let output = registration_output(schema, snapshot)?;
    sail_data_source::parse_absolute_directory_url(&metadata.location).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Iceberg table location must be an absolute path or URL: {}",
            metadata.location
        ))
    })?;
    if manager
        .has_lakehouse_capability(&destination, LakehouseCapability::IcebergTableDisplay)
        .map_err(catalog_error)?
    {
        manager
            .publish_iceberg_table(
                &destination,
                sail_catalog::lakehouse::PublishIcebergTableRequest {
                    mode: sail_catalog::lakehouse::PublishIcebergTableMode::Create {
                        if_not_exists: false,
                    },
                    metadata_location: location,
                    display: crate::catalog_support::table_display(&metadata)?,
                },
            )
            .await
            .map_err(catalog_error)?;
    } else {
        manager
            .create_table(&destination, registration_options(&metadata, location)?)
            .await
            .map_err(catalog_error)?;
    }
    Ok(output)
}

fn registration_location(metadata_file: String) -> Result<(url::Url, String)> {
    // Preserve literal local Hadoop keys. For remote stores the metadata
    // reader uses the URL-encoded key, so publish that same URL.
    let (url, location) = if let Some(url) = parse_absolute_url(&metadata_file) {
        let location = if url.scheme() == "file" {
            let path = crate::io::literal_uri_path(&url, &metadata_file)?;
            format!("file://{}/{path}", url.authority())
        } else {
            if metadata_file.contains('\\') {
                return plan_err!(
                    "Iceberg metadata_file cannot contain backslashes in remote URLs"
                );
            }
            url.to_string()
        };
        (url, location)
    } else if let Some(url) = file_url_from_absolute_path(&metadata_file) {
        let location = crate::physical_plan::write_location::local_metadata_location(&url)?;
        (url, location)
    } else {
        return plan_err!("metadata_file must be an absolute path or URL");
    };
    if url.query().is_some()
        || url.fragment().is_some()
        || (url.scheme() == "file" && location.contains(['?', '#']))
    {
        return plan_err!("Iceberg metadata_file cannot contain a query or fragment");
    }
    Ok((url, location))
}

fn registration_output(
    schema: SchemaRef,
    snapshot: Option<(i64, &HashMap<String, String>)>,
) -> Result<RecordBatch> {
    let total = |key: &str| -> Result<Option<i64>> {
        snapshot
            .and_then(|(_, summary)| summary.get(key))
            .map(|value| {
                value.parse().map_err(|e| {
                    DataFusionError::Execution(format!("Invalid snapshot summary '{key}': {e}"))
                })
            })
            .transpose()
    };
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![snapshot.map(|(id, _)| id)])),
            Arc::new(Int64Array::from(vec![total(TOTAL_RECORDS)?])),
            Arc::new(Int64Array::from(vec![total(TOTAL_DATA_FILES)?])),
        ],
    )?)
}

fn registration_options(
    metadata: &TableMetadata,
    metadata_location: String,
) -> Result<CreateTableOptions> {
    sail_data_source::parse_absolute_directory_url(&metadata.location).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Iceberg table location must be an absolute path or URL: {}",
            metadata.location
        ))
    })?;
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let columns = iceberg_schema_to_arrow(schema)?
        .fields()
        .iter()
        .map(|field| CreateTableColumnOptions::from(field.as_ref()))
        .collect();
    Ok(CreateTableOptions {
        columns,
        comment: metadata.properties.get("comment").cloned(),
        constraints: vec![],
        location: Some(metadata.location.clone()),
        format: "iceberg".into(),
        partition_by: partition_columns_from_table_metadata(metadata)?,
        sort_by: vec![],
        bucket_by: None,
        cluster_by: None,
        mode: CreateTableMode::Create,
        properties: vec![
            (
                ICEBERG_TABLE_TYPE_KEY.into(),
                ICEBERG_TABLE_TYPE_VALUE.into(),
            ),
            (
                ICEBERG_METADATA_LOCATION_UNDERSCORE_KEY.into(),
                metadata_location,
            ),
        ],
        is_external: true,
        is_write_precondition: false,
        session_time_zone: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::metadata_loader::metadata_location_to_object_path;

    #[test]
    fn registration_publishes_the_key_used_to_load_metadata() -> Result<()> {
        for (input, expected) in [
            (
                "s3://bucket/old data/v1.metadata.json",
                "s3://bucket/old%20data/v1.metadata.json",
            ),
            (
                "file:///C:/old data/v1.metadata.json",
                "file:///C:/old data/v1.metadata.json",
            ),
            (
                "file:///C:/old%20data/v1.metadata.json",
                "file:///C:/old%20data/v1.metadata.json",
            ),
            (
                "file:///C:/old%20data/./tmp/../meta files/v1.metadata.json",
                "file:///C:/old%20data/meta files/v1.metadata.json",
            ),
        ] {
            let (url, location) = registration_location(input.into())?;
            assert_eq!(location, expected);
            assert_eq!(
                metadata_location_to_object_path(&location)?,
                crate::io::literal_uri_path(&url, &location)?
            );
        }
        Ok(())
    }
}
