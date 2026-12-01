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

    let url = parse_absolute_url(&metadata_file)
        .or_else(|| file_url_from_absolute_path(&metadata_file))
        .ok_or_else(|| {
            DataFusionError::Plan("metadata_file must be an absolute path or URL".into())
        })?;
    let store = get_object_store_from_context(ctx, &url)?;
    let bytes = load_metadata_file_bytes(&store, &metadata_file).await?;
    let metadata = TableMetadata::from_json(&bytes)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let snapshot = metadata
        .current_snapshot()
        .map(|s| (s.snapshot_id(), &s.summary().additional_properties));
    let output = registration_output(schema, snapshot)?;
    manager
        .create_table(
            &destination,
            registration_options(&metadata, metadata_file)?,
        )
        .await
        .map_err(catalog_error)?;
    Ok(output)
}

fn registration_output(
    schema: SchemaRef,
    snapshot: Option<(i64, &HashMap<String, String>)>,
) -> Result<RecordBatch> {
    let total = |key: &str| -> Result<Option<i64>> {
        snapshot
            .map(|(_, summary)| {
                let value = summary.get(key).ok_or_else(|| {
                    DataFusionError::Execution(format!("Missing snapshot summary '{key}'"))
                })?;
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
    metadata_file: String,
) -> Result<CreateTableOptions> {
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
        mode: CreateTableMode::Create,
        properties: vec![
            (
                ICEBERG_TABLE_TYPE_KEY.into(),
                ICEBERG_TABLE_TYPE_VALUE.into(),
            ),
            (
                ICEBERG_METADATA_LOCATION_UNDERSCORE_KEY.into(),
                metadata_file,
            ),
        ],
        is_external: true,
        is_write_precondition: false,
    })
}
