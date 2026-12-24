// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::catalog::managed::METADATA_LOCATION_KEY;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureCall;

use super::arguments::{required_string, table_name};

pub(super) async fn execute(
    ctx: &Arc<TaskContext>,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    let manager = ctx.extension::<CatalogManager>()?;
    let destination = table_name(&required_string(&call.invocation, "view")?)?;
    let metadata_file = required_string(&call.invocation, "metadata_file")?;
    if metadata_file.trim().is_empty() {
        return plan_err!("Cannot handle an empty argument metadata_file");
    }
    if destination.first() != Some(&call.catalog) {
        return plan_err!("View registration target must belong to the procedure catalog");
    }

    let catalog_error = |error: CatalogError| DataFusionError::External(Box::new(error));
    let status = manager
        .register_iceberg_view(&destination, &metadata_file)
        .await
        .map_err(catalog_error)?;

    let (view_uuid, current_version_id, metadata_location) = match status.kind {
        TableKind::View { properties, .. } => {
            let prop = |key: &str| {
                properties
                    .iter()
                    .find(|(k, _)| k == key)
                    .map(|(_, v)| v.clone())
            };
            let view_uuid = prop("metadata.view-uuid");
            let current_version_id = prop("metadata.current-version-id")
                .map(|v| {
                    v.parse::<i64>().map_err(|e| {
                        DataFusionError::Execution(format!(
                            "Invalid registered view current-version-id '{v}': {e}"
                        ))
                    })
                })
                .transpose()?;
            let metadata_location = prop(METADATA_LOCATION_KEY).unwrap_or(metadata_file);
            (view_uuid, current_version_id, Some(metadata_location))
        }
        _ => (None, None, Some(metadata_file)),
    };

    Ok(RecordBatch::try_new(
        call.invocation.procedure.schema(),
        vec![
            Arc::new(StringArray::from(vec![view_uuid])),
            Arc::new(Int64Array::from(vec![current_version_id])),
            Arc::new(StringArray::from(vec![metadata_location])),
        ],
    )?)
}
