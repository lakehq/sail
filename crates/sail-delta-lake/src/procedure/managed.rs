// SPDX-License-Identifier: Apache-2.0

use datafusion::common::{Result, exec_err, plan_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStoreExt;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::catalog::delta::unity_table_id_value;
use sail_data_source::resolve_table_url;

use crate::catalog::coordinator::DeltaCatalogManagedTable;
use crate::delta_log::LogStoreRef;
use crate::snapshot::{CatalogManagedCommitFile, DeltaSnapshot, catalog_managed_commit_path};
use crate::spec::{DeltaError, DeltaResult};

pub(super) fn validate_catalog_identity(
    snapshot: &DeltaSnapshot,
    lakehouse: &LakehouseExecutionContext,
    operation: &str,
) -> Result<DeltaCatalogManagedTable> {
    let Some(table) = DeltaCatalogManagedTable::from_context(lakehouse) else {
        return plan_err!("Missing catalog table identity for catalog-managed Delta {operation}");
    };
    let log_id = unity_table_id_value(
        snapshot
            .metadata()
            .configuration()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    );
    if table.table_id.is_empty()
        || log_id.is_some_and(|log_id| !log_id.eq_ignore_ascii_case(&table.table_id))
        || resolve_table_url(table.table_uri.clone())? != *snapshot.table_url()
    {
        return exec_err!("Catalog table identity does not match the Delta {operation} target");
    }
    Ok(table)
}

pub(super) fn verify_commit_size(commit: &CatalogManagedCommitFile, size: u64) -> DeltaResult<()> {
    if size == 0 || u64::try_from(commit.file_size) != Ok(size) {
        return Err(DeltaError::generic(format!(
            "Delta maintenance cannot verify catalog commit size for version {}: expected {} bytes, found {size}",
            commit.version, commit.file_size
        )));
    }
    Ok(())
}

/// A truncated staged commit can still parse as valid JSON while omitting live files.
/// Check even cached snapshots and commits outside the retention window before maintenance.
pub(super) async fn verify_commit_sizes(
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
) -> Result<()> {
    let Some(catalog) = &snapshot.load_config().catalog_managed_commits else {
        return Ok(());
    };
    let store = log_store.object_store(None);
    let checks = catalog
        .commits
        .iter()
        .map(|commit| {
            let store = store.clone();
            async move {
                let path = catalog_managed_commit_path(&commit.file_name);
                let size = store.head(&path).await?.size;
                verify_commit_size(commit, size)
            }
        })
        .collect::<Vec<_>>();
    stream::iter(checks)
        .buffered(snapshot.load_config().log_buffer_size.max(1))
        .try_collect::<()>()
        .await?;
    Ok(())
}
