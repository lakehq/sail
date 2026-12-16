// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::{Result, exec_err, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaCatalogState, DeltaRatifiedCommits, unity_table_id_value,
};
use sail_common_datafusion::lakeprocedure::{LakeProcedureCall, LakeProcedureExecutionTarget};
use sail_data_source::resolve_table_url;
use sail_physical_plan::lake_procedure::prepare_lake_procedure_execution;

use super::{lite, protected_files};
use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::delta_log::LogStoreRef;
use crate::snapshot::{
    CatalogManagedCommitFile, CatalogManagedCommitSet, DeltaSnapshot, catalog_managed_commit_path,
};
use crate::spec::{DeltaError, DeltaOperation, DeltaResult};
use crate::table::{catalog_managed_commit_context, load_catalog_managed_commits};
use crate::transaction::{CommitProperties, PROTOCOL};

fn require_cleanup(state: Option<&DeltaCatalogState>) -> Result<&DeltaCatalogState> {
    let Some(state) = state.filter(|state| {
        state.catalog_managed == DeltaCatalogManaged::Yes && state.data_cleanup_allowed
    }) else {
        return plan_err!(
            "[DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION] VACUUM requires DATA_CLEANUP permission and complete catalog commit state from the managing catalog"
        );
    };
    Ok(state)
}

pub(in crate::procedure) fn prepare_catalog_read(state: &mut DeltaCatalogState) -> Result<()> {
    if state.catalog_managed == DeltaCatalogManaged::Yes {
        require_cleanup(Some(state))?;
    }
    // Legacy catalogs may leave the protocol undetermined. VACUUM can inspect an
    // existing log to resolve it, but must never bootstrap version zero.
    state.registered_before_log = false;
    Ok(())
}

pub(in crate::procedure) fn validate_catalog<'a>(
    snapshot: &DeltaSnapshot,
    lakehouse: Option<&'a LakehouseExecutionContext>,
) -> Result<&'a DeltaRatifiedCommits> {
    let Some(lakehouse) = catalog_managed_commit_context(lakehouse) else {
        return plan_err!("catalog-managed Delta writes require a managed catalog table reference");
    };
    let state = require_cleanup(lakehouse.delta.as_ref())?;
    let identity = &lakehouse.table_identity;
    let (Some(id), Some(uri)) = (&identity.table_id, &identity.table_uri) else {
        return plan_err!("Missing catalog table identity for catalog-managed Delta VACUUM");
    };
    let log_id = unity_table_id_value(
        snapshot
            .metadata()
            .configuration()
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    );
    if id.is_empty()
        || log_id.is_some_and(|log_id| !log_id.eq_ignore_ascii_case(id))
        || resolve_table_url(uri.clone())? != *snapshot.table_url()
    {
        return exec_err!("Catalog table identity does not match the Delta VACUUM target");
    }
    let Some(commits) = &state.commits else {
        return exec_err!("VACUUM requires the latest ratified Delta commits from the catalog");
    };
    let mut versions = HashSet::new();
    if commits.latest_table_version < snapshot.version()
        || commits.commits.iter().any(|commit| {
            !(1..=commits.latest_table_version).contains(&commit.version)
                || !versions.insert(commit.version)
        })
    {
        return exec_err!("Invalid or stale catalog commit state for Delta VACUUM");
    }
    Ok(commits)
}

pub(super) fn verify_commit_size(commit: &CatalogManagedCommitFile, size: u64) -> DeltaResult<()> {
    if size == 0 || u64::try_from(commit.file_size) != Ok(size) {
        return Err(DeltaError::generic(format!(
            "Delta VACUUM cannot verify catalog commit size for version {}: expected {} bytes, found {size}",
            commit.version, commit.file_size
        )));
    }
    Ok(())
}

/// A truncated staged commit can still parse as valid JSON while omitting live files.
/// Check even cached snapshots and commits outside the retention window before cleanup.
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

/// Reacquire permission and the ratified head together, bound to the same table as the plan.
pub(super) struct ManagedVacuum<'a> {
    pub context: &'a TaskContext,
    pub call: &'a LakeProcedureCall,
}

impl ManagedVacuum<'_> {
    async fn resolve(
        &self,
        snapshot: &DeltaSnapshot,
    ) -> Result<(LakehouseExecutionContext, CatalogManagedCommitSet)> {
        let LakeProcedureExecutionTarget::Table(info) =
            prepare_lake_procedure_execution(self.context, self.call).await?
        else {
            return plan_err!("Delta VACUUM requires a catalog table");
        };
        let Some(lakehouse) = info.lakehouse_table else {
            return plan_err!("Delta VACUUM lost its catalog table reference");
        };
        let response = validate_catalog(snapshot, Some(&lakehouse))?;
        let commits =
            load_catalog_managed_commits(self.context, &lakehouse, None, Some(response.clone()))
                .await?;
        Ok((lakehouse, commits))
    }

    pub(super) async fn refresh(
        &self,
        snapshot: &Arc<DeltaSnapshot>,
        log_store: &LogStoreRef,
        cutoff: i64,
        protected: &mut HashSet<Path>,
    ) -> Result<(LakehouseExecutionContext, Arc<DeltaSnapshot>)> {
        let (lakehouse, commits) = self.resolve(snapshot).await?;
        if Some(&commits) == snapshot.load_config().catalog_managed_commits.as_ref() {
            return Ok((lakehouse, snapshot.clone()));
        }
        let mut config = snapshot.load_config().clone();
        config.catalog_managed_commits = Some(commits);
        let latest =
            Arc::new(DeltaSnapshot::try_new_authoritative(log_store.as_ref(), config, None).await?);
        PROTOCOL
            .can_write_to_protocol(latest.protocol())
            .map_err(DeltaError::from)?;
        if latest.metadata() != snapshot.metadata() || latest.protocol() != snapshot.protocol() {
            return exec_err!(
                "Delta metadata or protocol changed during VACUUM discovery; retry the operation"
            );
        }
        verify_commit_sizes(&latest, log_store).await?;
        protected.extend(protected_files(&latest, cutoff)?);
        if latest.version() > snapshot.version() {
            // The latest snapshot alone can omit intervening removes and change data.
            lite::protect_commit_range(
                &latest,
                log_store,
                snapshot.version() + 1,
                latest.version(),
                protected,
            )
            .await?;
        }
        Ok((lakehouse, latest))
    }

    pub(super) async fn check_before_delete(&self, snapshot: &DeltaSnapshot) -> Result<()> {
        let (_, commits) = self.resolve(snapshot).await?;
        if Some(&commits) != snapshot.load_config().catalog_managed_commits.as_ref() {
            return exec_err!("Delta catalog commits changed during VACUUM; retry the operation");
        }
        Ok(())
    }

    pub(super) async fn commit(
        &self,
        lakehouse: &LakehouseExecutionContext,
        snapshot: Arc<DeltaSnapshot>,
        log_store: &LogStoreRef,
        operation: &DeltaOperation,
        properties: CommitProperties,
    ) -> Result<i64> {
        let Some(table) = DeltaCatalogManagedTable::from_context(lakehouse) else {
            return plan_err!("Missing catalog table identity for catalog-managed Delta VACUUM");
        };
        let staged = DeltaCatalogCommitCoordinator::new(self.context, lakehouse)
            .commit_actions(&table, log_store, snapshot, &[], operation, properties)
            .await?;
        Ok(staged.version)
    }
}
