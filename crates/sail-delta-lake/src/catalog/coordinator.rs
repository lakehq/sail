// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use datafusion_common::{DataFusionError, Result};
use futures::StreamExt;
use futures::future::BoxFuture;
use log::warn;
use object_store::path::Path;
use object_store::{Error as ObjectStoreError, ObjectStoreExt, PutMode, PutOptions};
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaCommitOutcome, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
};
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogCommit, DeltaCatalogCommitInfo, DeltaCommitActions, DeltaDomainMetadataInfo,
};
use sail_common_datafusion::error::{CommitStateUnknownError, NonRetryableError};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::utils::retry::jittered_retry_delay;
use uuid::Uuid;

use crate::checkpoint::create_checkpoint_for;
use crate::delta_log::{LogStoreRef, ObjectStoreRef};
use crate::lake_source::{delta_metadata_info, delta_protocol_info};
use crate::session_extension::{
    DeltaTableCache, PublishedRatifiedCommitGuard, PublishedRatifiedCommitTarget,
};
use crate::snapshot::{
    DeltaSnapshotConfig, catalog_managed_commit_path, catalog_managed_commit_version,
};
use crate::spec::{
    CommitAction, DeltaError, DeltaOperation, DeltaResult, DomainMetadata, Metadata,
    TableProperties, commit_path,
};
use crate::table::{DeltaSnapshot, load_catalog_managed_commits};
use crate::transaction::{
    CatalogManagedStagedCommit, CommitBuilder, CommitProperties, CommitReadScope,
    check_catalog_managed_commit_conflicts, commit_retry_backoff, should_create_checkpoint,
};

#[derive(Debug, Clone)]
pub(crate) struct DeltaCatalogManagedTable {
    pub(crate) table_id: String,
    pub(crate) table_uri: String,
}

impl DeltaCatalogManagedTable {
    /// Returns the table that the catalog resolved, or `None` for a table that is resolved
    /// without its ID or its location, such as a table that is not created yet.
    pub(crate) fn from_context(lakehouse_table: &LakehouseExecutionContext) -> Option<Self> {
        let identity = &lakehouse_table.table_identity;
        Some(Self {
            table_id: identity.table_id.clone()?,
            table_uri: identity.table_uri.clone()?,
        })
    }
}

// TODO: Extend catalog-managed Delta coordination to cover inline ratified
// commits and provider protocol profiles.
pub(crate) struct DeltaCatalogCommitCoordinator<'a, C: SessionExtensionAccessor + ?Sized> {
    context: &'a C,
    lakehouse_table: &'a LakehouseExecutionContext,
    rearrange_only: bool,
}

impl<'a, C: SessionExtensionAccessor + ?Sized> DeltaCatalogCommitCoordinator<'a, C> {
    pub(crate) fn new(context: &'a C, lakehouse_table: &'a LakehouseExecutionContext) -> Self {
        Self {
            context,
            lakehouse_table,
            rearrange_only: false,
        }
    }

    pub(crate) fn with_rearrange_only(mut self, rearrange_only: bool) -> Self {
        self.rearrange_only = rearrange_only;
        self
    }

    /// Requests the ratified commits of the table from the catalog.
    pub(crate) async fn get_ratified_commits(
        &self,
        start_version: i64,
        end_version: Option<i64>,
    ) -> Result<DeltaRatifiedCommitResponse> {
        self.request_ratified_commits(start_version, end_version)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn request_ratified_commits(
        &self,
        start_version: i64,
        end_version: Option<i64>,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        let manager = self.context.extension::<CatalogManager>()?;
        manager
            .get_delta_ratified_commits(
                self.lakehouse_table.catalog_table(),
                DeltaRatifiedCommitRequest {
                    context: self.lakehouse_table.clone(),
                    start_version,
                    end_version,
                },
            )
            .await
    }

    /// Commits the staged commit to the catalog, and returns whether the catalog ratified it
    /// or another writer won. The staged commit file is deleted when it is not ratified.
    ///
    /// A request whose outcome is not known (a server error, a timeout, or a network error)
    /// is sent again unchanged, since the catalog recognizes the staged commit that it has
    /// ratified. When the outcome is still not known, the commits of the table tell whether
    /// the staged commit is ratified. The staged commit file is kept and the error is a
    /// commit state unknown error when they cannot tell.
    async fn try_commit_staged(
        &self,
        table: &DeltaCatalogManagedTable,
        log_store: &LogStoreRef,
        base: &DeltaSnapshot,
        staged: &CatalogManagedStagedCommit,
        latest_backfilled_version: Option<i64>,
    ) -> Result<StagedCommitOutcome> {
        let manager = self.context.extension::<CatalogManager>()?;
        let mut commit =
            delta_catalog_managed_commit(table, base, staged, latest_backfilled_version);
        let mut resends = 0;
        let mut outcome_unknown = false;
        let mut published_ratified_commits = false;
        let mut publish_failure = None;
        loop {
            let mut answer = match manager
                .commit_delta_table(self.lakehouse_table.catalog_table(), commit.clone())
                .await
            {
                Ok(DeltaCommitOutcome::Committed) => {
                    return Ok(StagedCommitOutcome::Committed(
                        commit.latest_backfilled_version,
                    ));
                }
                answer => answer,
            };
            let unknown = matches!(answer, Ok(DeltaCommitOutcome::Unknown(_)));
            outcome_unknown |= unknown;
            if (unknown || matches!(answer, Ok(DeltaCommitOutcome::Throttled { .. })))
                && resends < MAX_COMMIT_RESENDS
            {
                let retry_after = match &answer {
                    Ok(DeltaCommitOutcome::Throttled { retry_after, .. }) => *retry_after,
                    _ => None,
                };
                tokio::time::sleep(jittered_retry_delay(
                    COMMIT_RESEND_BACKOFF,
                    resends,
                    retry_after,
                    MAX_RETRY_AFTER,
                ))
                .await;
                resends += 1;
                continue;
            }
            // The catalog refuses the staged commit itself when the version of the commit is
            // taken, or when the catalog is at its limit of commits that are not published,
            // which it checks after it looks for the staged commit among the commits that it
            // has ratified.
            let backfill_required = matches!(answer, Ok(DeltaCommitOutcome::BackfillRequired(_)));
            if outcome_unknown {
                // An earlier request may have been ratified whatever the catalog answers now.
                match self.staged_commit_state(log_store, staged).await {
                    Ok(StagedCommitState::Ratified) => {
                        return Ok(StagedCommitOutcome::Committed(
                            commit.latest_backfilled_version,
                        ));
                    }
                    Ok(StagedCommitState::Lost) => {
                        delete_staged_commit(log_store, staged).await;
                        // A competing commit settles the earlier request, but a terminal
                        // refusal of the resend must still prevent a rebase.
                        if let Err(error) = answer {
                            return Err(NonRetryableError::wrap(DataFusionError::External(
                                Box::new(error),
                            )));
                        }
                        return Ok(StagedCommitOutcome::Conflict(format!(
                            "version {} of the table is the commit of another writer",
                            staged.version
                        )));
                    }
                    // Only `BackfillRequired` may fall through on `Pending` after an unknown
                    // outcome, because the catalog checks for replay before enforcing its
                    // unbackfilled limit. On `Conflict` + `Pending`, keep the staged file and
                    // return `CommitStateUnknown` rather than risking deletion or double-commit.
                    Ok(StagedCommitState::Pending) if backfill_required => {}
                    Ok(StagedCommitState::Pending) => {
                        return Err(commit_state_unknown_error(staged, refusal(answer)));
                    }
                    Err(lookup_error) => {
                        // Preserve a terminal write refusal, or the reason reconciliation failed.
                        let cause = answer.err().unwrap_or(lookup_error);
                        return Err(commit_state_unknown_error(staged, cause));
                    }
                }
            }
            if backfill_required && !published_ratified_commits {
                // The catalog accepts the commit after the ratified commits of the table are
                // published and reported, which any writer of the table may do. Use an
                // independent once-per-commit budget (never starved by `MAX_COMMIT_RESENDS` and
                // never looping on a repeat `BackfillRequired`).
                published_ratified_commits = true;
                match self
                    .publish_ratified_commits(table, log_store, staged.version)
                    .await
                {
                    Ok(published) => {
                        publish_failure = published.failure;
                        if let Some(published_version) = published.version {
                            let backfill_only = DeltaCatalogCommit {
                                table_id: table.table_id.clone(),
                                table_uri: table.table_uri.clone(),
                                commit_info: None,
                                latest_backfilled_version: Some(published_version),
                                delta_log: DeltaCommitActions::default(),
                            };
                            match manager
                                .commit_delta_table(
                                    self.lakehouse_table.catalog_table(),
                                    backfill_only,
                                )
                                .await
                            {
                                // A refusal or failed credential refresh is terminal. Use the
                                // same staged-file cleanup as a directly rejected commit.
                                Err(error) => answer = Err(error),
                                Ok(outcome) => {
                                    if !matches!(outcome, DeltaCommitOutcome::Committed) {
                                        warn!(
                                            "Backfill-only Delta commit update for `{}` at version {published_version} returned {outcome:?}",
                                            table.table_uri
                                        );
                                    }
                                    // Never report an unratified staged version as backfilled.
                                    let max_version = staged.version.saturating_sub(1);
                                    let clamped = published_version.min(max_version);
                                    commit.latest_backfilled_version = Some(
                                        commit
                                            .latest_backfilled_version
                                            .map_or(clamped, |v| v.max(clamped).min(max_version)),
                                    );
                                    continue;
                                }
                            }
                        }
                    }
                    // A failed lookup supersedes the original backfill request.
                    Err(error) => answer = Err(error),
                }
            }
            // A request whose outcome is unknown may still be ratified, so preserve the staged
            // commit file whenever `outcome_unknown` is true.
            if !outcome_unknown {
                delete_staged_commit(log_store, staged).await;
            }
            return match (answer, publish_failure) {
                (Ok(DeltaCommitOutcome::Conflict(message)), _) if !outcome_unknown => {
                    Ok(StagedCommitOutcome::Conflict(message))
                }
                // The catalog did not confirm whether the earlier unknown request was ratified.
                (answer, _) if outcome_unknown => {
                    Err(commit_state_unknown_error(staged, refusal(answer)))
                }
                // The commit that blocks the backfill must be repaired before the catalog
                // accepts another commit.
                (Ok(DeltaCommitOutcome::BackfillRequired(message)), Some(failure)) => Err(
                    NonRetryableError::wrap(DataFusionError::External(Box::new(
                        CatalogError::ResourceExhausted(format!("{message}; {failure}")),
                    ))),
                ),
                (answer, _) => Err(NonRetryableError::wrap(DataFusionError::External(
                    Box::new(refusal(answer)),
                ))),
            };
        }
    }

    /// Tells whether the staged commit is the commit of its version in the table.
    async fn staged_commit_state(
        &self,
        log_store: &LogStoreRef,
        staged: &CatalogManagedStagedCommit,
    ) -> CatalogResult<StagedCommitState> {
        let response = self.request_ratified_commits(staged.version, None).await?;
        Ok(staged_commit_state_in(log_store, &response, staged).await?)
    }

    /// Publishes all ratified commits of the table up to the catalog's latest ratified version,
    /// in strict version order (stopping on first failure).
    async fn publish_ratified_commits(
        &self,
        table: &DeltaCatalogManagedTable,
        log_store: &LogStoreRef,
        staged_version: i64,
    ) -> CatalogResult<PublishedCommits> {
        let response = self.request_ratified_commits(1, None).await?;
        let upper_exclusive = if response.latest_table_version >= 0 {
            response
                .latest_table_version
                .checked_add(1)
                .ok_or_else(|| {
                    CatalogError::RemoteProtocol(format!(
                        "Delta table version overflow: {}",
                        response.latest_table_version
                    ))
                })?
        } else {
            staged_version
        };
        Ok(publish_ratified_commits_before(
            self.context,
            table,
            log_store,
            &response,
            upper_exclusive,
        )
        .await)
    }

    /// Stages the actions as the next commit of the table and commits it to the catalog.
    /// Returns the staged commit that the catalog ratified, which is published when every
    /// version before it is published. This is the only way that a commit goes to the
    /// catalog.
    ///
    /// The first commit is staged on top of the ratified commits that the catalog returned
    /// when it resolved the table, when the `reference` snapshot is at their latest version,
    /// so that the catalog is not asked again. The catalog answers with a conflict when the
    /// table has changed since then.
    ///
    /// When another writer wins the version, check every intervening commit against the
    /// original read scope before staging the actions again on the new snapshot.
    pub(crate) async fn commit_actions(
        &self,
        table: &DeltaCatalogManagedTable,
        log_store: &LogStoreRef,
        reference: impl Into<Option<Arc<DeltaSnapshot>>>,
        actions: &[CommitAction],
        operation: &DeltaOperation,
        properties: CommitProperties,
    ) -> Result<CatalogManagedStagedCommit> {
        let mut reference = reference.into().ok_or_else(|| {
            NonRetryableError::wrap(DataFusionError::Internal(
                "catalog-managed Delta commit requires a base snapshot".to_string(),
            ))
        })?;
        let initial_reference = Arc::clone(&reference);
        let effective_read_scope = properties.read_scope.clone().unwrap_or_else(|| {
            CommitReadScope::infer(actions, operation, properties.reads_target_table)
        });
        let mut resolved = self
            .lakehouse_table
            .delta
            .as_ref()
            .and_then(|state| state.commits.as_ref())
            .filter(|commits| reference.version() == commits.latest_table_version)
            .cloned();
        let mut conflict: Option<(i64, String)> = None;
        let mut refresh_retries = 0;
        let mut retries = 0;
        loop {
            let response = match resolved.take() {
                Some(response) => response,
                // Rebase a layout rewrite only with a grant from the new write snapshot.
                // Reconciliation of a possibly ratified commit still uses the regular lookup.
                None if self.rearrange_only => {
                    let fresh = crate::table::refresh_layout_write_context(
                        self.context,
                        self.lakehouse_table.clone(),
                    )
                    .await?;
                    crate::table::check_layout_write_permission(Some(&fresh))
                        .map_err(NonRetryableError::wrap)?;
                    fresh.delta.and_then(|state| state.commits).ok_or_else(|| {
                        DataFusionError::Plan(
                            "Missing catalog commits for Delta layout rewrite".into(),
                        )
                    })?
                }
                None => self.get_ratified_commits(1, None).await?,
            };
            let latest_version = if conflict.is_some()
                && response.latest_table_version < 0
                && response.commits.is_empty()
            {
                match log_store.get_latest_version(reference.version()).await {
                    Ok(version) => version,
                    Err(DeltaError::MissingVersion) => -1,
                    Err(error) => return Err(DataFusionError::External(Box::new(error))),
                }
            } else {
                response.latest_table_version
            };
            if let Some((version, message)) = &conflict
                && latest_version < *version
            {
                // A catalog read can lag the conflict response. Only refresh the commits
                // until the winning version is visible for conflict checking.
                if refresh_retries >= MAX_CONFLICT_REFRESH_RETRIES {
                    return Err(commit_conflict_error(message));
                }
                refresh_retries += 1;
                commit_retry_backoff(refresh_retries + 1).await;
                continue;
            }
            if latest_version >= 0 && reference.version() > latest_version {
                return Err(NonRetryableError::wrap(DataFusionError::Internal(format!(
                    "catalog-managed Delta commit snapshot version {} is newer than catalog latest ratified version {latest_version}",
                    reference.version()
                ))));
            }
            if latest_version > reference.version() && properties.max_retries() > 0 {
                reference = self
                    .rebase_reference(
                        log_store,
                        &initial_reference,
                        reference,
                        &response,
                        latest_version,
                        actions,
                        operation,
                        &effective_read_scope,
                    )
                    .await?;
            }
            if latest_version > reference.version() {
                return Err(commit_conflict_error(&format!(
                    "another writer committed version {latest_version} of the table after \
                     version {} that the write was prepared from",
                    reference.version()
                )));
            }
            let staging_commits = if reference.version_timestamp(reference.version()).is_none()
                && reference.load_config().catalog_managed_commits.is_none()
            {
                Some(
                    load_catalog_managed_commits(
                        self.context,
                        self.lakehouse_table,
                        Some(reference.version()),
                        Some(response.clone()),
                    )
                    .await?,
                )
            } else {
                None
            };
            let staging = CommitBuilder::from(properties.clone())
                .with_actions(actions.to_vec())
                .build(
                    Some(reference.clone()),
                    log_store.clone(),
                    operation.clone(),
                )
                .into_staged_commit_future_with_catalog_latest_version(
                    latest_version,
                    staging_commits,
                    Some(initial_reference.version()),
                );
            let (mut staged, latest_backfilled_version) = stage_and_publish_ratified_commits(
                self.context,
                table,
                log_store,
                &response,
                staging,
            )
            .await?;
            match self
                .try_commit_staged(
                    table,
                    log_store,
                    &reference,
                    &staged,
                    latest_backfilled_version,
                )
                .await?
            {
                StagedCommitOutcome::Committed(latest_backfilled_version) => {
                    staged.metrics.num_retries = retries;
                    if publish_ratified_commit(
                        self.context,
                        table,
                        log_store,
                        &staged,
                        latest_backfilled_version,
                    )
                    .await
                        && properties.create_checkpoint()
                    {
                        staged.metrics.new_checkpoint_created = checkpoint_published_commit(
                            log_store,
                            staged.version,
                            post_commit_checkpoint_interval(&reference, staged.metadata.as_ref()),
                        )
                        .await;
                    }
                    return Ok(staged);
                }
                StagedCommitOutcome::Conflict(message) => {
                    if retries >= properties.max_retries() as u64 {
                        return Err(commit_conflict_error(&message));
                    }
                    retries += 1;
                    conflict = Some((staged.version, message));
                    refresh_retries = 0;
                    commit_retry_backoff(retries as usize).await;
                }
            }
        }
    }

    /// Returns the snapshot of the table at the latest version of the catalog for a commit
    /// that was prepared from the `initial_snapshot`. The commit must not conflict with
    /// the commits after the `snapshot`. The `response` has the ratified commits
    /// of the table from version 1.
    #[expect(clippy::too_many_arguments)]
    async fn rebase_reference(
        &self,
        log_store: &LogStoreRef,
        initial_snapshot: &DeltaSnapshot,
        snapshot: Arc<DeltaSnapshot>,
        response: &DeltaRatifiedCommitResponse,
        latest_version: i64,
        actions: &[CommitAction],
        operation: &DeltaOperation,
        read_scope: &CommitReadScope,
    ) -> Result<Arc<DeltaSnapshot>> {
        if latest_version < 0 || snapshot.version() == latest_version {
            return Ok(snapshot);
        }

        let catalog_managed_commits = Some(
            load_catalog_managed_commits(
                self.context,
                self.lakehouse_table,
                Some(latest_version),
                Some(response.clone()),
            )
            .await?,
        );
        check_catalog_managed_commit_conflicts(
            log_store,
            initial_snapshot,
            snapshot.version(),
            catalog_managed_commits.as_ref(),
            latest_version,
            actions,
            operation,
            read_scope,
        )
        .await
        .map_err(|e| match e {
            DeltaError::Transaction(crate::spec::TransactionError::CommitConflict(conflict)) => {
                commit_conflict_error(&conflict.to_string())
            }
            other => NonRetryableError::wrap(DataFusionError::External(Box::new(other))),
        })?;
        let replay_hint = snapshot.replay_hint();
        let require_files = snapshot.load_config().require_files;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig {
                require_files,
                catalog_managed_commits,
                ..Default::default()
            },
            Some(latest_version),
            Some(&replay_hint),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Arc::new(snapshot))
    }
}

/// Extra catalog reads after a conflict when the winning version is not yet visible.
const MAX_CONFLICT_REFRESH_RETRIES: usize = 2;

/// The number of times that a commit request is sent again when its outcome is not known or
/// the catalog throttles it.
const MAX_COMMIT_RESENDS: u32 = 3;

/// The time before a commit request is sent again for the first time. The time doubles for
/// each of the following requests.
const COMMIT_RESEND_BACKOFF: Duration = Duration::from_millis(200);

/// Maximum `Retry-After` delay honored on throttled commit responses.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);

/// What the catalog decided about a staged commit.
enum StagedCommitOutcome {
    /// The staged commit is ratified, with the latest backfilled version that the commit
    /// request reported.
    Committed(Option<i64>),
    /// The staged commit is not ratified since the table has changed.
    Conflict(String),
}

/// What the commits of the table tell about a staged commit.
#[derive(Debug, PartialEq)]
enum StagedCommitState {
    /// The staged commit is the commit of its version.
    Ratified,
    /// The commit of another writer is the commit of the version.
    Lost,
    /// The table does not have the version yet.
    Pending,
}

/// Tells whether the staged commit is the commit of its version in the commits of the table.
async fn staged_commit_state_in(
    log_store: &LogStoreRef,
    response: &DeltaRatifiedCommitResponse,
    staged: &CatalogManagedStagedCommit,
) -> Result<StagedCommitState> {
    if response.latest_table_version < 0 && response.commits.is_empty() {
        let path = commit_path(staged.version);
        let store = log_store.object_store(None);
        return match store.get(&path).await {
            Ok(result) => {
                let published = result
                    .bytes()
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if is_ratified_commit(&published, &staged.log_bytes) {
                    Ok(StagedCommitState::Ratified)
                } else {
                    Ok(StagedCommitState::Lost)
                }
            }
            Err(ObjectStoreError::NotFound { .. }) => Ok(StagedCommitState::Pending),
            Err(e) => Err(DataFusionError::External(Box::new(e))),
        };
    }
    if response.latest_table_version < staged.version {
        return Ok(StagedCommitState::Pending);
    }
    let path = ratified_commit_path(response, staged.version)?;
    if path == staged.staged_path {
        return Ok(StagedCommitState::Ratified);
    }
    if path != commit_path(staged.version) {
        // Another writer's staged commit won this version.
        return Ok(StagedCommitState::Lost);
    }
    // The file name of a published commit does not tell whose commit it is.
    let store = log_store.object_store(None);
    let published = read_object(&store, &path).await?;
    if is_ratified_commit(&published, &staged.log_bytes) {
        Ok(StagedCommitState::Ratified)
    } else {
        Ok(StagedCommitState::Lost)
    }
}

/// The published commits of a table before a version.
#[derive(Debug, PartialEq)]
struct PublishedCommits {
    /// The latest version up to which every commit is published, which is the version that a
    /// commit request may report as backfilled.
    version: Option<i64>,
    /// Why the commit of the version after it is not published, when it failed to publish.
    failure: Option<String>,
}

/// Returns the error of a commit that the catalog did not ratify.
fn refusal(answer: CatalogResult<DeltaCommitOutcome>) -> CatalogError {
    match answer {
        Ok(DeltaCommitOutcome::Committed) => {
            CatalogError::Internal("the catalog ratified the Delta commit".to_string())
        }
        Ok(DeltaCommitOutcome::Conflict(message)) => CatalogError::Conflict(message),
        Ok(DeltaCommitOutcome::BackfillRequired(message)) => {
            CatalogError::ResourceExhausted(message)
        }
        Ok(DeltaCommitOutcome::Throttled { message, .. }) => CatalogError::RateLimited(message),
        Ok(DeltaCommitOutcome::Unknown(message)) => {
            CatalogError::CommitStateUnknown(message.into())
        }
        Err(error) => error,
    }
}

pub(crate) fn commit_conflict_error(message: &str) -> DataFusionError {
    NonRetryableError::wrap(DataFusionError::Execution(format!(
        "Delta catalog commit conflict: {message}"
    )))
}

fn commit_state_unknown_error(
    staged: &CatalogManagedStagedCommit,
    error: CatalogError,
) -> DataFusionError {
    DataFusionError::External(Box::new(CatalogError::CommitStateUnknown(
        CommitStateUnknownError::with_source(
            format!(
                "the catalog did not tell whether version {} of the Delta table is the staged commit `{}`; \
                the staged commit is kept, and the history of the table shows whether the write is committed",
                staged.version, staged.staged_path
            ),
            error,
        ),
    )))
}

/// Returns the path of the commit of the version that the catalog returned, or the path of
/// the published commit of the version when the catalog returned none, since the catalog does
/// not return a commit that is published and reported. Fails closed if the catalog returned
/// a commit for `version` whose file name encodes another version or invalid path.
fn ratified_commit_path(response: &DeltaRatifiedCommitResponse, version: i64) -> Result<Path> {
    let Some(commit) = response
        .commits
        .iter()
        .find(|commit| commit.version == version)
    else {
        return Ok(commit_path(version));
    };
    if catalog_managed_commit_version(&commit.file_name) != Some(version) {
        return Err(DataFusionError::Execution(format!(
            "the catalog returned the Delta commit `{}` for version {version}, \
             which does not match version {version}",
            commit.file_name
        )));
    }
    Ok(catalog_managed_commit_path(&commit.file_name))
}

async fn read_object(store: &ObjectStoreRef, path: &Path) -> Result<Bytes> {
    store
        .get(path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

async fn read_object_with_etag(
    store: &ObjectStoreRef,
    path: &Path,
) -> Result<(Bytes, Option<String>)> {
    let result = store
        .get(path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let e_tag = result.meta.e_tag.clone();
    let bytes = result
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok((bytes, e_tag))
}

/// Checks that the published commit of the version is the ratified commit at the path. A
/// published commit of another commit was not written by publishing the ratified commit, so
/// the ratified commit is not published.
fn check_published_commit(
    published: &Bytes,
    ratified: &Bytes,
    path: &Path,
    version: i64,
) -> Result<()> {
    if is_ratified_commit(published, ratified) {
        Ok(())
    } else {
        Err(DataFusionError::Execution(format!(
            "the published Delta commit `{}` of version {version} is not the ratified commit `{path}`",
            commit_path(version)
        )))
    }
}

/// Whether the published commit is the ratified commit. A writer may publish a ratified commit
/// by writing its lines again, for example with a line terminator after every line, as Delta
/// Spark does, so the commits are compared by their non-empty lines without line terminators,
/// and by the actions on those lines otherwise. This is more lenient than Delta Spark, which
/// also requires the files to have the same length and does not compare the actions.
fn is_ratified_commit(published: &[u8], ratified: &[u8]) -> bool {
    if published == ratified {
        return true;
    }
    let (Ok(published), Ok(ratified)) = (
        std::str::from_utf8(published),
        std::str::from_utf8(ratified),
    ) else {
        return false;
    };
    let (published, ratified) = (commit_lines(published), commit_lines(ratified));
    if published == ratified {
        return true;
    }
    let actions = |lines: &[&str]| {
        lines
            .iter()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect::<Option<Vec<_>>>()
    };
    matches!(
        (actions(&published), actions(&ratified)),
        (Some(published), Some(ratified)) if published == ratified
    )
}

/// Returns the non-empty lines of a commit file without their line terminators.
fn commit_lines(commit: &str) -> Vec<&str> {
    commit
        .split('\n')
        .map(|line| line.trim_suffix('\r'))
        .filter(|line| !line.is_empty())
        .collect()
}

/// Publishes the ratified commits before `version` that the catalog returned, in the order of
/// their versions, and returns the latest version up to which every commit is published,
/// which is the version that a commit request may report as backfilled, and why the commit
/// after it failed to publish.
///
/// The catalog returns the ratified commits that are not reported as published, so every
/// version before the first of them, or up to the latest version of the table when there is
/// none, is published. Any other version counts only when its published commit exists, and
/// for a version that the catalog returned, only when the published commit is the ratified
/// commit. Commits are published in the order of their versions, so the
/// publishing stops at the first commit that cannot be published. A commit whose file name
/// has another version stops publishing with an explicit failure.
async fn publish_ratified_commits_before<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    response: &DeltaRatifiedCommitResponse,
    version: i64,
) -> PublishedCommits
where
    C: SessionExtensionAccessor + ?Sized,
{
    if response.latest_table_version < 0 && response.commits.is_empty() {
        if version <= 0 {
            return PublishedCommits {
                version: None,
                failure: None,
            };
        }
        // When the catalog reports no latest version (`-1`) and no unbackfilled commits,
        // avoid an O(N) HEAD scan across `0..version`; probe only the immediate predecessor.
        let Some(predecessor) = version.checked_sub(1) else {
            return PublishedCommits {
                version: None,
                failure: Some(
                    DeltaError::Generic(format!("Delta table version overflow: {version}"))
                        .to_string(),
                ),
            };
        };
        let published = match log_store
            .object_store(None)
            .head(&commit_path(predecessor))
            .await
        {
            Ok(_) => Some(predecessor),
            Err(_) => None,
        };
        return PublishedCommits {
            version: published,
            failure: None,
        };
    }
    let Some(max_published) = version.checked_sub(1) else {
        return PublishedCommits {
            version: None,
            failure: Some(
                DeltaError::Generic(format!("Delta table version overflow: {version}")).to_string(),
            ),
        };
    };
    let first_before = match response.commits.iter().map(|commit| commit.version).min() {
        Some(first) => match first.checked_sub(1) {
            Some(v) => v,
            None => {
                return PublishedCommits {
                    version: None,
                    failure: Some(
                        DeltaError::Generic(format!("Delta table version overflow: {first}"))
                            .to_string(),
                    ),
                };
            }
        },
        None => response.latest_table_version,
    };
    let mut published = first_before.min(max_published).max(-1);
    let ratified: BTreeMap<i64, std::result::Result<Path, String>> = response
        .commits
        .iter()
        .filter(|commit| commit.version < version)
        .map(|commit| {
            let entry =
                if catalog_managed_commit_version(&commit.file_name) == Some(commit.version) {
                    Ok(catalog_managed_commit_path(&commit.file_name))
                } else {
                    let message = format!(
                        "the catalog returned the Delta commit `{}` for version {}, which does not match version {}",
                        commit.file_name, commit.version, commit.version
                    );
                    warn!("{message}");
                    Err(message)
                };
            (commit.version, entry)
        })
        .collect();
    // The published commits are looked up at the same time, and only the commits that are
    // missing are published, in order.
    let store = log_store.object_store(None);
    let Some(lookup_start) = published.checked_add(1) else {
        return PublishedCommits {
            version: (published >= 0).then_some(published),
            failure: Some(
                DeltaError::Generic(format!("Delta table version overflow: {published}"))
                    .to_string(),
            ),
        };
    };
    let mut lookups = futures::stream::iter(lookup_start..version)
        .map(|next| {
            let store = store.clone();
            async move { (next, store.head(&commit_path(next)).await) }
        })
        .buffered(PUBLISHED_COMMIT_LOOKUP_CONCURRENCY);
    while let Some((next, lookup)) = lookups.next().await {
        let entry = ratified.get(&next);
        let result = match (lookup, entry) {
            (_, Some(Err(message))) => Err((
                commit_path(next),
                DataFusionError::Execution(message.clone()),
            )),
            (Ok(meta), Some(Ok(path))) if *path != commit_path(next) => {
                verify_published_commit(context, table, log_store, path, next, meta.e_tag)
                    .await
                    .map_err(|error| (path.clone(), error))
            }
            (Ok(_), _) => Ok(()),
            (Err(_), None) => break,
            (Err(ObjectStoreError::NotFound { .. }), Some(Ok(path)))
                if *path != commit_path(next) =>
            {
                publish_commit(context, table, log_store, path, next)
                    .await
                    .map_err(|error| (path.clone(), error))
            }
            (Err(error), Some(Ok(path))) => {
                Err((path.clone(), DataFusionError::External(Box::new(error))))
            }
        };
        if let Err((path, error)) = result {
            let failure = format!(
                "failed to publish the ratified Delta commit `{path}` of version {next}: {error}"
            );
            warn!("{failure}");
            return PublishedCommits {
                version: (published >= 0).then_some(published),
                failure: Some(failure),
            };
        }
        published = next;
    }
    PublishedCommits {
        version: (published >= 0).then_some(published),
        failure: None,
    }
}

/// Stages a commit on top of the latest version of the catalog, and publishes the ratified
/// commits before it at the same time. Returns the staged commit and the latest version up
/// to which every commit is published.
async fn stage_and_publish_ratified_commits<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    response: &DeltaRatifiedCommitResponse,
    staging: BoxFuture<'static, DeltaResult<CatalogManagedStagedCommit>>,
) -> Result<(CatalogManagedStagedCommit, Option<i64>)>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let to_error = |e: DeltaError| DataFusionError::External(Box::new(e));
    if response.latest_table_version < 0 {
        // The version of the commit is not known before it is staged.
        let staged = staging.await.map_err(to_error)?;
        let published =
            publish_ratified_commits_before(context, table, log_store, response, staged.version)
                .await;
        return Ok((staged, published.version));
    }
    // The staged commit has the version after the latest version of the catalog.
    let version = response
        .latest_table_version
        .checked_add(1)
        .ok_or_else(|| {
            to_error(DeltaError::Generic(format!(
                "Delta table version overflow: {}",
                response.latest_table_version
            )))
        })?;
    let (staged, published) = futures::join!(
        staging,
        publish_ratified_commits_before(context, table, log_store, response, version)
    );
    Ok((staged.map_err(to_error)?, published.version))
}

/// The number of published commits that are looked up at the same time before a commit.
const PUBLISHED_COMMIT_LOOKUP_CONCURRENCY: usize = 16;

/// Publishes a commit that the catalog ratified once every version before it is published,
/// since the versions of a table are published in order. A failure to publish does not fail
/// the commit, which any writer of the table may publish later. Returns whether the commit
/// and every version before it are published.
async fn publish_ratified_commit<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    staged: &CatalogManagedStagedCommit,
    latest_backfilled_version: Option<i64>,
) -> bool
where
    C: SessionExtensionAccessor + ?Sized,
{
    let expected_backfilled = staged.version.checked_sub(1);
    if expected_backfilled.is_none() || latest_backfilled_version != expected_backfilled {
        warn!(
            "Catalog-managed Delta commit version {} is not published since an earlier version is not published",
            staged.version
        );
        return false;
    }
    if let Err(error) = publish_commit_bytes(
        context,
        table,
        log_store,
        &staged.staged_path,
        staged.version,
        staged.log_bytes.clone(),
        None,
    )
    .await
    {
        warn!(
            "Failed to publish catalog-managed Delta commit version {} after catalog ratification: {error}",
            staged.version
        );
        return false;
    }
    true
}

/// Returns the checkpoint interval of the table after a commit on top of the `base` snapshot.
fn post_commit_checkpoint_interval(
    base: &DeltaSnapshot,
    finalized_metadata: Option<&Metadata>,
) -> i64 {
    let interval = finalized_metadata
        .map(|metadata| {
            TableProperties::from(metadata.configuration().iter()).checkpoint_interval()
        })
        .unwrap_or_else(|| base.table_properties().checkpoint_interval());
    i64::try_from(interval.get()).unwrap_or(i64::MAX)
}

/// Writes a checkpoint for a published commit when its version is at the checkpoint interval
/// of the table. A catalog-managed table may only be checkpointed at a version whose commit
/// and the commits before it are published in `_delta_log`. A failure to write the checkpoint
/// does not fail the commit, since the log can always be replayed without it. Returns whether
/// the checkpoint is written.
async fn checkpoint_published_commit(log_store: &LogStoreRef, version: i64, interval: i64) -> bool {
    if !should_create_checkpoint(version, interval) {
        return false;
    }
    match create_checkpoint_for(version, log_store.as_ref(), Uuid::new_v4()).await {
        Ok(()) => true,
        Err(error) => {
            warn!(
                "Failed to create checkpoint for catalog-managed Delta version {version}: {error}"
            );
            false
        }
    }
}

/// Checks that the published commit of the version is the ratified commit at the path. A
/// ratified commit that is deleted after it is published cannot be compared, and its published
/// commit is taken as it is. The entity tag is the one of the published commit.
async fn verify_published_commit<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    path: &Path,
    version: i64,
    e_tag: Option<String>,
) -> Result<()>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let published_path = commit_path(version);
    let table_url = &log_store.config().location;
    let target = PublishedRatifiedCommitTarget {
        table_id: &table.table_id,
        table_url,
        published_path: &published_path,
        ratified_staged_path: path,
    };
    let cache = context.extension::<DeltaTableCache>().ok();
    if cache.as_deref().is_some_and(|cache| {
        cache.is_known_published_ratified_commit(
            &context.session_config(),
            &target,
            e_tag.as_deref(),
        )
    }) {
        return Ok(());
    }
    let pre_guard = cache.as_deref().map(|cache| {
        cache.begin_published_ratified_commit_guard(&context.session_config(), table_url)
    });
    let store = log_store.object_store(None);
    let ratified = match store.get(path).await {
        Ok(result) => result
            .bytes()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(DataFusionError::External(Box::new(e))),
    };
    let (published, published_e_tag) = read_object_with_etag(&store, &published_path).await?;
    check_published_commit(&published, &ratified, path, version)?;
    if let (Some(cache), Some(pre_guard)) = (cache, pre_guard) {
        cache.remember_published_ratified_commit(
            &context.session_config(),
            &pre_guard,
            &target,
            published_e_tag,
        );
    }
    Ok(())
}

/// Copies a ratified commit to its place in the published Delta log. A commit that is
/// published already is not written again, and must be the ratified commit.
async fn publish_commit<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    path: &Path,
    version: i64,
) -> Result<()>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let published = commit_path(version);
    if *path == published {
        return Ok(());
    }
    let table_url = &log_store.config().location;
    let pre_guard = context.extension::<DeltaTableCache>().ok().map(|cache| {
        cache.begin_published_ratified_commit_guard(&context.session_config(), table_url)
    });
    let store = log_store.object_store(None);
    let bytes = read_object(&store, path).await?;
    publish_commit_bytes(context, table, log_store, path, version, bytes, pre_guard).await
}

/// Publishes already-serialized ratified commit bytes to `_delta_log/{version}.json`
/// without re-reading the staged file from object storage.
async fn publish_commit_bytes<C>(
    context: &C,
    table: &DeltaCatalogManagedTable,
    log_store: &LogStoreRef,
    path: &Path,
    version: i64,
    bytes: Bytes,
    pre_guard: Option<PublishedRatifiedCommitGuard>,
) -> Result<()>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let published = commit_path(version);
    if *path == published {
        return Ok(());
    }
    let table_url = &log_store.config().location;
    let target = PublishedRatifiedCommitTarget {
        table_id: &table.table_id,
        table_url,
        published_path: &published,
        ratified_staged_path: path,
    };
    let cache = context.extension::<DeltaTableCache>().ok();
    let pre_guard = pre_guard.or_else(|| {
        cache.as_deref().map(|cache| {
            cache.begin_published_ratified_commit_guard(&context.session_config(), table_url)
        })
    });
    let store = log_store.object_store(None);
    let options = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    let verified_e_tag = match store
        .put_opts(&published, bytes.clone().into(), options)
        .await
    {
        Ok(result) => result.e_tag,
        Err(ObjectStoreError::AlreadyExists { .. }) => {
            let (existing, existing_e_tag) = read_object_with_etag(&store, &published).await?;
            check_published_commit(&existing, &bytes, path, version)?;
            existing_e_tag
        }
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    if let (Some(cache), Some(pre_guard)) = (cache, pre_guard) {
        cache.remember_published_ratified_commit(
            &context.session_config(),
            &pre_guard,
            &target,
            verified_e_tag,
        );
    }
    Ok(())
}

/// Deletes a staged commit that is not ratified, so that it is never read as a commit of the
/// table. A failure to delete does not change the outcome of the commit.
async fn delete_staged_commit(log_store: &LogStoreRef, staged: &CatalogManagedStagedCommit) {
    if let Err(error) = log_store
        .object_store(None)
        .delete(&staged.staged_path)
        .await
    {
        warn!(
            "Failed to delete the rejected staged Delta commit `{}`: {error}",
            staged.staged_path
        );
    }
}

fn delta_catalog_managed_commit(
    table: &DeltaCatalogManagedTable,
    base: &DeltaSnapshot,
    staged: &CatalogManagedStagedCommit,
    latest_backfilled_version: Option<i64>,
) -> DeltaCatalogCommit {
    DeltaCatalogCommit {
        table_id: table.table_id.clone(),
        table_uri: table.table_uri.clone(),
        commit_info: Some(DeltaCatalogCommitInfo {
            version: staged.version,
            timestamp: staged.in_commit_timestamp,
            file_name: staged.file_name.clone(),
            file_size: staged.file_size,
            file_modification_timestamp: staged.file_modification_timestamp,
        }),
        latest_backfilled_version,
        delta_log: delta_commit_actions(base, staged),
    }
}

/// Returns the finalized metadata action, protocol action, and domain metadata actions of
/// the staged commit. The metadata action and the protocol action come with the metadata
/// and the protocol of the base snapshot.
fn delta_commit_actions(
    base: &DeltaSnapshot,
    staged: &CatalogManagedStagedCommit,
) -> DeltaCommitActions {
    let changes_definition = staged.metadata.is_some()
        || staged.protocol.is_some()
        || !staged.domain_metadata.is_empty();
    let domain_info = |action: &DomainMetadata| DeltaDomainMetadataInfo {
        domain: action.domain.clone(),
        configuration: action.configuration.clone(),
        removed: action.removed,
    };
    DeltaCommitActions {
        metadata: staged.metadata.as_ref().map(delta_metadata_info),
        base_metadata: changes_definition.then(|| delta_metadata_info(base.metadata())),
        protocol: staged.protocol.as_ref().map(delta_protocol_info),
        base_protocol: changes_definition.then(|| delta_protocol_info(base.protocol())),
        domain_metadata: staged.domain_metadata.iter().map(domain_info).collect(),
        base_domain_metadata: if changes_definition {
            [
                crate::spec::CLUSTERING_DOMAIN_NAME,
                crate::spec::ROW_TRACKING_DOMAIN_NAME,
            ]
            .iter()
            .filter_map(|name| base.domain_metadata().get(*name))
            .map(domain_info)
            .collect()
        } else {
            vec![]
        },
    }
}
