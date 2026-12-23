// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::Schema;
use sail_common_datafusion::catalog::{TableColumnStatus, TableKind};
use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeatures};

use super::{
    AuthoritativeTableState, MetadataMirrorCoordinator, MetadataMirrorPort, MirrorColumnFeatures,
    MirrorReadbackPolicy, MirrorRevision, MirrorSyncOutcome, MirrorTableUpdate, MirrorWriteResult,
};
use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::provider::Namespace;

impl MetadataMirrorCoordinator {
    /// Maximum optimistic CAS retry attempts during drift reconciliation.
    pub const MAX_DRIFT_RECONCILE_ATTEMPTS: usize = 4;

    /// Reconciles an uncertain single-attempt mirror write against a fresh
    /// `load_mirror_entry` readback.
    pub async fn reconcile_metadata_pointer_write(
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        expected_metadata_location: Option<&str>,
        target_metadata_location: &str,
        write_error: CatalogError,
    ) -> CatalogResult<()> {
        let policy = port.readback_policy();
        let readback = port.load_mirror_entry(database, table).await;
        match readback {
            Ok(Some(entry)) if entry.confirms_metadata_location(target_metadata_location) => Ok(()),
            Ok(Some(entry))
                if policy == MirrorReadbackPolicy::ConfirmTargetOrUnchanged
                    && expected_metadata_location.is_some()
                    && entry.observed_metadata_location.as_deref()
                        == expected_metadata_location =>
            {
                Err(write_error)
            }
            Ok(None)
                if policy == MirrorReadbackPolicy::ConfirmTargetOrUnchanged
                    && expected_metadata_location.is_none() =>
            {
                Err(write_error)
            }
            Ok(Some(entry)) => Err(CatalogError::CommitStateUnknown(
                format!(
                    "Could not confirm publication of '{target_metadata_location}' for '{table}' after write error ({write_error}); observed metadata location '{}'",
                    entry
                        .observed_metadata_location
                        .as_deref()
                        .unwrap_or("<none>")
                )
                .into(),
            )),
            Ok(None) => Err(CatalogError::CommitStateUnknown(
                format!(
                    "Could not confirm publication of '{target_metadata_location}' for '{table}': write failed ({write_error}) and table was not found on readback"
                )
                .into(),
            )),
            Err(readback_error) => Err(CatalogError::CommitStateUnknown(
                format!(
                    "Could not confirm publication of '{target_metadata_location}' for '{table}': write failed ({write_error}) and readback failed ({readback_error})"
                )
                .into(),
            )),
        }
    }

    fn schema_matches_columns(
        desired: &Schema,
        columns: &[TableColumnStatus],
        features: MirrorColumnFeatures,
    ) -> bool {
        if desired.fields().len() != columns.len() {
            return false;
        }
        desired.fields().iter().zip(columns.iter()).all(|(f, c)| {
            if f.name() != &c.name || f.data_type() != &c.data_type {
                return false;
            }
            if features.nullability && f.is_nullable() != c.nullable {
                return false;
            }
            if features.comment {
                let desired_comment = f.metadata().get("comment").or_else(|| {
                    features
                        .doc_comment_fallback
                        .then(|| f.metadata().get("doc"))
                        .flatten()
                });
                if desired_comment != c.comment.as_ref() {
                    return false;
                }
            }
            if features.default {
                let desired_default = if features.decode_json_default {
                    ColumnFeatures::from_field(f).current_default()
                } else {
                    f.metadata()
                        .get(ColumnFeatureKey::CurrentDefault.as_str())
                        .cloned()
                };
                if desired_default != c.default {
                    return false;
                }
            }
            true
        })
    }

    /// Reconciles storage-to-catalog drift by projecting `authoritative` state onto
    /// the current mirror entry (preserving catalog-private properties) and applying it
    /// via optimistic CAS with idempotent short-circuit and bounded conflict retry.
    pub async fn reconcile_mirror_drift(
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        authoritative: &AuthoritativeTableState,
    ) -> CatalogResult<MirrorSyncOutcome> {
        let comment_managed = authoritative.comment.is_some();
        let is_excluded_prop = |key: &str| {
            port.is_catalog_private_property(key) || (comment_managed && key == "comment")
        };

        for attempt in 0..Self::MAX_DRIFT_RECONCILE_ATTEMPTS {
            let Some(entry) = port.load_mirror_entry(database, table).await? else {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ));
            };
            let entry = port.hydrate_mirror_entry(database, table, entry).await?;
            if entry.is_view
                || matches!(
                    entry.status.as_ref().map(|s| &s.kind),
                    Some(TableKind::View { .. })
                )
            {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ));
            }
            let Some(TableKind::Table {
                columns, comment, ..
            }) = entry.status.as_ref().map(|s| &s.kind)
            else {
                return Err(CatalogError::External(format!(
                    "Catalog mirror entry for table '{table}' did not hydrate to a table status"
                )));
            };
            let col_features = port.mirror_column_features(&entry);
            let projected = Self::project_mirror_properties(
                entry.properties(),
                &authoritative.properties,
                &authoritative.removed_properties,
                is_excluded_prop,
            );
            let location_changed = authoritative.location.as_deref().is_some_and(|target| {
                entry
                    .location()
                    .map(Self::normalize_location_for_comparison)
                    != Some(Self::normalize_location_for_comparison(target))
            });
            let comment_changed = authoritative
                .comment
                .as_ref()
                .is_some_and(|desired| comment != desired);
            let schema_changed = authoritative.schema.as_ref().is_some_and(|desired| {
                !Self::schema_matches_columns(desired, columns, col_features)
            });

            if !projected.has_changes() && !location_changed && !comment_changed && !schema_changed
            {
                return Ok(MirrorSyncOutcome::AlreadyUpToDate);
            }

            let update = MirrorTableUpdate::ProjectedState {
                schema: schema_changed
                    .then(|| authoritative.schema.clone())
                    .flatten(),
                location: location_changed
                    .then(|| authoritative.location.clone())
                    .flatten(),
                comment: comment_changed
                    .then(|| authoritative.comment.clone())
                    .flatten(),
                set_properties: projected.to_set,
                unset_properties: projected.to_unset,
            };

            match port
                .cas_update_mirror_entry(database, table, &entry.revision, update)
                .await?
            {
                MirrorWriteResult::Applied => return Ok(MirrorSyncOutcome::Updated),
                MirrorWriteResult::Rejected(CatalogError::Conflict(_))
                    if attempt + 1 < Self::MAX_DRIFT_RECONCILE_ATTEMPTS =>
                {
                    continue;
                }
                MirrorWriteResult::Rejected(error) => return Err(error),
                MirrorWriteResult::Uncertain(error) => {
                    // Re-read to see if the write actually converged to the desired state.
                    if let Ok(Some(reloaded)) = port.load_mirror_entry(database, table).await
                        && !reloaded.is_view
                        && let Ok(reloaded) =
                            port.hydrate_mirror_entry(database, table, reloaded).await
                        && !reloaded.is_view
                        && let Some(TableKind::Table {
                            columns, comment, ..
                        }) = reloaded.status.as_ref().map(|s| &s.kind)
                    {
                        let reload_features = port.mirror_column_features(&reloaded);
                        let still_diff = Self::project_mirror_properties(
                            reloaded.properties(),
                            &authoritative.properties,
                            &authoritative.removed_properties,
                            is_excluded_prop,
                        );
                        let loc_ok = authoritative.location.as_deref().is_none_or(|target| {
                            reloaded
                                .location()
                                .map(Self::normalize_location_for_comparison)
                                == Some(Self::normalize_location_for_comparison(target))
                        });
                        let comment_ok = authoritative
                            .comment
                            .as_ref()
                            .is_none_or(|desired| comment == desired);
                        let schema_ok = authoritative.schema.as_ref().is_none_or(|desired| {
                            Self::schema_matches_columns(desired, columns, reload_features)
                        });
                        if !still_diff.has_changes() && loc_ok && comment_ok && schema_ok {
                            return Ok(MirrorSyncOutcome::Updated);
                        }
                    }
                    return Err(CatalogError::CommitStateUnknown(
                        format!(
                            "Could not confirm mirror drift reconciliation for '{table}': {error}"
                        )
                        .into(),
                    ));
                }
            }
        }
        Err(CatalogError::Conflict(format!(
            "Failed to reconcile catalog mirror for '{table}' after {} concurrent updates",
            Self::MAX_DRIFT_RECONCILE_ATTEMPTS
        )))
    }

    /// Safe revision-checked rollback of a newly created mirror entry: deletes
    /// the entry ONLY if its current revision still equals `expected_revision`.
    pub async fn rollback_created_entry(
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        expected_revision: &MirrorRevision,
    ) -> CatalogResult<bool> {
        port.delete_mirror_entry_if_revision(database, table, expected_revision)
            .await
    }

    /// Safe revision-checked rollback of an updated mirror entry: restores
    /// `restore_update` ONLY if the entry's current revision still equals `expected_revision`.
    pub async fn rollback_updated_entry(
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        expected_revision: &MirrorRevision,
        restore_update: MirrorTableUpdate,
    ) -> CatalogResult<bool> {
        let Some(current) = port.load_mirror_entry(database, table).await? else {
            return Ok(false);
        };
        if &current.revision != expected_revision {
            return Ok(false);
        }
        match port
            .cas_update_mirror_entry(database, table, expected_revision, restore_update)
            .await?
        {
            MirrorWriteResult::Applied => Ok(true),
            MirrorWriteResult::Rejected(CatalogError::Conflict(_))
            | MirrorWriteResult::Rejected(CatalogError::NotFound(_, _)) => Ok(false),
            MirrorWriteResult::Rejected(error) => Err(error),
            MirrorWriteResult::Uncertain(error) => Err(CatalogError::CommitStateUnknown(
                format!("Could not confirm revision-checked rollback for '{table}': {error}")
                    .into(),
            )),
        }
    }
}
