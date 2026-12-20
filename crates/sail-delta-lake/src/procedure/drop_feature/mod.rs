// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/commands/alterDeltaTableCommands.scala
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/PreDowngradeTableFeatureCommand.scala

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::array::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{Result, internal_err, plan_err};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::error::NonRetryableError;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use super::{optimize, optional_bool, optional_string, vacuum};
use crate::deletion_vector::resolve_dv_absolute_path;
use crate::delta_log::LogStoreRef;
use crate::physical_plan::DeltaWriteContext;
use crate::schema::schema_contains_type_widening_metadata;
use crate::snapshot::DeltaSnapshot;
use crate::spec::properties::CHECKPOINT_PROTECTION_VERSION;
use crate::spec::utils::encode_path;
use crate::spec::{
    Add, CheckpointPolicy, ColumnMappingMode, CommitAction, DataType, DeltaOperation,
    ENABLE_ROW_TRACKING_KEY, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, Metadata, Protocol, ROW_TRACKING_DOMAIN_NAME,
    ROW_TRACKING_SUSPENDED_KEY, Remove, StructType, TableFeature, canonicalize_table_property_key,
};
use crate::transaction::CommitBuilder;

mod history;

pub(super) struct DropFeature {
    feature: TableFeature,
    truncate: bool,
}

impl DropFeature {
    pub(super) fn validate(
        snapshot: &DeltaSnapshot,
        invocation: &LakeProcedureInvocation,
    ) -> Result<Self> {
        let Some(name) = optional_string(invocation, "feature")? else {
            return plan_err!("Missing DROP FEATURE name");
        };
        let truncate = optional_bool(invocation, "truncate_history")?.unwrap_or(false);
        if name.to_ascii_lowercase().starts_with("delta.")
            && canonicalize_table_property_key(name).is_some()
        {
            return plan_err!(
                "[DELTA_FEATURE_DROP_FEATURE_IS_DELTA_PROPERTY] {name} is a table property"
            );
        }
        let Ok(feature) = TableFeature::parse_str_name(name) else {
            return plan_err!(
                "[DELTA_FEATURE_DROP_UNSUPPORTED_CLIENT_FEATURE] Unknown Delta feature {name}"
            );
        };
        let (_, features) = snapshot.protocol().table_features_for_upgrade();
        if name != feature.as_str() || !features.contains(&feature) {
            return plan_err!(
                "[DELTA_FEATURE_DROP_FEATURE_NOT_PRESENT] {name} is absent from the table protocol"
            );
        }
        match feature {
            TableFeature::DeletionVectors
            | TableFeature::MaterializePartitionColumns
            | TableFeature::TypeWidening
            | TableFeature::TypeWideningPreview
            | TableFeature::InCommitTimestamp
            | TableFeature::CheckpointProtection
            | TableFeature::V2Checkpoint
            | TableFeature::VacuumProtocolCheck
            | TableFeature::RowTracking => {}
            TableFeature::CheckConstraints => {
                if let Some(key) = snapshot
                    .metadata()
                    .configuration()
                    .keys()
                    .find(|k| k.to_ascii_lowercase().starts_with("delta.constraints."))
                {
                    return plan_err!(
                        "[DELTA_CANNOT_DROP_CHECK_CONSTRAINT_FEATURE] Drop constraint {key} first"
                    );
                }
            }
            TableFeature::DomainMetadata => {
                if let Some(dependent) = features
                    .iter()
                    .find(|f| matches!(f, TableFeature::RowTracking | TableFeature::Clustering))
                {
                    return plan_err!(
                        "[DELTA_FEATURE_DROP_DEPENDENT_FEATURE] {name} is required by {}",
                        dependent.as_str()
                    );
                }
            }
            TableFeature::ColumnMapping => {
                crate::ddl::validate_unmapped_names(snapshot.schema().fields())?;
                if features.contains(&TableFeature::Clustering) {
                    return plan_err!(
                        "Dropping column mapping on a clustered table is not supported"
                    );
                }
            }
            _ => {
                return plan_err!(
                    "[DELTA_FEATURE_DROP_NONREMOVABLE_FEATURE] Dropping {name} is not supported"
                );
            }
        }
        if truncate && !feature.is_reader_feature() && feature != TableFeature::CheckpointProtection
        {
            return plan_err!(
                "[DELTA_FEATURE_DROP_HISTORY_TRUNCATION_NOT_ALLOWED] {name} does not require history truncation"
            );
        }
        if !truncate && feature == TableFeature::CheckpointProtection {
            return plan_err!(
                "[DELTA_FEATURE_CAN_ONLY_DROP_CHECKPOINT_PROTECTION_WITH_HISTORY_TRUNCATION] Use TRUNCATE HISTORY"
            );
        }
        Ok(Self { feature, truncate })
    }

    pub(super) fn needs_rewrite(&self, snapshot: &DeltaSnapshot) -> Result<bool> {
        Ok(match self.feature {
            TableFeature::DeletionVectors => {
                snapshot.adds().iter().any(|a| a.deletion_vector.is_some())
            }
            TableFeature::ColumnMapping => {
                snapshot.effective_column_mapping_mode() != ColumnMappingMode::None
            }
            TableFeature::TypeWidening | TableFeature::TypeWideningPreview => {
                schema_contains_type_widening_metadata(&snapshot.metadata().parse_schema()?)
            }
            _ => false,
        })
    }

    pub(super) async fn rewrite_candidates(
        &self,
        session: &dyn Session,
        snapshot: &DeltaSnapshot,
        log_store: &LogStoreRef,
        mut candidates: Vec<Add>,
    ) -> Result<Vec<Add>> {
        match self.feature {
            TableFeature::DeletionVectors => {
                candidates.retain(|file| file.deletion_vector.is_some());
                Ok(candidates)
            }
            TableFeature::ColumnMapping => Ok(candidates),
            TableFeature::TypeWidening | TableFeature::TypeWideningPreview => {
                super::reorg::files_with_different_types(session, snapshot, log_store, candidates)
                    .await
            }
            _ => Ok(vec![]),
        }
    }

    pub(super) fn prepare_writer(
        &self,
        snapshot: &DeltaSnapshot,
        writer: &mut DeltaWriteContext,
    ) -> Result<()> {
        if self.feature == TableFeature::ColumnMapping {
            writer.effective_column_mapping_mode = ColumnMappingMode::None;
            writer.logical_kernel_for_mapping = None;
            writer.physical_partition_columns = snapshot.metadata().partition_columns().clone();
            writer.final_schema =
                stripped_schema(snapshot.metadata().parse_schema()?, &self.feature);
        }
        Ok(())
    }

    fn protected(&self) -> bool {
        self.feature.is_reader_feature() && !self.truncate
    }

    fn protocol(&self, old: &Protocol) -> Protocol {
        let (mut readers, mut writers) = old.table_features_for_upgrade();
        readers.retain(|f| *f != self.feature);
        writers.retain(|f| *f != self.feature);
        if self.protected() && !writers.contains(&TableFeature::CheckpointProtection) {
            writers.push(TableFeature::CheckpointProtection);
        }
        Protocol::new(3, 7, Some(readers), Some(writers)).normalize_for_alter()
    }
}

fn stripped_schema(schema: StructType, feature: &TableFeature) -> StructType {
    fn strip(ty: &mut DataType, feature: &TableFeature) {
        match ty {
            DataType::Struct(s) => **s = stripped_schema((**s).clone(), feature),
            DataType::Array(a) => strip(&mut a.element_type, feature),
            DataType::Map(m) => {
                strip(&mut m.key_type, feature);
                strip(&mut m.value_type, feature);
            }
            _ => {}
        }
    }
    StructType::new_unchecked(schema.fields().cloned().map(|mut field| {
        strip(&mut field.data_type, feature);
        field.metadata.retain(|k, _| match feature {
            TableFeature::ColumnMapping => {
                !k.starts_with("delta.columnMapping.") && k != "parquet.field.id"
            }
            _ => k != "delta.typeChanges",
        });
        field
    }))
}

struct Downgrade {
    snapshot: Arc<DeltaSnapshot>,
    log: LogStoreRef,
    user_metadata: Option<String>,
    session_timezone: SparkTimeZone,
}

impl Downgrade {
    // Every step is pinned to the previous step's exact version. Never rebase a
    // downgrade over a concurrent write that could reintroduce feature traces.
    async fn commit(
        &mut self,
        operation: DeltaOperation,
        actions: Vec<CommitAction>,
    ) -> Result<()> {
        let next = self.snapshot.version() + 1;
        CommitBuilder::from(
            crate::transaction::CommitProperties::default()
                .with_user_metadata(self.user_metadata.clone())
                .with_session_timezone(self.session_timezone)
                .without_checkpoint()
                .with_max_retries(0),
        )
        .with_actions(actions)
        .build(Some(self.snapshot.clone()), self.log.clone(), operation)
        .await?;
        self.snapshot = Arc::new(
            DeltaSnapshot::try_new_authoritative(
                self.log.as_ref(),
                self.snapshot.load_config().clone(),
                Some(next),
            )
            .await?,
        );
        Ok(())
    }

    async fn set_properties(&mut self, properties: &[(&str, &str)]) -> Result<()> {
        let properties: HashMap<_, _> = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut config = self.snapshot.metadata().configuration().clone();
        config.extend(properties.clone());
        let metadata = self.snapshot.metadata().clone().with_configuration(config);
        self.commit(
            DeltaOperation::SetTableProperties { properties },
            vec![CommitAction::Metadata(metadata)],
        )
        .await
    }

    async fn unset(&mut self, keys: &[&str], metadata: Metadata) -> Result<()> {
        let metadata = keys.iter().fold(metadata, |m, k| m.remove_config_key(k));
        let properties = keys.iter().map(|k| k.to_string()).collect();
        self.commit(
            DeltaOperation::UnsetFeatureProperties { properties },
            vec![CommitAction::Metadata(metadata)],
        )
        .await
    }

    async fn dv_tombstones(&mut self) -> Result<()> {
        let root = self.snapshot.table_url();
        let mut missing = BTreeSet::new();
        let retained = self
            .snapshot
            .unexpired_tombstones(self.log.as_ref())
            .await?
            .collect::<Vec<_>>();
        for remove in &retained {
            if let Some(dv) = &remove.deletion_vector
                && let Some(url) = resolve_dv_absolute_path(root, dv)?
                && let Some(path) = vacuum::relative_path(root, &url)?
            {
                missing.insert(encode_path(path.as_ref()));
            }
        }
        for remove in retained {
            if remove.deletion_vector.is_none() {
                missing.remove(&remove.path);
            }
        }
        let now = Utc::now().timestamp_millis();
        let actions = missing
            .into_iter()
            .map(|path| {
                CommitAction::Remove(Remove {
                    path,
                    deletion_timestamp: Some(now),
                    data_change: false,
                    ..Default::default()
                })
            })
            .collect();
        self.commit(DeltaOperation::DeletionVectorTombstones {}, actions)
            .await
    }

    async fn unbackfill(&mut self) -> Result<()> {
        if self.snapshot.table_properties().enable_row_tracking()
            || !self.snapshot.table_properties().row_tracking_suspended()
        {
            self.set_properties(&[
                (ENABLE_ROW_TRACKING_KEY, "false"),
                (ROW_TRACKING_SUSPENDED_KEY, "true"),
            ])
            .await?;
        }
        let actions: Vec<_> = self
            .snapshot
            .adds()
            .iter()
            .filter(|a| a.base_row_id.is_some() || a.default_row_commit_version.is_some())
            .cloned()
            .map(|mut add| {
                add.data_change = false;
                add.base_row_id = None;
                add.default_row_commit_version = None;
                CommitAction::Add(add)
            })
            .collect();
        if !actions.is_empty() {
            self.commit(DeltaOperation::RowTrackingUnbackfill {}, actions)
                .await?;
        }
        Ok(())
    }

    async fn prepare(
        &mut self,
        drop: &DropFeature,
        mut rewrite: Vec<CommitAction>,
    ) -> Result<bool> {
        let metadata = self.snapshot.metadata().clone();
        let config = metadata.configuration();
        let before = self.snapshot.version();
        match drop.feature {
            TableFeature::DeletionVectors => {
                let key = "delta.enableDeletionVectors";
                if config
                    .get(key)
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"))
                    || !rewrite.is_empty()
                {
                    self.unset(&[key], metadata).await?;
                }
                if !rewrite.is_empty() {
                    self.commit(DeltaOperation::Reorg { predicate: None }, rewrite)
                        .await?;
                }
                let changed = before != self.snapshot.version();
                self.dv_tombstones().await?;
                return Ok(changed);
            }
            TableFeature::ColumnMapping => {
                let schema = metadata.parse_schema()?;
                let cleaned = stripped_schema(schema.clone(), &drop.feature);
                if cleaned != schema
                    || self.snapshot.column_mapping_mode() != ColumnMappingMode::None
                {
                    let updated = metadata
                        .with_schema(&cleaned)?
                        .remove_config_key("delta.columnMapping.mode")
                        .remove_config_key("delta.columnMapping.maxColumnId");
                    rewrite.push(CommitAction::Metadata(updated));
                    self.commit(DeltaOperation::Reorg { predicate: None }, rewrite)
                        .await?;
                }
            }
            TableFeature::TypeWidening | TableFeature::TypeWideningPreview => {
                if self.snapshot.table_properties().enable_type_widening() {
                    self.unset(&["delta.enableTypeWidening"], metadata.clone())
                        .await?;
                }
                let schema = metadata.parse_schema()?;
                // Disabling future widening alone leaves no traces requiring retention.
                if !schema_contains_type_widening_metadata(&schema) {
                    return Ok(false);
                }
                let cleaned = stripped_schema(schema, &drop.feature);
                rewrite.push(CommitAction::Metadata(
                    self.snapshot.metadata().clone().with_schema(&cleaned)?,
                ));
                self.commit(DeltaOperation::Reorg { predicate: None }, rewrite)
                    .await?;
            }
            TableFeature::V2Checkpoint
                if self.snapshot.table_properties().checkpoint_policy() == CheckpointPolicy::V2 =>
            {
                self.set_properties(&[("delta.checkpointPolicy", "classic")])
                    .await?;
            }
            TableFeature::InCommitTimestamp => {
                let mut keys = [
                    "delta.inCommitTimestampEnablementVersion",
                    "delta.inCommitTimestampEnablementTimestamp",
                ]
                .into_iter()
                .filter(|k| config.contains_key(*k))
                .collect::<Vec<_>>();
                let mut updated = metadata;
                for key in &keys {
                    updated = updated.remove_config_key(key);
                }
                if self
                    .snapshot
                    .table_properties()
                    .enable_in_commit_timestamps()
                {
                    updated = updated
                        .add_config_key("delta.enableInCommitTimestamps".into(), "false".into());
                    keys.push("delta.enableInCommitTimestamps");
                }
                if !keys.is_empty() {
                    self.commit(
                        DeltaOperation::UnsetFeatureProperties {
                            properties: keys.into_iter().map(str::to_string).collect(),
                        },
                        vec![CommitAction::Metadata(updated)],
                    )
                    .await?;
                }
            }
            TableFeature::RowTracking => self.unbackfill().await?,
            TableFeature::DomainMetadata => {
                let actions: Vec<_> = self
                    .snapshot
                    .domain_metadata()
                    .values()
                    .filter(|d| !d.removed)
                    .cloned()
                    .map(|mut d| {
                        d.removed = true;
                        CommitAction::DomainMetadata(d)
                    })
                    .collect();
                if !actions.is_empty() {
                    self.commit(
                        DeltaOperation::DomainMetadataCleanup {
                            count: actions.len(),
                        },
                        actions,
                    )
                    .await?;
                }
            }
            TableFeature::CheckpointProtection => {
                self.truncate_protected_history().await?;
                self.unset(&[CHECKPOINT_PROTECTION_VERSION], metadata)
                    .await?;
            }
            _ => {}
        }
        Ok(before != self.snapshot.version())
    }

    async fn finish(&mut self, drop: DropFeature) -> Result<()> {
        let mut metadata = self.snapshot.metadata().clone();
        let mut actions = vec![];
        if drop.protected() {
            metadata = metadata.add_config_key(
                CHECKPOINT_PROTECTION_VERSION.into(),
                (self.snapshot.version() + 1).to_string(),
            );
        }
        match drop.feature {
            TableFeature::RowTracking => {
                for key in [
                    ENABLE_ROW_TRACKING_KEY,
                    ROW_TRACKING_SUSPENDED_KEY,
                    MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
                    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
                ] {
                    metadata = metadata.remove_config_key(key);
                }
                if let Some(domain) = self
                    .snapshot
                    .domain_metadata()
                    .get(ROW_TRACKING_DOMAIN_NAME)
                {
                    let mut removed = domain.clone();
                    removed.removed = true;
                    actions.push(CommitAction::DomainMetadata(removed));
                }
            }
            TableFeature::MaterializePartitionColumns => {
                metadata =
                    metadata.remove_config_key("delta.enableMaterializePartitionColumnsFeature");
            }
            _ => {}
        }
        actions.push(CommitAction::Metadata(metadata));
        actions.push(CommitAction::Protocol(
            drop.protocol(self.snapshot.protocol()),
        ));
        let checkpoint = drop.protected();
        self.commit(
            DeltaOperation::DropFeature {
                feature: drop.feature,
                truncate_history: drop.truncate,
            },
            actions,
        )
        .await?;
        if checkpoint {
            self.checkpoint().await?;
        }
        Ok(())
    }
}

pub(super) async fn execute(
    session: &dyn Session,
    snapshot: Arc<DeltaSnapshot>,
    log: LogStoreRef,
    invocation: &LakeProcedureInvocation,
    user_metadata: Option<String>,
    rewrite: Option<(optimize::DeltaOptimizePlan, Vec<Add>)>,
) -> Result<RecordBatch> {
    let drop = DropFeature::validate(&snapshot, invocation)?;
    let expected = if drop.needs_rewrite(&snapshot)? {
        drop.rewrite_candidates(session, &snapshot, &log, snapshot.adds().to_vec())
            .await?
    } else {
        vec![]
    };
    let actions = match rewrite {
        Some((plan, added)) => {
            if expected.is_empty() {
                return plan_err!("Delta DROP FEATURE rewrite requirements changed after planning");
            }
            let mut expected = expected;
            let mut actual = plan.removed;
            expected.sort_by(|a, b| a.path.cmp(&b.path));
            actual.sort_by(|a, b| a.path.cmp(&b.path));
            if expected != actual {
                return internal_err!("Incomplete Delta DROP FEATURE rewrite plan");
            }
            optimize::rewrite_actions(&actual, &added, Utc::now().timestamp_millis())
        }
        None => {
            if !expected.is_empty() {
                return plan_err!("Delta DROP FEATURE rewrite requirements changed after planning");
            }
            vec![]
        }
    };
    // Even a retention error may follow committed cleanup. A task retry would
    // execute a second DROP FEATURE and lose the first command's result.
    let mut downgrade = Downgrade {
        snapshot,
        log,
        user_metadata,
        session_timezone: session_spark_time_zone(session.config_options()),
    };
    async {
        let changed = downgrade.prepare(&drop, actions).await?;
        if drop.needs_rewrite(&downgrade.snapshot)? && !downgrade.snapshot.adds().is_empty() {
            return plan_err!(
                "[DELTA_FEATURE_DROP_CONFLICT_REVALIDATION_FAIL] Feature traces remain after cleanup"
            );
        }
        if drop.feature.is_reader_feature() {
            downgrade.protect_history(&drop, changed).await?;
        }
        downgrade.finish(drop).await?;
        Ok(RecordBatch::new_empty(invocation.procedure.schema()))
    }
    .await
    .map_err(NonRetryableError::wrap)
}
