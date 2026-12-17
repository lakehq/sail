// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion::catalog::Session;
use datafusion_common::{Result, plan_err};
use sail_common_datafusion::session::config::SessionConfigService;
use serde::{Deserialize, Serialize};

use crate::options::r#gen::IcebergReadOptions;
use crate::spec::snapshots::{MAIN_BRANCH, SnapshotRetention};
use crate::spec::{Snapshot, TableMetadata, TableRequirement};

pub(crate) const SPARK_WAP_BRANCH: &str = "spark.wap.branch";
pub(crate) const SPARK_WAP_ID: &str = "spark.wap.id";
pub(crate) const WRITE_WAP_ENABLED: &str = "write.wap.enabled";
pub(crate) const STAGED_WAP_ID_PROP: &str = "wap.id";

/// Commit destination for an Iceberg snapshot write.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum SnapshotCommitTarget {
    /// Advance (or create, when `create_if_missing` is true) the named branch ref
    /// (defaults to `"main"`).
    Branch {
        name: String,
        #[serde(default)]
        create_if_missing: bool,
    },
    /// Stage the snapshot only (`AddSnapshot` without `SetSnapshotRef`),
    /// used for `spark.wap.id` when `write.wap.enabled = true`.
    StageOnly,
}

impl Default for SnapshotCommitTarget {
    fn default() -> Self {
        Self::Branch {
            name: MAIN_BRANCH.to_string(),
            create_if_missing: true,
        }
    }
}

impl SnapshotCommitTarget {
    pub fn branch(name: impl Into<String>, create_if_missing: bool) -> Self {
        Self::Branch {
            name: name.into(),
            create_if_missing,
        }
    }

    pub fn branch_name(&self) -> Option<&str> {
        match self {
            Self::Branch { name, .. } => Some(name.as_str()),
            Self::StageOnly => None,
        }
    }

    pub fn create_if_missing(&self) -> bool {
        match self {
            Self::Branch {
                create_if_missing, ..
            } => *create_if_missing,
            Self::StageOnly => false,
        }
    }

    pub fn is_stage_only(&self) -> bool {
        matches!(self, Self::StageOnly)
    }

    pub fn is_main(&self) -> bool {
        matches!(self, Self::Branch { name, .. } if name == MAIN_BRANCH)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SessionWapConfig {
    pub wap_branch: Option<String>,
    pub wap_id: Option<String>,
}

impl SessionWapConfig {
    pub(crate) fn from_session(ctx: &dyn Session) -> Result<Self> {
        let Some(service) = ctx.config().get_extension::<SessionConfigService>() else {
            return Ok(Self::default());
        };
        let values = service.get_options(&[SPARK_WAP_BRANCH, SPARK_WAP_ID])?;
        let wap_branch = values
            .first()
            .cloned()
            .flatten()
            .filter(|value| !value.is_empty());
        // Preserve `spark.wap.id` verbatim: Spark stages any non-null WAP ID without trimming.
        let wap_id = values.get(1).cloned().flatten();
        Ok(Self { wap_branch, wap_id })
    }

    pub(crate) fn validate_not_both_set(&self) -> Result<()> {
        if let (Some(wap_id), Some(wap_branch)) = (&self.wap_id, &self.wap_branch) {
            return plan_err!(
                "Cannot set both WAP ID and branch, but got ID [{wap_id}] and branch [{wap_branch}]"
            );
        }
        Ok(())
    }
}

pub(crate) fn is_wap_enabled(properties: &HashMap<String, String>) -> bool {
    properties
        .get(WRITE_WAP_ENABLED)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

pub(crate) fn is_wap_enabled_in_pairs(properties: &[(String, String)]) -> bool {
    properties
        .iter()
        .rev()
        .find(|(key, _)| key == WRITE_WAP_ENABLED)
        .is_some_and(|(_, value)| value.eq_ignore_ascii_case("true"))
}

/// Apply `spark.wap.branch` to `IcebergReadOptions` when `write.wap.enabled = true`
/// and no explicit snapshot selector was requested.
pub(crate) fn apply_wap_read_branch(
    ctx: &dyn Session,
    table_meta: &TableMetadata,
    options: &mut IcebergReadOptions,
) -> Result<()> {
    if !is_wap_enabled(&table_meta.properties) {
        return Ok(());
    }
    let wap = SessionWapConfig::from_session(ctx)?;
    wap.validate_not_both_set()?;

    let has_explicit_selector = options.branch.is_some()
        || options.tag.is_some()
        || options.use_ref.is_some()
        || options.version_as_of.is_some()
        || options.snapshot_id.is_some()
        || options.timestamp_as_of.is_some();
    if has_explicit_selector {
        return Ok(());
    }

    if let Some(wap_branch) = wap.wap_branch
        && (wap_branch == MAIN_BRANCH || table_meta.refs.contains_key(&wap_branch))
    {
        options.branch = Some(wap_branch);
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedWriteTarget {
    pub commit_target: SnapshotCommitTarget,
    pub wap_id: Option<String>,
}

/// Resolve the write commit target and optional staged WAP ID for an Iceberg write or DML.
pub(crate) fn resolve_write_target(
    ctx: &dyn Session,
    table_meta: Option<&TableMetadata>,
    table_properties: &[(String, String)],
    explicit_branch: Option<&str>,
) -> Result<ResolvedWriteTarget> {
    let wap_enabled = match table_meta {
        Some(meta) => is_wap_enabled(&meta.properties),
        None => is_wap_enabled_in_pairs(table_properties),
    };
    let wap = SessionWapConfig::from_session(ctx)?;
    if wap_enabled {
        wap.validate_not_both_set()?;
    }

    if let Some(branch) = explicit_branch {
        if branch.trim().is_empty() {
            return plan_err!("Iceberg branch name must not be empty");
        }
        if branch != MAIN_BRANCH {
            let Some(meta) = table_meta else {
                return plan_err!("Cannot use branch (does not exist): {branch}");
            };
            let Some(ref_entry) = meta.refs.get(branch) else {
                return plan_err!("Cannot use branch (does not exist): {branch}");
            };
            if !ref_entry.is_branch() {
                return plan_err!(
                    "{branch} is a tag, not a branch. Tags cannot be targets for producing snapshots"
                );
            }
        }
        if wap_enabled && let Some(wap_id) = wap.wap_id {
            if branch == MAIN_BRANCH {
                return Ok(ResolvedWriteTarget {
                    commit_target: SnapshotCommitTarget::StageOnly,
                    wap_id: Some(wap_id),
                });
            }
            return plan_err!(
                "Cannot set both WAP ID and branch, but got ID [{wap_id}] and branch [{branch}]"
            );
        }
        return Ok(ResolvedWriteTarget {
            commit_target: SnapshotCommitTarget::Branch {
                name: branch.to_string(),
                create_if_missing: branch == MAIN_BRANCH,
            },
            wap_id: None,
        });
    }

    if wap_enabled {
        if let Some(wap_id) = wap.wap_id {
            return Ok(ResolvedWriteTarget {
                commit_target: SnapshotCommitTarget::StageOnly,
                wap_id: Some(wap_id),
            });
        }
        if let Some(wap_branch) = wap.wap_branch {
            if wap_branch != MAIN_BRANCH
                && let Some(meta) = table_meta
                && let Some(ref_entry) = meta.refs.get(&wap_branch)
                && !ref_entry.is_branch()
            {
                return plan_err!(
                    "{wap_branch} is a tag, not a branch. Tags cannot be targets for producing snapshots"
                );
            }
            return Ok(ResolvedWriteTarget {
                commit_target: SnapshotCommitTarget::Branch {
                    name: wap_branch,
                    create_if_missing: true,
                },
                wap_id: None,
            });
        }
    }

    Ok(ResolvedWriteTarget {
        commit_target: SnapshotCommitTarget::default(),
        wap_id: None,
    })
}

/// Resolve the base snapshot for committing to `target`:
/// - `Branch { name: "main", .. }` or `StageOnly`: `main`'s current snapshot.
/// - `Branch { name, .. }` where `name` exists in `refs`: that branch's head snapshot.
/// - `Branch { name, create_if_missing: true }` where `name` does not yet exist (auto-created WAP branch):
///   `main`'s current snapshot (or `None` if `main` is empty).
/// - `Branch { name, create_if_missing: false }` where `name` no longer exists (e.g. dropped concurrently):
///   returns an error rather than silently recreating the branch from `main`.
pub(crate) fn target_snapshot<'a>(
    meta: &'a TableMetadata,
    target: &SnapshotCommitTarget,
) -> Result<Option<&'a Snapshot>> {
    match target {
        SnapshotCommitTarget::StageOnly => Ok(meta.current_snapshot()),
        SnapshotCommitTarget::Branch { name, .. } if name == MAIN_BRANCH => {
            Ok(meta.current_snapshot())
        }
        SnapshotCommitTarget::Branch {
            name: branch,
            create_if_missing,
        } => {
            let Some(ref_entry) = meta.refs.get(branch) else {
                if *create_if_missing {
                    return Ok(meta.current_snapshot());
                }
                return plan_err!("Cannot use branch (does not exist): {branch}");
            };
            if !ref_entry.is_branch() {
                return plan_err!(
                    "{branch} is a tag, not a branch. Tags cannot be targets for producing snapshots"
                );
            }
            let snapshot = meta
                .snapshots
                .iter()
                .find(|s| s.snapshot_id() == ref_entry.snapshot_id)
                .ok_or_else(|| {
                    datafusion_common::plan_datafusion_err!(
                        "Snapshot for branch {branch} (id={}) not found",
                        ref_entry.snapshot_id
                    )
                })?;
            Ok(Some(snapshot))
        }
    }
}

/// Whether the target branch already exists in `meta.refs` (always true for `main` if `current_snapshot_id` is Some).
pub(crate) fn target_branch_exists(meta: &TableMetadata, target: &SnapshotCommitTarget) -> bool {
    match target {
        SnapshotCommitTarget::StageOnly => meta.current_snapshot_id.is_some(),
        SnapshotCommitTarget::Branch { name, .. } if name == MAIN_BRANCH => {
            meta.current_snapshot_id.is_some()
        }
        SnapshotCommitTarget::Branch { name: branch, .. } => meta.refs.contains_key(branch),
    }
}

/// Preserve existing retention settings when updating an existing branch ref,
/// or use default branch retention when creating a new branch ref.
pub(crate) fn target_branch_retention(
    meta: Option<&TableMetadata>,
    branch: &str,
) -> SnapshotRetention {
    meta.and_then(|m| m.refs.get(branch))
        .filter(|r| r.is_branch())
        .map(|r| r.retention.clone())
        .unwrap_or(SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        })
}

/// Compute the expected snapshot id on the target ref at planning time.
/// - For `Branch { name, .. }` where `name` exists in `refs`: `Some(ref.snapshot_id)`.
/// - For `Branch { name, .. }` where `name != main` does not yet exist: `None` (assert branch doesn't exist yet).
/// - For `Branch { name: "main", .. }` or `StageOnly`: `meta.current_snapshot().map(Snapshot::snapshot_id)`.
pub(crate) fn planned_expected_snapshot_id(
    meta: &TableMetadata,
    target: &SnapshotCommitTarget,
) -> Option<i64> {
    match target {
        SnapshotCommitTarget::StageOnly => meta.current_snapshot().map(Snapshot::snapshot_id),
        SnapshotCommitTarget::Branch { name, .. } if name == MAIN_BRANCH => {
            meta.current_snapshot().map(Snapshot::snapshot_id)
        }
        SnapshotCommitTarget::Branch { name: branch, .. } => {
            meta.refs.get(branch).map(|entry| entry.snapshot_id)
        }
    }
}

/// Build the `RefSnapshotIdMatch` requirement for `expected_snapshot_id` on `commit_target`.
pub(crate) fn expected_snapshot_requirement(
    expected_snapshot_id: Option<Option<i64>>,
    commit_target: &SnapshotCommitTarget,
) -> Option<TableRequirement> {
    expected_snapshot_id.map(|snapshot_id| {
        let ref_name = match commit_target {
            SnapshotCommitTarget::Branch { name, .. } => name.clone(),
            SnapshotCommitTarget::StageOnly => MAIN_BRANCH.to_string(),
        };
        TableRequirement::RefSnapshotIdMatch {
            r#ref: ref_name,
            snapshot_id,
        }
    })
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion::prelude::SessionConfig;
    use sail_common_datafusion::session::config::{SessionConfigProvider, SessionConfigService};

    use super::*;
    use crate::spec::snapshots::SnapshotReference;
    use crate::spec::{FormatVersion, PartitionSpec, Schema};

    struct MapConfigProvider(BTreeMap<String, String>);

    impl SessionConfigProvider for MapConfigProvider {
        fn get_options(&self, keys: &[&str]) -> datafusion_common::Result<Vec<Option<String>>> {
            Ok(keys.iter().map(|k| self.0.get(*k).cloned()).collect())
        }

        fn get_options_with_prefix(
            &self,
            prefix: &str,
        ) -> datafusion_common::Result<BTreeMap<String, String>> {
            Ok(self
                .0
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
    }

    fn session_with(entries: &[(&str, &str)]) -> SessionState {
        let map = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let service = SessionConfigService::new(Arc::new(MapConfigProvider(map)));
        SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_extension(Arc::new(service)))
            .build()
    }

    fn sample_metadata(wap_enabled: bool) -> TableMetadata {
        let mut properties = HashMap::new();
        if wap_enabled {
            properties.insert(WRITE_WAP_ENABLED.to_string(), "true".to_string());
        }
        let mut refs = HashMap::new();
        refs.insert(
            MAIN_BRANCH.to_string(),
            SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        );
        refs.insert(
            "audit".to_string(),
            SnapshotReference {
                snapshot_id: 2,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: Some(5),
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            },
        );
        refs.insert(
            "v1".to_string(),
            SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            },
        );
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: None,
            location: "memory:///t".to_string(),
            last_sequence_number: 2,
            last_updated_ms: 0,
            last_column_id: 0,
            schemas: vec![Schema::builder().build().expect("schema")],
            current_schema_id: 0,
            partition_specs: vec![PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: 0,
            properties,
            current_snapshot_id: Some(1),
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs,
            statistics: vec![],
            partition_statistics: vec![],
        }
    }

    #[test]
    fn resolve_write_target_ignores_wap_when_disabled() {
        let ctx = session_with(&[(SPARK_WAP_BRANCH, "wap"), (SPARK_WAP_ID, "id1")]);
        let meta = sample_metadata(false);
        let resolved =
            resolve_write_target(&ctx, Some(&meta), &[], None).expect("disabled wap succeeds");
        assert_eq!(
            resolved,
            ResolvedWriteTarget {
                commit_target: SnapshotCommitTarget::default(),
                wap_id: None,
            }
        );
    }

    #[test]
    fn resolve_write_target_rejects_both_wap_id_and_branch() {
        let ctx = session_with(&[(SPARK_WAP_BRANCH, "wap"), (SPARK_WAP_ID, "id1")]);
        let meta = sample_metadata(true);
        let err = resolve_write_target(&ctx, Some(&meta), &[], None)
            .expect_err("setting both wap.id and wap.branch must fail");
        assert!(
            err.to_string()
                .contains("Cannot set both WAP ID and branch, but got ID [id1] and branch [wap]")
        );
    }

    #[test]
    fn resolve_write_target_explicit_branch_validation_and_priority() {
        let ctx = session_with(&[(SPARK_WAP_BRANCH, "wap")]);
        let meta = sample_metadata(true);

        // Explicit existing branch takes priority over spark.wap.branch.
        let resolved =
            resolve_write_target(&ctx, Some(&meta), &[], Some("audit")).expect("explicit branch");
        assert_eq!(
            resolved.commit_target,
            SnapshotCommitTarget::Branch {
                name: "audit".to_string(),
                create_if_missing: false,
            }
        );

        // If an explicit branch is dropped before commit, target_snapshot rejects it
        // instead of silently recreating it from main.
        let mut dropped_meta = meta.clone();
        dropped_meta.refs.remove("audit");
        let err = target_snapshot(&dropped_meta, &resolved.commit_target)
            .expect_err("dropped explicit branch must fail");
        assert!(
            err.to_string()
                .contains("Cannot use branch (does not exist): audit")
        );

        // Non-existent explicit branch fails.
        let err = resolve_write_target(&ctx, Some(&meta), &[], Some("missing"))
            .expect_err("missing explicit branch must fail");
        assert!(
            err.to_string()
                .contains("Cannot use branch (does not exist): missing")
        );

        // Tag as explicit branch fails.
        let err = resolve_write_target(&ctx, Some(&meta), &[], Some("v1"))
            .expect_err("tag as explicit branch must fail");
        assert!(err.to_string().contains("v1 is a tag, not a branch"));
    }

    #[test]
    fn resolve_write_target_wap_branch_allows_auto_creation_and_rejects_tag() {
        let ctx = session_with(&[(SPARK_WAP_BRANCH, "new_wap")]);
        let meta = sample_metadata(true);
        let resolved =
            resolve_write_target(&ctx, Some(&meta), &[], None).expect("auto-create wap branch");
        assert_eq!(
            resolved.commit_target,
            SnapshotCommitTarget::Branch {
                name: "new_wap".to_string(),
                create_if_missing: true,
            }
        );

        let tag_ctx = session_with(&[(SPARK_WAP_BRANCH, "v1")]);
        let err = resolve_write_target(&tag_ctx, Some(&meta), &[], None)
            .expect_err("tag as wap branch must fail");
        assert!(err.to_string().contains("v1 is a tag, not a branch"));
    }

    #[test]
    fn resolve_write_target_wap_id_stages_only() {
        let ctx = session_with(&[(SPARK_WAP_ID, "wap-123")]);
        let meta = sample_metadata(true);
        let resolved = resolve_write_target(&ctx, Some(&meta), &[], None).expect("wap id");
        assert_eq!(
            resolved,
            ResolvedWriteTarget {
                commit_target: SnapshotCommitTarget::StageOnly,
                wap_id: Some("wap-123".to_string()),
            }
        );

        // Explicit `main` branch with spark.wap.id still stages instead of advancing main.
        let resolved_main =
            resolve_write_target(&ctx, Some(&meta), &[], Some(MAIN_BRANCH)).expect("wap id main");
        assert_eq!(
            resolved_main,
            ResolvedWriteTarget {
                commit_target: SnapshotCommitTarget::StageOnly,
                wap_id: Some("wap-123".to_string()),
            }
        );

        // Explicit non-main branch with spark.wap.id is rejected instead of bypassing staging.
        let err = resolve_write_target(&ctx, Some(&meta), &[], Some("audit"))
            .expect_err("wap id with explicit non-main branch must fail");
        assert!(err.to_string().contains(
            "Cannot set both WAP ID and branch, but got ID [wap-123] and branch [audit]"
        ));
    }

    #[test]
    fn apply_wap_read_branch_uses_existing_branch_and_falls_back_when_missing() {
        let meta = sample_metadata(true);

        let ctx_existing = session_with(&[(SPARK_WAP_BRANCH, "audit")]);
        let mut opts = IcebergReadOptions::resolve_option_layers(vec![]).expect("default options");
        apply_wap_read_branch(&ctx_existing, &meta, &mut opts).expect("apply");
        assert_eq!(opts.branch.as_deref(), Some("audit"));

        let ctx_missing = session_with(&[(SPARK_WAP_BRANCH, "not_created_yet")]);
        let mut opts = IcebergReadOptions::resolve_option_layers(vec![]).expect("default options");
        apply_wap_read_branch(&ctx_missing, &meta, &mut opts).expect("fallback");
        assert_eq!(opts.branch, None);

        // Explicit selector wins over spark.wap.branch.
        let mut opts = IcebergReadOptions::resolve_option_layers(vec![]).expect("default options");
        opts.tag = Some("v1".to_string());
        apply_wap_read_branch(&ctx_existing, &meta, &mut opts).expect("explicit tag");
        assert_eq!(opts.branch, None);
        assert_eq!(opts.tag.as_deref(), Some("v1"));
    }
}
