// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use sail_common_datafusion::catalog::iceberg::IcebergTableDisplay;
use sail_common_datafusion::catalog::{
    ManagedLocationReservation, TableColumnStatus, TableKind, TableStatus,
};

use super::*;
use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    PublishIcebergTableMode, PublishIcebergTableRequest, TableStorageCredentialsUpdate,
};
use crate::provider::Namespace;

#[derive(Clone, Copy)]
enum MockWriteOutcome {
    Applied,
    Conflict,
    AlreadyExists,
    Uncertain,
}

struct MockMirrorState {
    entry: Option<MirrorTableEntry>,
    next_version: u64,
    /// Scripted outcomes for successive `cas_update_mirror_entry` calls.
    /// Each entry is `(apply_to_state_before_returning, outcome)`.
    update_script: VecDeque<(bool, MockWriteOutcome)>,
    create_script: VecDeque<(bool, MockWriteOutcome)>,
    reserved_locations: HashSet<String>,
    update_calls: usize,
    delete_calls: usize,
    hydrate_calls: usize,
}

struct MockMirrorPort {
    caps: MetadataMirrorCapabilities,
    policy: MirrorReadbackPolicy,
    private_prefix: &'static str,
    column_features: MirrorColumnFeatures,
    state: Mutex<MockMirrorState>,
}

impl MockMirrorPort {
    fn new(
        caps: MetadataMirrorCapabilities,
        policy: MirrorReadbackPolicy,
        entry: Option<MirrorTableEntry>,
    ) -> Self {
        Self {
            caps,
            policy,
            private_prefix: "uc.private.",
            column_features: MirrorColumnFeatures::default(),
            state: Mutex::new(MockMirrorState {
                entry,
                next_version: 2,
                update_script: VecDeque::new(),
                create_script: VecDeque::new(),
                reserved_locations: HashSet::new(),
                update_calls: 0,
                delete_calls: 0,
                hydrate_calls: 0,
            }),
        }
    }

    fn push_update_behavior(&self, apply_mutation: bool, kind: MockWriteOutcome) {
        self.state
            .lock()
            .unwrap()
            .update_script
            .push_back((apply_mutation, kind));
    }

    fn push_create_behavior(&self, apply_mutation: bool, kind: MockWriteOutcome) {
        self.state
            .lock()
            .unwrap()
            .create_script
            .push_back((apply_mutation, kind));
    }
}

fn make_table_status(
    name: &str,
    format: &str,
    location: &str,
    columns: Vec<TableColumnStatus>,
    comment: Option<String>,
    properties: Vec<(String, String)>,
) -> TableStatus {
    TableStatus {
        catalog: Some("mirror".into()),
        database: vec!["db".into()],
        name: name.into(),
        kind: TableKind::Table {
            columns,
            comment,
            constraints: vec![],
            location: Some(location.into()),
            format: format.into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            properties,
            is_external: true,
        },
        catalog_metadata: vec![],
    }
}

fn make_entry(
    rev: &str,
    status: TableStatus,
    is_iceberg: bool,
    observed_ptr: Option<&str>,
    prev_ptr: Option<&str>,
) -> MirrorTableEntry {
    let location = status.kind.location().map(str::to_owned);
    MirrorTableEntry {
        status: Some(status),
        revision: MirrorRevision::new(rev),
        is_view: false,
        is_iceberg,
        location,
        observed_metadata_location: observed_ptr.map(str::to_owned),
        previous_metadata_location: prev_ptr.map(str::to_owned),
        initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
        provider_snapshot: None,
    }
}

fn apply_projected_update(
    entry: &mut MirrorTableEntry,
    update: &MirrorTableUpdate,
    features: MirrorColumnFeatures,
) {
    use sail_common_datafusion::column_features::{ColumnFeatureKey, ColumnFeatures};

    if let MirrorTableUpdate::ProjectedState {
        schema,
        location,
        comment,
        set_properties,
        unset_properties,
    } = update
        && let Some(TableKind::Table {
            columns,
            location: loc,
            comment: cmt,
            properties,
            ..
        }) = entry.status.as_mut().map(|s| &mut s.kind)
    {
        if let Some(schema) = schema {
            *columns = schema
                .fields()
                .iter()
                .map(|f| TableColumnStatus {
                    name: f.name().clone(),
                    data_type: f.data_type().clone(),
                    nullable: if features.nullability {
                        f.is_nullable()
                    } else {
                        true
                    },
                    comment: if features.comment {
                        f.metadata()
                            .get("comment")
                            .or_else(|| {
                                features
                                    .doc_comment_fallback
                                    .then(|| f.metadata().get("doc"))
                                    .flatten()
                            })
                            .cloned()
                    } else {
                        None
                    },
                    default: if features.default {
                        if features.decode_json_default {
                            ColumnFeatures::from_field(f).current_default()
                        } else {
                            f.metadata()
                                .get(ColumnFeatureKey::CurrentDefault.as_str())
                                .cloned()
                        }
                    } else {
                        None
                    },
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                    metadata: BTreeMap::new(),
                })
                .collect();
        }
        if let Some(new_loc) = location {
            *loc = Some(new_loc.clone());
            entry.location = Some(new_loc.clone());
        }
        if let Some(new_comment) = comment {
            *cmt = new_comment.clone();
        }
        properties.retain(|(k, _)| !unset_properties.iter().any(|rm| rm == k));
        for (k, v) in set_properties {
            if let Some((_, existing)) = properties.iter_mut().find(|(ek, _)| ek == k) {
                *existing = v.clone();
            } else {
                properties.push((k.clone(), v.clone()));
            }
        }
    } else if let MirrorTableUpdate::IcebergDisplay {
        metadata_location, ..
    }
    | MirrorTableUpdate::IcebergReplacement {
        new_metadata_location: metadata_location,
        ..
    } = update
    {
        entry.previous_metadata_location = entry.observed_metadata_location.take();
        entry.observed_metadata_location = Some(metadata_location.clone());
    }
}

#[async_trait::async_trait]
impl MetadataMirrorPort for MockMirrorPort {
    fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
        self.caps
    }

    fn readback_policy(&self) -> MirrorReadbackPolicy {
        self.policy
    }

    fn is_catalog_private_property(&self, key: &str) -> bool {
        key.starts_with(self.private_prefix)
    }

    fn mirror_column_features(&self, _entry: &MirrorTableEntry) -> MirrorColumnFeatures {
        self.column_features
    }

    fn supports_iceberg_cas_replacement(&self) -> bool {
        true
    }

    fn supports_iceberg_cas_publication(&self) -> bool {
        !self.caps.iceberg_table_display
    }

    async fn load_mirror_entry(
        &self,
        _database: &Namespace,
        _table: &str,
    ) -> CatalogResult<Option<MirrorTableEntry>> {
        Ok(self.state.lock().unwrap().entry.clone())
    }

    async fn hydrate_mirror_entry(
        &self,
        _database: &Namespace,
        _table: &str,
        entry: MirrorTableEntry,
    ) -> CatalogResult<MirrorTableEntry> {
        self.state.lock().unwrap().hydrate_calls += 1;
        Ok(entry)
    }

    async fn cas_update_mirror_entry(
        &self,
        _database: &Namespace,
        _table: &str,
        expected_revision: &MirrorRevision,
        update: MirrorTableUpdate,
    ) -> CatalogResult<MirrorWriteResult> {
        let mut state = self.state.lock().unwrap();
        state.update_calls += 1;
        let script = state.update_script.pop_front();
        let Some(entry) = state.entry.as_mut() else {
            return Ok(MirrorWriteResult::Rejected(CatalogError::NotFound(
                CatalogObject::Table,
                "t".into(),
            )));
        };
        if &entry.revision != expected_revision {
            return Ok(MirrorWriteResult::Rejected(CatalogError::Conflict(
                "revision mismatch".into(),
            )));
        }
        let (apply, kind) = script.unwrap_or((true, MockWriteOutcome::Applied));
        if apply {
            apply_projected_update(entry, &update, self.column_features);
            let rev = state.next_version;
            state.next_version += 1;
            state.entry.as_mut().unwrap().revision = MirrorRevision::new(format!("v{rev}"));
        }
        match kind {
            MockWriteOutcome::Applied => Ok(MirrorWriteResult::Applied),
            MockWriteOutcome::Conflict => Ok(MirrorWriteResult::Rejected(CatalogError::Conflict(
                "concurrent writer".into(),
            ))),
            MockWriteOutcome::AlreadyExists => Ok(MirrorWriteResult::Rejected(
                CatalogError::AlreadyExists(CatalogObject::Table, "t".into()),
            )),
            MockWriteOutcome::Uncertain => Ok(MirrorWriteResult::Uncertain(
                CatalogError::External("transport timeout".into()),
            )),
        }
    }

    async fn create_mirror_entry(
        &self,
        _database: &Namespace,
        table: &str,
        entry: MirrorTableCreate,
    ) -> CatalogResult<MirrorWriteResult> {
        let mut state = self.state.lock().unwrap();
        let script = state.create_script.pop_front();
        let (apply, kind) = script.unwrap_or((true, MockWriteOutcome::Applied));
        if apply {
            let ptr = match &entry {
                MirrorTableCreate::IcebergDisplay {
                    metadata_location, ..
                }
                | MirrorTableCreate::IcebergReplacement {
                    metadata_location, ..
                } => Some(metadata_location.as_str()),
                MirrorTableCreate::Definition(_) => None,
            };
            let status =
                make_table_status(table, "iceberg", "s3://bucket/db/t", vec![], None, vec![]);
            state.entry = Some(make_entry("v1", status, true, ptr, None));
        }
        match kind {
            MockWriteOutcome::Applied => Ok(MirrorWriteResult::Applied),
            MockWriteOutcome::Conflict => Ok(MirrorWriteResult::Rejected(CatalogError::Conflict(
                "concurrent create".into(),
            ))),
            MockWriteOutcome::AlreadyExists => Ok(MirrorWriteResult::Rejected(
                CatalogError::AlreadyExists(CatalogObject::Table, table.into()),
            )),
            MockWriteOutcome::Uncertain => Ok(MirrorWriteResult::Uncertain(
                CatalogError::External("create timeout".into()),
            )),
        }
    }

    async fn delete_mirror_entry_if_revision(
        &self,
        _database: &Namespace,
        _table: &str,
        expected_revision: &MirrorRevision,
    ) -> CatalogResult<bool> {
        let mut state = self.state.lock().unwrap();
        state.delete_calls += 1;
        match &state.entry {
            Some(entry) if &entry.revision == expected_revision => {
                state.entry = None;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn reserve_location(
        &self,
        _database: &Namespace,
        _table: &str,
        location: &str,
        _local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>> {
        let normalized = MetadataMirrorCoordinator::normalize_location_for_comparison(location);
        let mut state = self.state.lock().unwrap();
        if state.reserved_locations.contains(&normalized) {
            return Ok(None);
        }
        if reserve {
            state.reserved_locations.insert(normalized);
        }
        Ok(Some(ManagedLocationReservation::noop()))
    }
}

#[test]
fn test_project_mirror_properties_preserves_catalog_private_keys() {
    let existing = vec![
        ("uc.private.owner".into(), "alice".into()),
        ("delta.appendOnly".into(), "false".into()),
        ("stale.key".into(), "old".into()),
    ];
    let storage = vec![
        ("uc.private.owner".into(), "spoofed".into()),
        ("delta.appendOnly".into(), "true".into()),
        ("new.key".into(), "v1".into()),
    ];
    let removed = vec!["uc.private.owner".into(), "stale.key".into()];

    let projected =
        MetadataMirrorCoordinator::project_mirror_properties(&existing, &storage, &removed, |k| {
            k.starts_with("uc.private.")
        });

    assert!(projected.has_changes());
    assert_eq!(
        projected.to_set,
        vec![
            ("delta.appendOnly".into(), "true".into()),
            ("new.key".into(), "v1".into()),
        ]
    );
    assert_eq!(projected.to_unset, vec!["stale.key".to_string()]);
    assert!(
        projected
            .merged
            .contains(&("uc.private.owner".into(), "alice".into())),
        "catalog-private key must never be overwritten or removed"
    );

    // Duplicate keys in storage_properties use last-wins semantics without emitting stale values,
    // and duplicate removed_keys emit each key at most once.
    let dup_existing = vec![("k".into(), "v2".into()), ("rm".into(), "1".into())];
    let dup_storage = vec![("k".into(), "v1".into()), ("k".into(), "v2".into())];
    let dup_removed = vec!["rm".into(), "rm".into()];
    let dup_projected = MetadataMirrorCoordinator::project_mirror_properties(
        &dup_existing,
        &dup_storage,
        &dup_removed,
        |_| false,
    );
    assert!(dup_projected.to_set.is_empty());
    assert_eq!(dup_projected.to_unset, vec!["rm".to_string()]);
}

#[test]
fn test_validate_metadata_location_precondition_and_location_normalization() {
    let valid_props = vec![
        ("metadata_location".into(), "s3://b/t/v2.json".into()),
        (
            "previous_metadata_location".into(),
            "s3://b/t/v1.json".into(),
        ),
    ];
    assert!(
        MetadataMirrorCoordinator::validate_metadata_location_precondition(
            "Glue",
            "t",
            Some("s3://b/t/v1.json"),
            &valid_props,
        )
        .is_ok()
    );
    let stale_props = vec![
        ("metadata_location".into(), "s3://b/t/v2.json".into()),
        (
            "previous_metadata_location".into(),
            "s3://b/t/v0.json".into(),
        ),
    ];
    let err = MetadataMirrorCoordinator::validate_metadata_location_precondition(
        "Glue",
        "t",
        Some("s3://b/t/v1.json"),
        &stale_props,
    )
    .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict(_)));

    assert_eq!(
        MetadataMirrorCoordinator::normalize_location_for_comparison("s3a://My-Bucket/a/b/"),
        MetadataMirrorCoordinator::normalize_location_for_comparison("s3://my-bucket/a/b")
    );
    assert_eq!(
        MetadataMirrorCoordinator::normalize_location_for_comparison("file://LOCALHOST/tmp/x/"),
        MetadataMirrorCoordinator::normalize_location_for_comparison("/tmp/x")
    );
}

#[tokio::test]
async fn test_readback_reconciliation_policies_glue_vs_hms() {
    let db = Namespace::try_from(vec!["db"]).unwrap();

    // 1. Target confirmed directly -> Ok(()) under both policies.
    for policy in [
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        MirrorReadbackPolicy::ConfirmTargetOrUnchanged,
    ] {
        let status = make_table_status("t", "iceberg", "s3://b/t", vec![], None, vec![]);
        let port = MockMirrorPort::new(
            MetadataMirrorCapabilities::default(),
            policy,
            Some(make_entry(
                "v2",
                status,
                true,
                Some("s3://b/t/v2.json"),
                Some("s3://b/t/v1.json"),
            )),
        );
        MetadataMirrorCoordinator::reconcile_metadata_pointer_write(
            &port,
            &db,
            "t",
            Some("s3://b/t/v1.json"),
            "s3://b/t/v2.json",
            CatalogError::External("timeout".into()),
        )
        .await
        .unwrap();
    }

    // 2. Target confirmed as previous_metadata_location (a successor commit already advanced) -> Ok(()).
    let status = make_table_status("t", "iceberg", "s3://b/t", vec![], None, vec![]);
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry(
            "v3",
            status,
            true,
            Some("s3://b/t/v3.json"),
            Some("s3://b/t/v2.json"),
        )),
    );
    MetadataMirrorCoordinator::reconcile_metadata_pointer_write(
        &port,
        &db,
        "t",
        Some("s3://b/t/v1.json"),
        "s3://b/t/v2.json",
        CatalogError::External("timeout".into()),
    )
    .await
    .unwrap();

    // 3. Pointer still at expected base:
    //    - ConfirmTargetOrUnknown (Glue): MUST return CommitStateUnknown (delayed RPC could still land).
    //    - ConfirmTargetOrUnchanged (HMS): returns original write_error (safe to surface/retry).
    let status = make_table_status("t", "iceberg", "s3://b/t", vec![], None, vec![]);
    let glue_port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry(
            "v1",
            status.clone(),
            true,
            Some("s3://b/t/v1.json"),
            None,
        )),
    );
    let glue_err = MetadataMirrorCoordinator::reconcile_metadata_pointer_write(
        &glue_port,
        &db,
        "t",
        Some("s3://b/t/v1.json"),
        "s3://b/t/v2.json",
        CatalogError::External("timeout".into()),
    )
    .await
    .unwrap_err();
    assert!(matches!(glue_err, CatalogError::CommitStateUnknown(_)));

    let hms_port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnchanged,
        Some(make_entry(
            "v1",
            status,
            true,
            Some("s3://b/t/v1.json"),
            None,
        )),
    );
    let hms_err = MetadataMirrorCoordinator::reconcile_metadata_pointer_write(
        &hms_port,
        &db,
        "t",
        Some("s3://b/t/v1.json"),
        "s3://b/t/v2.json",
        CatalogError::External("thrift timeout".into()),
    )
    .await
    .unwrap_err();
    assert!(matches!(hms_err, CatalogError::External(_)));
}

#[tokio::test]
async fn test_reconcile_mirror_drift_idempotent_retry_and_uncertain_convergence() {
    let db = Namespace::try_from(vec!["db"]).unwrap();
    let initial_cols = vec![TableColumnStatus {
        name: "id".into(),
        data_type: DataType::Int32,
        nullable: true,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
        is_partition: false,
        is_bucket: false,
        is_cluster: false,
        metadata: BTreeMap::new(),
    }];
    let status = make_table_status(
        "t",
        "delta",
        "s3://bucket/db/t",
        initial_cols,
        Some("old".into()),
        vec![
            ("uc.private.tag".into(), "keep-me".into()),
            ("obsolete".into(), "drop-me".into()),
        ],
    );
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry("v1", status, false, None, None)),
    );

    let widened_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let authoritative = AuthoritativeTableState {
        schema: Some(widened_schema),
        location: Some("s3a://bucket/db/t/".into()),
        comment: Some(Some("new comment".into())),
        properties: vec![
            ("delta.minReaderVersion".into(), "3".into()),
            ("uc.private.tag".into(), "must-not-overwrite".into()),
        ],
        removed_properties: vec!["obsolete".into(), "uc.private.tag".into()],
    };

    // First attempt conflicts, second attempt returns Uncertain AFTER applying mutation -> converges!
    port.push_update_behavior(false, MockWriteOutcome::Conflict);
    port.push_update_behavior(true, MockWriteOutcome::Uncertain);

    let outcome =
        MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
            .await
            .unwrap();
    assert_eq!(outcome, MirrorSyncOutcome::Updated);
    assert_eq!(port.state.lock().unwrap().update_calls, 2);

    // Verify catalog-private property preserved, obsolete removed, schema widened.
    let reloaded = port.load_mirror_entry(&db, "t").await.unwrap().unwrap();
    assert!(
        reloaded
            .properties()
            .contains(&("uc.private.tag".into(), "keep-me".into()))
    );
    assert!(!reloaded.properties().iter().any(|(k, _)| k == "obsolete"));
    assert!(
        reloaded
            .properties()
            .contains(&("delta.minReaderVersion".into(), "3".into()))
    );

    // Re-running with the same authoritative state must short-circuit with zero RPC writes.
    let second = MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
        .await
        .unwrap();
    assert_eq!(second, MirrorSyncOutcome::AlreadyUpToDate);
    assert_eq!(port.state.lock().unwrap().update_calls, 2);
}

#[tokio::test]
async fn test_revision_checked_rollback_guards_concurrent_writers() {
    let db = Namespace::try_from(vec!["db"]).unwrap();
    let status = make_table_status("t", "delta", "s3://b/t", vec![], None, vec![]);
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry("v2", status, false, None, None)),
    );

    // Rollback created entry with stale revision -> refused (returns false, entry intact).
    let deleted = MetadataMirrorCoordinator::rollback_created_entry(
        &port,
        &db,
        "t",
        &MirrorRevision::new("v1"),
    )
    .await
    .unwrap();
    assert!(!deleted);
    assert!(port.load_mirror_entry(&db, "t").await.unwrap().is_some());

    // Rollback updated entry with stale revision -> refused (no update RPC issued).
    let restored = MetadataMirrorCoordinator::rollback_updated_entry(
        &port,
        &db,
        "t",
        &MirrorRevision::new("v1"),
        MirrorTableUpdate::ProjectedState {
            schema: None,
            location: None,
            comment: Some(Some("restored".into())),
            set_properties: vec![],
            unset_properties: vec![],
        },
    )
    .await
    .unwrap();
    assert!(!restored);
    assert_eq!(port.state.lock().unwrap().update_calls, 0);

    // Rollback updated entry with matching revision -> applied (returns true, rev advances).
    let restored = MetadataMirrorCoordinator::rollback_updated_entry(
        &port,
        &db,
        "t",
        &MirrorRevision::new("v2"),
        MirrorTableUpdate::ProjectedState {
            schema: None,
            location: None,
            comment: Some(Some("restored".into())),
            set_properties: vec![],
            unset_properties: vec![],
        },
    )
    .await
    .unwrap();
    assert!(restored);
    assert_eq!(port.state.lock().unwrap().update_calls, 1);

    // Rollback created entry with current revision -> deletes cleanly.
    let current_rev = port
        .load_mirror_entry(&db, "t")
        .await
        .unwrap()
        .unwrap()
        .revision;
    let deleted = MetadataMirrorCoordinator::rollback_created_entry(&port, &db, "t", &current_rev)
        .await
        .unwrap();
    assert!(deleted);
    assert!(port.load_mirror_entry(&db, "t").await.unwrap().is_none());
}

#[tokio::test]
async fn test_location_guard_and_unified_publish_iceberg_table() {
    let db = Namespace::try_from(vec!["db"]).unwrap();
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities {
            catalog_managed_create: true,
            iceberg_table_display: true,
            iceberg_pointer_gc: true,
            ..Default::default()
        },
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        None,
    );

    // Location guard normalizes s3a/trailing slash aliases.
    assert!(
        MetadataMirrorCoordinator::reserve_location(
            &port,
            &db,
            "t",
            "s3://My-Bucket/db/t/",
            None,
            true,
        )
        .await
        .unwrap()
        .is_some()
    );
    assert!(
        MetadataMirrorCoordinator::reserve_location(
            &port,
            &db,
            "t2",
            "s3a://my-bucket/db/t",
            None,
            true,
        )
        .await
        .unwrap()
        .is_none()
    );

    // Uncertain create that actually succeeded on server -> readback confirms Ok(()).
    port.push_create_behavior(true, MockWriteOutcome::Uncertain);
    MetadataMirrorCoordinator::publish_iceberg_table(
        "Glue",
        &port,
        &db,
        "t",
        PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Create {
                if_not_exists: false,
            },
            metadata_location: "s3://bucket/db/t/metadata/v1.metadata.json".into(),
            display: IcebergTableDisplay {
                columns: vec![],
                description: None,
                location: "s3://bucket/db/t".into(),
                additional_locations: vec![],
            },
        },
    )
    .await
    .unwrap();

    // AlreadyExists with if_not_exists: true confirms existing entry -> Ok(()).
    port.push_create_behavior(false, MockWriteOutcome::AlreadyExists);
    MetadataMirrorCoordinator::publish_iceberg_table(
        "Glue",
        &port,
        &db,
        "t",
        PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Create {
                if_not_exists: true,
            },
            metadata_location: "s3://bucket/db/t/metadata/v1.metadata.json".into(),
            display: IcebergTableDisplay {
                columns: vec![],
                description: None,
                location: "s3://bucket/db/t".into(),
                additional_locations: vec![],
            },
        },
    )
    .await
    .unwrap();

    // AlreadyExists with if_not_exists: true rejects a view occupying the same name.
    let mut view_entry = make_entry(
        "v1",
        make_table_status("v", "iceberg", "s3://bucket/db/v", vec![], None, vec![]),
        false,
        None,
        None,
    );
    view_entry.is_view = true;
    let view_port = MockMirrorPort::new(
        MetadataMirrorCapabilities {
            catalog_managed_create: true,
            iceberg_table_display: true,
            iceberg_pointer_gc: true,
            ..Default::default()
        },
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(view_entry),
    );
    view_port.push_create_behavior(false, MockWriteOutcome::AlreadyExists);
    let view_err = MetadataMirrorCoordinator::publish_iceberg_table(
        "Glue",
        &view_port,
        &db,
        "v",
        PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Create {
                if_not_exists: true,
            },
            metadata_location: "s3://bucket/db/v/metadata/v1.metadata.json".into(),
            display: IcebergTableDisplay {
                columns: vec![],
                description: None,
                location: "s3://bucket/db/v".into(),
                additional_locations: vec![],
            },
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        view_err,
        CatalogError::AlreadyExists(CatalogObject::View, _)
    ));

    // Update with mismatched base pointer -> Conflict before write RPC.
    let err = MetadataMirrorCoordinator::publish_iceberg_table(
        "Glue",
        &port,
        &db,
        "t",
        PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Update {
                expected_metadata_location: Some(
                    "s3://bucket/db/t/metadata/v0.metadata.json".into(),
                ),
            },
            metadata_location: "s3://bucket/db/t/metadata/v2.metadata.json".into(),
            display: IcebergTableDisplay {
                columns: vec![],
                description: None,
                location: "s3://bucket/db/t".into(),
                additional_locations: vec![],
            },
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CatalogError::Conflict(_)));
    assert_eq!(port.state.lock().unwrap().update_calls, 0);
    // publish_iceberg_table and uncertain-write readback must never hydrate full TableStatus.
    assert_eq!(port.state.lock().unwrap().hydrate_calls, 0);
}

#[tokio::test]
async fn test_reconcile_mirror_drift_converges_without_column_nullability_tracking() {
    let db = Namespace::try_from(vec!["db"]).unwrap();
    let status = make_table_status("t", "delta", "s3://bucket/db/t", vec![], None, vec![]);
    let mut port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry("v1", status, false, None, None)),
    );
    port.column_features.nullability = false;

    let non_nullable_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let authoritative = AuthoritativeTableState {
        schema: Some(non_nullable_schema),
        location: None,
        comment: Some(Some("table doc".into())),
        properties: vec![("comment".into(), "table doc".into())],
        removed_properties: vec!["comment".into()],
    };

    port.push_update_behavior(true, MockWriteOutcome::Uncertain);
    let outcome =
        MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
            .await
            .unwrap();
    assert_eq!(outcome, MirrorSyncOutcome::Updated);

    let second = MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
        .await
        .unwrap();
    assert_eq!(second, MirrorSyncOutcome::AlreadyUpToDate);
    assert_eq!(port.state.lock().unwrap().update_calls, 1);
}

#[tokio::test]
async fn test_reconcile_mirror_drift_rejects_views_and_unhydrated_entries() {
    let db = Namespace::try_from(vec!["db"]).unwrap();
    let authoritative = AuthoritativeTableState {
        schema: Some(Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Int64,
            true,
        )]))),
        location: None,
        comment: Some(Some("doc".into())),
        properties: vec![],
        removed_properties: vec![],
    };

    // Initial load hitting a view must return NotFound(Table), never AlreadyUpToDate.
    let mut view_entry = make_entry(
        "v1",
        TableStatus {
            catalog: Some("mirror".into()),
            database: vec!["db".into()],
            name: "v".into(),
            kind: TableKind::View {
                definition: "SELECT 1".into(),
                columns: vec![],
                comment: None,
                properties: vec![],
            },
            catalog_metadata: vec![],
        },
        false,
        None,
        None,
    );
    view_entry.is_view = true;
    let view_port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(view_entry.clone()),
    );
    let err =
        MetadataMirrorCoordinator::reconcile_mirror_drift(&view_port, &db, "v", &authoritative)
            .await
            .unwrap_err();
    assert!(matches!(
        err,
        CatalogError::NotFound(CatalogObject::Table, _)
    ));

    // Initial load with unhydrated status (None) must fail rather than reporting AlreadyUpToDate.
    let mut unhydrated = make_entry(
        "v1",
        make_table_status("t", "delta", "s3://bucket/db/t", vec![], None, vec![]),
        false,
        None,
        None,
    );
    unhydrated.status = None;
    let unhydrated_port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(unhydrated),
    );
    let err = MetadataMirrorCoordinator::reconcile_mirror_drift(
        &unhydrated_port,
        &db,
        "t",
        &authoritative,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CatalogError::External(_)));

    // Uncertain write whose readback finds the table replaced by a view must return CommitStateUnknown.
    struct ViewReplacingPort {
        inner: MockMirrorPort,
        replacement_view: MirrorTableEntry,
    }

    #[async_trait::async_trait]
    impl MetadataMirrorPort for ViewReplacingPort {
        fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
            self.inner.mirror_capabilities()
        }
        fn readback_policy(&self) -> MirrorReadbackPolicy {
            self.inner.readback_policy()
        }
        async fn load_mirror_entry(
            &self,
            database: &Namespace,
            table: &str,
        ) -> CatalogResult<Option<MirrorTableEntry>> {
            self.inner.load_mirror_entry(database, table).await
        }
        async fn cas_update_mirror_entry(
            &self,
            _database: &Namespace,
            _table: &str,
            _expected_revision: &MirrorRevision,
            _update: MirrorTableUpdate,
        ) -> CatalogResult<MirrorWriteResult> {
            self.inner.state.lock().unwrap().entry = Some(self.replacement_view.clone());
            Ok(MirrorWriteResult::Uncertain(CatalogError::External(
                "timeout".into(),
            )))
        }
        async fn create_mirror_entry(
            &self,
            database: &Namespace,
            table: &str,
            create: MirrorTableCreate,
        ) -> CatalogResult<MirrorWriteResult> {
            self.inner
                .create_mirror_entry(database, table, create)
                .await
        }
        async fn delete_mirror_entry_if_revision(
            &self,
            database: &Namespace,
            table: &str,
            expected_revision: &MirrorRevision,
        ) -> CatalogResult<bool> {
            self.inner
                .delete_mirror_entry_if_revision(database, table, expected_revision)
                .await
        }
    }

    let replacing_port = ViewReplacingPort {
        inner: MockMirrorPort::new(
            MetadataMirrorCapabilities::default(),
            MirrorReadbackPolicy::ConfirmTargetOrUnknown,
            Some(make_entry(
                "v1",
                make_table_status("t", "delta", "s3://bucket/db/t", vec![], None, vec![]),
                false,
                None,
                None,
            )),
        ),
        replacement_view: view_entry,
    };
    let err = MetadataMirrorCoordinator::reconcile_mirror_drift(
        &replacing_port,
        &db,
        "t",
        &authoritative,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
}

#[test]
fn test_mirror_write_result_from_error_classifies_definite_vs_uncertain() {
    let rejected_errors = [
        CatalogError::AlreadyExists(CatalogObject::Table, "t".into()),
        CatalogError::NotFound(CatalogObject::Database, "db".into()),
        CatalogError::InvalidArgument("bad".into()),
        CatalogError::Conflict("stale".into()),
        CatalogError::Forbidden("denied".into()),
        CatalogError::NotSupported("unsupported".into()),
        CatalogError::UnsupportedCapability("cap".into()),
        CatalogError::ResourceExhausted("quota".into()),
        CatalogError::CommitRejected("rejected".into()),
    ];
    for err in rejected_errors {
        assert!(
            matches!(
                MirrorWriteResult::from_error(err),
                MirrorWriteResult::Rejected(_)
            ),
            "expected definite catalog error to map to MirrorWriteResult::Rejected"
        );
    }

    let uncertain_errors = [
        CatalogError::CommitStateUnknown("unknown".to_string().into()),
        CatalogError::External("timeout".into()),
        CatalogError::RemoteProtocol("502 bad gateway".into()),
        CatalogError::Internal("unexpected".into()),
    ];
    for err in uncertain_errors {
        assert!(
            matches!(
                MirrorWriteResult::from_error(err),
                MirrorWriteResult::Uncertain(_)
            ),
            "expected ambiguous/transport error to map to MirrorWriteResult::Uncertain"
        );
    }
}

#[tokio::test]
async fn test_reconcile_mirror_drift_detects_column_comment_and_default_changes() {
    use std::collections::HashMap;

    use sail_common_datafusion::column_features::ColumnFeatureKey;

    let db = Namespace::try_from(vec!["db"]).unwrap();
    let initial_cols = vec![TableColumnStatus {
        name: "id".into(),
        data_type: DataType::Int64,
        nullable: false,
        comment: Some("old doc".into()),
        default: Some("0".into()),
        generated_always_as: None,
        identity: None,
        is_partition: false,
        is_bucket: false,
        is_cluster: false,
        metadata: BTreeMap::new(),
    }];
    let status = make_table_status("t", "delta", "s3://bucket/db/t", initial_cols, None, vec![]);
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnknown,
        Some(make_entry("v1", status, false, None, None)),
    );

    let field_with_meta = Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([
        ("comment".to_string(), "new doc".to_string()),
        (
            ColumnFeatureKey::CurrentDefault.as_str().to_string(),
            "\"42\"".to_string(),
        ),
    ]));
    let authoritative = AuthoritativeTableState {
        schema: Some(Arc::new(Schema::new(vec![field_with_meta]))),
        location: None,
        comment: None,
        properties: vec![],
        removed_properties: vec![],
    };

    // Uncertain write that does NOT apply mutation must fail with CommitStateUnknown
    // because column comment/default still differ on readback.
    port.push_update_behavior(false, MockWriteOutcome::Uncertain);
    let err = MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::CommitStateUnknown(_)));

    // Uncertain write that DOES apply mutation converges to Updated, then AlreadyUpToDate.
    port.push_update_behavior(true, MockWriteOutcome::Uncertain);
    let outcome =
        MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
            .await
            .unwrap();
    assert_eq!(outcome, MirrorSyncOutcome::Updated);

    let second = MetadataMirrorCoordinator::reconcile_mirror_drift(&port, &db, "t", &authoritative)
        .await
        .unwrap();
    assert_eq!(second, MirrorSyncOutcome::AlreadyUpToDate);
}

#[tokio::test]
async fn test_publish_table_replacement_uses_loaded_opaque_revision() {
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
        ReplacementAuthority, ScanAuthority, TableLifecycle, TableReplacement,
    };

    let status = make_table_status(
        "t",
        "iceberg",
        "s3://bucket/db/t",
        vec![],
        None,
        vec![(
            "metadata_location".into(),
            "s3://bucket/db/t/metadata/v1.json".into(),
        )],
    );
    let port = MockMirrorPort::new(
        MetadataMirrorCapabilities::default(),
        MirrorReadbackPolicy::ConfirmTargetOrUnchanged,
        Some(make_entry(
            "opaque-hms-rev-1",
            status,
            true,
            Some("s3://bucket/db/t/metadata/v1.json"),
            None,
        )),
    );

    let execution = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("hms".into()),
        vec!["hms".into(), "db".into(), "t".into()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some("s3://bucket/db/t".into()),
        },
        LakehouseOperation::Write,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::External,
            pointer: MetadataPointerAuthority::CatalogPropertyCas,
            commit: CommitAuthority::IcebergMetadataLocationCas,
        },
        ScanAuthority::ClientLakeSource,
    );
    let replacement = TableReplacement {
        migration_backup: None,
        catalog_table: vec!["hms".into(), "db".into(), "t".into()],
        require_existing: true,
        existing: true,
        location: "s3://bucket/db/t".into(),
        format: "iceberg".into(),
        columns: vec![],
        partition_by: vec![],
        sort_by: vec![],
        properties: vec![(
            "metadata_location".into(),
            "s3://bucket/db/t/metadata/v2.json".into(),
        )],
        property_updates: vec![],
        is_external: true,
        authority: ReplacementAuthority::IcebergMetadataLocationCas {
            ignore_if_exists: false,
            metadata_location: Some("s3://bucket/db/t/metadata/v1.json".into()),
            execution,
        },
    };
    let publication = Box::pin(async { Ok(()) });
    MetadataMirrorCoordinator::publish_table_replacement(&port, replacement, publication)
        .await
        .unwrap();
    assert_eq!(port.state.lock().unwrap().update_calls, 1);
    assert_eq!(
        port.state
            .lock()
            .unwrap()
            .entry
            .as_ref()
            .unwrap()
            .observed_metadata_location
            .as_deref(),
        Some("s3://bucket/db/t/metadata/v2.json")
    );
}
