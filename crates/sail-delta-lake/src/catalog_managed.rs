// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::catalog::delta::{DELTA_TABLE_TYPE_VALUE, DELTA_UNITY_TABLE_ID_KEY};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, TableColumnStatus, TableKind, TableStatus,
};

use crate::spec::{CommitAction, DeltaError, DeltaResult, Metadata, Protocol, TableFeature};

#[derive(Debug)]
pub(crate) struct CatalogManagedDeltaTable {
    pub(crate) columns: Vec<TableColumnStatus>,
    pub(crate) comment: Option<String>,
    pub(crate) location: Option<String>,
    pub(crate) partition_by: Vec<CatalogPartitionField>,
    pub(crate) properties: Vec<(String, String)>,
    pub(crate) table_id: String,
}

pub(crate) fn catalog_managed_delta_table(status: TableStatus) -> Option<CatalogManagedDeltaTable> {
    let table_id = status
        .catalog_metadata_value("table_id")
        .filter(|id| !id.is_empty())?
        .to_string();
    let is_managed_metadata = status
        .catalog_metadata_value("table_type")
        .is_some_and(|value| value.eq_ignore_ascii_case("MANAGED"));
    let TableKind::Table {
        columns,
        comment,
        location,
        format,
        partition_by,
        properties,
        is_external,
        ..
    } = status.kind
    else {
        return None;
    };
    if !format.eq_ignore_ascii_case(DELTA_TABLE_TYPE_VALUE) {
        return None;
    }
    if is_external && !is_managed_metadata {
        return None;
    }

    Some(CatalogManagedDeltaTable {
        columns,
        comment,
        location,
        partition_by,
        properties,
        table_id,
    })
}

/// Returns `true` for Spark V2 / Delta catalog reserved table properties that are not
/// persisted in Delta `metaData.configuration`.
///
/// Matches the union of Spark's `CatalogV2Util.TABLE_RESERVED_PROPERTIES` and Delta's
/// `AbstractDeltaCatalog` property filter (excluding user-settable `created_by` / `updated_by`).
pub(crate) fn is_spark_v2_reserved_table_property(key: &str) -> bool {
    const RESERVED: [&str; 10] = [
        "comment",
        "collation",
        "location",
        "provider",
        "owner",
        "external",
        "is_managed_location",
        "table_type",
        "path",
        "option.path",
    ];
    RESERVED
        .iter()
        .any(|reserved| key.eq_ignore_ascii_case(reserved))
}

pub(crate) fn is_user_forbidden_reserved_property(key: &str) -> bool {
    key.eq_ignore_ascii_case("is_managed_location")
        || key.eq_ignore_ascii_case("option.is_managed_location")
}

/// Unity Catalog OSS `/delta/v1` required Delta table properties (`DeltaRestService.java:70-76`).
pub(crate) const UC_MANAGED_DELTA_REQUIRED_PROPERTIES: [(&str, &str); 5] = [
    ("delta.enableInCommitTimestamps", "true"),
    ("delta.enableDeletionVectors", "true"),
    ("delta.checkpointPolicy", "v2"),
    ("delta.checkpoint.writeStatsAsStruct", "true"),
    ("delta.checkpoint.writeStatsAsJson", "true"),
];

pub(crate) fn uc_managed_required_property_value(
    canonical_key: &str,
    iceberg_compat_v2_enabled: bool,
) -> Option<&'static str> {
    if canonical_key == "delta.enableDeletionVectors" && iceberg_compat_v2_enabled {
        return None;
    }
    UC_MANAGED_DELTA_REQUIRED_PROPERTIES
        .iter()
        .find_map(|&(key, required)| (key == canonical_key).then_some(required))
}

pub(crate) fn protocol_with_catalog_managed(protocol: &Protocol) -> Protocol {
    protocol.merge_upgrade_requirements(&Protocol::new(
        3,
        7,
        Some(vec![
            TableFeature::CatalogManaged,
            TableFeature::VacuumProtocolCheck,
        ]),
        Some(vec![
            TableFeature::CatalogManaged,
            TableFeature::InCommitTimestamp,
            TableFeature::VacuumProtocolCheck,
        ]),
    ))
}

pub(crate) fn metadata_with_catalog_managed(metadata: Metadata, table_id: &str) -> Metadata {
    metadata
        .add_config_key(
            "delta.enableInCommitTimestamps".to_string(),
            "true".to_string(),
        )
        .add_config_key(DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id.to_string())
}

pub(crate) fn enable_catalog_managed_create_actions(
    final_actions: &mut [CommitAction],
    table_id: &str,
) -> DeltaResult<()> {
    let mut saw_protocol = false;
    let mut saw_metadata = false;
    for action in final_actions {
        match action {
            CommitAction::Protocol(protocol) => {
                *protocol = protocol_with_catalog_managed(protocol);
                saw_protocol = true;
            }
            CommitAction::Metadata(metadata) => {
                *metadata = metadata_with_catalog_managed(metadata.clone(), table_id);
                saw_metadata = true;
            }
            _ => {}
        }
    }
    if !saw_protocol || !saw_metadata {
        return Err(DeltaError::InternalError(
            "catalog-managed Delta table creation requires Protocol and Metadata actions"
                .to_string(),
        ));
    }
    Ok(())
}
