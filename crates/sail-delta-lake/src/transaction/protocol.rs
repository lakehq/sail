// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/1f0b4d0965a85400c1effc6e9b4c7ebbb6795978/crates/core/src/kernel/transaction/protocol.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::collections::HashSet;
use std::sync::LazyLock;

use crate::spec::{
    Action, CommitConflictError, DeltaOperation, Protocol, Schema, TableFeature, TransactionError,
    contains_timestampntz, contains_variant,
};
use crate::table::DeltaSnapshot;

pub struct ProtocolChecker {
    reader_features: HashSet<TableFeature>,
    writer_features: HashSet<TableFeature>,
}

impl ProtocolChecker {
    /// Create a new protocol checker.
    pub fn new(
        reader_features: HashSet<TableFeature>,
        writer_features: HashSet<TableFeature>,
    ) -> Self {
        Self {
            reader_features,
            writer_features,
        }
    }
    #[expect(unused)]
    pub fn default_reader_version(&self) -> i32 {
        1
    }
    #[expect(unused)]
    pub fn default_writer_version(&self) -> i32 {
        2
    }

    /// Check append-only at the high level (operation level)
    pub fn check_append_only(&self, snapshot: &DeltaSnapshot) -> Result<(), TransactionError> {
        if snapshot.table_properties().append_only() {
            return Err(TransactionError::DeltaTableAppendOnly);
        }
        Ok(())
    }

    fn required_reader_features(
        &self,
        protocol: &Protocol,
    ) -> Result<Option<HashSet<TableFeature>>, TransactionError> {
        // Legacy reader versions (1, 2) do not carry explicit feature lists. The version
        // number implies a feature set (e.g. reader v2 implies columnMapping), but —
        // matching delta-spark's `protocolCheck` — we do not expand the implied set here.
        // Whether a legacy-implied feature is actually *active* is validated separately
        // at operation time (e.g. `verify_column_mapping`).
        match protocol.min_reader_version() {
            0..=2 => Ok(None),
            3 => Ok(Some(
                protocol
                    .reader_features()
                    .unwrap_or(&[])
                    .iter()
                    .cloned()
                    .collect(),
            )),
            version => Err(TransactionError::CommitConflict(
                CommitConflictError::UnsupportedReaderVersion(version),
            )),
        }
    }

    fn required_writer_features(
        &self,
        protocol: &Protocol,
    ) -> Result<Option<HashSet<TableFeature>>, TransactionError> {
        // Legacy writer versions (1..=6) do not carry explicit feature lists. The version
        // number implies a feature set (e.g. writer v5 implies columnMapping, changeDataFeed,
        // ...), but — matching delta-spark's `protocolCheck` — we do not expand the implied
        // set here. Whether a legacy-implied feature is actually *active* is validated
        // separately at operation time (e.g. append-only check, CDF guard).
        //
        // Previously this method expanded the full implied set for each version and required
        // the writer to support every implied feature. That was stricter than delta-spark
        // and blocked writes to tables that did not actually use the unsupported features
        // (e.g. a v5 column-mapping table without CDF enabled was rejected because CDF is
        // implied by v5 but not implemented). See lakehq/sail#2041.
        match protocol.min_writer_version() {
            0..=6 => Ok(None),
            7 => Ok(Some(
                protocol
                    .writer_features()
                    .unwrap_or(&[])
                    .iter()
                    .cloned()
                    .collect(),
            )),
            version => Err(TransactionError::CommitConflict(
                CommitConflictError::UnsupportedWriterVersion(version),
            )),
        }
    }

    fn validate_feature_lists(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        if protocol.min_reader_version() < 1 {
            return Err(TransactionError::InvalidProtocol(format!(
                "minReaderVersion must be at least 1, found {}",
                protocol.min_reader_version()
            )));
        }
        if protocol.min_writer_version() < 1 {
            return Err(TransactionError::InvalidProtocol(format!(
                "minWriterVersion must be at least 1, found {}",
                protocol.min_writer_version()
            )));
        }
        match protocol.min_reader_version() {
            0..=2 if protocol.reader_features().is_some() => {
                return Err(TransactionError::InvalidProtocol(format!(
                    "readerFeatures must be absent when minReaderVersion is {}",
                    protocol.min_reader_version()
                )));
            }
            3 if protocol.reader_features().is_none() => {
                return Err(TransactionError::InvalidProtocol(
                    "readerFeatures must be present when minReaderVersion is 3".to_string(),
                ));
            }
            3 if protocol.min_writer_version() != 7 => {
                return Err(TransactionError::InvalidProtocol(format!(
                    "minReaderVersion 3 requires minWriterVersion 7, found {}",
                    protocol.min_writer_version()
                )));
            }
            _ => {}
        }
        match protocol.min_writer_version() {
            0..=6 if protocol.writer_features().is_some() => {
                return Err(TransactionError::InvalidProtocol(format!(
                    "writerFeatures must be absent when minWriterVersion is {}",
                    protocol.min_writer_version()
                )));
            }
            7 if protocol.writer_features().is_none() => {
                return Err(TransactionError::InvalidProtocol(
                    "writerFeatures must be present when minWriterVersion is 7".to_string(),
                ));
            }
            _ => {}
        }

        let reader_features = protocol.reader_features().unwrap_or(&[]);
        let writer_features = protocol.writer_features().unwrap_or(&[]);

        for feature in reader_features {
            if !feature.is_reader_feature() && !matches!(feature, TableFeature::Unknown(_)) {
                return Err(TransactionError::InvalidProtocol(format!(
                    "writer-only feature {} must not be listed in readerFeatures",
                    feature.as_str()
                )));
            }
            if !writer_features.contains(feature) {
                return Err(TransactionError::InvalidProtocol(format!(
                    "reader-writer feature {} must be listed in both readerFeatures and writerFeatures",
                    feature.as_str()
                )));
            }
        }

        for feature in writer_features {
            let legacy_column_mapping =
                protocol.min_reader_version() == 2 && feature == &TableFeature::ColumnMapping;
            if feature.is_reader_feature()
                && !legacy_column_mapping
                && !reader_features.contains(feature)
            {
                return Err(TransactionError::InvalidProtocol(format!(
                    "reader-writer feature {} must be listed in both readerFeatures and writerFeatures",
                    feature.as_str()
                )));
            }
        }

        if (reader_features.contains(&TableFeature::VariantShredding)
            || writer_features.contains(&TableFeature::VariantShredding))
            && !(reader_features.contains(&TableFeature::VariantType)
                && writer_features.contains(&TableFeature::VariantType))
        {
            return Err(TransactionError::InvalidProtocol(
                "variantShredding requires variantType in both readerFeatures and writerFeatures"
                    .to_string(),
            ));
        }

        Ok(())
    }

    pub(crate) fn unsupported_reader_features(
        &self,
        protocol: &Protocol,
    ) -> Result<Vec<TableFeature>, TransactionError> {
        self.validate_feature_lists(protocol)?;
        let Some(features) = self.required_reader_features(protocol)? else {
            return Ok(vec![]);
        };
        Ok(features
            .difference(&self.reader_features)
            .cloned()
            .collect::<Vec<_>>())
    }

    pub(crate) fn unsupported_writer_features(
        &self,
        protocol: &Protocol,
    ) -> Result<Vec<TableFeature>, TransactionError> {
        self.validate_feature_lists(protocol)?;
        let Some(features) = self.required_writer_features(protocol)? else {
            return Ok(vec![]);
        };
        Ok(features
            .difference(&self.writer_features)
            .cloned()
            .collect::<Vec<_>>())
    }

    pub(crate) fn has_unsupported_features(&self, protocol: &Protocol) -> bool {
        if self.validate_feature_lists(protocol).is_err() {
            return true;
        }
        let reader_unsupported = match protocol.min_reader_version() {
            1..=2 => false,
            3 => protocol
                .reader_features()
                .unwrap_or(&[])
                .iter()
                .any(|feature| !self.reader_features.contains(feature)),
            _ => true,
        };
        if reader_unsupported {
            return true;
        }
        match protocol.min_writer_version() {
            1..=6 => false,
            7 => protocol
                .writer_features()
                .unwrap_or(&[])
                .iter()
                .any(|feature| !self.writer_features.contains(feature)),
            _ => true,
        }
    }

    pub fn can_read_from_protocol(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        let diff = self.unsupported_reader_features(protocol)?;
        if !diff.is_empty() {
            return Err(TransactionError::UnsupportedTableFeatures(diff));
        }
        Ok(())
    }

    pub fn check_can_write_timestamp_ntz_to_protocol(
        &self,
        protocol: &Protocol,
        schema: &Schema,
    ) -> Result<(), TransactionError> {
        if contains_timestampntz(schema.fields()) && !self.supports_timestamp_ntz_schema(protocol) {
            return Err(TransactionError::TableFeaturesRequired(
                TableFeature::TimestampWithoutTimezone,
            ));
        }
        Ok(())
    }

    pub fn check_can_write_variant_to_protocol(
        &self,
        protocol: &Protocol,
        schema: &Schema,
    ) -> Result<(), TransactionError> {
        if contains_variant(schema.fields()) && !self.supports_variant_schema(protocol) {
            return Err(TransactionError::TableFeaturesRequired(
                TableFeature::VariantType,
            ));
        }
        Ok(())
    }

    pub fn supports_timestamp_ntz_schema(&self, protocol: &Protocol) -> bool {
        protocol.supports_reader_writer_feature(&TableFeature::TimestampWithoutTimezone)
    }

    pub fn supports_variant_schema(&self, protocol: &Protocol) -> bool {
        protocol.min_reader_version() >= 3
            && protocol.min_writer_version() >= 7
            && [TableFeature::VariantType, TableFeature::VariantTypePreview]
                .iter()
                .any(|feature| {
                    protocol.has_reader_feature(feature) && protocol.has_writer_feature(feature)
                })
    }

    pub fn check_can_write_variant_shredding_to_protocol(
        &self,
        protocol: &Protocol,
        variant_shredding_enabled: bool,
    ) -> Result<(), TransactionError> {
        if variant_shredding_enabled
            && !(protocol.min_reader_version() >= 3
                && protocol.min_writer_version() >= 7
                && protocol
                    .reader_features()
                    .unwrap_or(&[])
                    .iter()
                    .any(TableFeature::is_variant_shredding_feature)
                && protocol
                    .writer_features()
                    .unwrap_or(&[])
                    .iter()
                    .any(TableFeature::is_variant_shredding_feature))
        {
            return Err(TransactionError::TableFeaturesRequired(
                TableFeature::VariantShredding,
            ));
        }
        Ok(())
    }

    pub fn can_write_to_protocol(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        // NOTE: writers must always support all required reader features
        let mut reader_diff = self.unsupported_reader_features(protocol)?;
        // catalogManaged is unsafe for data reads until catalog-ratified commits are replayed,
        // but writes can proceed through the catalog-managed commit path when the protocol also
        // declares the matching writer feature.
        if protocol.has_writer_feature(&TableFeature::CatalogManaged)
            && self.writer_features.contains(&TableFeature::CatalogManaged)
        {
            reader_diff.retain(|feature| feature != &TableFeature::CatalogManaged);
        }
        if !reader_diff.is_empty() {
            return Err(TransactionError::UnsupportedTableFeatures(reader_diff));
        }
        let diff = self.unsupported_writer_features(protocol)?;
        if !diff.is_empty() {
            return Err(TransactionError::UnsupportedTableFeatures(diff));
        }
        Ok(())
    }

    pub fn can_commit(
        &self,
        snapshot: &DeltaSnapshot,
        actions: &[Action],
        operation: &DeltaOperation,
    ) -> Result<(), TransactionError> {
        self.can_write_to_protocol(snapshot.protocol())?;

        // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#append-only-tables
        let append_only_enabled = if snapshot.protocol().min_writer_version() < 2 {
            false
        } else if snapshot.protocol().min_writer_version() < 7 {
            snapshot.table_properties().append_only()
        } else {
            snapshot
                .protocol()
                .has_writer_feature(&TableFeature::AppendOnly)
                && snapshot.table_properties().append_only()
        };
        if append_only_enabled {
            match operation {
                DeltaOperation::Restore { .. } | DeltaOperation::FileSystemCheck { .. } => {}
                _ => {
                    actions.iter().try_for_each(|action| match action {
                        Action::Remove(remove) if remove.data_change => {
                            Err(TransactionError::DeltaTableAppendOnly)
                        }
                        _ => Ok(()),
                    })?;
                }
            }
        }

        Ok(())
    }
}

/// The global protocol checker instance to validate table versions and features.
///
/// This instance is used by default in all transaction operations, since feature
/// support is not configurable but rather decided at compile time.
///
/// As we implement new features, we need to update this instance accordingly.
/// resulting version support is determined by the supported table feature set.
pub static INSTANCE: LazyLock<ProtocolChecker> = LazyLock::new(|| {
    let mut reader_features = HashSet::new();
    reader_features.insert(TableFeature::TimestampWithoutTimezone);
    reader_features.insert(TableFeature::ColumnMapping);
    reader_features.insert(TableFeature::DeletionVectors);
    reader_features.insert(TableFeature::V2Checkpoint);
    reader_features.insert(TableFeature::TypeWideningPreview);
    reader_features.insert(TableFeature::TypeWidening);
    reader_features.insert(TableFeature::VariantType);
    reader_features.insert(TableFeature::VariantTypePreview);
    reader_features.insert(TableFeature::VariantShredding);
    reader_features.insert(TableFeature::VariantShreddingPreview);
    reader_features.insert(TableFeature::CatalogManaged);
    reader_features.insert(TableFeature::VacuumProtocolCheck);
    let mut writer_features = HashSet::new();
    // Keep this list aligned with end-to-end behavior, not just protocol parsing.
    // These features are only checked against the explicit `writerFeatures` list on
    // writer version 7+ tables. Legacy tables (writer version 1..=6) do not have
    // explicit feature lists; their implied features are validated at operation time.
    writer_features.insert(TableFeature::AppendOnly);
    writer_features.insert(TableFeature::InCommitTimestamp);
    writer_features.insert(TableFeature::TimestampWithoutTimezone);
    writer_features.insert(TableFeature::DomainMetadata);
    writer_features.insert(TableFeature::RowTracking);
    writer_features.insert(TableFeature::ColumnMapping);
    writer_features.insert(TableFeature::DeletionVectors);
    writer_features.insert(TableFeature::ChangeDataFeed);
    // FIXME: implement delta.invariants
    writer_features.insert(TableFeature::Invariants);
    writer_features.insert(TableFeature::CheckConstraints);
    writer_features.insert(TableFeature::GeneratedColumns);
    writer_features.insert(TableFeature::AllowColumnDefaults);
    writer_features.insert(TableFeature::IdentityColumns);
    writer_features.insert(TableFeature::V2Checkpoint);
    writer_features.insert(TableFeature::TypeWideningPreview);
    writer_features.insert(TableFeature::TypeWidening);
    writer_features.insert(TableFeature::VariantType);
    writer_features.insert(TableFeature::CatalogManaged);
    writer_features.insert(TableFeature::VariantTypePreview);
    writer_features.insert(TableFeature::VariantShredding);
    writer_features.insert(TableFeature::VariantShreddingPreview);
    writer_features.insert(TableFeature::VacuumProtocolCheck);
    // Sail does not cluster data, which a writer is not required to do. The requirements
    // for writers of clustered tables are in `transaction::clustering`.
    writer_features.insert(TableFeature::Clustering);

    ProtocolChecker::new(reader_features, writer_features)
});

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn global_checker_accepts_variant_shredding_features() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![
                TableFeature::VariantType,
                TableFeature::VariantShredding,
            ]),
            Some(vec![
                TableFeature::AppendOnly,
                TableFeature::Invariants,
                TableFeature::VariantType,
                TableFeature::VariantShredding,
            ]),
        );

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
        INSTANCE
            .check_can_write_variant_shredding_to_protocol(&protocol, true)
            .unwrap();
    }

    #[test]
    fn global_checker_accepts_preview_variant_shredding_features() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![
                TableFeature::VariantType,
                TableFeature::VariantShreddingPreview,
            ]),
            Some(vec![
                TableFeature::AppendOnly,
                TableFeature::Invariants,
                TableFeature::VariantType,
                TableFeature::VariantShreddingPreview,
            ]),
        );

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
        INSTANCE
            .check_can_write_variant_shredding_to_protocol(&protocol, true)
            .unwrap();
    }

    #[test]
    fn global_checker_distinguishes_stable_and_preview_variant_dependencies() {
        let preview_protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::VariantShreddingPreview]),
            Some(vec![
                TableFeature::VariantShreddingPreview,
                TableFeature::AppendOnly,
                TableFeature::Invariants,
            ]),
        );

        INSTANCE.can_read_from_protocol(&preview_protocol).unwrap();
        INSTANCE.can_write_to_protocol(&preview_protocol).unwrap();
        INSTANCE
            .check_can_write_variant_shredding_to_protocol(&preview_protocol, true)
            .unwrap();

        for extra_feature in [None, Some(TableFeature::VariantTypePreview)] {
            let mut reader_features = vec![TableFeature::VariantShredding];
            let mut writer_features = vec![TableFeature::VariantShredding];
            if let Some(feature) = extra_feature {
                reader_features.push(feature.clone());
                writer_features.push(feature);
            }
            let stable_protocol = Protocol::new(3, 7, Some(reader_features), Some(writer_features));

            for error in [
                INSTANCE
                    .can_read_from_protocol(&stable_protocol)
                    .unwrap_err(),
                INSTANCE
                    .can_write_to_protocol(&stable_protocol)
                    .unwrap_err(),
            ] {
                assert!(matches!(
                    error,
                    TransactionError::InvalidProtocol(message)
                        if message.contains("variantShredding requires variantType")
                ));
            }
        }
    }

    #[test]
    fn global_checker_accepts_valid_table_feature_protocols() {
        let protocols = [
            (
                "catalog-managed feature",
                Protocol::new(
                    3,
                    7,
                    Some(vec![TableFeature::CatalogManaged]),
                    Some(vec![TableFeature::CatalogManaged]),
                ),
            ),
            (
                "present empty feature lists",
                Protocol::new(3, 7, Some(vec![]), Some(vec![])),
            ),
        ];

        for (label, protocol) in protocols {
            assert!(
                INSTANCE.can_read_from_protocol(&protocol).is_ok(),
                "reader rejected {label}"
            );
            assert!(
                INSTANCE.can_write_to_protocol(&protocol).is_ok(),
                "writer rejected {label}"
            );
        }
    }

    #[test]
    fn global_checker_rejects_enabled_variant_shredding_without_shredding_feature() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::VariantType]),
            Some(vec![
                TableFeature::VariantType,
                TableFeature::AppendOnly,
                TableFeature::Invariants,
            ]),
        );

        let err = INSTANCE
            .check_can_write_variant_shredding_to_protocol(&protocol, true)
            .unwrap_err();

        assert!(matches!(
            err,
            TransactionError::TableFeaturesRequired(TableFeature::VariantShredding)
        ));
    }

    // --- Legacy protocol version tests (writer versions 1..=6) ---
    //
    // These tests verify that the protocol checker does NOT expand implied feature
    // sets for legacy writer versions. A table at writer version 5 implies support
    // for ChangeDataFeed; activation is checked against the table metadata.

    #[test]
    fn global_checker_accepts_legacy_writer_v5_without_explicit_features() {
        // Simulates a delta-spark-created table with column mapping mode=name.
        // delta-spark produces Protocol(2, 5) with no explicit feature lists.
        let protocol = Protocol::new(2, 5, None, None);

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
    }

    #[test]
    fn global_checker_accepts_legacy_writer_v4_without_explicit_features() {
        // Writer v4 implies ChangeDataFeed + GeneratedColumns, but we should not
        // require them unless they are actually active on the table.
        let protocol = Protocol::new(1, 4, None, None);

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
    }

    #[test]
    fn global_checker_accepts_legacy_writer_v6_without_explicit_features() {
        // Writer v6 implies IdentityColumns on top of v5 features.
        let protocol = Protocol::new(2, 6, None, None);

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
    }

    #[test]
    fn global_checker_accepts_legacy_writer_v2_and_v3() {
        let v2 = Protocol::new(1, 2, None, None);
        INSTANCE.can_write_to_protocol(&v2).unwrap();

        let v3 = Protocol::new(1, 3, None, None);
        INSTANCE.can_write_to_protocol(&v3).unwrap();
    }

    #[test]
    fn global_checker_accepts_legacy_reader_v2_without_explicit_features() {
        // Reader v2 implies ColumnMapping, but we should not require it at the
        // protocol-check level. Column mapping activation is verified separately.
        let protocol = Protocol::new(2, 2, None, None);

        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
    }

    #[test]
    fn global_checker_accepts_v7_change_data_feed_feature() {
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::ColumnMapping]),
            Some(vec![
                TableFeature::ColumnMapping,
                TableFeature::ChangeDataFeed,
            ]),
        );
        INSTANCE.can_write_to_protocol(&protocol).unwrap();
    }

    #[test]
    fn global_checker_rejects_v7_with_unsupported_reader_feature() {
        // Reader v3 with an unsupported explicit reader feature should be rejected.
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::Unknown("mystery".to_string())]),
            Some(vec![
                TableFeature::AppendOnly,
                TableFeature::Unknown("mystery".to_string()),
            ]),
        );

        let err = INSTANCE.can_read_from_protocol(&protocol).unwrap_err();
        assert!(matches!(
            err,
            TransactionError::UnsupportedTableFeatures(features)
                if features.contains(&TableFeature::Unknown("mystery".to_string()))
        ));
    }

    #[test]
    fn global_checker_names_unsupported_writer_features() {
        // The features of a catalog-managed table with clustering and row tracking, with a
        // feature that is not known.
        let protocol: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["catalogManaged", "vacuumProtocolCheck"],
            "writerFeatures": [
                "catalogManaged", "vacuumProtocolCheck", "inCommitTimestamp", "rowTracking",
                "domainMetadata", "clustering", "icebergCompatV2", "futureFeature"
            ]
        }))
        .unwrap();

        // The name of the feature that is not known is kept when the protocol is written.
        assert_eq!(
            serde_json::to_value(&protocol).unwrap()["writerFeatures"][7],
            "futureFeature"
        );
        INSTANCE.can_read_from_protocol(&protocol).unwrap();
        let error = INSTANCE.can_write_to_protocol(&protocol).unwrap_err();
        let message = error.to_string();
        assert!(
            message.starts_with("Unsupported table features required: ["),
            "{message}"
        );
        let mut features = message
            .trim_start_matches("Unsupported table features required: [")
            .trim_end_matches(']')
            .split(", ")
            .collect::<Vec<_>>();
        features.sort_unstable();
        assert_eq!(features, ["futureFeature", "icebergCompatV2"]);
    }

    #[test]
    fn global_checker_rejects_unknown_writer_version() {
        let protocol = Protocol::new(1, 99, None, None);
        assert!(INSTANCE.can_write_to_protocol(&protocol).is_err());
    }

    #[test]
    fn global_checker_rejects_invalid_protocols() {
        let vacuum_writer_only: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": [],
            "writerFeatures": ["vacuumProtocolCheck"]
        }))
        .unwrap();
        let cases = [
            (
                "reader-writer feature listed only for readers",
                Protocol::new(
                    3,
                    7,
                    Some(vec![TableFeature::VacuumProtocolCheck]),
                    Some(vec![TableFeature::AppendOnly]),
                ),
                "reader-writer feature vacuumProtocolCheck must be listed in both readerFeatures and writerFeatures",
            ),
            (
                "reader-writer feature listed only for writers",
                vacuum_writer_only,
                "reader-writer feature vacuumProtocolCheck must be listed in both readerFeatures and writerFeatures",
            ),
            (
                "reader features present at a legacy version",
                Protocol::new(
                    1,
                    7,
                    Some(vec![TableFeature::VacuumProtocolCheck]),
                    Some(vec![TableFeature::VacuumProtocolCheck]),
                ),
                "readerFeatures must be absent",
            ),
            (
                "table-feature reader version paired with legacy writer version",
                Protocol::new(3, 6, Some(vec![TableFeature::VacuumProtocolCheck]), None),
                "minReaderVersion 3 requires minWriterVersion 7",
            ),
            (
                "reader features missing at the table-feature version",
                Protocol::new(3, 7, None, Some(vec![TableFeature::VacuumProtocolCheck])),
                "readerFeatures must be present",
            ),
            (
                "writer features missing at the table-feature version",
                Protocol::new(3, 7, Some(vec![TableFeature::VacuumProtocolCheck]), None),
                "writerFeatures must be present",
            ),
            (
                "zero reader version",
                Protocol::new(0, 1, None, None),
                "minReaderVersion must be at least 1",
            ),
            (
                "zero writer version",
                Protocol::new(1, 0, None, None),
                "minWriterVersion must be at least 1",
            ),
            (
                "negative reader version",
                Protocol::new(-1, 1, None, None),
                "minReaderVersion must be at least 1",
            ),
            (
                "negative writer version",
                Protocol::new(1, -1, None, None),
                "minWriterVersion must be at least 1",
            ),
            (
                "writer-only feature listed for readers",
                Protocol::new(
                    3,
                    7,
                    Some(vec![TableFeature::AppendOnly]),
                    Some(vec![TableFeature::AppendOnly]),
                ),
                "writer-only feature appendOnly",
            ),
        ];

        for (label, protocol, expected_message) in cases {
            for error in [
                INSTANCE.can_read_from_protocol(&protocol).unwrap_err(),
                INSTANCE.can_write_to_protocol(&protocol).unwrap_err(),
            ] {
                assert!(
                    matches!(
                        &error,
                        TransactionError::InvalidProtocol(message)
                            if message.contains(expected_message)
                    ),
                    "unexpected {label} error: {error}"
                );
            }
        }

        let unknown_reader = Protocol::new(99, 7, None, Some(vec![]));
        assert!(INSTANCE.can_read_from_protocol(&unknown_reader).is_err());
    }
}
