// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use serde::{Deserialize, Serialize};

use crate::spec::properties::TableProperties;
use crate::spec::{DeltaError as DeltaTableError, DeltaResult};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_features/mod.rs#L44-L119
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub enum TableFeature {
    AppendOnly,
    Invariants,
    CheckConstraints,
    ChangeDataFeed,
    #[serde(rename = "allowColumnDefaults")]
    AllowColumnDefaults,
    GeneratedColumns,
    IdentityColumns,
    ColumnMapping,
    DeletionVectors,
    RowTracking,
    MaterializePartitionColumns,
    CheckpointProtection,
    DomainMetadata,
    #[serde(rename = "v2Checkpoint")]
    V2Checkpoint,
    #[serde(rename = "inCommitTimestamp")]
    InCommitTimestamp,
    #[serde(rename = "timestampNtz")]
    TimestampWithoutTimezone,
    // Keep official names for newer protocol features so parsing succeeds and
    // ProtocolChecker can decide support explicitly.
    #[serde(rename = "icebergCompatV1")]
    IcebergCompatV1,
    #[serde(rename = "icebergCompatV2")]
    IcebergCompatV2,
    Clustering,
    VacuumProtocolCheck,
    #[serde(rename = "variantType")]
    VariantType,
    #[serde(rename = "variantType-preview")]
    VariantTypePreview,
    #[serde(rename = "variantShredding")]
    VariantShredding,
    #[serde(rename = "variantShredding-preview")]
    VariantShreddingPreview,
    #[serde(rename = "typeWidening-preview")]
    TypeWideningPreview,
    TypeWidening,
    CatalogManaged,
    /// A feature that is not known, with the name that the table protocol declares.
    #[serde(untagged)]
    Unknown(String),
}
// SPDX-SnippetEnd

impl TableFeature {
    pub fn as_str(&self) -> &str {
        match self {
            Self::AppendOnly => "appendOnly",
            Self::Invariants => "invariants",
            Self::CheckConstraints => "checkConstraints",
            Self::ChangeDataFeed => "changeDataFeed",
            Self::AllowColumnDefaults => "allowColumnDefaults",
            Self::GeneratedColumns => "generatedColumns",
            Self::IdentityColumns => "identityColumns",
            Self::ColumnMapping => "columnMapping",
            Self::DeletionVectors => "deletionVectors",
            Self::RowTracking => "rowTracking",
            Self::CheckpointProtection => "checkpointProtection",
            Self::MaterializePartitionColumns => "materializePartitionColumns",
            Self::DomainMetadata => "domainMetadata",
            Self::V2Checkpoint => "v2Checkpoint",
            Self::InCommitTimestamp => "inCommitTimestamp",
            Self::TimestampWithoutTimezone => "timestampNtz",
            Self::IcebergCompatV1 => "icebergCompatV1",
            Self::IcebergCompatV2 => "icebergCompatV2",
            Self::Clustering => "clustering",
            Self::VacuumProtocolCheck => "vacuumProtocolCheck",
            Self::VariantType => "variantType",
            Self::VariantTypePreview => "variantType-preview",
            Self::VariantShredding => "variantShredding",
            Self::VariantShreddingPreview => "variantShredding-preview",
            Self::TypeWideningPreview => "typeWidening-preview",
            Self::TypeWidening => "typeWidening",
            Self::CatalogManaged => "catalogManaged",
            Self::Unknown(name) => name,
        }
    }

    pub fn parse_str_name(value: &str) -> DeltaResult<Self> {
        match value.to_ascii_lowercase().as_str() {
            "appendonly" => Ok(Self::AppendOnly),
            "invariants" => Ok(Self::Invariants),
            "checkconstraints" => Ok(Self::CheckConstraints),
            "changedatafeed" => Ok(Self::ChangeDataFeed),
            "allowcolumndefaults" => Ok(Self::AllowColumnDefaults),
            "generatedcolumns" => Ok(Self::GeneratedColumns),
            "identitycolumns" => Ok(Self::IdentityColumns),
            "columnmapping" => Ok(Self::ColumnMapping),
            "deletionvectors" => Ok(Self::DeletionVectors),
            "rowtracking" => Ok(Self::RowTracking),
            "checkpointprotection" => Ok(Self::CheckpointProtection),
            "materializepartitioncolumns" => Ok(Self::MaterializePartitionColumns),
            "domainmetadata" => Ok(Self::DomainMetadata),
            "v2checkpoint" => Ok(Self::V2Checkpoint),
            "incommittimestamp" => Ok(Self::InCommitTimestamp),
            "timestampntz" => Ok(Self::TimestampWithoutTimezone),
            "icebergcompatv1" => Ok(Self::IcebergCompatV1),
            "icebergcompatv2" => Ok(Self::IcebergCompatV2),
            "clustering" => Ok(Self::Clustering),
            "vacuumprotocolcheck" => Ok(Self::VacuumProtocolCheck),
            "varianttype" => Ok(Self::VariantType),
            "varianttype-preview" => Ok(Self::VariantTypePreview),
            "variantshredding" => Ok(Self::VariantShredding),
            "variantshredding-preview" => Ok(Self::VariantShreddingPreview),
            "typewidening-preview" => Ok(Self::TypeWideningPreview),
            "typewidening" => Ok(Self::TypeWidening),
            "catalogmanaged" => Ok(Self::CatalogManaged),
            _ => Err(DeltaTableError::generic(format!(
                "Unknown table feature: {value}"
            ))),
        }
    }

    /// Returns `true` if this feature requires reader support (readerVersion >= 3).
    pub fn is_reader_feature(&self) -> bool {
        matches!(
            self,
            Self::ColumnMapping
                | Self::DeletionVectors
                | Self::TimestampWithoutTimezone
                | Self::V2Checkpoint
                | Self::VacuumProtocolCheck
                | Self::CatalogManaged
                | Self::VariantType
                | Self::VariantTypePreview
                | Self::VariantShredding
                | Self::VariantShreddingPreview
                | Self::TypeWideningPreview
                | Self::TypeWidening
        )
    }

    pub fn is_variant_type_feature(&self) -> bool {
        matches!(self, Self::VariantType | Self::VariantTypePreview)
    }

    pub fn is_variant_shredding_feature(&self) -> bool {
        matches!(self, Self::VariantShredding | Self::VariantShreddingPreview)
    }
}

#[cfg(test)]
mod tests {
    use super::{Protocol, TableFeature};

    #[test]
    #[expect(clippy::unwrap_used)]
    fn table_feature_string_mappings_include_recent_protocol_features() {
        let cases = [
            (TableFeature::IcebergCompatV1, "icebergCompatV1"),
            (TableFeature::IcebergCompatV2, "icebergCompatV2"),
            (TableFeature::Clustering, "clustering"),
            (
                TableFeature::MaterializePartitionColumns,
                "materializePartitionColumns",
            ),
            (TableFeature::VacuumProtocolCheck, "vacuumProtocolCheck"),
            (TableFeature::VariantType, "variantType"),
            (TableFeature::VariantTypePreview, "variantType-preview"),
            (TableFeature::VariantShredding, "variantShredding"),
            (
                TableFeature::VariantShreddingPreview,
                "variantShredding-preview",
            ),
            (TableFeature::TypeWideningPreview, "typeWidening-preview"),
            (TableFeature::TypeWidening, "typeWidening"),
            (TableFeature::CatalogManaged, "catalogManaged"),
        ];

        for (feature, expected_name) in cases {
            assert_eq!(feature.as_str(), expected_name);
            assert_eq!(
                TableFeature::parse_str_name(expected_name).unwrap(),
                feature
            );
        }
    }

    #[test]
    fn protocol_merge_preserves_versions_features_and_list_presence() -> serde_json::Result<()> {
        let legacy_protocol = Protocol::new(1, 2, None, None);
        assert_eq!(
            legacy_protocol.merge_upgrade_requirements(&legacy_protocol),
            legacy_protocol
        );

        let empty_table_features = Protocol::new(3, 7, Some(vec![]), Some(vec![]));
        assert_eq!(
            empty_table_features.merge_upgrade_requirements(&empty_table_features),
            empty_table_features
        );
        assert_eq!(empty_table_features.reader_features(), Some([].as_slice()));
        assert_eq!(empty_table_features.writer_features(), Some([].as_slice()));
        let json = serde_json::to_value(&empty_table_features)?;
        assert_eq!(json["readerFeatures"], serde_json::json!([]));
        assert_eq!(json["writerFeatures"], serde_json::json!([]));

        let writer_table_features = Protocol::new(1, 7, None, Some(vec![]));
        let merged = legacy_protocol.merge_upgrade_requirements(&writer_table_features);
        assert!(merged.reader_features().is_none());
        assert_eq!(
            merged.writer_features(),
            Some([TableFeature::AppendOnly, TableFeature::Invariants].as_slice())
        );

        let merged = Protocol::new(1, 7, None, Some(vec![]))
            .merge_upgrade_requirements(&Protocol::new(1, 4, None, None));
        assert_eq!(merged.min_reader_version(), 1);
        assert_eq!(merged.min_writer_version(), 7);
        assert!(merged.reader_features().is_none());
        assert_eq!(
            merged.writer_features(),
            Some(
                [
                    TableFeature::AppendOnly,
                    TableFeature::Invariants,
                    TableFeature::CheckConstraints,
                    TableFeature::ChangeDataFeed,
                    TableFeature::GeneratedColumns,
                ]
                .as_slice()
            )
        );

        let merged = Protocol::new(2, 7, None, Some(vec![TableFeature::ColumnMapping]))
            .merge_upgrade_requirements(&Protocol::new(3, 7, Some(vec![]), Some(vec![])));
        assert_eq!(merged.min_reader_version(), 3);
        assert_eq!(merged.min_writer_version(), 7);
        assert_eq!(
            merged.reader_features(),
            Some([TableFeature::ColumnMapping].as_slice())
        );
        assert_eq!(
            merged.writer_features(),
            Some([TableFeature::ColumnMapping].as_slice())
        );

        let merged = Protocol::new(1, 4, None, None).merge_upgrade_requirements(&Protocol::new(
            3,
            7,
            Some(vec![TableFeature::V2Checkpoint]),
            Some(vec![TableFeature::V2Checkpoint]),
        ));
        assert_eq!(merged.min_reader_version(), 3);
        assert_eq!(merged.min_writer_version(), 7);
        assert!(merged.has_reader_feature(&TableFeature::V2Checkpoint));
        for feature in [
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::V2Checkpoint,
        ] {
            assert!(
                merged.has_writer_feature(&feature),
                "table-feature upgrade dropped {}",
                feature.as_str()
            );
        }

        let catalog_requirements = Protocol::new(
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
        );
        let merged =
            Protocol::new(2, 6, None, None).merge_upgrade_requirements(&catalog_requirements);
        assert!(merged.has_reader_feature(&TableFeature::ColumnMapping));
        for feature in [
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::ColumnMapping,
            TableFeature::IdentityColumns,
        ] {
            assert!(
                merged.has_writer_feature(&feature),
                "catalog upgrade dropped legacy feature {}",
                feature.as_str()
            );
        }

        let merged = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]))
            .merge_upgrade_requirements(&catalog_requirements);
        for feature in [
            TableFeature::AppendOnly,
            TableFeature::Invariants,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::IdentityColumns,
        ] {
            assert!(
                !merged.has_writer_feature(&feature),
                "catalog upgrade invented legacy feature {}",
                feature.as_str()
            );
        }
        Ok(())
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/actions/mod.rs#L374-L466
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Protocol {
    min_reader_version: i32,
    min_writer_version: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    reader_features: Option<Vec<TableFeature>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    writer_features: Option<Vec<TableFeature>>,
}

impl Protocol {
    pub fn new(
        min_reader_version: i32,
        min_writer_version: i32,
        reader_features: Option<Vec<TableFeature>>,
        writer_features: Option<Vec<TableFeature>>,
    ) -> Self {
        Self {
            min_reader_version,
            min_writer_version,
            reader_features,
            writer_features,
        }
    }

    pub fn min_reader_version(&self) -> i32 {
        self.min_reader_version
    }

    pub fn min_writer_version(&self) -> i32 {
        self.min_writer_version
    }

    pub fn reader_features(&self) -> Option<&[TableFeature]> {
        self.reader_features.as_deref()
    }

    pub fn writer_features(&self) -> Option<&[TableFeature]> {
        self.writer_features.as_deref()
    }

    /// Returns `true` if the table protocol explicitly declares the given reader feature.
    pub fn has_reader_feature(&self, feature: &TableFeature) -> bool {
        self.reader_features()
            .is_some_and(|features| features.contains(feature))
    }

    /// Returns `true` if the table protocol explicitly declares the given writer feature.
    pub fn has_writer_feature(&self, feature: &TableFeature) -> bool {
        self.writer_features()
            .is_some_and(|features| features.contains(feature))
    }

    /// Returns `true` if the table protocol declares the catalog-managed feature. The feature
    /// is a reader-writer feature, and a protocol that declares it in either list is treated
    /// as catalog-managed, so that a commit never bypasses the catalog.
    pub fn is_catalog_managed(&self) -> bool {
        self.has_reader_feature(&TableFeature::CatalogManaged)
            || self.has_writer_feature(&TableFeature::CatalogManaged)
    }

    /// Returns `true` if the protocol uses table features (`minWriterVersion >= 7`) and declares
    /// the given writer feature.
    pub fn supports_writer_feature(&self, feature: &TableFeature) -> bool {
        self.min_writer_version() >= 7 && self.has_writer_feature(feature)
    }

    /// Returns `true` if the protocol uses table features (`minReaderVersion >= 3` and
    /// `minWriterVersion >= 7`) and declares the given feature in both reader and writer lists.
    pub fn supports_reader_writer_feature(&self, feature: &TableFeature) -> bool {
        self.min_reader_version() >= 3
            && self.min_writer_version() >= 7
            && self.has_reader_feature(feature)
            && self.has_writer_feature(feature)
    }

    pub fn supports_in_commit_timestamps(&self) -> bool {
        self.supports_writer_feature(&TableFeature::InCommitTimestamp)
    }

    pub fn is_in_commit_timestamps_enabled(&self, table_properties: &TableProperties) -> bool {
        self.supports_in_commit_timestamps() && table_properties.enable_in_commit_timestamps()
    }

    /// Returns `true` if the table protocol supports the `domainMetadata` writer feature.
    pub fn supports_domain_metadata(&self) -> bool {
        self.supports_writer_feature(&TableFeature::DomainMetadata)
    }

    /// Returns `true` if the table protocol enables `domainMetadata` or any feature that
    /// stores state in `domainMetadata` actions.
    pub(crate) fn may_have_domain_metadata(&self) -> bool {
        self.supports_domain_metadata()
            || self.supports_writer_feature(&TableFeature::RowTracking)
            || self.supports_writer_feature(&TableFeature::Clustering)
    }

    pub(crate) fn table_features_for_upgrade(&self) -> (Vec<TableFeature>, Vec<TableFeature>) {
        let mut reader_features = self.reader_features().unwrap_or(&[]).to_vec();
        let mut writer_features = self.writer_features().unwrap_or(&[]).to_vec();
        if self.min_writer_version() >= 7 {
            if self.min_reader_version() == 2
                && writer_features.contains(&TableFeature::ColumnMapping)
                && !reader_features.contains(&TableFeature::ColumnMapping)
            {
                reader_features.push(TableFeature::ColumnMapping);
            }
            return (reader_features, writer_features);
        }

        let mut push_writer_feature = |feature| {
            if !writer_features.contains(&feature) {
                writer_features.push(feature);
            }
        };
        if self.min_writer_version() >= 2 {
            push_writer_feature(TableFeature::AppendOnly);
            push_writer_feature(TableFeature::Invariants);
        }
        if self.min_writer_version() >= 3 {
            push_writer_feature(TableFeature::CheckConstraints);
        }
        if self.min_writer_version() >= 4 {
            push_writer_feature(TableFeature::ChangeDataFeed);
            push_writer_feature(TableFeature::GeneratedColumns);
        }
        if self.min_reader_version() >= 2 && self.min_writer_version() >= 5 {
            if !reader_features.contains(&TableFeature::ColumnMapping) {
                reader_features.push(TableFeature::ColumnMapping);
            }
            push_writer_feature(TableFeature::ColumnMapping);
        }
        if self.min_writer_version() >= 6 {
            push_writer_feature(TableFeature::IdentityColumns);
        }
        (reader_features, writer_features)
    }

    /// Use a legacy protocol only when it represents exactly the same supported features.
    pub(crate) fn normalize_for_alter(&self) -> Self {
        let (readers, writers) = self.table_features_for_upgrade();
        let same_features = |left: &[TableFeature], right: &[TableFeature]| {
            left.len() == right.len() && left.iter().all(|feature| right.contains(feature))
        };
        for writer in 1..=6 {
            for reader in 1..=2 {
                let candidate = Self::new(reader, writer, None, None);
                let (candidate_readers, candidate_writers) = candidate.table_features_for_upgrade();
                if same_features(&readers, &candidate_readers)
                    && same_features(&writers, &candidate_writers)
                {
                    return candidate;
                }
            }
        }
        let reader = if readers.is_empty() {
            1
        } else if readers
            .iter()
            .all(|feature| *feature == TableFeature::ColumnMapping)
        {
            2
        } else {
            3
        };
        Self::new(reader, 7, (reader == 3).then_some(readers), Some(writers))
    }

    /// Merge protocol requirements without dropping versions or features already active on the
    /// table. Legacy version-implied features are materialized when the result enters the table
    /// features protocol.
    pub(crate) fn merge_upgrade_requirements(&self, requirements: &Protocol) -> Protocol {
        let min_reader_version = self
            .min_reader_version()
            .max(requirements.min_reader_version());
        let min_writer_version = self
            .min_writer_version()
            .max(requirements.min_writer_version());
        let (mut reader_features, mut writer_features) = self.table_features_for_upgrade();
        let (required_reader_features, required_writer_features) =
            requirements.table_features_for_upgrade();

        let append_requirements = |features: &mut Vec<TableFeature>, required: &[TableFeature]| {
            for feature in required {
                if !features.contains(feature) {
                    features.push(feature.clone());
                }
            }
        };

        let reader_features = if min_reader_version >= 3 {
            append_requirements(&mut reader_features, &required_reader_features);
            Some(reader_features)
        } else {
            self.reader_features().map(<[_]>::to_vec)
        };
        let writer_features = if min_writer_version >= 7 {
            append_requirements(&mut writer_features, &required_writer_features);
            Some(writer_features)
        } else {
            self.writer_features().map(<[_]>::to_vec)
        };

        Protocol::new(
            min_reader_version,
            min_writer_version,
            reader_features,
            writer_features,
        )
    }
}
// SPDX-SnippetEnd
