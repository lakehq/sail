// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/7d2762ec74bf7571e43123316722b343a70cb2fd/PROTOCOL.md

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::spec::actions::DomainMetadata;
use crate::spec::{Add, Metadata, Protocol, Transaction};

pub(crate) fn parse_checksum_domain_metadata(
    domains: Vec<DomainMetadata>,
) -> Option<HashMap<String, DomainMetadata>> {
    let mut map = HashMap::with_capacity(domains.len());
    for domain in domains {
        if domain.removed || map.insert(domain.domain.clone(), domain).is_some() {
            return None;
        }
    }
    Some(map)
}

pub(crate) fn format_checksum_domain_metadata<'a>(
    protocol: &Protocol,
    domains: impl IntoIterator<Item = &'a DomainMetadata>,
) -> Option<Vec<DomainMetadata>> {
    let mut domain_metadata: Vec<_> = domains
        .into_iter()
        .filter(|d| !d.removed)
        .cloned()
        .collect();
    domain_metadata.sort_by(|left, right| left.domain.cmp(&right.domain));
    (protocol.may_have_domain_metadata() || !domain_metadata.is_empty()).then_some(domain_metadata)
}

// Version checksum for a committed Delta log version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionChecksum {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_id: Option<String>,
    pub table_size_bytes: i64,
    pub num_files: i64,
    pub num_metadata: i64,
    pub num_protocol: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_commit_timestamp_opt: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub set_transactions: Option<Vec<Transaction>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_metadata: Option<Vec<DomainMetadata>>,
    pub metadata: Metadata,
    pub protocol: Protocol,
    // TODO: Fill these optional fields when we can compute them
    // faithfully from reconciled state instead of omitting them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_size_histogram: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all_files: Option<Vec<Add>>,
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::VersionChecksum;
    use crate::spec::{
        DataType, DeltaResult, Metadata, Protocol, StructField, StructType, TableFeature,
    };

    fn test_metadata() -> DeltaResult<Metadata> {
        Metadata::try_new(
            Some("test".to_string()),
            Some("checksum".to_string()),
            StructType::try_new([StructField::not_null("id", DataType::LONG)])?,
            Vec::new(),
            123,
            HashMap::from([("delta.appendOnly".to_string(), "true".to_string())]),
        )
    }

    #[test]
    fn version_checksum_json_roundtrip() -> DeltaResult<()> {
        let checksum = VersionChecksum {
            txn_id: Some("txn-123".to_string()),
            table_size_bytes: 42,
            num_files: 3,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: Some(456),
            set_transactions: None,
            domain_metadata: None,
            metadata: test_metadata()?,
            protocol: Protocol::new(
                3,
                7,
                Some(vec![TableFeature::ColumnMapping]),
                Some(vec![TableFeature::AppendOnly, TableFeature::ColumnMapping]),
            ),
            file_size_histogram: None,
            all_files: None,
        };

        let json = serde_json::to_string(&checksum)?;
        let decoded: VersionChecksum = serde_json::from_str(&json)?;
        assert_eq!(decoded, checksum);
        Ok(())
    }

    #[test]
    fn version_checksum_distinguishes_empty_and_omitted_domain_metadata() -> DeltaResult<()> {
        let base = VersionChecksum {
            txn_id: None,
            table_size_bytes: 0,
            num_files: 0,
            num_metadata: 1,
            num_protocol: 1,
            in_commit_timestamp_opt: None,
            set_transactions: None,
            domain_metadata: None,
            metadata: test_metadata()?,
            protocol: Protocol::new(1, 7, None, Some(vec![TableFeature::DomainMetadata])),
            file_size_histogram: None,
            all_files: None,
        };

        let omitted_json = serde_json::to_value(&base)?;
        assert!(omitted_json.get("domainMetadata").is_none());
        let decoded_omitted: VersionChecksum = serde_json::from_value(omitted_json)?;
        assert_eq!(decoded_omitted.domain_metadata, None);

        let empty = VersionChecksum {
            domain_metadata: Some(vec![]),
            ..base
        };
        let empty_json = serde_json::to_value(&empty)?;
        assert_eq!(
            empty_json.get("domainMetadata"),
            Some(&serde_json::json!([]))
        );
        let decoded_empty: VersionChecksum = serde_json::from_value(empty_json)?;
        assert_eq!(decoded_empty.domain_metadata, Some(vec![]));
        Ok(())
    }
}
