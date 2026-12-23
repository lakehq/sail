// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};

use sail_common_datafusion::catalog::ManagedLocationReservation;
use sail_common_datafusion::catalog::managed::{
    metadata_location_update, previous_metadata_location_update,
};
use sail_common_datafusion::column_features::ColumnFeatureKey;

use super::{MetadataMirrorCoordinator, MetadataMirrorPort, ProjectedProperties};
use crate::error::{CatalogError, CatalogResult};
use crate::provider::{CreateTableColumnOptions, Namespace};

impl MetadataMirrorCoordinator {
    /// Validates the Iceberg `previous_metadata_location` CAS precondition shared by
    /// Memory, HMS, and AWS Glue.
    pub fn validate_metadata_location_precondition(
        catalog_label: &str,
        table_label: &str,
        current_metadata_location: Option<&str>,
        new_properties: &[(String, String)],
    ) -> CatalogResult<()> {
        let Some(expected) = previous_metadata_location_update(new_properties) else {
            return Ok(());
        };
        if metadata_location_update(new_properties).is_none() {
            return Ok(());
        }
        if current_metadata_location != Some(expected) {
            return Err(CatalogError::Conflict(format!(
                "Cannot commit catalog-managed table '{table_label}' because base metadata location '{expected}' does not match current {catalog_label} metadata location '{}'",
                current_metadata_location.unwrap_or("<none>")
            )));
        }
        Ok(())
    }

    /// Normalizes a table/partition storage location for cross-format equality comparisons
    /// (unifying trailing slashes, `s3`/`s3a`/`s3n`, `gs`/`gcs`, `abfs`/`abfss`,
    /// `file://localhost/...` and bare POSIX paths).
    pub fn normalize_location_for_comparison(location: &str) -> String {
        fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
            s.get(..prefix.len())
                .filter(|head| head.eq_ignore_ascii_case(prefix))
                .map(|_| &s[prefix.len()..])
        }

        let trimmed = location.trim().trim_end_matches('/');
        if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "file://") {
            if let Some(after_host) = strip_ascii_prefix_ignore_case(rest, "localhost/") {
                format!("file:///{}", after_host.trim_end_matches('/'))
            } else {
                format!("file://{}", rest.trim_end_matches('/'))
            }
        } else if let Some(path) = strip_ascii_prefix_ignore_case(trimmed, "file:/") {
            format!(
                "file:///{}",
                path.trim_start_matches('/').trim_end_matches('/')
            )
        } else if trimmed.starts_with('/') {
            format!("file://{trimmed}")
        } else if let Some((scheme, rest)) = trimmed.split_once("://") {
            let canonical_scheme = match scheme.to_ascii_lowercase().as_str() {
                "s3" | "s3a" | "s3n" => "s3".to_string(),
                "gs" | "gcs" => "gs".to_string(),
                "abfs" | "abfss" => "abfss".to_string(),
                other => other.to_string(),
            };
            if let Some((authority, path)) = rest.split_once('/') {
                format!(
                    "{canonical_scheme}://{}/{}",
                    authority.to_ascii_lowercase(),
                    path.trim_end_matches('/')
                )
            } else {
                format!("{canonical_scheme}://{}", rest.to_ascii_lowercase())
            }
        } else {
            trimmed.to_string()
        }
    }

    /// Packs `comment` and `default` fields on [`CreateTableColumnOptions`] into Arrow
    /// field metadata tuples used by `TableReplacement::columns`.
    pub fn pack_column_feature_metadata(
        columns: Vec<CreateTableColumnOptions>,
    ) -> Vec<(
        String,
        datafusion::arrow::datatypes::DataType,
        bool,
        BTreeMap<String, String>,
    )> {
        columns
            .into_iter()
            .map(|mut column| {
                if let Some(comment) = column.comment {
                    column.metadata.entry("comment".into()).or_insert(comment);
                }
                if let Some(default) = column.default {
                    column
                        .metadata
                        .entry(ColumnFeatureKey::CurrentDefault.as_str().into())
                        .or_insert(default);
                }
                (
                    column.name,
                    column.data_type,
                    column.nullable,
                    column.metadata,
                )
            })
            .collect()
    }

    /// Unpacks `TableReplacement::columns` tuples back into [`CreateTableColumnOptions`].
    pub fn unpack_column_feature_metadata(
        columns: Vec<(
            String,
            datafusion::arrow::datatypes::DataType,
            bool,
            BTreeMap<String, String>,
        )>,
    ) -> Vec<CreateTableColumnOptions> {
        columns
            .into_iter()
            .map(|(name, data_type, nullable, metadata)| {
                let comment = metadata.get("comment").cloned();
                let default = metadata
                    .get(ColumnFeatureKey::CurrentDefault.as_str())
                    .cloned();
                CreateTableColumnOptions {
                    name,
                    data_type,
                    nullable,
                    comment,
                    default,
                    generated_always_as: None,
                    identity: None,
                    metadata,
                }
            })
            .collect()
    }

    /// Projects authoritative storage properties onto an existing catalog mirror while
    /// preserving catalog-private properties (keys matching `is_private`).
    pub fn project_mirror_properties<F>(
        existing: &[(String, String)],
        storage_properties: &[(String, String)],
        removed_keys: &[String],
        is_private: F,
    ) -> ProjectedProperties
    where
        F: Fn(&str) -> bool,
    {
        let existing_map: HashMap<&str, &str> = existing
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        // Resolve duplicate keys in `storage_properties` using last-wins semantics
        // before diffing against `existing_map` so an earlier stale value is never
        // emitted in `to_set`.
        let mut desired_storage: BTreeMap<&str, &str> = BTreeMap::new();
        for (key, value) in storage_properties {
            if !is_private(key) {
                desired_storage.insert(key.as_str(), value.as_str());
            }
        }
        let removed_set: HashSet<&str> = removed_keys
            .iter()
            .map(String::as_str)
            .filter(|key| !is_private(key) && !desired_storage.contains_key(*key))
            .collect();

        let mut merged_map: BTreeMap<String, String> = BTreeMap::new();
        for (key, value) in existing {
            if !removed_set.contains(key.as_str()) {
                merged_map.insert(key.clone(), value.clone());
            }
        }

        let mut to_set = Vec::new();
        for (key, value) in desired_storage {
            if existing_map.get(key).copied() != Some(value) {
                to_set.push((key.to_string(), value.to_string()));
            }
            merged_map.insert(key.to_string(), value.to_string());
        }

        let mut seen_unset = HashSet::new();
        let mut to_unset = Vec::new();
        for key in removed_keys {
            if removed_set.contains(key.as_str())
                && existing_map.contains_key(key.as_str())
                && seen_unset.insert(key.as_str())
            {
                to_unset.push(key.clone());
            }
        }

        ProjectedProperties {
            merged: merged_map.into_iter().collect(),
            to_set,
            to_unset,
        }
    }

    /// Checks or reserves a managed table location via `port`.
    pub async fn reserve_location(
        port: &dyn MetadataMirrorPort,
        database: &Namespace,
        table: &str,
        location: &str,
        local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>> {
        port.reserve_location(database, table, location, local_dir, reserve)
            .await
    }
}
