// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDateTime};
use datafusion::catalog::Session;
use datafusion::prelude::SessionConfig;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::session::config::SessionConfigService;
pub(crate) use sail_data_source::options::{
    BuildPartialOptions, PartialOptions, ResolveOptions, parsers,
};

use crate::error::{DataSourceError, DataSourceResult};
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::snapshots::summary::validate_snapshot_properties;

const SNAPSHOT_PROPERTY_PREFIX: &str = "snapshot-property.";
/// Iceberg's Spark runtime reads this prefix as `SparkSQLProperties.SNAPSHOT_PROPERTY_PREFIX`.
const SESSION_SNAPSHOT_PROPERTY_PREFIX: &str = "spark.sql.iceberg.snapshot-property.";

fn is_snapshot_property_option(key: &str) -> bool {
    key.get(..SNAPSHOT_PROPERTY_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(SNAPSHOT_PROPERTY_PREFIX))
}

/// Only operation options may annotate a snapshot; persisted table properties never do.
pub(crate) fn snapshot_properties_from_options(
    options: &[OptionLayer],
) -> DataSourceResult<BTreeMap<String, String>> {
    let mut properties = BTreeMap::new();
    for layer in options {
        if let OptionLayer::OptionList { items } = layer {
            for (key, value) in items {
                if is_snapshot_property_option(key) {
                    // Spark's CaseInsensitiveStringMap exposes lowercased option keys.
                    let suffix = key[SNAPSHOT_PROPERTY_PREFIX.len()..].to_lowercase();
                    properties.insert(suffix, value.clone());
                }
            }
        }
    }
    validate_snapshot_properties(&properties).map_err(|cause| DataSourceError::InvalidOption {
        key: SNAPSHOT_PROPERTY_PREFIX.to_string(),
        value: String::new(),
        cause: Some(cause),
    })?;
    Ok(properties)
}

/// Snapshot properties set for the session, with the keys lowercased like the write options.
pub(crate) fn session_snapshot_properties(
    config: &SessionConfig,
) -> DataSourceResult<BTreeMap<String, String>> {
    let options = match config.get_extension::<SessionConfigService>() {
        Some(service) => service.get_options_with_prefix(SESSION_SNAPSHOT_PROPERTY_PREFIX)?,
        None => BTreeMap::new(),
    };
    let properties = options
        .into_iter()
        .filter_map(|(key, value)| {
            let suffix = key.strip_prefix(SESSION_SNAPSHOT_PROPERTY_PREFIX)?;
            Some((suffix.to_lowercase(), value))
        })
        .collect();
    validate_snapshot_properties(&properties).map_err(|cause| DataSourceError::InvalidOption {
        key: SESSION_SNAPSHOT_PROPERTY_PREFIX.to_string(),
        value: String::new(),
        cause: Some(cause),
    })?;
    Ok(properties)
}

pub(crate) fn parse_timestamp_millis(value: &str) -> Option<i64> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(value) {
        return Some(timestamp.timestamp_millis());
    }
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
        .map(|timestamp| timestamp.and_utc().timestamp_millis())
}

fn parse_timestamp_as_of(key: &str, value: &str) -> DataSourceResult<Option<i64>> {
    parse_timestamp_millis(value)
        .map(Some)
        .ok_or_else(|| DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: Some(
                "Invalid timestamp. Expected RFC3339 or 'yyyy-MM-dd HH:mm:ss.SSS'".to_string(),
            ),
        })
}

pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/options/iceberg.rs"));
}

impl r#gen::IcebergReadOptions {
    pub(crate) fn has_snapshot_selector(&self) -> bool {
        self.snapshot_id.is_some()
            || self.version_as_of.is_some()
            || self.timestamp_as_of.is_some()
            || self.tag.is_some()
            || self.use_ref.is_some()
            || self
                .branch
                .as_deref()
                .is_some_and(|name| name != MAIN_BRANCH)
    }

    pub(crate) fn resolve_option_layers(options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let has_incremental_bounds = validate_snapshot_selectors(&options)?;
        let mut partial = r#gen::IcebergReadPartialOptions::initialize();
        partial.has_incremental_bounds = Some(has_incremental_bounds);
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for r#gen::IcebergReadOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        Self::resolve_option_layers(options)
    }
}

pub(crate) fn snapshot_selector(lowercase_key: &str) -> Option<&'static str> {
    match lowercase_key {
        "versionasof" | "version_as_of" => Some("versionAsOf"),
        "snapshotid" | "snapshot_id" | "snapshot-id" => Some("snapshotId"),
        "timestampasof" | "timestamp_as_of" => Some("timestampAsOf"),
        "as-of-timestamp" => Some("as-of-timestamp"),
        "ref" | "use_ref" | "iceberg.ref" => Some("ref"),
        "branch" => Some("branch"),
        "tag" => Some("tag"),
        _ => None,
    }
}

// Validate before merging so that contradictory aliases cannot overwrite one another.
fn validate_snapshot_selectors(options: &[OptionLayer]) -> DataSourceResult<bool> {
    let mut selected: Option<(&str, &str)> = None;
    let mut start = None;
    let mut end = None;
    for layer in options {
        let OptionLayer::OptionList { items } = layer else {
            continue;
        };
        for (key, value) in items {
            let lowercase_key = key.to_ascii_lowercase();
            if matches!(lowercase_key.as_str(), "start-timestamp" | "end-timestamp") {
                return Err(DataSourceError::InvalidOption {
                    key: key.clone(),
                    value: value.clone(),
                    cause: Some(
                        "Only changelog scans support 'start-timestamp' and 'end-timestamp'"
                            .to_string(),
                    ),
                });
            }
            let (slot, selector) = match lowercase_key.as_str() {
                "start-snapshot-id" => (&mut start, "start-snapshot-id"),
                "end-snapshot-id" => (&mut end, "end-snapshot-id"),
                _ => match snapshot_selector(&lowercase_key) {
                    Some(selector) => (&mut selected, selector),
                    None => continue,
                },
            };
            if value.trim().is_empty() {
                return Err(DataSourceError::InvalidOption {
                    key: key.clone(),
                    value: value.clone(),
                    cause: Some("Iceberg snapshot selector must not be empty".to_string()),
                });
            }
            if let Some((previous, previous_value)) = *slot
                && (previous != selector || previous_value != value)
            {
                return Err(DataSourceError::InvalidOption {
                    key: key.clone(),
                    value: value.clone(),
                    cause: Some(format!(
                        "Conflicting Iceberg snapshot selectors: {previous} and {key}. \
                         Specify only one selector, with identical values for aliases"
                    )),
                });
            }
            *slot = Some((selector, value));
        }
    }
    if let Some((key, value)) = start.or(end) {
        // A non-numeric versionAsOf may name a branch. Preserve the incremental-bound flag so
        // table reference resolution rejects tags while allowing branches.
        let is_time_travel = selected.is_some_and(|(selector, selected_value)| match selector {
            "branch" => false,
            "versionAsOf" => selected_value.parse::<i64>().is_ok(),
            _ => true,
        });
        let cause = if is_time_travel {
            "Cannot use time travel in incremental scan"
        } else if start.is_none() {
            "Cannot set only `end-snapshot-id` for incremental scans. Please, set `start-snapshot-id` too."
        } else {
            return Ok(true);
        };
        return Err(DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: Some(cause.to_string()),
        });
    }
    Ok(false)
}

impl ResolveOptions for r#gen::IcebergWriteOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = r#gen::IcebergWritePartialOptions::initialize();
        // A write option takes precedence over the session property with the same key.
        let mut snapshot_properties = session_snapshot_properties(ctx.config())?;
        snapshot_properties.extend(snapshot_properties_from_options(&options)?);
        partial.snapshot_properties = Some(snapshot_properties);
        let mut selected_branch: Option<String> = None;
        for layer in options {
            if let OptionLayer::OptionList { items } = &layer {
                for (key, value) in items {
                    if key.eq_ignore_ascii_case("wap-id") {
                        return Err(crate::error::DataSourceError::InvalidOption {
                            key: key.clone(),
                            value: value.clone(),
                            cause: Some(
                                "Iceberg 'wap-id' write option is not supported; use session config 'spark.wap.id' instead"
                                    .to_string(),
                            ),
                        });
                    }
                    if key.eq_ignore_ascii_case("branch") {
                        if value.trim().is_empty() {
                            return Err(crate::error::DataSourceError::InvalidOption {
                                key: key.clone(),
                                value: value.clone(),
                                cause: Some("Iceberg branch name must not be empty".to_string()),
                            });
                        }
                        if let Some(previous) = &selected_branch
                            && previous != value
                        {
                            return Err(crate::error::DataSourceError::InvalidOption {
                                key: key.clone(),
                                value: value.clone(),
                                cause: Some(format!(
                                    "Explicitly configured branch [{value}] and write option [{previous}] are in conflict"
                                )),
                            });
                        }
                        selected_branch = Some(value.clone());
                    }
                }
            }
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::context::SessionContext;
    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion_common::DataFusionError;
    use sail_common_datafusion::session::config::SessionConfigProvider;

    use super::*;
    use crate::spec::snapshots::summary::RESERVED_SNAPSHOT_PROPERTIES;

    struct Provider {
        options: BTreeMap<String, String>,
        fail: bool,
    }

    impl SessionConfigProvider for Provider {
        fn get_options(&self, keys: &[&str]) -> datafusion_common::Result<Vec<Option<String>>> {
            Ok(vec![None; keys.len()])
        }

        fn get_options_with_prefix(
            &self,
            prefix: &str,
        ) -> datafusion_common::Result<BTreeMap<String, String>> {
            assert_eq!(prefix, SESSION_SNAPSHOT_PROPERTY_PREFIX);
            if self.fail {
                return Err(DataFusionError::Plan("provider failed".to_string()));
            }
            Ok(self.options.clone())
        }
    }

    fn state(properties: &[(&str, &str)], fail: bool) -> SessionState {
        let options = properties
            .iter()
            .map(|(key, value)| {
                (
                    format!("{SESSION_SNAPSHOT_PROPERTY_PREFIX}{key}"),
                    value.to_string(),
                )
            })
            .collect();
        let service = SessionConfigService::new(Arc::new(Provider { options, fail }));
        SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_extension(Arc::new(service)))
            .build()
    }

    #[test]
    fn session_snapshot_properties_are_the_lowest_option_layer() -> DataSourceResult<()> {
        let state = state(&[("Run-ID", "session"), ("job", "session-job")], false);
        let resolve = |items: Vec<(String, String)>| {
            r#gen::IcebergWriteOptions::resolve(&state, vec![OptionLayer::OptionList { items }])
                .map(|options| options.snapshot_properties)
        };
        assert_eq!(
            resolve(vec![])?,
            BTreeMap::from([
                ("run-id".into(), "session".into()),
                ("job".into(), "session-job".into()),
            ])
        );
        assert_eq!(
            resolve(vec![("snapshot-property.RUN-ID".into(), "write".into())])?,
            BTreeMap::from([
                ("run-id".into(), "write".into()),
                ("job".into(), "session-job".into()),
            ])
        );
        Ok(())
    }

    #[test]
    fn session_snapshot_properties_reject_engine_keys_and_provider_errors() {
        for suffix in ["Operation", ""] {
            let result =
                r#gen::IcebergWriteOptions::resolve(&state(&[(suffix, "x")], false), vec![]);
            assert!(
                matches!(
                    &result,
                    Err(DataSourceError::InvalidOption { key, .. })
                        if key == SESSION_SNAPSHOT_PROPERTY_PREFIX
                ),
                "{suffix}"
            );
        }
        let result = r#gen::IcebergWriteOptions::resolve(&state(&[], true), vec![]);
        assert!(matches!(
            result.map_err(DataFusionError::from),
            Err(DataFusionError::Plan(message)) if message == "provider failed"
        ));
    }

    #[test]
    fn snapshot_properties_are_case_insensitive_operation_options_only() -> DataSourceResult<()> {
        let layers = vec![
            OptionLayer::OptionList {
                items: vec![
                    ("snapshot-property.Run.ID".into(), "First".into()),
                    ("snapshot-property.empty".into(), "".into()),
                    (
                        "snapshot-property.snapshot-property.inner".into(),
                        " Once ".into(),
                    ),
                    ("snapshot-property.added-custom".into(), "Allowed".into()),
                    ("snapshot-property.total-custom".into(), "Allowed".into()),
                    ("snapshot-property".into(), "not-a-prefix".into()),
                ],
            },
            OptionLayer::TablePropertyList {
                items: vec![
                    ("snapshot-property.table-only".into(), "ignored".into()),
                    ("option.snapshot-property.run.id".into(), "ignored".into()),
                    ("snapshot-property.operation".into(), "ignored".into()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![("SNAPSHOT-PROPERTY.RUN.ID".into(), "CaseValue".into())],
            },
        ];
        let ctx = SessionContext::new();
        let options = r#gen::IcebergWriteOptions::resolve(&ctx.state(), layers)?;
        assert_eq!(
            options.snapshot_properties,
            BTreeMap::from([
                ("run.id".into(), "CaseValue".into()),
                ("empty".into(), "".into()),
                ("snapshot-property.inner".into(), " Once ".into()),
                ("added-custom".into(), "Allowed".into()),
                ("total-custom".into(), "Allowed".into()),
            ])
        );
        assert!(
            r#gen::IcebergWriteOptions::resolve(&ctx.state(), vec![])?
                .snapshot_properties
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn snapshot_properties_reject_all_engine_keys_and_empty_suffix() {
        for suffix in RESERVED_SNAPSHOT_PROPERTIES.into_iter().chain([""]) {
            for suffix in [suffix.to_string(), suffix.to_uppercase()] {
                let result = snapshot_properties_from_options(&[OptionLayer::OptionList {
                    items: vec![(format!("snapshot-property.{suffix}"), "override".into())],
                }]);
                assert!(
                    matches!(result, Err(DataSourceError::InvalidOption { .. })),
                    "{suffix}"
                );
            }
        }
    }

    #[test]
    fn incremental_bounds_reject_numeric_version_as_of_and_track_named_refs() -> DataSourceResult<()>
    {
        for items in [
            vec![
                ("start-snapshot-id".into(), "1".into()),
                ("versionAsOf".into(), "2".into()),
            ],
            vec![
                ("end-snapshot-id".into(), "2".into()),
                ("version_as_of".into(), "-10".into()),
            ],
            vec![
                ("start-snapshot-id".into(), "1".into()),
                ("tag".into(), "frozen".into()),
            ],
        ] {
            let result =
                r#gen::IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
                    items,
                }]);
            assert!(
                matches!(
                    &result,
                    Err(DataSourceError::InvalidOption { cause: Some(cause), .. })
                        if cause == "Cannot use time travel in incremental scan"
                ),
                "unexpected result: {result:?}"
            );
        }

        let named =
            r#gen::IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
                items: vec![
                    ("start-snapshot-id".into(), "1".into()),
                    ("versionAsOf".into(), "audit".into()),
                ],
            }])?;
        assert!(named.has_incremental_bounds);
        assert_eq!(named.version_as_of.as_deref(), Some("audit"));

        let plain =
            r#gen::IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
                items: vec![("versionAsOf".into(), "audit".into())],
            }])?;
        assert!(!plain.has_incremental_bounds);
        Ok(())
    }
}
