// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

use datafusion::catalog::Session;
use datafusion::prelude::SessionConfig;
use sail_common::datetime::calendar::civil_to_micros_i128;
use sail_common::datetime::parse::parse_timestamp_string;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;
pub(crate) use sail_data_source::options::{
    BuildPartialOptions, PartialOptions, ResolveOptions, parsers,
};

use crate::error::{DataSourceError, DataSourceResult};
use crate::spec::snapshots::MAIN_BRANCH;
use crate::spec::snapshots::summary::validate_snapshot_properties;

const SNAPSHOT_PROPERTY_PREFIX: &str = "snapshot-property.";
/// Iceberg's Spark runtime reads this prefix as `SparkSQLProperties.SNAPSHOT_PROPERTY_PREFIX`.
const SESSION_SNAPSHOT_PROPERTY_PREFIX: &str = "spark.sql.iceberg.snapshot-property.";
pub(crate) const IDENTIFIER_FIELDS_RELY_PROPERTY: &str = "identifier-fields.rely";
pub(crate) const SESSION_IDENTIFIER_FIELDS_RELY: &str = "spark.sql.iceberg.identifier-fields-rely";
pub(crate) const SESSION_IDENTIFIER_FIELDS_RELY_CAMEL: &str =
    "spark.sql.iceberg.identifierFieldsRely";

/// Matches Iceberg `SparkConfParser.BooleanConfParser` (`Boolean.parseBoolean`):
/// only `"true"` (case-insensitive) evaluates to `true`.
pub(crate) fn parse_lenient_bool(_key: &str, value: &str) -> DataSourceResult<bool> {
    Ok(value.eq_ignore_ascii_case("true"))
}

/// Resolve effective `identifier-fields.rely` following Iceberg `SparkReadConf` precedence:
/// session config (`spark.sql.iceberg.identifier-fields-rely`, camelCase fallback
/// `spark.sql.iceberg.identifierFieldsRely`) > table property (`identifier-fields.rely`) > `false`.
pub(crate) fn resolve_identifier_fields_rely(
    ctx: &dyn Session,
    table_properties: &HashMap<String, String>,
) -> datafusion::common::Result<bool> {
    if let Some(service) = ctx.config().get_extension::<SessionConfigService>() {
        let values = service.get_options(&[
            SESSION_IDENTIFIER_FIELDS_RELY,
            SESSION_IDENTIFIER_FIELDS_RELY_CAMEL,
        ])?;
        if let Some(value) = values.first().and_then(|v| v.as_deref()) {
            return Ok(value.eq_ignore_ascii_case("true"));
        }
        if let Some(value) = values.get(1).and_then(|v| v.as_deref()) {
            return Ok(value.eq_ignore_ascii_case("true"));
        }
    }
    Ok(table_properties
        .get(IDENTIFIER_FIELDS_RELY_PROPERTY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true")))
}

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

pub(crate) fn parse_timestamp_millis_with_timezone(
    value: &str,
    default_tz: &SparkTimeZone,
) -> Option<i64> {
    let parsed = parse_timestamp_string(value)?;
    if parsed.just_time {
        return None;
    }
    let [
        year,
        raw_month,
        raw_day,
        raw_hour,
        raw_minute,
        raw_second,
        raw_micros,
        _,
        _,
    ] = parsed.segments;
    let month = u8::try_from(raw_month).ok()?;
    let day = u8::try_from(raw_day).ok()?;
    let hour = u8::try_from(raw_hour).ok()?;
    let minute = u8::try_from(raw_minute).ok()?;
    let second = u8::try_from(raw_second).ok()?;
    let micros = u32::try_from(raw_micros).ok()?;
    let local_micros = civil_to_micros_i128(year, month, day, hour, minute, second, micros)?;
    let zone = match parsed.timezone.as_deref().map(str::trim) {
        Some(trimmed) if !trimmed.is_empty() => SparkTimeZone::parse_embedded(trimmed).ok()?,
        _ => *default_tz,
    };
    let utc_micros = zone.local_to_utc_micros_i128(local_micros)?;
    Some(utc_micros.div_euclid(1_000))
}

fn parse_timestamp_as_of_with_timezone(
    key: &str,
    value: &str,
    default_tz: &SparkTimeZone,
) -> DataSourceResult<Option<i64>> {
    parse_timestamp_millis_with_timezone(value, default_tz)
        .map(Some)
        .ok_or_else(|| DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: Some(
                "Invalid timestamp. Expected RFC3339 or 'yyyy-MM-dd HH:mm:ss.SSS'".to_string(),
            ),
        })
}

fn parse_timestamp_as_of(key: &str, value: &str) -> DataSourceResult<Option<i64>> {
    parse_timestamp_as_of_with_timezone(key, value, &SparkTimeZone::FixedOffset(0))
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
        Self::resolve_option_layers_with_timezone(options, &SparkTimeZone::FixedOffset(0))
    }

    pub(crate) fn resolve_option_layers_with_timezone(
        mut options: Vec<OptionLayer>,
        session_tz: &SparkTimeZone,
    ) -> DataSourceResult<Self> {
        validate_snapshot_selectors(&options)?;
        for layer in &mut options {
            if let OptionLayer::OptionList { items } = layer {
                for (key, value) in items {
                    if key.eq_ignore_ascii_case("timestamp_as_of")
                        || key.eq_ignore_ascii_case("timestampAsOf")
                    {
                        if let Some(millis) =
                            parse_timestamp_as_of_with_timezone(key, value, session_tz)?
                        {
                            *key = "as-of-timestamp".to_string();
                            *value = millis.to_string();
                        }
                    }
                }
            }
        }
        let mut partial = r#gen::IcebergReadPartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for r#gen::IcebergReadOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let session_tz = session_spark_time_zone(ctx.config_options());
        Self::resolve_option_layers_with_timezone(options, &session_tz)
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
fn validate_snapshot_selectors(options: &[OptionLayer]) -> DataSourceResult<()> {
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
        // A version may name a branch. Resolve it against the table before rejecting time travel.
        let cause = if selected
            .is_some_and(|(selector, _)| !matches!(selector, "branch" | "versionAsOf"))
        {
            "Cannot use time travel in incremental scan"
        } else if start.is_none() {
            "Cannot set only `end-snapshot-id` for incremental scans. Please, set `start-snapshot-id` too."
        } else {
            return Ok(());
        };
        return Err(DataSourceError::InvalidOption {
            key: key.to_string(),
            value: value.to_string(),
            cause: Some(cause.to_string()),
        });
    }
    Ok(())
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
            if self.fail {
                return Err(DataFusionError::Plan("provider failed".to_string()));
            }
            Ok(keys
                .iter()
                .map(|key| self.options.get(*key).cloned())
                .collect())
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
    fn incremental_bounds_reject_time_travel_selectors_and_allow_version_as_of()
    -> DataSourceResult<()> {
        for items in [
            vec![
                ("start-snapshot-id".into(), "1".into()),
                ("as-of-timestamp".into(), "1000".into()),
            ],
            vec![
                ("end-snapshot-id".into(), "2".into()),
                ("snapshot-id".into(), "1".into()),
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
        assert_eq!(named.start_snapshot_id, Some(1));
        assert_eq!(named.version_as_of.as_deref(), Some("audit"));

        let plain =
            r#gen::IcebergReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
                items: vec![("versionAsOf".into(), "audit".into())],
            }])?;
        assert_eq!(plain.start_snapshot_id, None);
        Ok(())
    }

    #[test]
    fn identifier_fields_rely_precedence_and_lenient_booleans() -> datafusion::common::Result<()> {
        let state_with = |entries: &[(&str, &str)]| {
            let options = entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            let service = SessionConfigService::new(Arc::new(Provider {
                options,
                fail: false,
            }));
            SessionStateBuilder::new()
                .with_config(SessionConfig::new().with_extension(Arc::new(service)))
                .build()
        };

        let mut table_props = HashMap::new();
        let empty_state = state_with(&[]);
        assert!(!resolve_identifier_fields_rely(&empty_state, &table_props)?);

        table_props.insert(IDENTIFIER_FIELDS_RELY_PROPERTY.into(), "TRUE".into());
        assert!(resolve_identifier_fields_rely(&empty_state, &table_props)?);

        table_props.insert(IDENTIFIER_FIELDS_RELY_PROPERTY.into(), "notabool".into());
        assert!(!resolve_identifier_fields_rely(&empty_state, &table_props)?);

        // Session config overrides table property (both false and true, kebab > camelCase).
        table_props.insert(IDENTIFIER_FIELDS_RELY_PROPERTY.into(), "true".into());
        assert!(resolve_identifier_fields_rely(&empty_state, &table_props)?);

        assert!(!resolve_identifier_fields_rely(
            &state_with(&[(SESSION_IDENTIFIER_FIELDS_RELY_CAMEL, "false")]),
            &table_props,
        )?);
        assert!(resolve_identifier_fields_rely(
            &state_with(&[
                (SESSION_IDENTIFIER_FIELDS_RELY_CAMEL, "false"),
                (SESSION_IDENTIFIER_FIELDS_RELY, "true"),
            ]),
            &table_props,
        )?);
        assert!(!resolve_identifier_fields_rely(
            &state_with(&[(SESSION_IDENTIFIER_FIELDS_RELY, "notabool")]),
            &table_props,
        )?);

        table_props.clear();
        assert!(resolve_identifier_fields_rely(
            &state_with(&[(SESSION_IDENTIFIER_FIELDS_RELY_CAMEL, "true")]),
            &table_props,
        )?);
        Ok(())
    }
}
