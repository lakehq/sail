// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::sync::Arc;

use datafusion_common::config::{
    ConfigEntry, ConfigExtension, ConfigOptions, ConfigTimeZone, ExtensionOptions,
};
use datafusion_common::{DataFusionError, Result, config_err};
use datafusion_expr::execution_props::ExecutionProps;
use sail_common::datetime::system_now_utc_micros;
use sail_common::datetime::timezone::SparkTimeZone;

/// Cached Spark session time zone stored in DataFusion [`ConfigOptions::extensions`].
///
/// Spark ANSI mode is stored directly in DataFusion's built-in
/// `options.execution.enable_ansi_mode`.
#[derive(Clone, Debug)]
pub struct SparkSessionTimeZone {
    id: Arc<str>,
    tz: SparkTimeZone,
}

impl SparkSessionTimeZone {
    #[inline]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[inline]
    pub const fn spark_time_zone(&self) -> SparkTimeZone {
        self.tz
    }

    /// Resolves `(raw_time_zone_id, SparkTimeZone, enable_ansi_mode)` in $O(1)$ when the
    /// extension is present, falling back to `options.execution.time_zone` (default `"UTC"`).
    pub fn resolve(options: &ConfigOptions) -> Result<(&str, SparkTimeZone, bool)> {
        let ansi_mode = options.execution.enable_ansi_mode;
        if let Some(ext) = options.extensions.get::<Self>() {
            return Ok((ext.id.as_ref(), ext.tz, ansi_mode));
        }
        let id = options
            .execution
            .time_zone
            .as_ref()
            .map(ConfigTimeZone::as_str)
            .unwrap_or("UTC");
        let tz =
            SparkTimeZone::parse(id).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
        Ok((id, tz, ansi_mode))
    }
}

impl ConfigExtension for SparkSessionTimeZone {
    const PREFIX: &'static str = "sail_spark_session_time_zone";
}

impl ExtensionOptions for SparkSessionTimeZone {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, _value: &str) -> Result<()> {
        config_err!("unknown session time zone option: {key}")
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

/// Driver-captured query execution start instant (UTC epoch microseconds) propagated to workers
/// via [`ConfigOptions::extensions`] so driver constant-folding and distributed worker stages
/// observe one consistent query-start timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueryStartTimestamp {
    utc_micros: i64,
}

impl QueryStartTimestamp {
    #[inline]
    pub const fn utc_micros(&self) -> i64 {
        self.utc_micros
    }
}

impl ConfigExtension for QueryStartTimestamp {
    const PREFIX: &'static str = "sail_query_start_timestamp";
}

impl ExtensionOptions for QueryStartTimestamp {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(*self)
    }

    fn set(&mut self, key: &str, _value: &str) -> Result<()> {
        config_err!("unknown query start timestamp option: {key}")
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

/// Insert the pre-parsed Spark session time zone extension without modifying
/// `execution.time_zone`.
pub fn insert_spark_session_time_zone(
    options: &mut ConfigOptions,
    time_zone: impl Into<String>,
) -> Result<()> {
    let raw = time_zone.into();
    let tz =
        SparkTimeZone::parse(&raw).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
    options.extensions.insert(SparkSessionTimeZone {
        id: Arc::from(raw.as_str()),
        tz,
    });
    Ok(())
}

/// Keep the Spark session time zone alongside the canonical `"UTC"` label used by Arrow and
/// DataFusion.
pub fn set_spark_session_time_zone(options: &mut ConfigOptions, time_zone: &str) -> Result<()> {
    let tz = SparkTimeZone::parse(time_zone)
        .map_err(|e| DataFusionError::Configuration(e.to_string()))?;
    options.execution.time_zone = Some("UTC".parse()?);
    options.extensions.insert(SparkSessionTimeZone {
        id: Arc::from(time_zone),
        tz,
    });
    Ok(())
}

/// Transitional wrapper: sets `options.execution.enable_ansi_mode` and the Spark session time zone.
pub fn set_spark_session_time_zone_and_ansi_mode(
    options: &mut ConfigOptions,
    time_zone: &str,
    ansi_mode: bool,
) -> Result<()> {
    options.execution.enable_ansi_mode = ansi_mode;
    set_spark_session_time_zone(options, time_zone)
}

/// Read the Spark session time zone extension when set.
pub fn spark_session_time_zone(options: &ConfigOptions) -> Option<&str> {
    options
        .extensions
        .get::<SparkSessionTimeZone>()
        .map(SparkSessionTimeZone::id)
}

/// Transitional wrapper reading DataFusion's `options.execution.enable_ansi_mode`.
#[inline]
pub fn spark_session_ansi_mode(options: &ConfigOptions) -> Option<bool> {
    Some(options.execution.enable_ansi_mode)
}

/// Read the session time zone with full Spark offset precision when available.
pub fn session_time_zone(options: &ConfigOptions) -> Option<&str> {
    spark_session_time_zone(options).or_else(|| {
        options
            .execution
            .time_zone
            .as_ref()
            .map(ConfigTimeZone::as_str)
    })
}

/// Read the pre-parsed [`SparkTimeZone`] in $O(1)$ when `SparkSessionTimeZone` is attached,
/// falling back to `options.execution.time_zone` (or UTC).
pub fn session_spark_time_zone(options: &ConfigOptions) -> SparkTimeZone {
    if let Some(ext) = options.extensions.get::<SparkSessionTimeZone>() {
        return ext.tz;
    }
    options
        .execution
        .time_zone
        .as_ref()
        .map(ConfigTimeZone::as_str)
        .and_then(|tz| SparkTimeZone::parse(tz).ok())
        .unwrap_or(SparkTimeZone::FixedOffset(0))
}

/// Read the effective Spark session ANSI mode directly from `options.execution.enable_ansi_mode`.
#[inline]
pub fn session_ansi_mode(options: &ConfigOptions) -> bool {
    options.execution.enable_ansi_mode
}

/// Record the query execution start instant (UTC epoch microseconds) on `options`.
pub fn set_query_start_utc_micros(options: &mut ConfigOptions, utc_micros: i64) {
    options
        .extensions
        .insert(QueryStartTimestamp { utc_micros });
}

/// Read the propagated query execution start instant (UTC epoch microseconds) if present.
#[inline]
pub fn query_start_utc_micros(options: &ConfigOptions) -> Option<i64> {
    options
        .extensions
        .get::<QueryStartTimestamp>()
        .map(QueryStartTimestamp::utc_micros)
}

/// Read the query execution start instant (UTC epoch microseconds) from DataFusion's
/// [`ExecutionProps`], falling back to the current wall clock when unset.
pub fn query_start_utc_micros_from_props(props: &ExecutionProps) -> i64 {
    props
        .query_execution_start_time
        .map(|dt| dt.timestamp_micros())
        .unwrap_or_else(system_now_utc_micros)
}

/// Read the effective query execution start instant (UTC epoch microseconds), preferring the
/// propagated [`QueryStartTimestamp`] extension, then `props.query_execution_start_time`, and
/// finally the current wall clock.
pub fn effective_query_start_utc_micros(
    options: &ConfigOptions,
    props: Option<&ExecutionProps>,
) -> i64 {
    query_start_utc_micros(options)
        .or_else(|| {
            props
                .and_then(|p| p.query_execution_start_time)
                .map(|dt| dt.timestamp_micros())
        })
        .unwrap_or_else(system_now_utc_micros)
}
