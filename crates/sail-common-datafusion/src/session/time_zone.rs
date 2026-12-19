// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::borrow::Cow;
use std::sync::Arc;

use datafusion_common::config::{
    ConfigEntry, ConfigExtension, ConfigOptions, ConfigTimeZone, ExtensionOptions,
};
use datafusion_common::{DataFusionError, Result, config_err};
use sail_common::datetime::timezone::SparkTimeZone;

/// Cached Spark session time zone and ANSI mode stored in DataFusion [`ConfigOptions::extensions`].
#[derive(Clone, Debug)]
pub struct SparkSessionTimeZone {
    id: Arc<str>,
    tz: SparkTimeZone,
    ansi_mode: bool,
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

    #[inline]
    pub const fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    /// Resolves `(raw_time_zone_id, SparkTimeZone, ansi_mode)` in $O(1)$ when the extension is
    /// present, falling back to `options.execution.time_zone` (default `"UTC"`) and
    /// `options.execution.enable_ansi_mode` otherwise.
    pub fn resolve(options: &ConfigOptions) -> Result<(&str, SparkTimeZone, bool)> {
        if let Some(ext) = options.extensions.get::<Self>() {
            return Ok((ext.id.as_ref(), ext.tz, ext.ansi_mode));
        }
        let id = options
            .execution
            .time_zone
            .as_ref()
            .map(ConfigTimeZone::as_str)
            .unwrap_or("UTC");
        let tz =
            SparkTimeZone::parse(id).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
        Ok((id, tz, options.execution.enable_ansi_mode))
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

/// Insert the pre-parsed Spark session time zone and ANSI mode extension without modifying
/// `execution.time_zone`.
pub fn insert_spark_session_time_zone(
    options: &mut ConfigOptions,
    time_zone: impl Into<String>,
    ansi_mode: bool,
) -> Result<()> {
    let raw = time_zone.into();
    let tz =
        SparkTimeZone::parse(&raw).map_err(|e| DataFusionError::Configuration(e.to_string()))?;
    options.extensions.insert(SparkSessionTimeZone {
        id: Arc::from(raw.as_str()),
        tz,
        ansi_mode,
    });
    Ok(())
}

/// Sets both the Spark session time zone and Spark ANSI mode on `options`, updating
/// `execution.time_zone` to the Arrow-compatible label in `M1`.
pub fn set_spark_session_time_zone_and_ansi_mode(
    options: &mut ConfigOptions,
    time_zone: &str,
    ansi_mode: bool,
) -> Result<()> {
    let tz = SparkTimeZone::parse(time_zone)
        .map_err(|e| DataFusionError::Configuration(e.to_string()))?;
    let arrow_label = tz
        .pyarrow_tz_label(time_zone)
        .unwrap_or(Cow::Borrowed("UTC"));
    options.execution.time_zone = Some(arrow_label.as_ref().parse()?);
    options.extensions.insert(SparkSessionTimeZone {
        id: Arc::from(time_zone),
        tz,
        ansi_mode,
    });
    Ok(())
}

/// Keep the Spark session time zone alongside the label used by Arrow and DataFusion,
/// preserving any existing `SparkSessionTimeZone.ansi_mode` (defaulting to
/// `options.execution.enable_ansi_mode` if unset).
pub fn set_spark_session_time_zone(options: &mut ConfigOptions, time_zone: &str) -> Result<()> {
    let ansi_mode = spark_session_ansi_mode(options).unwrap_or(options.execution.enable_ansi_mode);
    set_spark_session_time_zone_and_ansi_mode(options, time_zone, ansi_mode)
}

/// Read the Spark session time zone extension when set.
pub fn spark_session_time_zone(options: &ConfigOptions) -> Option<&str> {
    options
        .extensions
        .get::<SparkSessionTimeZone>()
        .map(SparkSessionTimeZone::id)
}

/// Read the Spark session ANSI mode extension when set.
pub fn spark_session_ansi_mode(options: &ConfigOptions) -> Option<bool> {
    options
        .extensions
        .get::<SparkSessionTimeZone>()
        .map(SparkSessionTimeZone::ansi_mode)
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

/// Read the effective Spark session ANSI mode in $O(1)$.
pub fn session_ansi_mode(options: &ConfigOptions) -> bool {
    spark_session_ansi_mode(options).unwrap_or(options.execution.enable_ansi_mode)
}
