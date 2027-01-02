// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use sail_common::datetime::get_system_timezone;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_plan::config::{
    DefaultTimestampType, MapKeyDedupPolicy, PlanConfig, StoreAssignmentPolicy,
};
use sail_python_udf::config::PySparkUdfConfig;

use crate::error::{SparkError, SparkResult};
use crate::spark::config::{
    SPARK_CONFIG_V3_5, SPARK_CONFIG_V4_0, SPARK_CONFIG_V4_1, SPARK_CONFIG_V4_2, SPARK_CONFIG_V4_3,
    SparkConfigKey,
};
use crate::spark::connect;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ConfigKeyValue {
    pub key: String,
    pub value: Option<String>,
}

impl From<connect::KeyValue> for ConfigKeyValue {
    fn from(kv: connect::KeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

impl From<ConfigKeyValue> for connect::KeyValue {
    fn from(kv: ConfigKeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

/// Spark uses binary units even for MB. Negative thresholds disable automatic broadcast.
pub(crate) fn parse_broadcast_threshold(value: &str) -> SparkResult<usize> {
    let (sign, input) = value.strip_prefix('-').map_or((1, value), |v| (-1, v));
    let input = input.trim();
    let digits = input.bytes().take_while(u8::is_ascii_digit).count();
    let (number, suffix) = input.split_at(digits);
    let invalid = || {
        SparkError::invalid(format!(
            "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"spark.sql.autoBroadcastJoinThreshold\" is invalid. It should be a/an 'bytes in BYTE' value. SQLSTATE: 22022"
        ))
    };
    let unit = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "ki" | "kb" | "kib" => 1 << 10,
        "m" | "mi" | "mb" | "mib" => 1 << 20,
        "g" | "gi" | "gb" | "gib" => 1 << 30,
        "t" | "ti" | "tb" | "tib" => 1 << 40,
        "p" | "pi" | "pb" | "pib" => 1 << 50,
        _ => return Err(invalid()),
    };
    let bytes = number
        .parse::<i64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(invalid)?;
    usize::try_from((sign * bytes).max(0)).map_err(|_| invalid())
}

pub(crate) struct SparkRuntimeConfig {
    entries:
        &'static phf::Map<&'static str, &'static crate::spark::config::SparkConfigEntry<'static>>,
    config: HashMap<String, String>,
    default_session_timezone: String,
}

impl SparkRuntimeConfig {
    pub(crate) fn try_new() -> SparkResult<Self> {
        let entries = match get_pyspark_version() {
            Ok(version) => {
                let mut parts = version.split('.');
                match (parts.next(), parts.next()) {
                    // Use the Spark 3.5 configuration to provide best-effort support
                    // for all 3.x versions.
                    (Some("3"), _) => &SPARK_CONFIG_V3_5,
                    (Some("4"), Some("0")) => &SPARK_CONFIG_V4_0,
                    (Some("4"), Some("1")) => &SPARK_CONFIG_V4_1,
                    (Some("4"), Some("2")) => &SPARK_CONFIG_V4_2,
                    (Some("4"), Some("3")) => &SPARK_CONFIG_V4_3,
                    _ => {
                        return Err(SparkError::invalid(format!(
                            "unsupported PySpark version: {version}"
                        )));
                    }
                }
            }
            Err(_) => {
                // Use the earliest Spark configuration when we cannot determine the PySpark version,
                // which can happen when running Rust tests for example.
                &SPARK_CONFIG_V3_5
            }
        };
        let default_session_timezone = get_system_timezone()?;
        Ok(Self {
            entries,
            config: HashMap::new(),
            default_session_timezone,
        })
    }

    /// Read a Spark timeout whose default unit is milliseconds.
    pub(crate) fn get_timeout(&self, key: &str) -> SparkResult<Duration> {
        let value = self
            .get_option(key)
            .ok_or_else(|| SparkError::missing(key))?;
        let millis = parse_time_millis(value)
            .ok_or_else(|| SparkError::invalid(format!("invalid duration for {key}: {value}")))?;
        // A non-positive timeout makes the execution eligible for immediate cleanup.
        Ok(Duration::from_millis(millis.max(0) as u64))
    }

    fn validate_removed_key(&self, key: &str, value: &str) -> SparkResult<()> {
        if let Some(entry) = self.entries.get(key)
            && entry.removed.is_some()
            && entry.default_value != Some(value)
        {
            return Err(SparkError::invalid(format!(
                "configuration has been removed: {key}"
            )));
        }
        Ok(())
    }

    fn get_by_key(&self, key: &str) -> Option<&str> {
        // TODO: Spark allows variable substitution via Java system properties, environment variables,
        //   or other configuration values. This is not supported here.
        if let Some(value) = self.config.get(key) {
            return Some(value.as_str());
        }
        let entry = self.entries.get(key);
        for alt in entry.map(|x| x.alternatives).unwrap_or(&[]) {
            if let Some(value) = self.config.get(*alt) {
                return Some(value.as_str());
            }
        }
        None
    }

    pub(crate) fn get(&self, key: &str) -> SparkResult<Option<&str>> {
        if let Some(value) = self.get_by_key(key) {
            return Ok(Some(value));
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get(fallback);
        }
        if key == SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE {
            return Ok(Some(self.default_session_timezone.as_str()));
        }
        if let Some(entry) = entry {
            return Ok(entry.default_value);
        }
        Err(SparkError::invalid(format!(
            "configuration not found: {key}"
        )))
    }

    pub(crate) fn get_option(&self, key: &str) -> Option<&str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_option(fallback);
        }
        if key == SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE {
            return Some(self.default_session_timezone.as_str());
        }
        entry.and_then(|x| x.default_value)
    }

    pub(crate) fn get_with_default<'a>(
        &'a self,
        key: &'a str,
        default: Option<&'a str>,
    ) -> Option<&'a str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_with_default(fallback, default);
        }
        default
    }

    fn check_static_config(key: &str) -> SparkResult<()> {
        if key == SparkConfigKey::SPARK_CONNECT_EXECUTE_MANAGER_DETACHED_TIMEOUT {
            return Err(SparkError::AnalysisError(format!(
                "[CANNOT_MODIFY_STATIC_CONFIG] Cannot modify the value of the static Spark config: \"{key}\". SQLSTATE: 46110"
            )));
        }
        Ok(())
    }

    pub(crate) fn set(&mut self, key: String, value: String) -> SparkResult<()> {
        Self::check_static_config(&key)?;
        self.validate_removed_key(key.as_str(), value.as_str())?;
        if key == SparkConfigKey::SPARK_SQL_AUTO_BROADCAST_JOIN_THRESHOLD {
            parse_broadcast_threshold(&value)?;
        }
        // Spark limits this setting to Int32; Sail accepts positive Int64 counts,
        // matching its partitioning hints. Plan conversion checks the usize limit.
        if key == SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS {
            let partitions = value.trim().parse::<i64>().map_err(|_| {
                SparkError::invalid(
                    "spark.sql.shuffle.partitions must be a positive 64-bit integer",
                )
            })?;
            if partitions <= 0 {
                return Err(SparkError::invalid(
                    "spark.sql.shuffle.partitions must be positive",
                ));
            }
        }
        // Spark rejects a value that is not an int instead of storing it, so a bad value
        // cannot fail later queries. It checks that the value is positive only when it samples.
        if key == SparkConfigKey::SPARK_SQL_EXECUTION_RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION
            && value.trim().parse::<i32>().is_err()
        {
            return Err(SparkError::invalid(format!(
                "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"{key}\" \
                is invalid. It should be a/an 'int' value. SQLSTATE: 22022"
            )));
        }
        // Spark rejects a value that is not a boolean instead of storing it. The check belongs here
        // rather than at the point of use, so that a rejected value leaves both the session
        // configuration and the mirrored DataFusion option as they were.
        if (key == SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING
            || key == SparkConfigKey::SPARK_SQL_ANSI_ENABLED)
            && value.trim().to_lowercase().parse::<bool>().is_err()
        {
            return Err(SparkError::invalid(format!(
                "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"{key}\" \
                is invalid. It should be a/an 'boolean' value. SQLSTATE: 22022"
            )));
        }
        // Spark rejects an unresolvable timezone before storing it so both the session
        // configuration and the mirrored DataFusion option stay unchanged on failure.
        if key == SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE
            && SparkTimeZone::parse(&value).is_err()
        {
            return Err(SparkError::invalid(format!(
                "[INVALID_CONF_VALUE.TIME_ZONE] The value '{value}' in the config \"{key}\" is invalid. Cannot resolve the given timezone. SQLSTATE: 22022"
            )));
        }
        self.config.insert(key, value);
        Ok(())
    }

    pub(crate) fn unset(&mut self, keys: &[String]) -> SparkResult<()> {
        for key in keys {
            Self::check_static_config(key)?;
        }
        for key in keys {
            self.config.remove(key);
        }
        Ok(())
    }

    pub(crate) fn get_all(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let iter: Box<dyn Iterator<Item = _>> = match prefix {
            None => Box::new(self.config.iter()),
            Some(prefix) => Box::new(
                self.config
                    .iter()
                    .filter(move |(k, _)| k.starts_with(prefix)),
            ),
        };
        Ok(iter
            .map(|(k, v)| ConfigKeyValue {
                key: k.to_string(),
                value: Some(v.to_string()),
            })
            .collect())
    }

    pub(crate) fn is_modifiable(&self, key: &str) -> bool {
        self.entries
            .get(key)
            .map(|entry| !entry.is_static && entry.removed.is_none())
            .unwrap_or(false)
    }

    fn get_warning(&self, key: &str) -> Option<&str> {
        self.entries
            .get(key)
            .and_then(|entry| entry.deprecated.as_ref())
            .map(|x| x.comment)
    }

    pub(crate) fn get_warnings(&self, kv: &[ConfigKeyValue]) -> Vec<String> {
        kv.iter()
            .flat_map(|x| self.get_warning(x.key.as_str()))
            .map(|x| x.to_string())
            .collect()
    }

    pub(crate) fn get_warnings_by_keys(&self, keys: &[String]) -> Vec<String> {
        keys.iter()
            .flat_map(|x| self.get_warning(x.as_str()))
            .map(|x| x.to_string())
            .collect()
    }
}

// Spark timeConf with MILLISECONDS as its default unit.
fn parse_time_millis(value: &str) -> Option<i64> {
    let value = value.trim();
    let number = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    if number.starts_with('+') {
        return None;
    }
    let n = number.parse::<i64>().ok()?;
    let multiplier = match value[number.len()..].to_ascii_lowercase().as_str() {
        "us" => return Some(n / 1_000),
        "" | "ms" => 1,
        "s" => 1_000,
        "m" | "min" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    Some(n.saturating_mul(multiplier))
}

pub(crate) fn get_pyspark_version() -> SparkResult<String> {
    use pyo3::Python;
    use pyo3::prelude::PyAnyMethods;
    use pyo3::types::PyModule;

    Python::attach(|py| {
        let module = PyModule::import(py, "pyspark")?;
        let version: String = module.getattr("__version__")?.extract()?;
        Ok(version)
    })
    .map_err(|e: pyo3::PyErr| SparkError::invalid(format!("failed to get PySpark version: {e}")))
}

// We must use `get_option` when extracting values from `SparkRuntimeConfig`
// since not all configuration keys are supported in all versions of Spark.

impl TryFrom<&SparkRuntimeConfig> for PlanConfig {
    type Error = SparkError;

    fn try_from(config: &SparkRuntimeConfig) -> SparkResult<Self> {
        let mut output = PlanConfig::new()?;
        for key in [
            SparkConfigKey::SPARK_SQL_FILES_IGNORE_MISSING_FILES,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_RETENTION_DURATION_CHECK_ENABLED,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_VACUUM_RETENTION_WINDOW_IGNORE_ENABLED,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_VACUUM_LITE_ENABLED,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_VACUUM_LOGGING_ENABLED,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_OPTIMIZE_MIN_FILE_SIZE,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_OPTIMIZE_MAX_FILE_SIZE,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_OPTIMIZE_MAX_DELETED_ROWS_RATIO,
            SparkConfigKey::SPARK_DATABRICKS_DELTA_OPTIMIZE_ZORDER_CHECK_STATS_COLLECTION_ENABLED,
            SparkConfigKey::SPARK_SQL_CASE_SENSITIVE,
        ] {
            if let Some(value) = config.get_option(key) {
                output
                    .lakehouse_options
                    .push((key.to_string(), value.to_string()));
            }
        }
        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_REDACTION_OPTIONS_REGEX) {
            output.property_redaction.options_regex = value.to_string();
        }
        if let Some(value) = config.get_option("spark.redaction.regex") {
            output.property_redaction.regex = value.to_string();
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS) {
            let partitions = value.trim().parse::<i64>().map_err(|_| {
                SparkError::invalid(
                    "spark.sql.shuffle.partitions must be a positive 64-bit integer",
                )
            })?;
            if partitions <= 0 {
                return Err(SparkError::invalid(
                    "spark.sql.shuffle.partitions must be positive",
                ));
            }
            output.shuffle_partitions = usize::try_from(partitions).map_err(|_| {
                SparkError::invalid("spark.sql.shuffle.partitions exceeds the platform limit")
            })?;
        }

        if let Some(value) = config.get_option(
            SparkConfigKey::SPARK_SQL_EXECUTION_RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION,
        ) {
            // `set` rejects a value that is not an int, so this does not fail.
            output.range_exchange_sample_size_per_partition =
                value.trim().parse::<i32>().map_err(|_| {
                    SparkError::internal(format!(
                        "spark.sql.execution.rangeExchange.sampleSizePerPartition is not an int: {value}"
                    ))
                })?;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE)
            .map(|x| x.to_string())
        {
            output = output.with_session_timezone(&value)?;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_USE_LARGE_VAR_TYPES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.arrow_use_large_var_types = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SOURCES_DEFAULT)
            .map(|x| x.to_string())
        {
            output.default_table_file_format = value;
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_WAREHOUSE_DIR) {
            output.default_warehouse_directory = value.to_string();
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_TIMESTAMP_TYPE) {
            let value = value.to_uppercase().trim().to_string();
            if value == "TIMESTAMP_NTZ" {
                output.default_timestamp_type = DefaultTimestampType::TimestampNtz;
            } else if value.is_empty() || value == "TIMESTAMP_LTZ" {
                output.default_timestamp_type = DefaultTimestampType::TimestampLtz;
            } else {
                return Err(SparkError::invalid(format!(
                    "invalid timestamp type: {value}"
                )));
            }
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_ANSI_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.ansi_mode = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_TYPE_COERCION_DATETIME_TO_STRING_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.legacy_type_coercion_datetime_to_string = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_MERGE_NESTED_TYPE_COERCION_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.merge_nested_type_coercion = value;
        }

        for (key, option) in [
            (
                SparkConfigKey::SPARK_SQL_LEGACY_CHAR_VARCHAR_AS_STRING,
                &mut output.legacy_char_varchar_as_string,
            ),
            (
                SparkConfigKey::SPARK_SQL_LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION,
                &mut output.legacy_skip_type_validation_on_alter_partition,
            ),
        ] {
            if let Some(value) = config.get_option(key) {
                *option = value.trim().to_ascii_lowercase().parse()?;
            }
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_STORE_ASSIGNMENT_POLICY) {
            output.store_assignment_policy = match value.trim().to_ascii_uppercase().as_str() {
                "ANSI" => StoreAssignmentPolicy::Ansi,
                "STRICT" => StoreAssignmentPolicy::Strict,
                "LEGACY" => StoreAssignmentPolicy::Legacy,
                _ => {
                    return Err(SparkError::invalid(format!(
                        "invalid store assignment policy: {value}"
                    )));
                }
            };
        }

        if let Some(value) =
            config.get_option(SparkConfigKey::SPARK_SQL_SOURCES_PARTITION_OVERWRITE_MODE)
        {
            output.dynamic_partition_overwrite = match value.trim().to_ascii_uppercase().as_str() {
                "STATIC" => false,
                "DYNAMIC" => true,
                _ => {
                    return Err(SparkError::invalid(format!(
                        "invalid partition overwrite mode: {value}"
                    )));
                }
            };
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_MAP_KEY_DEDUP_POLICY) {
            output.map_key_dedup_policy = match value.trim().to_ascii_uppercase().as_str() {
                "EXCEPTION" => MapKeyDedupPolicy::Exception,
                "LAST_WIN" => MapKeyDedupPolicy::LastWin,
                _ => {
                    return Err(SparkError::invalid(format!(
                        "invalid map key dedup policy: {value}"
                    )));
                }
            };
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_CROSS_JOIN_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.cross_join_enabled = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_GROUP_BY_ALIASES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.group_by_aliases = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_GROUP_BY_ORDINAL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.group_by_ordinal = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_ORDER_BY_ORDINAL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.order_by_ordinal = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_CASE_SENSITIVE)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.case_sensitive = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES)
            .map(|x| x.trim().parse::<usize>())
            .transpose()?
        {
            output.pivot_max_values = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_TVF_ALLOW_MULTIPLE_TABLE_ARGUMENTS_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.tvf_allow_multiple_table_arguments = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_ALLOW_PARAMETERLESS_COUNT)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.legacy_allow_parameterless_count = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_SIZE_OF_NULL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.legacy_size_of_null = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_JSON_GENERATOR_IGNORE_NULL_FIELDS)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.json_generator_ignore_null_fields = value;
        }

        output.pyspark_udf_config = Arc::new(PySparkUdfConfig::try_from(config)?);

        Ok(output)
    }
}

impl TryFrom<&SparkRuntimeConfig> for PySparkUdfConfig {
    type Error = SparkError;

    fn try_from(config: &SparkRuntimeConfig) -> SparkResult<Self> {
        let mut output = PySparkUdfConfig::default();

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE)
            .map(|x| x.to_string())
        {
            output.session_timezone = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_EXECUTION_PANDAS_GROUPED_MAP_ASSIGN_COLUMNS_BY_NAME)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.pandas_grouped_map_assign_columns_by_name = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_PANDAS_CONVERT_TO_ARROW_ARRAY_SAFELY)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.pandas_convert_to_arrow_array_safely = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_MAX_RECORDS_PER_BATCH)
            .map(|x| x.trim().parse::<i128>())
            .transpose()?
        {
            output.arrow_max_records_per_batch = if value <= 0 || value > usize::MAX as i128 {
                usize::MAX
            } else {
                value as usize
            };
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_USE_LARGE_VAR_TYPES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.arrow_use_large_var_types = value;
        }

        if let Some(value) = config
            .get_option(
                SparkConfigKey::SPARK_SQL_LEGACY_EXECUTION_PYTHON_UDF_PANDAS_CONVERSION_ENABLED,
            )
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.python_udf_pandas_conversion_enabled = value;
        }

        if let Some(value) = config
            .get_option(
                SparkConfigKey::SPARK_SQL_LEGACY_EXECUTION_PYTHON_UDTF_PANDAS_CONVERSION_ENABLED,
            )
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.python_udtf_pandas_conversion_enabled = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_PYTHON_UDF_PANDAS_INT_TO_DECIMAL_COERCION_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.python_udf_pandas_int_to_decimal_coercion_enabled = value;
        }

        if let Some(value) = config
            .get_option(
                SparkConfigKey::SPARK_SQL_EXECUTION_PYTHON_UDF_PANDAS_PREFER_INT_EXTENSION_DTYPE,
            )
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.python_udf_pandas_prefer_int_extension_dtype = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_PYSPARK_BINARY_AS_BYTES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.binary_as_bytes = value;
        }

        Ok(output)
    }
}
