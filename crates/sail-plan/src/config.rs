// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::session::time_zone::QueryStartTimestamp;
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_python_udf::config::PySparkUdfConfig;

use crate::error::PlanResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum DefaultTimestampType {
    TimestampLtz,
    TimestampNtz,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum StoreAssignmentPolicy {
    Ansi,
    Strict,
    Legacy,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum MapKeyDedupPolicy {
    #[default]
    Exception,
    LastWin,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct PlanConfig {
    /// The time zone of the session, resolved as Spark resolves the zone id, so that `IST` is
    /// `Asia/Kolkata`. Set it with [`PlanConfig::with_session_timezone`].
    pub session_timezone: Arc<str>,
    /// The time zone id of the session as it was set, which `current_timezone()` returns.
    pub session_timezone_id: Arc<str>,
    /// The validated [`SparkTimeZone`] parsed from [`PlanConfig::session_timezone_id`].
    pub spark_timezone: SparkTimeZone,
    /// Optional driver-captured query execution start instant.
    pub query_start: Option<QueryStartTimestamp>,
    /// Format-specific runtime settings forwarded to lakehouse procedure planning.
    pub lakehouse_options: Vec<(String, String)>,
    /// The locale of the session.
    pub session_locale: Arc<str>,
    /// The default timestamp type.
    pub default_timestamp_type: DefaultTimestampType,
    /// Whether to use large variable types in Arrow.
    pub arrow_use_large_var_types: bool,
    /// The Spark UDF configuration.
    pub pyspark_udf_config: Arc<PySparkUdfConfig>,
    /// The default table file format.
    pub default_table_file_format: String,
    /// The default location for managed databases and tables.
    pub default_warehouse_directory: String,
    pub session_user_id: String,
    pub ansi_mode: bool,
    /// Whether legacy non-ANSI ordering comparisons cast date/timestamp values to strings.
    pub legacy_type_coercion_datetime_to_string: bool,
    /// Whether size/cardinality return -1 for null input when ANSI mode is disabled.
    pub legacy_size_of_null: bool,
    /// Keep partition specs as strings, including CHAR and VARCHAR keys.
    pub legacy_char_varchar_as_string: bool,
    /// Skip casts for partition specs other than CHAR and VARCHAR keys.
    pub legacy_skip_type_validation_on_alter_partition: bool,
    /// Type coercion policy for values written into table columns.
    pub store_assignment_policy: StoreAssignmentPolicy,
    /// Whether MERGE assignments can omit nullable target fields inside nested values.
    pub merge_nested_type_coercion: bool,
    /// Policy for duplicate keys created by map functions.
    pub map_key_dedup_policy: MapKeyDedupPolicy,
    /// Whether to allow cartesian products (cross joins) without explicit `CROSS JOIN` syntax.
    pub cross_join_enabled: bool,
    /// Whether identifiers (e.g. column names) are matched case-sensitively.
    /// Spark defaults to case-insensitive matching (`spark.sql.caseSensitive=false`).
    pub case_sensitive: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub order_by_ordinal: bool,
    /// Default for partition overwrite writes; operation options take precedence.
    pub dynamic_partition_overwrite: bool,
    /// Patterns used to redact sensitive table property keys and values.
    pub property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
    /// The maximum number of distinct values collected for a pivot without an explicit
    /// value list (`spark.sql.pivotMaxValues`, default 10000). Exceeding it is an error.
    pub pivot_max_values: usize,
    /// Default partition count for partitioning hints (`spark.sql.shuffle.partitions`).
    pub shuffle_partitions: usize,
    /// Rows sampled for each output partition to pick range repartitioning split points
    /// (`spark.sql.execution.rangeExchange.sampleSizePerPartition`). Spark checks that it
    /// is positive only when it samples, so it is kept as set here.
    pub range_exchange_sample_size_per_partition: i32,
    /// Whether a table-valued function may receive more than one `TABLE (...)` argument
    /// (`spark.sql.tvf.allowMultipleTableArguments.enabled`, default false). Multiple table
    /// arguments produce the cartesian product of their rows.
    pub tvf_allow_multiple_table_arguments: bool,
    /// Whether `COUNT()` is accepted with no arguments. Spark's legacy behavior returns zero;
    /// it does not interpret the call as `COUNT(*)`.
    pub legacy_allow_parameterless_count: bool,
    /// Whether to omit null struct fields when generating JSON objects
    /// (`spark.sql.jsonGenerator.ignoreNullFields`, default true).
    pub json_generator_ignore_null_fields: bool,
}

impl PlanConfig {
    pub fn new() -> PlanResult<Self> {
        Ok(Self {
            pyspark_udf_config: Arc::new(PySparkUdfConfig::default()),
            ..Default::default()
        })
    }

    /// Validates and sets the session time zone id and the zone it resolves to.
    pub fn with_session_timezone(mut self, id: &str) -> PlanResult<Self> {
        self.spark_timezone = SparkTimeZone::parse(id)?;
        self.session_timezone = Arc::from(resolve_spark_timezone(id).as_ref());
        self.session_timezone_id = Arc::from(id);
        Ok(self)
    }

    pub fn with_query_start(mut self, query_start: QueryStartTimestamp) -> Self {
        self.query_start = Some(query_start);
        self
    }

    pub fn is_timestamp_ntz(&self) -> bool {
        matches!(
            self.default_timestamp_type,
            DefaultTimestampType::TimestampNtz
        )
    }

    /// The time zone label of the TIMESTAMP values that Sail creates in the session time zone.
    /// The session time zone is spelled as Spark accepts it, which Arrow may not parse.
    pub fn session_timezone_label(&self) -> Arc<str> {
        match arrow_timezone_label(&self.session_timezone) {
            Cow::Borrowed(label) if label == self.session_timezone.as_ref() => {
                Arc::clone(&self.session_timezone)
            }
            label => Arc::from(label.as_ref()),
        }
    }
}

impl Default for PlanConfig {
    fn default() -> Self {
        Self {
            session_timezone: Arc::from("UTC"),
            session_timezone_id: Arc::from("UTC"),
            spark_timezone: SparkTimeZone::FixedOffset(0),
            query_start: None,
            lakehouse_options: vec![],
            session_locale: Arc::from("en-US"),
            default_timestamp_type: DefaultTimestampType::TimestampLtz,
            arrow_use_large_var_types: false,
            pyspark_udf_config: Arc::new(PySparkUdfConfig::default()),
            default_table_file_format: "PARQUET".to_string(),
            default_warehouse_directory: "spark-warehouse".to_string(),
            session_user_id: "".to_string(),
            ansi_mode: true,
            legacy_type_coercion_datetime_to_string: false,
            legacy_size_of_null: true,
            legacy_char_varchar_as_string: false,
            legacy_skip_type_validation_on_alter_partition: false,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            merge_nested_type_coercion: false,
            map_key_dedup_policy: MapKeyDedupPolicy::Exception,
            cross_join_enabled: true,
            case_sensitive: false,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            dynamic_partition_overwrite: false,
            property_redaction: Default::default(),
            pivot_max_values: 10000,
            shuffle_partitions: 200,
            range_exchange_sample_size_per_partition: 100,
            tvf_allow_multiple_table_arguments: false,
            legacy_allow_parameterless_count: false,
            json_generator_ignore_null_fields: true,
        }
    }
}
