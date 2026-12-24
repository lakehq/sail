// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanConfig {
    pub session_timezone: Arc<str>,
    pub session_timezone_id: Arc<str>,
    pub lakehouse_options: Vec<(String, String)>,
    pub session_locale: Arc<str>,
    pub default_timestamp_type: DefaultTimestampType,
    pub arrow_use_large_var_types: bool,
    pub default_table_file_format: String,
    pub default_warehouse_directory: String,
    pub session_user_id: String,
    pub ansi_mode: bool,
    pub legacy_type_coercion_datetime_to_string: bool,
    pub legacy_size_of_null: bool,
    pub store_assignment_policy: StoreAssignmentPolicy,
    pub merge_nested_type_coercion: bool,
    pub map_key_dedup_policy: MapKeyDedupPolicy,
    pub cross_join_enabled: bool,
    pub case_sensitive: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub order_by_ordinal: bool,
    pub dynamic_partition_overwrite: bool,
    pub pivot_max_values: usize,
    pub shuffle_partitions: usize,
    pub range_exchange_sample_size_per_partition: i32,
    pub tvf_allow_multiple_table_arguments: bool,
    pub legacy_allow_parameterless_count: bool,
    pub json_generator_ignore_null_fields: bool,
}

impl Default for PlanConfig {
    fn default() -> Self {
        Self {
            session_timezone: Arc::from("UTC"),
            session_timezone_id: Arc::from("UTC"),
            lakehouse_options: Vec::new(),
            session_locale: Arc::from("en-US"),
            default_timestamp_type: DefaultTimestampType::TimestampLtz,
            arrow_use_large_var_types: false,
            default_table_file_format: "parquet".to_string(),
            default_warehouse_directory: "spark-warehouse".to_string(),
            session_user_id: "sail".to_string(),
            ansi_mode: true,
            legacy_type_coercion_datetime_to_string: false,
            legacy_size_of_null: true,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            merge_nested_type_coercion: false,
            map_key_dedup_policy: MapKeyDedupPolicy::Exception,
            cross_join_enabled: true,
            case_sensitive: false,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            dynamic_partition_overwrite: false,
            pivot_max_values: 10_000,
            shuffle_partitions: 200,
            range_exchange_sample_size_per_partition: 20,
            tvf_allow_multiple_table_arguments: false,
            legacy_allow_parameterless_count: false,
            json_generator_ignore_null_fields: true,
        }
    }
}

impl PlanConfig {
    pub fn with_session_timezone(mut self, id: &str) -> Self {
        self.session_timezone = Arc::from(resolve_spark_timezone(id).as_ref());
        self.session_timezone_id = Arc::from(id);
        self
    }

    pub fn session_timezone_label(&self) -> Arc<str> {
        match arrow_timezone_label(&self.session_timezone) {
            Cow::Borrowed(label) if label == self.session_timezone.as_ref() => {
                Arc::clone(&self.session_timezone)
            }
            label => Arc::from(label.as_ref()),
        }
    }
}
