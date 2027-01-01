// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::prelude::SessionContext;
use sail_plan_core::graph::{PlanContext, PlanningOptions, SemanticOptions};
use sail_python_udf::config::PySparkUdfConfig;

static NEXT_OPERATION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_operation_id() -> u64 {
    NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) fn current_timestamp_microseconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum StoreAssignmentPolicy {
    Ansi,
    Strict,
    Legacy,
}

/// Service-level planning configuration captured once at the start of an operation.
#[derive(Debug, Clone)]
pub struct ServicePlanConfig {
    pub default_table_file_format: String,
    pub default_warehouse_directory: String,
    pub session_user_id: String,
    pub case_sensitive: bool,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub default_timestamp_type_ntz: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub dynamic_partition_overwrite: bool,
    pub store_assignment_policy: StoreAssignmentPolicy,
    pub merge_nested_type_coercion: bool,
    pub map_key_dedup_policy_last_win: bool,
    pub legacy_size_of_null: bool,
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
    pub pivot_max_values: usize,
    pub lakehouse_options: Vec<(String, String)>,
    pub property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
    pub pyspark_udf_config: Arc<PySparkUdfConfig>,
    pub enable_predicate_simplification: bool,
    pub enable_filter_pushdown: bool,
    pub enable_projection_pruning: bool,
    pub max_optimization_rounds: u32,
    pub operation_timestamp_microseconds: Option<i64>,
}

impl Default for ServicePlanConfig {
    fn default() -> Self {
        let planning = PlanningOptions::default();
        let semantic = SemanticOptions::default();
        Self {
            default_table_file_format: "parquet".to_string(),
            default_warehouse_directory: "spark-warehouse".to_string(),
            session_user_id: String::new(),
            case_sensitive: semantic.case_sensitive,
            ansi_mode: semantic.ansi_mode,
            session_timezone: semantic.session_timezone,
            default_timestamp_type_ntz: semantic.default_timestamp_type_ntz,
            group_by_aliases: semantic.group_by_aliases,
            group_by_ordinal: semantic.group_by_ordinal,
            dynamic_partition_overwrite: false,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            merge_nested_type_coercion: false,
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
            pivot_max_values: 10_000,
            lakehouse_options: Vec::new(),
            property_redaction: Default::default(),
            pyspark_udf_config: Arc::new(PySparkUdfConfig::default()),
            enable_predicate_simplification: planning.enable_predicate_simplification,
            enable_filter_pushdown: planning.enable_filter_pushdown,
            enable_projection_pruning: planning.enable_projection_pruning,
            max_optimization_rounds: planning.max_optimization_rounds,
            operation_timestamp_microseconds: None,
        }
    }
}

impl ServicePlanConfig {
    /// Captures immutable planning options from the current `SessionContext`.
    pub fn from_session(context: &SessionContext) -> Self {
        let state = context.state();
        let options = state.config_options();
        let session_timezone = options
            .execution
            .time_zone
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| "UTC".to_string());
        Self {
            case_sensitive: !options.sql_parser.enable_ident_normalization,
            session_timezone,
            ..Self::default()
        }
    }

    /// Allocates a fresh `PlanContext` with a monotonic operation ID and captured timestamp.
    pub fn next_plan_context(&self) -> PlanContext {
        let operation_id = next_operation_id();
        let timestamp = self
            .operation_timestamp_microseconds
            .unwrap_or_else(current_timestamp_microseconds);
        self.plan_context_with(operation_id, timestamp)
    }

    pub fn function_policy_options(&self) -> sail_plan_backend::registry::FunctionPolicyOptions {
        sail_plan_backend::registry::FunctionPolicyOptions {
            case_sensitive: self.case_sensitive,
            map_key_dedup_policy_last_win: self.map_key_dedup_policy_last_win,
            legacy_size_of_null: self.legacy_size_of_null,
            json_generator_ignore_null_fields: self.json_generator_ignore_null_fields,
            legacy_allow_parameterless_count: self.legacy_allow_parameterless_count,
        }
    }

    /// Builds a `PlanContext` using an already captured operation ID and timestamp.
    pub fn plan_context_with(
        &self,
        operation_id: u64,
        operation_timestamp_microseconds: i64,
    ) -> PlanContext {
        let default_planning = PlanningOptions::default();
        let store_assignment_policy = match self.store_assignment_policy {
            StoreAssignmentPolicy::Ansi => sail_plan_core::graph::StoreAssignmentPolicy::Ansi,
            StoreAssignmentPolicy::Strict => sail_plan_core::graph::StoreAssignmentPolicy::Strict,
            StoreAssignmentPolicy::Legacy => sail_plan_core::graph::StoreAssignmentPolicy::Legacy,
        };
        PlanContext {
            operation_id,
            registry_version: 1,
            semantic: SemanticOptions {
                ansi_mode: self.ansi_mode,
                case_sensitive: self.case_sensitive,
                store_assignment_policy,
                operation_timestamp_microseconds,
                session_timezone: self.session_timezone.clone(),
                default_timestamp_type_ntz: self.default_timestamp_type_ntz,
                group_by_aliases: self.group_by_aliases,
                group_by_ordinal: self.group_by_ordinal,
                map_key_dedup_policy_last_win: self.map_key_dedup_policy_last_win,
                legacy_size_of_null: self.legacy_size_of_null,
                json_generator_ignore_null_fields: self.json_generator_ignore_null_fields,
                legacy_allow_parameterless_count: self.legacy_allow_parameterless_count,
            },
            planning: PlanningOptions {
                batch_size: default_planning.batch_size,
                target_partitions: default_planning.target_partitions,
                enable_predicate_simplification: self.enable_predicate_simplification,
                enable_filter_pushdown: self.enable_filter_pushdown,
                enable_projection_pruning: self.enable_projection_pruning,
                max_optimization_rounds: self.max_optimization_rounds,
            },
        }
    }
}
