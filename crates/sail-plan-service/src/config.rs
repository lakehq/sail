// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::prelude::SessionContext;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::shared_cte::{SharedCteConfig, SharedCteExecution};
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
    pub order_by_ordinal: bool,
    pub dynamic_partition_overwrite: bool,
    pub store_assignment_policy: StoreAssignmentPolicy,
    pub merge_nested_type_coercion: bool,
    pub map_key_dedup_policy_last_win: bool,
    pub legacy_size_of_null: bool,
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
    pub legacy_type_coercion_datetime_to_string: bool,
    pub legacy_char_varchar_as_string: bool,
    pub legacy_skip_type_validation_on_alter_partition: bool,
    pub pivot_max_values: usize,
    pub tvf_allow_multiple_table_arguments: bool,
    pub lakehouse_options: Vec<(String, String)>,
    pub property_redaction: sail_common_datafusion::catalog::display::PropertyRedaction,
    pub pyspark_udf_config: Arc<PySparkUdfConfig>,
    pub enable_predicate_simplification: bool,
    pub enable_filter_pushdown: bool,
    pub enable_projection_pruning: bool,
    pub max_optimization_rounds: u32,
    pub planning_options: PlanningOptions,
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
            order_by_ordinal: semantic.order_by_ordinal,
            dynamic_partition_overwrite: false,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            merge_nested_type_coercion: false,
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
            legacy_type_coercion_datetime_to_string: false,
            legacy_char_varchar_as_string: false,
            legacy_skip_type_validation_on_alter_partition: false,
            pivot_max_values: 10_000,
            tvf_allow_multiple_table_arguments: false,
            lakehouse_options: Vec::new(),
            property_redaction: Default::default(),
            pyspark_udf_config: Arc::new(PySparkUdfConfig::default()),
            enable_predicate_simplification: planning.enable_predicate_simplification,
            enable_filter_pushdown: planning.enable_filter_pushdown,
            enable_projection_pruning: planning.enable_projection_pruning,
            max_optimization_rounds: planning.max_optimization_rounds,
            planning_options: planning,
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
        let opt = &options.optimizer;
        let (share_cte_definitions, execution) = context
            .extension::<SharedCteConfig>()
            .map(|cfg| (cfg.enabled(), cfg.execution()))
            .unwrap_or((true, SharedCteExecution::Local));
        let runtime = context.runtime_env();
        let limited = !matches!(execution, SharedCteExecution::Workers)
            && matches!(
                runtime.memory_pool.memory_limit(),
                datafusion::execution::memory_pool::MemoryLimit::Finite(_)
            );
        let spills = matches!(execution, SharedCteExecution::Local)
            && runtime.disk_manager.tmp_files_enabled();
        let retains_within_limit = !limited || spills;
        let share_deterministic_ctes = share_cte_definitions && retains_within_limit;
        let enable_join_reorder = state
            .physical_optimizers()
            .iter()
            .any(|rule| rule.name() == "JoinReorder");
        let planning_options = PlanningOptions {
            batch_size: usize::from(options.execution.batch_size).min(u32::MAX as usize) as u32,
            target_partitions: options
                .execution
                .target_partitions
                .max(1)
                .min(u32::MAX as usize) as u32,
            enable_predicate_simplification: true,
            enable_filter_pushdown: true,
            enable_projection_pruning: true,
            max_optimization_rounds: opt.max_passes.min(u32::MAX as usize) as u32,
            enable_join_reorder,
            enable_join_swap: opt.join_reordering,
            prefer_hash_join: opt.prefer_hash_join,
            enable_window_topn: opt.enable_window_topn,
            enable_filter_null_join_keys: opt.filter_null_join_keys,
            enable_single_distinct_to_group_by: true,
            enable_common_subexpr_elimination: true,
            enable_aggregate_statistics: true,
            enable_topk_aggregation: opt.enable_topk_aggregation,
            enable_topk_repartition: true,
            enable_limit_pushdown: true,
            enable_limit_push_past_windows: true,
            enable_sort_pushdown: true,
            enable_repartition_aggregations: opt.repartition_aggregations,
            enable_repartition_joins: opt.repartition_joins,
            enable_repartition_windows: opt.repartition_windows,
            enable_repartition_sorts: opt.repartition_sorts,
            enable_repartition_file_scans: opt.repartition_file_scans,
            enable_distinct_aggregation_soft_limit: opt.enable_distinct_aggregation_soft_limit,
            repartition_file_min_size: opt.repartition_file_min_size as u64,
            hash_join_single_partition_threshold: opt.hash_join_single_partition_threshold as u64,
            hash_join_single_partition_threshold_rows: opt.hash_join_single_partition_threshold_rows
                as u64,
            hash_join_buffering_capacity: options.execution.hash_join_buffering_capacity as u64,
            share_cte_definitions,
            share_deterministic_ctes,
            shuffle_partitions: options
                .execution
                .target_partitions
                .max(1)
                .min(u32::MAX as usize) as u32,
            ..PlanningOptions::default()
        };
        Self {
            case_sensitive: !options.sql_parser.enable_ident_normalization,
            session_timezone,
            max_optimization_rounds: planning_options.max_optimization_rounds,
            planning_options,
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
            default_timestamp_type_ntz: self.default_timestamp_type_ntz,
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
                order_by_ordinal: self.order_by_ordinal,
                map_key_dedup_policy_last_win: self.map_key_dedup_policy_last_win,
                legacy_size_of_null: self.legacy_size_of_null,
                json_generator_ignore_null_fields: self.json_generator_ignore_null_fields,
                legacy_allow_parameterless_count: self.legacy_allow_parameterless_count,
                legacy_type_coercion_datetime_to_string: self
                    .legacy_type_coercion_datetime_to_string,
            },
            planning: PlanningOptions {
                enable_predicate_simplification: self.enable_predicate_simplification,
                enable_filter_pushdown: self.enable_filter_pushdown,
                enable_projection_pruning: self.enable_projection_pruning,
                max_optimization_rounds: self.max_optimization_rounds,
                ..self.planning_options.clone()
            },
        }
    }
}
