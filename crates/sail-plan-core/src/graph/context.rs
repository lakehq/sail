// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;

/// Store assignment policy controlling type coercion strictness on table writes.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub enum StoreAssignmentPolicy {
    #[cfg_attr(not(lean), default)]
    Ansi,
    Strict,
    Legacy,
}

/// Frozen semantic behavior options captured for one planning operation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SemanticOptions {
    pub case_sensitive: bool,
    pub ansi_mode: bool,
    pub store_assignment_policy: StoreAssignmentPolicy,
    pub operation_timestamp_microseconds: i64,
    pub session_timezone: String,
    pub default_timestamp_type_ntz: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub order_by_ordinal: bool,
    pub map_key_dedup_policy_last_win: bool,
    pub legacy_size_of_null: bool,
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
    pub legacy_type_coercion_datetime_to_string: bool,
}

#[cfg(not(lean))]
impl Default for SemanticOptions {
    fn default() -> Self {
        Self {
            case_sensitive: false,
            ansi_mode: false,
            store_assignment_policy: StoreAssignmentPolicy::Ansi,
            operation_timestamp_microseconds: 0,
            session_timezone: String::from("UTC"),
            default_timestamp_type_ntz: false,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
            legacy_type_coercion_datetime_to_string: false,
        }
    }
}

/// Frozen planning and optimization policy options captured for one operation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PlanningOptions {
    pub batch_size: u32,
    pub target_partitions: u32,
    pub enable_predicate_simplification: bool,
    pub enable_filter_pushdown: bool,
    pub enable_projection_pruning: bool,
    pub enable_join_reorder: bool,
    pub enable_join_swap: bool,
    pub prefer_hash_join: bool,
    pub enable_window_topn: bool,
    pub enable_filter_null_join_keys: bool,
    pub enable_single_distinct_to_group_by: bool,
    pub enable_common_subexpr_elimination: bool,
    pub enable_aggregate_statistics: bool,
    pub enable_topk_aggregation: bool,
    pub enable_topk_repartition: bool,
    pub enable_limit_pushdown: bool,
    pub enable_limit_push_past_windows: bool,
    pub enable_sort_pushdown: bool,
    pub enable_repartition_aggregations: bool,
    pub enable_repartition_joins: bool,
    pub enable_repartition_windows: bool,
    pub enable_repartition_sorts: bool,
    pub enable_repartition_file_scans: bool,
    pub enable_distinct_aggregation_soft_limit: bool,
    pub repartition_file_min_size: u64,
    pub hash_join_single_partition_threshold: u64,
    pub hash_join_single_partition_threshold_rows: u64,
    pub hash_join_buffering_capacity: u64,
    pub join_reorder_max_relations: u32,
    pub join_reorder_emit_threshold: u32,
    pub max_optimization_rounds: u32,
    pub share_cte_definitions: bool,
    pub share_deterministic_ctes: bool,
    pub range_exchange_sample_size_per_partition: i32,
    pub shuffle_partitions: u32,
}

#[cfg(not(lean))]
impl Default for PlanningOptions {
    fn default() -> Self {
        Self {
            batch_size: 8192,
            target_partitions: 4,
            enable_predicate_simplification: true,
            enable_filter_pushdown: true,
            enable_projection_pruning: true,
            enable_join_reorder: false,
            enable_join_swap: true,
            prefer_hash_join: true,
            enable_window_topn: true,
            enable_filter_null_join_keys: true,
            enable_single_distinct_to_group_by: true,
            enable_common_subexpr_elimination: true,
            enable_aggregate_statistics: true,
            enable_topk_aggregation: true,
            enable_topk_repartition: true,
            enable_limit_pushdown: true,
            enable_limit_push_past_windows: true,
            enable_sort_pushdown: true,
            enable_repartition_aggregations: true,
            enable_repartition_joins: true,
            enable_repartition_windows: true,
            enable_repartition_sorts: true,
            enable_repartition_file_scans: true,
            enable_distinct_aggregation_soft_limit: true,
            repartition_file_min_size: 10 * 1024 * 1024,
            hash_join_single_partition_threshold: 10 * 1024 * 1024,
            hash_join_single_partition_threshold_rows: 128 * 1024,
            hash_join_buffering_capacity: 0,
            join_reorder_max_relations: 12,
            join_reorder_emit_threshold: 10_000,
            max_optimization_rounds: 8,
            share_cte_definitions: true,
            share_deterministic_ctes: true,
            range_exchange_sample_size_per_partition: 100,
            shuffle_partitions: 4,
        }
    }
}

/// Immutable per-operation context stored inside a `PlanGraph`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PlanContext {
    pub operation_id: u64,
    pub registry_version: u64,
    pub semantic: SemanticOptions,
    pub planning: PlanningOptions,
}

#[cfg(not(lean))]
impl Default for PlanContext {
    fn default() -> Self {
        Self {
            operation_id: 1,
            registry_version: 1,
            semantic: SemanticOptions::default(),
            planning: PlanningOptions::default(),
        }
    }
}
