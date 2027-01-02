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
    pub map_key_dedup_policy_last_win: bool,
    pub legacy_size_of_null: bool,
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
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
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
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
    pub max_optimization_rounds: u32,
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
            max_optimization_rounds: 8,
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
