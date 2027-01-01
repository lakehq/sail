// SPDX-License-Identifier: Apache-2.0

mod aggregate_statistics;
mod bind_columns;
mod check_domains;
mod collect_left;
mod combine_partial_final_agg;
mod command;
mod correlation_cast;
mod eliminate_constant_join;
mod enforce_requirements;
mod ensure_cooperative;
mod explicit_repartition;
mod filter_pushdown;
mod hash_join_buffering;
pub(crate) mod helpers;
mod import_scan_reads;
mod input_file_metadata;
mod join_reorder;
mod key_distribution;
mod limit_push_past_windows;
mod limit_pushdown;
mod limited_distinct_aggregation;
mod optimize_aggregate_order;
mod output_requirements;
mod partition_sensitive;
mod projection_pushdown;
mod pushdown_sort;
mod scan_partitions;
mod select_semi_join_build_side;
mod select_strategies;
mod struct_field_pushdown;
mod topk_aggregation;
mod topk_repartition;
mod validate_exchanges;
mod window_topn;

pub use crate::physical::aggregate_statistics::AggregateStatistics;
pub use crate::physical::bind_columns::BindColumns;
pub use crate::physical::check_domains::CheckDomains;
pub use crate::physical::collect_left::RewriteCollectLeftHashJoin;
pub use crate::physical::combine_partial_final_agg::CombinePartialFinalAggregate;
pub use crate::physical::command::PlanEffects;
pub use crate::physical::correlation_cast::OptimizeCorrelationCasts;
pub use crate::physical::eliminate_constant_join::EliminateConstantJoin;
pub use crate::physical::enforce_requirements::EnforcePhysicalRequirements;
pub use crate::physical::ensure_cooperative::EnsureCooperative;
pub use crate::physical::explicit_repartition::RewriteExplicitRepartition;
pub use crate::physical::filter_pushdown::{PhysicalFilterPushdown, PostFilterPushdown};
pub use crate::physical::hash_join_buffering::HashJoinBuffering;
pub use crate::physical::import_scan_reads::{
    FilterPushdownStatus, ImportScanReads, ScanReadCandidate, ScanReadDecision,
    collect_scan_read_candidates,
};
pub use crate::physical::input_file_metadata::{
    PushDownInputFileMetadata, RewriteInputFileMetadataFallback, WrapInputFileMetadataSource,
};
pub use crate::physical::join_reorder::JoinReorder;
pub use crate::physical::key_distribution::RemoveSatisfiedKeyDistribution;
pub use crate::physical::limit_push_past_windows::LimitPushPastWindows;
pub use crate::physical::limit_pushdown::LimitPushdown;
pub use crate::physical::limited_distinct_aggregation::LimitedDistinctAggregation;
pub use crate::physical::optimize_aggregate_order::OptimizeAggregateOrder;
pub use crate::physical::output_requirements::{AddOutputRequirements, RemoveOutputRequirements};
pub use crate::physical::partition_sensitive::KeepPartitionSensitiveInputs;
pub use crate::physical::projection_pushdown::ContextSafeProjectionPushdown;
pub use crate::physical::pushdown_sort::PushdownSort;
pub use crate::physical::scan_partitions::OptimizeScanPartitions;
pub use crate::physical::select_semi_join_build_side::SelectSemiJoinBuildSide;
pub use crate::physical::select_strategies::SelectPhysicalStrategies;
pub use crate::physical::struct_field_pushdown::PushDownStructFieldAccess;
pub use crate::physical::topk_aggregation::TopKAggregation;
pub use crate::physical::topk_repartition::TopKRepartition;
pub use crate::physical::validate_exchanges::ValidateExchanges;
pub use crate::physical::window_topn::WindowTopN;
