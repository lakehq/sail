// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::aggregate_statistics::AggregateStatistics;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_optimizer::eliminate_constant_join::EliminateConstantJoin;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::hash_join_buffering::HashJoinBuffering;
use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion::physical_optimizer::limit_pushdown_past_window::LimitPushPastWindows;
use datafusion::physical_optimizer::limited_distinct_aggregation::LimitedDistinctAggregation;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
use datafusion::physical_optimizer::topk_aggregation::TopKAggregation;
use datafusion::physical_optimizer::topk_repartition::TopKRepartition;
use datafusion::physical_optimizer::update_aggr_exprs::OptimizeAggregateOrder;

use crate::barrier::EnforceBarrierPartitioning;
use crate::collect_left::RewriteCollectLeftHashJoin;
use crate::explicit_repartition::RewriteExplicitRepartition;
pub use crate::explicit_repartition::SharedCteQueryPartitions;
use crate::filter_pushdown::PostFilterPushdown;
use crate::input_file_name::{
    PushDownInputFileMetadata, PushDownStreamedJoinInputFileMetadata,
    RewriteInputFileMetadataFallback, WrapInputFileMetadataSource,
};
use crate::join_reorder::JoinReorder;
pub use crate::join_reorder::{JoinReorderOptions, SharedCteRestrictions};
use crate::join_selection::JoinSelection;
use crate::key_distribution::RemoveSatisfiedKeyDistribution;
use crate::offset::OffsetSafeRequirements;
use crate::partition_sensitive::KeepPartitionSensitiveInputs;
use crate::projection_pushdown::ContextSafeProjectionPushdown;
use crate::select_semi_join_build_side::SelectSemiJoinBuildSide;
use crate::sort_merge_join::SelectLargeSortMergeJoin;
pub use crate::statistics::sail_statistics_registry;
use crate::struct_field_pushdown::PushDownStructFieldAccess;
use crate::window_topn::WindowTopN;
use crate::writer_input::ResolveWriterInputs;

mod barrier;
mod collect_left;
mod correlation_cast;
mod explicit_repartition;
mod filter_pushdown;
mod input_file_name;
mod join_reorder;
mod join_selection;
mod key_distribution;
mod mixed_numeric;
mod offset;
mod parquet_page_index;
mod partition_sensitive;
mod projection_pushdown;
mod scan_partitions;
mod select_semi_join_build_side;
mod sort_merge_join;
mod statistics;
mod struct_field_pushdown;
mod window_topn;
mod writer_input;

#[derive(Debug, Clone, Default)]
pub struct PhysicalOptimizerOptions {
    pub enable_join_reorder: bool,
    pub join_reorder: JoinReorderOptions,
    pub sort_merge_join_threshold_bytes: u64,
}

pub fn get_physical_optimizers(
    options: PhysicalOptimizerOptions,
) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let mut rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = vec![];

    rules.push(Arc::new(OutputRequirements::new_add_mode()));
    // FIXME: DataFusion's CAST statistics can retain invalid exact bounds/null
    // counts. Fix their propagation for non-order-preserving and fallible casts.
    rules.push(Arc::new(AggregateStatistics::new()));
    rules.push(Arc::new(EliminateConstantJoin::new()));
    if options.enable_join_reorder {
        rules.push(Arc::new(JoinReorder::new(options.join_reorder)));
    }
    rules.push(Arc::new(JoinSelection::new()));
    rules.push(Arc::new(SelectSemiJoinBuildSide));
    if options.sort_merge_join_threshold_bytes > 0 {
        rules.push(Arc::new(SelectLargeSortMergeJoin::new(
            options.sort_merge_join_threshold_bytes,
        )));
    }
    rules.push(Arc::new(LimitedDistinctAggregation::new()));
    rules.push(Arc::new(correlation_cast::OptimizeCorrelationCasts));
    rules.push(Arc::new(FilterPushdown::new()));
    // WindowTopN checks DataFusion's `enable_window_topn` option.
    rules.push(Arc::new(WindowTopN::new()));
    rules.push(Arc::new(WrapInputFileMetadataSource::new()));
    rules.push(Arc::new(PushDownInputFileMetadata::new()));
    rules.push(Arc::new(ResolveWriterInputs));
    rules.push(Arc::new(OffsetSafeRequirements));
    rules.push(Arc::new(scan_partitions::OptimizeScanPartitions));
    rules.push(Arc::new(CombinePartialFinalAggregate::new()));
    rules.push(Arc::new(OptimizeAggregateOrder::new()));
    rules.push(Arc::new(PushDownStructFieldAccess));
    rules.push(Arc::new(ContextSafeProjectionPushdown::new()));
    rules.push(Arc::new(OutputRequirements::new_remove_mode()));
    rules.push(Arc::new(TopKAggregation::new()));
    rules.push(Arc::new(LimitPushPastWindows::new()));
    rules.push(Arc::new(HashJoinBuffering::new()));
    rules.push(Arc::new(LimitPushdown::new()));
    rules.push(Arc::new(TopKRepartition::new()));
    rules.push(Arc::new(ContextSafeProjectionPushdown::new()));
    rules.push(Arc::new(PushdownSort::new()));
    rules.push(Arc::new(EnsureCooperative::new()));
    rules.push(Arc::new(PostFilterPushdown));
    rules.push(Arc::new(PushDownStreamedJoinInputFileMetadata));
    rules.push(Arc::new(RewriteInputFileMetadataFallback::new()));
    // Explicit repartitions are rewritten to round-robin repartitions afterwards, and they
    // define the partitions that partition-sensitive operators keep.
    rules.push(Arc::new(KeepPartitionSensitiveInputs));
    // The key distributions are removed where the executed partitions satisfy them.
    rules.push(Arc::new(RemoveSatisfiedKeyDistribution));
    rules.push(Arc::new(RewriteExplicitRepartition::new()));
    rules.push(Arc::new(RewriteCollectLeftHashJoin::new()));
    rules.push(Arc::new(EnforceBarrierPartitioning::new()));

    rules
}

/// Returns only the physical optimizer rules required for execution correctness
/// (distribution, sorting, writer input resolution, explicit repartition elimination,
/// input file metadata propagation, and barrier/collect-left invariants).
///
/// Performance-only rules such as join reordering, filter/projection pushdown, and
/// partial/final aggregate combining are intentionally excluded.
pub fn get_required_physical_optimizers() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    vec![
        Arc::new(OutputRequirements::new_add_mode()),
        Arc::new(WrapInputFileMetadataSource::new()),
        Arc::new(PushDownInputFileMetadata::new()),
        Arc::new(ResolveWriterInputs),
        Arc::new(OffsetSafeRequirements),
        Arc::new(OutputRequirements::new_remove_mode()),
        Arc::new(EnsureCooperative::new()),
        Arc::new(PushDownStreamedJoinInputFileMetadata),
        Arc::new(RewriteInputFileMetadataFallback::new()),
        Arc::new(KeepPartitionSensitiveInputs),
        Arc::new(RemoveSatisfiedKeyDistribution),
        Arc::new(RewriteExplicitRepartition::new()),
        Arc::new(RewriteCollectLeftHashJoin::new()),
        Arc::new(EnforceBarrierPartitioning::new()),
    ]
}

#[cfg(test)]
mod tests {
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;

    use super::*;

    #[test]
    fn test_optimizer_rules() -> datafusion::common::Result<()> {
        let datafusion_optimizers = PhysicalOptimizer::default().rules;

        let datafusion_optimizer_names: Vec<&str> =
            datafusion_optimizers.iter().map(|opt| opt.name()).collect();
        // `JoinReorder` and `JoinSelection` estimate cardinality from the `FilterExec` above
        // a scan, which `FilterPushdown` removes when the source applies the predicate exactly
        // (e.g. Parquet with `pushdown_filters`). Enabling join reorder must not move it earlier.
        for enable_join_reorder in [false, true] {
            let optimizers = get_physical_optimizers(PhysicalOptimizerOptions {
                enable_join_reorder,
                ..Default::default()
            });
            let names: Vec<_> = optimizers.iter().map(|rule| rule.name()).collect();
            assert!(names.windows(3).any(|rules| rules
                == [
                    PostFilterPushdown.name(),
                    PushDownStreamedJoinInputFileMetadata.name(),
                    RewriteInputFileMetadataFallback::new().name(),
                ]));
            let actual_datafusion_optimizer_names: Vec<&str> = optimizers
                .iter()
                .map(|opt| opt.name())
                .filter(|name| datafusion_optimizer_names.contains(name))
                .collect();
            assert_eq!(
                datafusion_optimizer_names, actual_datafusion_optimizer_names,
                "the custom physical optimizer rules should include all the default DataFusion optimizer rules in the same order (enable_join_reorder = {enable_join_reorder})"
            );
        }

        Ok(())
    }
}
