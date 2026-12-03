// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/mod.rs
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/mod.rs

//! Sort functionalities

mod builder;
mod cursor;
mod merge;
mod multi_level_merge;
pub mod sort;
pub mod sort_preserving_merge;
mod stream;
pub mod streaming_merge;
mod support;

// SPDX-SnippetEnd
use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec as DfSortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec as DfSortPreservingMergeExec;
use datafusion_common::Result;
pub(crate) use stream::IncrementalSortIterator;

use crate::sorts::sort::SortExec;
use crate::sorts::sort_preserving_merge::SortPreservingMergeExec;

/// Rewrites a single DataFusion [`DfSortExec`] or [`DfSortPreservingMergeExec`] node
/// into Sail's implementation, returning `Transformed::no(node)` for other plans.
pub fn rewrite_sort_node(node: Arc<dyn ExecutionPlan>) -> Transformed<Arc<dyn ExecutionPlan>> {
    if let Some(df_sort) = node.downcast_ref::<DfSortExec>() {
        return Transformed::yes(Arc::new(SortExec::from_datafusion(Arc::new(
            df_sort.clone(),
        ))));
    }
    if let Some(df_spm) = node.downcast_ref::<DfSortPreservingMergeExec>() {
        return Transformed::yes(Arc::new(
            SortPreservingMergeExec::new(df_spm.expr().clone(), Arc::clone(df_spm.input()))
                .with_fetch(df_spm.fetch()),
        ));
    }
    Transformed::no(node)
}

/// Rewrites every DataFusion [`DfSortExec`] and [`DfSortPreservingMergeExec`] in `plan`
/// (including embedded range-repartition sample plans) into Sail's narrow-dictionary and
/// narrow-run-end safe [`SortExec`] and [`SortPreservingMergeExec`].
pub fn rewrite_sort_exec(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    crate::range_repartition::transform_up_with_samples(plan, &mut |node| {
        Ok(rewrite_sort_node(node))
    })
}
