// SPDX-License-Identifier: Apache-2.0

mod aggregate;
mod distinct;
mod empty;
mod expression;
mod filter;
mod input_file;
mod join;
mod metadata_aggregate;
mod misc;
mod project;
mod random;
pub(crate) mod scan;
mod sort;
mod window;

pub(crate) use crate::kernel::aggregate::{
    PartialAggregateBuildMeta, build_aggregate_execution_plan,
};
pub(crate) use crate::kernel::distinct::{
    build_distinct_execution_plan, build_set_op_execution_plan,
};
pub(crate) use crate::kernel::empty::build_empty_execution_plan;
pub use crate::kernel::expression::{
    build_datafusion_expression, build_datafusion_expression_for_schema,
    build_datafusion_filter_expression, build_physical_cast, build_physical_cast_by_name,
    build_physical_expression,
};
pub(crate) use crate::kernel::filter::build_filter_execution_plan;
pub(crate) use crate::kernel::join::build_join_execution_plan;
pub(crate) use crate::kernel::metadata_aggregate::{
    try_build_metadata_aggregate_relation, try_build_metadata_empty_limit,
    try_build_metadata_empty_limit_bounds,
};
pub(crate) use crate::kernel::misc::{
    build_generate_execution_plan, build_local_relation_execution_plan,
    build_monotonic_id_execution_plan, build_range_execution_plan,
    build_repartition_execution_plan, build_sample_execution_plan,
    build_schema_pivot_execution_plan, build_seeded_random_execution_plan,
    build_show_string_execution_plan, build_spark_partition_id_execution_plan,
    build_values_execution_plan,
};
pub(crate) use crate::kernel::project::{build_project_execution_plan, project_to_schema};
pub(crate) use crate::kernel::scan::build_scan_execution_plan;
pub(crate) use crate::kernel::sort::{
    build_limit_execution_plan, build_sort_execution_plan, build_tail_execution_plan,
};
pub(crate) use crate::kernel::window::{
    build_partitioned_topk_execution_plan, build_window_execution_plan,
};
