// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_expr::Partitioning;
use datafusion_physical_expr::expressions::Column;
use sail_logical_plan::show_string::{ShowStringFormat, ShowStringStyle};
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_plan_core::graph::{
    MonotonicId, PlanGraph, Repartition, RepartitionKind, SchemaPivot, SparkPartitionId,
};

use crate::arrow::require_symbol;
use crate::error::PlanBackendResult;
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_calls;
use crate::kernel::sort::pin_input_sort;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds an `ExplicitRepartitionExec` that physical optimizers lower to `CoalesceExec`,
/// `CoalescePartitionsExec`, or `RepartitionExec` while preserving `input_file_name()` pushdown.
pub(crate) fn build_repartition_execution_plan(
    graph: &PlanGraph,
    rep: &Repartition,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
    default_partitions: usize,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    match &rep.kind {
        RepartitionKind::Coalesce => {
            let num_partitions = rep.num_partitions.unwrap_or(1).max(1) as usize;
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::UnknownPartitioning(num_partitions),
            )))
        }
        RepartitionKind::RoundRobin => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::RoundRobinBatch(num_partitions),
            )))
        }
        RepartitionKind::Hash(exprs) => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            let input_schema = input.schema();
            let orig_len = input_schema.fields().len();
            let phys_exprs = exprs
                .iter()
                .map(|&id| {
                    build_physical_expression(graph, id, &input_schema, kernels, bound_functions)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let (input, phys_exprs) = stage_input_file_metadata(input, phys_exprs)?;
            let (input, phys_exprs) = stage_seeded_random_calls(input, phys_exprs)?;
            let needs_trim = input.schema().fields().len() > orig_len;
            let mut exec: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::Hash(phys_exprs, num_partitions),
            ));
            if needs_trim {
                let proj_exprs: Vec<_> = (0..orig_len)
                    .map(|i| {
                        let name = input_schema.field(i).name().clone();
                        ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
                    })
                    .collect();
                exec = Arc::new(ProjectionExec::try_new(proj_exprs, exec)?);
            }
            Ok(exec)
        }
    }
}

/// Builds a `MonotonicIdExec`.
pub(crate) fn build_monotonic_id_execution_plan(
    graph: &PlanGraph,
    node: &MonotonicId,
    expected_schema: Arc<Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input = pin_input_sort(input)?;
    let col_idx = input.schema().fields().len();
    let col_name = expected_schema
        .fields()
        .get(col_idx)
        .map(|f| f.name().clone())
        .unwrap_or(require_symbol(graph.symbols(), node.column_name)?);
    Ok(Arc::new(MonotonicIdExec::try_new(
        input,
        col_name,
        expected_schema,
    )?))
}

/// Builds a `SparkPartitionIdExec`.
pub(crate) fn build_spark_partition_id_execution_plan(
    graph: &PlanGraph,
    node: &SparkPartitionId,
    expected_schema: Arc<Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let col_idx = input.schema().fields().len();
    let col_name = expected_schema
        .fields()
        .get(col_idx)
        .map(|f| f.name().clone())
        .unwrap_or(require_symbol(graph.symbols(), node.column_name)?);
    Ok(Arc::new(SparkPartitionIdExec::try_new(
        input,
        col_name,
        expected_schema,
    )?))
}

/// Builds a `SchemaPivotExec`.
pub(crate) fn build_schema_pivot_execution_plan(
    graph: &PlanGraph,
    node: &SchemaPivot,
    expected_schema: Arc<Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let names = node
        .names
        .iter()
        .map(|&s| require_symbol(graph.symbols(), s))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(Arc::new(SchemaPivotExec::new(
        input,
        names,
        expected_schema,
    )))
}

/// Builds a `ShowStringExec` for `CommandKind::Display(DisplayCommand::ShowString(_))` or
/// `CommandKind::Display(DisplayCommand::HtmlString(_))`.
pub(crate) fn build_show_string_execution_plan(
    input: Arc<dyn ExecutionPlan>,
    num_rows: u32,
    truncate: u32,
    vertical: bool,
    html: bool,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let names: Vec<String> = input
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let style = if html {
        ShowStringStyle::Html
    } else if vertical {
        ShowStringStyle::Vertical
    } else {
        ShowStringStyle::Default
    };
    let format = ShowStringFormat::new(style, truncate as usize);
    let col_name = if html { "html_string" } else { "show_string" };
    let schema = Arc::new(Schema::new(vec![Field::new(
        col_name,
        DataType::Utf8,
        false,
    )]));
    let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(input));
    Ok(Arc::new(ShowStringExec::new(
        coalesced,
        names,
        num_rows as usize,
        format,
        schema,
    )))
}
