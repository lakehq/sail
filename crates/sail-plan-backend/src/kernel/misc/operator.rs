// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, Schema};
use datafusion::config::ConfigOptions;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_expr::ScalarUDF;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{
    LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::spark_order_key::SparkOrderKey;
use sail_logical_plan::show_string::{ShowStringFormat, ShowStringStyle};
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::key_distribution::KeyDistributionExec;
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range_repartition::{RangeRepartitionExec, RangeSample};
use sail_physical_plan::range_sample::RangePartitionSampleExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_plan_core::graph::{
    MonotonicId, PlanGraph, Repartition, RepartitionKind, SchemaPivot, SparkPartitionId,
};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::random::stage_seeded_random_calls;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds an `ExplicitRepartitionExec` (or `RangeRepartitionExec` for `RepartitionKind::Range`)
/// while preserving `input_file_name()` pushdown.
pub(crate) fn build_repartition_execution_plan(
    graph: &PlanGraph,
    rep: &Repartition,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
    config: &ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let default_partitions = config.execution.target_partitions.max(1);
    let shuffle_partitions = (graph.context().planning.shuffle_partitions as usize).max(1);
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
                .unwrap_or(default_partitions);
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::RoundRobinBatch(num_partitions),
            )))
        }
        RepartitionKind::Hash(exprs) => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or(shuffle_partitions);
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
        RepartitionKind::Range { order } => {
            const RANGE_SAMPLE_SIZE_LIMIT: f64 = 1e6;

            let num_partitions = rep
                .num_partitions
                .map(|n| n as usize)
                .unwrap_or(shuffle_partitions);
            if num_partitions == 0 {
                return Err(PlanBackendError::InvalidArgument(
                    "number of explicit partitions cannot be zero".to_string(),
                ));
            }
            let input_schema = input.schema();
            let orig_len = input_schema.fields().len();
            let raw_exprs = order
                .iter()
                .map(|o| {
                    build_physical_expression(
                        graph,
                        o.expression,
                        &input_schema,
                        kernels,
                        bound_functions,
                    )
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let (input, raw_exprs) = stage_input_file_metadata(input, raw_exprs)?;
            let (input, raw_exprs) = stage_seeded_random_calls(input, raw_exprs)?;
            let staged_schema = input.schema();
            let needs_trim = staged_schema.fields().len() > orig_len;

            let mut sort_exprs = Vec::with_capacity(order.len());
            for (o, mut expr) in order.iter().zip(raw_exprs) {
                let field = expr.return_field(&staged_schema)?;
                let data_type = field.data_type();
                let plan_arrow_field = graph.expression_field(o.expression).and_then(|f| {
                    crate::arrow::field_to_arrow(graph.symbols(), graph.data_types(), f).ok()
                });
                let plan_orderable = plan_arrow_field
                    .as_ref()
                    .map(is_orderable_field)
                    .unwrap_or(true);
                if !plan_orderable || !is_orderable_field(field.as_ref()) {
                    let type_str = plan_arrow_field
                        .as_ref()
                        .map(format_arrow_field_type)
                        .unwrap_or_else(|| format_arrow_field_type(field.as_ref()));
                    return Err(PlanBackendError::DataFusion(
                        datafusion_common::DataFusionError::Plan(format!(
                            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] The `sortorder` does not support ordering on type \"{type_str}\"."
                        )),
                    ));
                }
                let sort_options = arrow::compute::SortOptions {
                    descending: !o.ascending,
                    nulls_first: o.nulls_first,
                };
                if NormalizeFloatKeys::has_float(data_type) {
                    let norm_udf = Arc::new(ScalarUDF::from(NormalizeFloatKeys::nan_and_zero()));
                    expr = Arc::new(ScalarFunctionExpr::new(
                        "normalize_float_keys",
                        norm_udf,
                        vec![expr],
                        Arc::clone(&field),
                        Arc::new(config.clone()),
                    ));
                }
                let sort_expr = if SparkOrderKey::is_needed(data_type) {
                    let key_udf =
                        Arc::new(ScalarUDF::from(SparkOrderKey::new(sort_options.descending)));
                    let key_name = key_udf.name().to_string();
                    let key_field = Arc::new(Field::new(
                        key_name.clone(),
                        DataType::Binary,
                        field.is_nullable(),
                    ));
                    let key_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
                        &key_name,
                        key_udf,
                        vec![expr],
                        key_field,
                        Arc::new(config.clone()),
                    ));
                    PhysicalSortExpr::new(
                        key_expr,
                        arrow::compute::SortOptions {
                            descending: false,
                            nulls_first: sort_options.nulls_first,
                        },
                    )
                } else {
                    PhysicalSortExpr::new(expr, sort_options)
                };
                sort_exprs.push(sort_expr);
            }
            let Some(ordering) = LexOrdering::new(sort_exprs) else {
                return Err(PlanBackendError::InvalidArgument(
                    "range repartitioning requires at least one sort key".to_string(),
                ));
            };

            let mut exec: Arc<dyn ExecutionPlan> = if num_partitions == 1 {
                if input.output_partitioning().partition_count() <= 1 {
                    input
                } else {
                    Arc::new(CoalescePartitionsExec::new(input))
                }
            } else {
                let sample_size_per_partition = graph
                    .context()
                    .planning
                    .range_exchange_sample_size_per_partition;
                if sample_size_per_partition <= 0 {
                    return Err(PlanBackendError::InvalidArgument(format!(
                        "requirement failed: Sample points per partition must be greater than 0 but found {sample_size_per_partition}"
                    )));
                }
                if input.boundedness().is_unbounded() {
                    return Err(PlanBackendError::Unsupported(
                        "range repartitioning of unbounded input".to_string(),
                    ));
                }
                let keys: Vec<ProjectionExpr> = ordering
                    .iter()
                    .enumerate()
                    .map(|(i, sort)| {
                        ProjectionExpr::new(Arc::clone(&sort.expr), format!("key_{i}"))
                    })
                    .collect();
                let sample_raw: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
                    keys,
                    reset_plan_states(Arc::clone(&input))?,
                )?);
                let sample_plan =
                    crate::finalize::finalize_provider_execution_plan(sample_raw, config)?;
                let sample_size = (f64::from(sample_size_per_partition) * num_partitions as f64)
                    .min(RANGE_SAMPLE_SIZE_LIMIT);
                let input_partitions = sample_plan.output_partitioning().partition_count().max(1);
                let partition_sample_size =
                    (3.0 * sample_size / input_partitions as f64).ceil() as usize;
                let sample_exec = Arc::new(RangePartitionSampleExec::try_new(
                    sample_plan,
                    partition_sample_size.max(1),
                )?);
                let sample = RangeSample::try_new(
                    sample_exec,
                    sample_size,
                    ordering.iter().map(|x| x.options).collect(),
                    num_partitions,
                )?;
                Arc::new(RangeRepartitionExec::try_new(
                    input,
                    Arc::new(sample),
                    ordering,
                )?)
            };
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
        RepartitionKind::OptimizerRoundRobin => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            Ok(Arc::new(RepartitionExec::try_new(
                input,
                Partitioning::RoundRobinBatch(num_partitions),
            )?))
        }
        RepartitionKind::OptimizerHash {
            keys,
            preserve_order,
        } => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            let input_schema = input.schema();
            let phys_exprs = keys
                .iter()
                .map(|&id| {
                    build_physical_expression(graph, id, &input_schema, kernels, bound_functions)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let mut exec =
                RepartitionExec::try_new(input, Partitioning::Hash(phys_exprs, num_partitions))?;
            if *preserve_order {
                exec = exec.with_preserve_order();
            }
            Ok(Arc::new(exec))
        }
        RepartitionKind::LoweredCoalesce => {
            let num_partitions = rep.num_partitions.unwrap_or(1).max(1) as usize;
            Ok(Arc::new(CoalesceExec::new(input, num_partitions)))
        }
        RepartitionKind::Single { fetch } => {
            if fetch.is_none() && input.output_partitioning().partition_count() <= 1 {
                Ok(input)
            } else {
                Ok(Arc::new(
                    CoalescePartitionsExec::new(input).with_fetch(fetch.map(|n| n as usize)),
                ))
            }
        }
        RepartitionKind::SortPreservingMerge { order, fetch } => {
            let input_schema = input.schema();
            let sort_exprs =
                build_physical_sort_exprs(graph, order, &input_schema, kernels, bound_functions)?;
            if let Some(lex) = LexOrdering::new(sort_exprs) {
                Ok(Arc::new(
                    SortPreservingMergeExec::new(lex, input).with_fetch(fetch.map(|n| n as usize)),
                ))
            } else {
                Ok(Arc::new(
                    CoalescePartitionsExec::new(input).with_fetch(fetch.map(|n| n as usize)),
                ))
            }
        }
        RepartitionKind::KeyDistribution(keys) => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            let input_schema = input.schema();
            let phys_exprs = keys
                .iter()
                .map(|&id| {
                    build_physical_expression(graph, id, &input_schema, kernels, bound_functions)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            Ok(Arc::new(KeyDistributionExec::new(
                input,
                phys_exprs,
                num_partitions,
            )))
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

fn format_arrow_field_type(field: &Field) -> String {
    if sail_common_datafusion::variant::is_variant_storage_field(field) {
        return "variant".to_string();
    }
    match field.data_type() {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => {
            format!("array<{}>", format_arrow_field_type(item.as_ref()))
        }
        DataType::Struct(fields) => {
            let inner: Vec<String> = fields
                .iter()
                .map(|f| format!("{}:{}", f.name(), format_arrow_field_type(f.as_ref())))
                .collect();
            format!("struct<{}>", inner.join(","))
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fields) = entries.data_type()
                && fields.len() == 2
            {
                format!(
                    "map<{},{}>",
                    format_arrow_field_type(fields[0].as_ref()),
                    format_arrow_field_type(fields[1].as_ref())
                )
            } else {
                format!("{}", field.data_type())
            }
        }
        other => format!("{other}"),
    }
}

fn is_orderable_field(field: &Field) -> bool {
    !sail_common_datafusion::variant::is_variant_storage_field(field)
        && is_orderable_data_type(field.data_type())
}

fn is_orderable_data_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Map(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => false,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => is_orderable_field(field),
        DataType::Struct(fields) => fields.iter().all(|field| is_orderable_field(field)),
        DataType::Dictionary(_, value) => is_orderable_data_type(value),
        _ => true,
    }
}
