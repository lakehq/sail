// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::arrow::compute::SortOptions;
use datafusion::config::ConfigOptions;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, InputOrderMode, Partitioning,
};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::{ScalarUDF, WindowFrame, WindowFrameBound, WindowFrameUnits};
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{
    Distribution, LexOrdering, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_plan_core::graph::{
    Deferred, ExpressionId, ExpressionKind, FunctionKind, FunctionPrimitiveKey, PlanGraph,
    WindowFrame as PlanWindowFrame, WindowFrameBoundary, WindowFrameKind, WindowRelation,
    WindowSpec,
};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::random::stage_seeded_random_calls;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{
    BoundFunctionImplementation, BoundFunctionLookup, FunctionKernels, FunctionPolicyOptions,
    WindowFunctionKernelContext, parse_leased_udaf_id,
};

/// Builds a `WindowAggExec` chain (with prerequisite `SortExec` per window specification).
pub fn build_window_execution_plan(
    graph: &PlanGraph,
    window_rel: &WindowRelation,
    expected_schema: &Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let session_timezone = graph.context().semantic.session_timezone.clone();

    let mut current = input;
    for item in &window_rel.items {
        let input_schema = current.schema();
        let orig_cols = input_schema.fields().len();
        let expr_node = graph.expression(item.expression).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid window expr {}", item.expression.0))
        })?;
        let ExpressionKind::Window(win) = &expr_node.kind else {
            return Err(PlanBackendError::Admission(
                "expected Window expression inside WindowRelation".to_string(),
            ));
        };
        let WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } = &win.spec
        else {
            return Err(PlanBackendError::Admission(
                "unresolved named window in physical execution".to_string(),
            ));
        };
        let func_node = graph.expression(win.function).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid window function expr {}", win.function.0))
        })?;
        let ExpressionKind::FunctionCall(call) = &func_node.kind else {
            return Err(PlanBackendError::Admission(
                "expected FunctionCall inside WindowExpression".to_string(),
            ));
        };

        let mut part_exprs = Vec::with_capacity(cluster_by.len() + partition_by.len());
        for &p in cluster_by.iter().chain(partition_by.iter()) {
            part_exprs.push(build_physical_expression(
                graph,
                p,
                &input_schema,
                kernels,
                bound_functions,
            )?);
        }
        let sort_exprs =
            build_physical_sort_exprs(graph, order_by, &input_schema, kernels, bound_functions)?;
        let raw_arg_exprs = call
            .arguments
            .iter()
            .map(|a| {
                build_physical_expression(
                    graph,
                    a.expression,
                    &input_schema,
                    kernels,
                    bound_functions,
                )
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;

        let part_len = part_exprs.len();
        let sort_len = sort_exprs.len();
        let sort_options: Vec<_> = sort_exprs.iter().map(|s| s.options).collect();
        let mut combined = Vec::with_capacity(part_len + sort_len + raw_arg_exprs.len());
        combined.extend(part_exprs);
        combined.extend(sort_exprs.into_iter().map(|s| s.expr));
        combined.extend(raw_arg_exprs);
        let (staged_input, combined) = stage_input_file_metadata(current, combined)?;
        let (staged_input, mut combined) = stage_seeded_random_calls(staged_input, combined)?;
        current = staged_input;
        let staged_schema = current.schema();
        let mut argument_expressions: Vec<_> = combined.drain(part_len + sort_len..).collect();
        let sort_exprs: Vec<PhysicalSortExpr> = combined
            .drain(part_len..)
            .zip(sort_options)
            .map(|(expr, options)| {
                let expr = normalize_float_window_key(expr, &staged_schema)?;
                Ok(PhysicalSortExpr { expr, options })
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;
        let part_exprs: Vec<Arc<dyn PhysicalExpr>> = combined
            .into_iter()
            .map(|expr| normalize_float_window_key(expr, &staged_schema))
            .collect::<PlanBackendResult<Vec<_>>>()?;

        // Ensure rows belonging to the same window partition are co-located before sorting.
        let part_count = current.output_partitioning().partition_count();
        if part_count > 1 {
            if part_exprs.is_empty() {
                current = Arc::new(CoalescePartitionsExec::new(current));
            } else {
                let required_dist = Distribution::KeyPartitioned(part_exprs.clone());
                let satisfied = current
                    .output_partitioning()
                    .satisfaction(&required_dist, current.equivalence_properties(), false)
                    .is_satisfied();
                if !satisfied {
                    current = Arc::new(RepartitionExec::try_new(
                        current,
                        Partitioning::Hash(part_exprs.clone(), part_count),
                    )?);
                }
            }
        }

        // Sort input by partition keys + order keys so WindowAggExec receives contiguous partitions.
        let mut required_sort = Vec::with_capacity(part_exprs.len() + sort_exprs.len());
        for p in &part_exprs {
            required_sort.push(PhysicalSortExpr {
                expr: Arc::clone(p),
                options: SortOptions::default(),
            });
        }
        required_sort.extend(sort_exprs.iter().cloned());
        if let Some(lex) = LexOrdering::new(required_sort)
            && !current
                .equivalence_properties()
                .ordering_satisfy(lex.clone())?
        {
            let preserve = current.output_partitioning().partition_count() > 1;
            current = Arc::new(SortExec::new(lex, current).with_preserve_partitioning(preserve));
        }
        let sorted_schema = current.schema();
        let Deferred::Ready(function_id) = call.function else {
            return Err(PlanBackendError::Admission(
                "unresolved window function".to_string(),
            ));
        };
        let definition = graph.resources().function(function_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
        })?;
        if definition.kind != FunctionKind::Window {
            return Err(PlanBackendError::Admission(format!(
                "expected window function kind, got {:?}",
                definition.kind
            )));
        }
        let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
        if definition.primitive.version != FunctionPrimitiveKey::DEFAULT_VERSION {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name,
                version: definition.primitive.version,
            });
        }
        let Deferred::Ready(return_field) = &expr_node.field else {
            return Err(PlanBackendError::Admission(
                "missing ready field on window expression".to_string(),
            ));
        };
        let return_field = Arc::new(field_to_arrow(
            graph.symbols(),
            graph.data_types(),
            return_field,
        )?);
        let prev_cols = current.schema().fields().len();
        let output_name = expected_schema
            .fields()
            .get(orig_cols)
            .map(|f| f.name().clone())
            .unwrap_or(require_symbol(graph.symbols(), item.alias)?);
        let mut argument_fields = Vec::with_capacity(call.arguments.len());
        let mut argument_constants = Vec::with_capacity(call.arguments.len());
        let mut argument_names = Vec::with_capacity(call.arguments.len());
        for (arg_idx, a) in call.arguments.iter().enumerate() {
            let arg_node = graph.expression(a.expression).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid window arg {}", a.expression.0))
            })?;
            let Deferred::Ready(f) = &arg_node.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on window arg".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), f)?;
            argument_names.push(arrow_field.name().clone());
            argument_fields.push(Arc::new(arrow_field));
            let mut constant = match &arg_node.kind {
                ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                _ => match call.argument_constants.get(arg_idx).and_then(|v| *v) {
                    Some(tv) => Some(typed_value_to_scalar(graph, tv)?),
                    None => None,
                },
            };
            if arg_idx < argument_expressions.len()
                && argument_expressions[arg_idx]
                    .downcast_ref::<Literal>()
                    .is_none()
            {
                let expr_dt = argument_expressions[arg_idx].data_type(&staged_schema).ok();
                if let Some(scalar) = &constant
                    && expr_dt.as_ref() == Some(&scalar.data_type())
                {
                    argument_expressions[arg_idx] = Arc::new(Literal::new(scalar.clone()));
                } else if datafusion_physical_expr::utils::collect_columns(
                    &argument_expressions[arg_idx],
                )
                .is_empty()
                    && let Ok(batch) =
                        datafusion::arrow::record_batch::RecordBatch::try_new_with_options(
                            Arc::new(arrow_schema::Schema::empty()),
                            Vec::new(),
                            &datafusion::arrow::record_batch::RecordBatchOptions::new()
                                .with_row_count(Some(1)),
                        )
                    && let Ok(cv) = argument_expressions[arg_idx].evaluate(&batch)
                    && let Ok(scalar) = match cv {
                        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
                        datafusion_expr::ColumnarValue::Array(arr) => {
                            ScalarValue::try_from_array(&arr, 0)
                        }
                    }
                {
                    argument_expressions[arg_idx] = Arc::new(Literal::new(scalar.clone()));
                    constant = Some(scalar);
                }
            }
            argument_constants.push(constant);
        }
        let has_partition_by = !part_exprs.is_empty();
        let has_order_by = !sort_exprs.is_empty();
        let window_frame = build_window_frame(
            graph,
            frame.as_ref(),
            &sort_exprs,
            &sorted_schema,
            kernels,
            bound_functions,
        )?;
        let bound_function = if let Some(bound_id) = parse_leased_udaf_id(&primitive_name) {
            let implementation = bound_functions.bound_function(bound_id).ok_or_else(|| {
                PlanBackendError::MissingBinding(format!(
                    "missing leased window aggregate UDF {}",
                    bound_id.0
                ))
            })?;
            if !matches!(implementation, BoundFunctionImplementation::Aggregate(_)) {
                return Err(PlanBackendError::MissingBinding(format!(
                    "leased function {} is not an aggregate UDF",
                    bound_id.0
                )));
            }
            Some(implementation.clone())
        } else {
            None
        };
        let ctx = WindowFunctionKernelContext {
            input_schema: Arc::clone(&sorted_schema),
            argument_expressions,
            argument_fields,
            argument_constants,
            argument_names,
            partition_by: part_exprs,
            order_by: sort_exprs,
            window_frame,
            return_field,
            output_name,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            ansi_mode: graph.context().semantic.ansi_mode,
            session_timezone: session_timezone.clone(),
            policy_options: FunctionPolicyOptions::from_semantic(&graph.context().semantic),
            bound_function,
        };
        let kernel = kernels.build_window_kernel(
            &primitive_name,
            definition.primitive.version,
            definition,
            &ctx,
        )?;
        let output_name_copy = ctx.output_name.clone();
        match kernel.window_expression {
            Some(window_expression) => {
                let prev_cols = current.schema().fields().len();
                current = if window_expression.uses_bounded_memory() {
                    let input_order_mode = if has_partition_by {
                        InputOrderMode::Sorted
                    } else {
                        InputOrderMode::Linear
                    };
                    Arc::new(BoundedWindowAggExec::try_new(
                        vec![window_expression],
                        current,
                        input_order_mode,
                        has_partition_by,
                    )?)
                } else {
                    Arc::new(WindowAggExec::try_new(
                        vec![window_expression],
                        current,
                        has_order_by,
                    )?)
                };
                if let Some(post_expression) = kernel.post_expression {
                    let win_schema = current.schema();
                    let win_col: Arc<dyn PhysicalExpr> =
                        Arc::new(Column::new(win_schema.field(prev_cols).name(), prev_cols));
                    let rewritten = post_expression
                        .transform_up(|node| {
                            if let Some(col) = node.downcast_ref::<Column>()
                                && col.index() == 0
                                && col.name() == "__win_result"
                            {
                                return Ok(Transformed::yes(Arc::clone(&win_col)));
                            }
                            Ok(Transformed::no(node))
                        })?
                        .data;
                    let mut proj_exprs = Vec::with_capacity(prev_cols + 1);
                    for i in 0..prev_cols {
                        let f = win_schema.field(i);
                        proj_exprs.push(ProjectionExpr::new(
                            Arc::new(Column::new(f.name(), i)),
                            f.name().clone(),
                        ));
                    }
                    proj_exprs.push(ProjectionExpr::new(rewritten, output_name_copy));
                    current = Arc::new(ProjectionExec::try_new(proj_exprs, current)?);
                }
            }
            None => {
                let cur_schema = current.schema();
                let mut proj_exprs = Vec::with_capacity(cur_schema.fields().len() + 1);
                for (i, f) in cur_schema.fields().iter().enumerate() {
                    proj_exprs.push(ProjectionExpr::new(
                        Arc::new(Column::new(f.name(), i)),
                        f.name().clone(),
                    ));
                }
                let const_expr = kernel
                    .post_expression
                    .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Null)));
                proj_exprs.push(ProjectionExpr::new(const_expr, output_name_copy));
                current = Arc::new(ProjectionExec::try_new(proj_exprs, current)?);
            }
        }
        if prev_cols > orig_cols {
            let cur_schema = current.schema();
            let win_idx = cur_schema.fields().len() - 1;
            let mut trim_exprs = Vec::with_capacity(orig_cols + 1);
            for i in 0..orig_cols {
                let f = cur_schema.field(i);
                trim_exprs.push(ProjectionExpr::new(
                    Arc::new(Column::new(f.name(), i)),
                    f.name().clone(),
                ));
            }
            let wf = cur_schema.field(win_idx);
            trim_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(wf.name(), win_idx)),
                wf.name().clone(),
            ));
            current = Arc::new(ProjectionExec::try_new(trim_exprs, current)?);
        }
    }

    Ok(current)
}

/// Builds a `PartitionedTopKExec` for a per-partition top-K window relation.
pub fn build_partitioned_topk_execution_plan(
    graph: &PlanGraph,
    top_k: &sail_plan_core::graph::PartitionedTopK,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
    use sail_plan_core::graph::WindowTopNKind;

    let input_schema = input.schema();
    let mut sort_exprs = Vec::with_capacity(top_k.partition_by.len() + top_k.order_by.len());
    for &part in &top_k.partition_by {
        let expr = build_physical_expression(graph, part, &input_schema, kernels, bound_functions)?;
        sort_exprs.push(PhysicalSortExpr {
            expr,
            options: SortOptions::default(),
        });
    }
    let order_exprs = build_physical_sort_exprs(
        graph,
        &top_k.order_by,
        &input_schema,
        kernels,
        bound_functions,
    )?;
    sort_exprs.extend(order_exprs);
    let Some(lex) = LexOrdering::new(sort_exprs) else {
        return Err(PlanBackendError::Admission(
            "PartitionedTopK requires at least one partition or order expression".to_string(),
        ));
    };
    let fn_kind = match top_k.function {
        WindowTopNKind::RowNumber => WindowFnKind::RowNumber,
        WindowTopNKind::Rank => WindowFnKind::Rank,
        WindowTopNKind::DenseRank => WindowFnKind::DenseRank,
    };
    let mut exec = PartitionedTopKExec::try_new(
        input,
        lex,
        top_k.partition_by.len(),
        top_k.fetch as usize,
        fn_kind,
    )?;
    if top_k.emit_rank_column.is_some()
        && let Some(rank_field) = expected_schema.fields().last()
    {
        let u64_rank_field = Arc::new(arrow_schema::Field::new(
            rank_field.name(),
            arrow_schema::DataType::UInt64,
            false,
        ));
        exec = exec.with_ranking_field(u64_rank_field)?;
        let exec_plan: Arc<dyn ExecutionPlan> = Arc::new(exec);
        if rank_field.data_type() != &arrow_schema::DataType::UInt64 {
            let schema = exec_plan.schema();
            let last_idx = schema.fields().len() - 1;
            let mut proj_exprs = Vec::with_capacity(schema.fields().len());
            for (i, f) in schema.fields().iter().enumerate() {
                let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(f.name(), i));
                if i == last_idx {
                    let cast: Arc<dyn PhysicalExpr> =
                        Arc::new(datafusion_physical_expr::expressions::CastExpr::new(
                            col,
                            rank_field.data_type().clone(),
                            None,
                        ));
                    proj_exprs.push(ProjectionExpr::new(cast, rank_field.name().clone()));
                } else {
                    proj_exprs.push(ProjectionExpr::new(col, f.name().clone()));
                }
            }
            return Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
                proj_exprs,
                exec_plan,
                expected_schema,
            )?));
        }
        return Ok(exec_plan);
    }
    Ok(Arc::new(exec))
}

fn build_window_frame(
    graph: &PlanGraph,
    frame: Option<&PlanWindowFrame>,
    order_by: &[PhysicalSortExpr],
    schema: &Schema,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<WindowFrame> {
    let has_order_by = !order_by.is_empty();
    let Some(frame) = frame else {
        return Ok(if has_order_by {
            WindowFrame::new_bounds(
                WindowFrameUnits::Range,
                WindowFrameBound::Preceding(ScalarValue::Null),
                WindowFrameBound::CurrentRow,
            )
        } else {
            WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::Following(ScalarValue::UInt64(None)),
            )
        });
    };
    let units = match frame.kind {
        WindowFrameKind::Rows => WindowFrameUnits::Rows,
        WindowFrameKind::Range => WindowFrameUnits::Range,
    };
    let range_order_type = if units == WindowFrameUnits::Range && order_by.len() == 1 {
        order_by[0].expr.data_type(schema).ok()
    } else {
        None
    };
    let start = build_frame_bound(
        graph,
        &frame.lower,
        units,
        range_order_type.as_ref(),
        kernels,
        bound_functions,
    )?;
    let end = build_frame_bound(
        graph,
        &frame.upper,
        units,
        range_order_type.as_ref(),
        kernels,
        bound_functions,
    )?;
    Ok(WindowFrame::new_bounds(units, start, end))
}

fn extract_interval_metadata(
    graph: &PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
) -> Option<sail_common::metadata::SparkIntervalMetadata> {
    if let Some(field) = graph.expression_field(expr_id) {
        for entry in &field.metadata.entries {
            if let Some(k) = graph.symbols().get(entry.key)
                && k == sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY
                && let Some(v) = graph.symbols().get(entry.value)
            {
                return sail_common::metadata::SparkIntervalMetadata::from_json(v).ok();
            }
        }
    }
    if let Some(expr) = graph.expression(expr_id)
        && let ExpressionKind::FunctionCall(call) = &expr.kind
        && call.arguments.len() == 2
        && let Deferred::Ready(function_id) = call.function
        && let Some(def) = graph.resources().function(function_id)
        && let Some(prim) = graph.symbols().get(def.primitive.name)
    {
        let short = prim.strip_prefix("spark.scalar.").unwrap_or(prim);
        if matches!(
            short,
            "spark_cast_to_day_time_interval"
                | "spark_try_cast_to_day_time_interval"
                | "spark_cast_to_year_month_interval"
                | "spark_try_cast_to_year_month_interval"
        ) && let Some(meta_expr) = graph.expression(call.arguments[1].expression)
            && let ExpressionKind::Literal(tv) = &meta_expr.kind
            && let Some(val_id) = tv.value
            && let Some(sail_plan_core::graph::Value::Utf8(sym)) = graph.value(val_id)
            && let Some(v) = graph.symbols().get(*sym)
        {
            return sail_common::metadata::SparkIntervalMetadata::from_json(v).ok();
        }
    }
    None
}

fn date_range_frame_invalid_type() -> PlanBackendError {
    PlanBackendError::InvalidArgument(
        "[DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE] The data type \"DATE\" used in the order \
         specification does not match the data type of the range frame offset: a RANGE frame \
         over a DATE takes an INT or an INTERVAL DAY."
            .to_string(),
    )
}

fn coerce_range_bound_scalar(
    val: ScalarValue,
    interval: Option<sail_common::metadata::SparkIntervalMetadata>,
    order_type: Option<&arrow_schema::DataType>,
) -> PlanBackendResult<ScalarValue> {
    let Some(dt) = order_type else {
        return Ok(val);
    };
    if dt.is_numeric() {
        return Ok(val.cast_to(dt)?);
    }
    if *dt == arrow_schema::DataType::Date32 {
        const MICROS_PER_DAY: i64 = 86_400_000_000;
        return match val {
            ScalarValue::Int32(Some(days)) => Ok(ScalarValue::IntervalMonthDayNano(Some(
                arrow::datatypes::IntervalMonthDayNano::new(0, days, 0),
            ))),
            ScalarValue::Int32(None) => Ok(ScalarValue::Int32(None)),
            ScalarValue::DurationMicrosecond(micros) => {
                let day_field = matches!(
                    interval,
                    Some(sail_common::metadata::SparkIntervalMetadata::DayTime {
                        start_field: sail_common::metadata::DayTimeIntervalField::Day,
                        end_field: sail_common::metadata::DayTimeIntervalField::Day,
                    }) | None
                );
                match (day_field, micros) {
                    (false, _) => Err(date_range_frame_invalid_type()),
                    (true, None) => Ok(ScalarValue::IntervalMonthDayNano(None)),
                    (true, Some(m)) if m % MICROS_PER_DAY == 0 => {
                        let days = i32::try_from(m / MICROS_PER_DAY)
                            .map_err(|_| date_range_frame_invalid_type())?;
                        Ok(ScalarValue::IntervalMonthDayNano(Some(
                            arrow::datatypes::IntervalMonthDayNano::new(0, days, 0),
                        )))
                    }
                    (true, Some(_)) => Err(date_range_frame_invalid_type()),
                }
            }
            value if value.data_type().is_integer() => Err(date_range_frame_invalid_type()),
            other => Ok(other),
        };
    }
    Ok(val)
}

fn build_frame_bound(
    graph: &PlanGraph,
    bound: &WindowFrameBoundary,
    units: WindowFrameUnits,
    range_order_type: Option<&arrow_schema::DataType>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<WindowFrameBound> {
    let unbounded_val = match units {
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => ScalarValue::UInt64(None),
        WindowFrameUnits::Range => ScalarValue::Null,
    };
    match bound {
        WindowFrameBoundary::CurrentRow => Ok(WindowFrameBound::CurrentRow),
        WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBound::Preceding(unbounded_val)),
        WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBound::Following(unbounded_val)),
        WindowFrameBoundary::Preceding(expr_id) => {
            let val = extract_bound_scalar(graph, *expr_id, units, kernels, bound_functions)?;
            let interval = extract_interval_metadata(graph, *expr_id);
            let val = if units == WindowFrameUnits::Range {
                coerce_range_bound_scalar(val, interval, range_order_type)?
            } else {
                val
            };
            Ok(WindowFrameBound::Preceding(val))
        }
        WindowFrameBoundary::Following(expr_id) => {
            let val = extract_bound_scalar(graph, *expr_id, units, kernels, bound_functions)?;
            let interval = extract_interval_metadata(graph, *expr_id);
            let val = if units == WindowFrameUnits::Range {
                coerce_range_bound_scalar(val, interval, range_order_type)?
            } else {
                val
            };
            Ok(WindowFrameBound::Following(val))
        }
        WindowFrameBoundary::Value(expr_id) => {
            let scalar = extract_raw_scalar(graph, *expr_id, kernels, bound_functions)?;
            let interval = extract_interval_metadata(graph, *expr_id);
            match scalar {
                ScalarValue::Int64(Some(n)) if n == i64::MIN => {
                    Ok(WindowFrameBound::Preceding(unbounded_val))
                }
                ScalarValue::Int64(Some(n)) if n == i64::MAX => {
                    Ok(WindowFrameBound::Following(unbounded_val))
                }
                ScalarValue::Int64(Some(0)) | ScalarValue::Int32(Some(0)) => {
                    Ok(WindowFrameBound::CurrentRow)
                }
                ScalarValue::Int64(Some(n)) if n < 0 => {
                    let abs = n.unsigned_abs();
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(abs))
                        }
                        WindowFrameUnits::Range => coerce_range_bound_scalar(
                            ScalarValue::Int64(Some(-n)),
                            interval,
                            range_order_type,
                        )?,
                    };
                    Ok(WindowFrameBound::Preceding(val))
                }
                ScalarValue::Int64(Some(n)) => {
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(n as u64))
                        }
                        WindowFrameUnits::Range => coerce_range_bound_scalar(
                            ScalarValue::Int64(Some(n)),
                            interval,
                            range_order_type,
                        )?,
                    };
                    Ok(WindowFrameBound::Following(val))
                }
                ScalarValue::Int32(Some(n)) if n < 0 => {
                    let abs = n.unsigned_abs() as u64;
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(abs))
                        }
                        WindowFrameUnits::Range => coerce_range_bound_scalar(
                            ScalarValue::Int32(Some(-n)),
                            interval,
                            range_order_type,
                        )?,
                    };
                    Ok(WindowFrameBound::Preceding(val))
                }
                ScalarValue::Int32(Some(n)) => {
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(n as u64))
                        }
                        WindowFrameUnits::Range => coerce_range_bound_scalar(
                            ScalarValue::Int32(Some(n)),
                            interval,
                            range_order_type,
                        )?,
                    };
                    Ok(WindowFrameBound::Following(val))
                }
                other => {
                    let val = if units == WindowFrameUnits::Range {
                        coerce_range_bound_scalar(other, interval, range_order_type)?
                    } else {
                        other
                    };
                    Ok(WindowFrameBound::Following(val))
                }
            }
        }
    }
}

fn extract_bound_scalar(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    units: WindowFrameUnits,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<ScalarValue> {
    let raw = extract_raw_scalar(graph, expr_id, kernels, bound_functions)?;
    if matches!(units, WindowFrameUnits::Rows | WindowFrameUnits::Groups) {
        match raw {
            ScalarValue::Int64(Some(n)) if n >= 0 => Ok(ScalarValue::UInt64(Some(n as u64))),
            ScalarValue::Int32(Some(n)) if n >= 0 => Ok(ScalarValue::UInt64(Some(n as u64))),
            ScalarValue::UInt64(v) => Ok(ScalarValue::UInt64(v)),
            other => Ok(other),
        }
    } else {
        Ok(raw)
    }
}

fn extract_raw_scalar(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<ScalarValue> {
    let expr = graph.expression(expr_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid window frame bound expr {}", expr_id.0))
    })?;
    if let ExpressionKind::Literal(tv) = &expr.kind {
        return typed_value_to_scalar(graph, *tv);
    }
    let empty_schema = Arc::new(Schema::empty());
    let phys = build_physical_expression(graph, expr_id, &empty_schema, kernels, bound_functions)?;
    if !datafusion_physical_expr::utils::collect_columns(&phys).is_empty() {
        return Err(PlanBackendError::Unsupported(
            "non-literal window frame boundary".to_string(),
        ));
    }
    let batch = datafusion::arrow::record_batch::RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    match phys.evaluate(&batch)? {
        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
        datafusion_expr::ColumnarValue::Array(arr) => Ok(ScalarValue::try_from_array(&arr, 0)?),
    }
}

fn normalize_float_window_key(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let data_type = expr.data_type(schema)?;
    if !NormalizeFloatKeys::has_float(&data_type) {
        return Ok(expr);
    }
    let nullable = expr.nullable(schema)?;
    let return_field = Arc::new(Field::new("normalize_float_keys", data_type, nullable));
    let udf = Arc::new(ScalarUDF::from(NormalizeFloatKeys::new()));
    Ok(Arc::new(ScalarFunctionExpr::new(
        "normalize_float_keys",
        udf,
        vec![expr],
        return_field,
        Arc::new(ConfigOptions::default()),
    )))
}
