// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::{ScalarUDF, WindowFrame, WindowFrameBound, WindowFrameUnits};
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr};
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_plan_core::graph::{
    Deferred, ExpressionKind, PlanGraph, WindowFrameBoundary, WindowFrameKind, WindowRelation,
    WindowSpec,
};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_calls;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{
    BoundFunctionImplementation, BoundFunctionLookup, FunctionKernels, WindowFunctionKernelContext,
    parse_leased_udaf_id,
};

/// Builds a `WindowAggExec` chain (with prerequisite `SortExec` per window specification).
pub fn build_window_execution_plan(
    graph: &PlanGraph,
    window_rel: &WindowRelation,
    expected_schema: &arrow_schema::Schema,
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
        let argument_expressions: Vec<_> = combined.drain(part_len + sort_len..).collect();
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

        // Sort input by partition keys + order keys so WindowAggExec receives contiguous partitions.
        let mut required_sort = Vec::with_capacity(part_exprs.len() + sort_exprs.len());
        for p in &part_exprs {
            required_sort.push(PhysicalSortExpr {
                expr: Arc::clone(p),
                options: SortOptions::default(),
            });
        }
        required_sort.extend(sort_exprs.iter().cloned());
        if let Some(lex) = LexOrdering::new(required_sort) {
            current = Arc::new(SortExec::new(lex, current));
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
        if definition.kind != sail_plan_core::graph::FunctionKind::Window {
            return Err(PlanBackendError::Admission(format!(
                "expected window function kind, got {:?}",
                definition.kind
            )));
        }
        let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
        if definition.primitive.version != sail_plan_core::builtin::BUILTIN_PRIMITIVE_VERSION {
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
            let constant = match &arg_node.kind {
                ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                _ => match call.argument_constants.get(arg_idx).and_then(|v| *v) {
                    Some(tv) => Some(typed_value_to_scalar(graph, tv)?),
                    None => None,
                },
            };
            argument_constants.push(constant);
        }
        let has_order_by = !sort_exprs.is_empty();
        let window_frame = build_window_frame(graph, frame.as_ref(), has_order_by)?;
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
            policy_options: crate::registry::FunctionPolicyOptions::from_semantic(
                &graph.context().semantic,
            ),
            bound_function,
        };
        let kernel = kernels.build_window_kernel(
            &primitive_name,
            definition.primitive.version,
            definition,
            &ctx,
        )?;
        let output_name_copy = ctx.output_name.clone();
        match kernel.window_expr {
            Some(window_expr) => {
                let prev_cols = current.schema().fields().len();
                current = Arc::new(WindowAggExec::try_new(
                    vec![window_expr],
                    current,
                    has_order_by,
                )?);
                if let Some(post_expr) = kernel.post_expr {
                    let win_schema = current.schema();
                    let win_col: Arc<dyn PhysicalExpr> =
                        Arc::new(Column::new(win_schema.field(prev_cols).name(), prev_cols));
                    let rewritten = post_expr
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
                    .post_expr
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

fn build_window_frame(
    graph: &PlanGraph,
    frame: Option<&sail_plan_core::graph::WindowFrame>,
    has_order_by: bool,
) -> PlanBackendResult<WindowFrame> {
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
    let start = build_frame_bound(graph, &frame.lower, units)?;
    let end = build_frame_bound(graph, &frame.upper, units)?;
    Ok(WindowFrame::new_bounds(units, start, end))
}

fn build_frame_bound(
    graph: &PlanGraph,
    bound: &WindowFrameBoundary,
    units: WindowFrameUnits,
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
            let val = extract_bound_scalar(graph, *expr_id, units)?;
            Ok(WindowFrameBound::Preceding(val))
        }
        WindowFrameBoundary::Following(expr_id) => {
            let val = extract_bound_scalar(graph, *expr_id, units)?;
            Ok(WindowFrameBound::Following(val))
        }
        WindowFrameBoundary::Value(expr_id) => {
            let scalar = extract_raw_scalar(graph, *expr_id)?;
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
                        WindowFrameUnits::Range => ScalarValue::Int64(Some(-n)),
                    };
                    Ok(WindowFrameBound::Preceding(val))
                }
                ScalarValue::Int64(Some(n)) => {
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(n as u64))
                        }
                        WindowFrameUnits::Range => ScalarValue::Int64(Some(n)),
                    };
                    Ok(WindowFrameBound::Following(val))
                }
                ScalarValue::Int32(Some(n)) if n < 0 => {
                    let abs = n.unsigned_abs() as u64;
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(abs))
                        }
                        WindowFrameUnits::Range => ScalarValue::Int32(Some(-n)),
                    };
                    Ok(WindowFrameBound::Preceding(val))
                }
                ScalarValue::Int32(Some(n)) => {
                    let val = match units {
                        WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                            ScalarValue::UInt64(Some(n as u64))
                        }
                        WindowFrameUnits::Range => ScalarValue::Int32(Some(n)),
                    };
                    Ok(WindowFrameBound::Following(val))
                }
                other => Ok(WindowFrameBound::Following(other)),
            }
        }
    }
}

fn extract_bound_scalar(
    graph: &PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
    units: WindowFrameUnits,
) -> PlanBackendResult<ScalarValue> {
    let raw = extract_raw_scalar(graph, expr_id)?;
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
    expr_id: sail_plan_core::graph::ExpressionId,
) -> PlanBackendResult<ScalarValue> {
    let expr = graph.expression(expr_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid window frame bound expr {}", expr_id.0))
    })?;
    match &expr.kind {
        ExpressionKind::Literal(tv) => typed_value_to_scalar(graph, *tv),
        ExpressionKind::FunctionCall(call)
            if call.arguments.len() == 2 && matches!(call.function, Deferred::Ready(_)) =>
        {
            let Deferred::Ready(function_id) = call.function else {
                unreachable!()
            };
            let def = graph.resources().function(function_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
            })?;
            if def.kind != sail_plan_core::graph::FunctionKind::Scalar {
                return Err(PlanBackendError::Admission(format!(
                    "expected scalar function kind in window frame boundary, got {:?}",
                    def.kind
                )));
            }
            let primitive_name = require_symbol(graph.symbols(), def.primitive.name)?;
            if def.primitive.version != sail_plan_core::builtin::BUILTIN_PRIMITIVE_VERSION {
                return Err(PlanBackendError::MissingKernel {
                    name: primitive_name,
                    version: def.primitive.version,
                });
            }
            let short = primitive_name
                .strip_prefix("spark.scalar.")
                .unwrap_or(primitive_name.as_str());
            let is_interval_metadata_wrapper = matches!(
                short,
                "spark_cast_to_day_time_interval"
                    | "spark_try_cast_to_day_time_interval"
                    | "spark_cast_to_year_month_interval"
                    | "spark_try_cast_to_year_month_interval"
            );
            if is_interval_metadata_wrapper {
                extract_raw_scalar(graph, call.arguments[0].expression)
            } else {
                Err(PlanBackendError::Unsupported(
                    "non-literal window frame boundary".to_string(),
                ))
            }
        }
        _ => Err(PlanBackendError::Unsupported(
            "non-literal window frame boundary".to_string(),
        )),
    }
}

fn normalize_float_window_key(
    expr: Arc<dyn PhysicalExpr>,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let data_type = expr.data_type(schema)?;
    if !NormalizeFloatKeys::has_float(&data_type) {
        return Ok(expr);
    }
    let nullable = expr.nullable(schema)?;
    let return_field = Arc::new(arrow_schema::Field::new(
        "normalize_float_keys",
        data_type,
        nullable,
    ));
    let udf = Arc::new(ScalarUDF::from(NormalizeFloatKeys::new()));
    Ok(Arc::new(ScalarFunctionExpr::new(
        "normalize_float_keys",
        udf,
        vec![expr],
        return_field,
        Arc::new(datafusion::config::ConfigOptions::default()),
    )))
}
