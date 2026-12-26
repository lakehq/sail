// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::union::UnionExec;
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use sail_plan_core::graph::{
    Aggregate, Deferred, ExpressionId, ExpressionKind, GroupingSetExpr, PlanGraph,
};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_calls;
use crate::kernel::sort::{build_physical_sort_exprs, pin_input_sort};
use crate::registry::{
    AggregateFunctionKernelContext, BoundFunctionImplementation, BoundFunctionLookup,
    FunctionKernels, parse_leased_udaf_id,
};

enum AggOutputSlot {
    Aggregate {
        agg_idx: usize,
        post_expr: Option<Arc<dyn PhysicalExpr>>,
    },
    Constant(Arc<dyn PhysicalExpr>),
    Grouping {
        arg_positions: Vec<usize>,
        is_grouping_id: bool,
        num_groups: usize,
        duplicate_sets: bool,
    },
}

/// Builds an `AggregateExec` (with optional post-projection for naming/post-expr/grouping visibility).
pub fn build_aggregate_execution_plan(
    graph: &PlanGraph,
    agg: &Aggregate,
    expected_schema: &arrow_schema::Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input = if aggregate_requires_input_order(graph, agg) {
        pin_input_sort(input)?
    } else {
        input
    };
    let input_schema = input.schema();
    let (group_expr, group_expr_ids, groups, has_grouping_set_expr) = build_group_by(
        graph,
        &agg.grouping,
        expected_schema,
        agg.with_grouping_expressions,
        &input_schema,
        kernels,
        bound_functions,
    )?;
    let (mut input, group_expr) = {
        let (raw_exprs, names): (Vec<_>, Vec<_>) = group_expr.into_iter().unzip();
        let (new_input, rewritten) = extract_async_exprs(input, raw_exprs)?;
        let (new_input, rewritten) = stage_input_file_metadata(new_input, rewritten)?;
        let (new_input, rewritten) = stage_seeded_random_calls(new_input, rewritten)?;
        (
            new_input,
            rewritten.into_iter().zip(names).collect::<Vec<_>>(),
        )
    };
    let mut input_schema = input.schema();
    let num_groups = group_expr.len();
    let has_grouping_sets = has_grouping_set_expr || groups.len() > 1;
    let duplicate_sets = has_duplicate_grouping_sets(&groups);
    let max_duplicate_multiplicity = max_grouping_set_multiplicity(&groups);
    let duplicate_ordinal_bits = if max_duplicate_multiplicity > 1 {
        (usize::BITS - (max_duplicate_multiplicity - 1).leading_zeros()) as usize
    } else {
        0
    };
    let split_single_sets = has_grouping_sets
        && (num_groups >= 64 || (duplicate_sets && num_groups + duplicate_ordinal_bits >= 64));
    let split_duplicate_layers =
        !split_single_sets && duplicate_sets && (num_groups + duplicate_ordinal_bits > 64);
    let agg_col_base = num_groups + usize::from(has_grouping_sets);
    let null_expr = if has_grouping_sets {
        group_expr
            .iter()
            .map(|(expr, name)| {
                let dt = expr.data_type(&input_schema)?;
                let null_val = ScalarValue::try_from(&dt)?;
                let lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(null_val));
                Ok((lit, name.clone()))
            })
            .collect::<PlanBackendResult<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let group_layers = if split_single_sets {
        groups.into_iter().map(|g| vec![g]).collect()
    } else if split_duplicate_layers {
        partition_duplicate_grouping_sets(&groups)
    } else {
        vec![groups]
    };
    let effective_duplicate_sets = duplicate_sets && !split_duplicate_layers && !split_single_sets;

    let mut aggr_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut filter_exprs = Vec::with_capacity(agg.aggregates.len());
    let mut output_slots = Vec::with_capacity(agg.aggregates.len());

    let session_timezone = graph.context().semantic.session_timezone.clone();

    for (idx, &expr_id) in agg.aggregates.iter().enumerate() {
        let expr_node = graph.expression(expr_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid aggregate expression id {}", expr_id.0))
        })?;
        let ExpressionKind::FunctionCall(call) = &expr_node.kind else {
            return Err(PlanBackendError::Admission(format!(
                "expected aggregate function call at index {idx}"
            )));
        };
        let Deferred::Ready(function_id) = call.function else {
            return Err(PlanBackendError::Admission(
                "unresolved aggregate function".to_string(),
            ));
        };
        let definition = graph.resources().function(function_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid function id {}", function_id.0))
        })?;
        let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
        if primitive_name == "spark.agg.grouping" || primitive_name == "spark.agg.grouping_id" {
            let is_grouping_id = primitive_name == "spark.agg.grouping_id";
            if !has_grouping_sets {
                return Err(PlanBackendError::Admission(
                    "[UNSUPPORTED_GROUPING_EXPRESSION] grouping functions can only be used with grouping sets, cube, or rollup".to_string(),
                ));
            }
            if call.is_distinct
                || call.filter.is_some()
                || !call.order_by.is_empty()
                || call.ignore_nulls.is_some()
            {
                return Err(PlanBackendError::Admission(format!(
                    "invalid {} function clause",
                    if is_grouping_id {
                        "grouping_id"
                    } else {
                        "grouping"
                    }
                )));
            }
            let mut arg_positions = Vec::with_capacity(call.arguments.len());
            for a in &call.arguments {
                let pos = group_expr_ids
                    .iter()
                    .rposition(|&gid| exprs_structurally_equal(graph, gid, a.expression))
                    .ok_or_else(|| {
                        PlanBackendError::Admission(
                            "grouping column is not in grouping columns".to_string(),
                        )
                    })?;
                arg_positions.push(pos);
            }
            if !is_grouping_id && arg_positions.len() != 1 {
                return Err(PlanBackendError::Admission(
                    "grouping requires exactly one argument".to_string(),
                ));
            }
            output_slots.push(AggOutputSlot::Grouping {
                arg_positions,
                is_grouping_id,
                num_groups,
                duplicate_sets: effective_duplicate_sets,
            });
            continue;
        }
        let Deferred::Ready(return_field) = &expr_node.field else {
            return Err(PlanBackendError::Admission(
                "missing ready field on aggregate expression".to_string(),
            ));
        };
        let out_slot = (if agg.with_grouping_expressions {
            num_groups
        } else {
            0
        }) + idx;
        let agg_internal_name = expected_schema
            .fields()
            .get(out_slot)
            .map(|f| f.name().clone())
            .unwrap_or_else(|| format!("__agg_{idx}"));
        let return_field = Arc::new(
            field_to_arrow(graph.symbols(), graph.data_types(), return_field)?
                .with_name(agg_internal_name),
        );
        let argument_expressions = call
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
        let (new_input, argument_expressions) = extract_async_exprs(input, argument_expressions)?;
        let (new_input, argument_expressions) =
            stage_input_file_metadata(new_input, argument_expressions)?;
        let (new_input, argument_expressions) =
            stage_seeded_random_calls(new_input, argument_expressions)?;
        input = new_input;
        input_schema = input.schema();
        let mut argument_fields = Vec::with_capacity(call.arguments.len());
        let mut argument_constants = Vec::with_capacity(call.arguments.len());
        let mut argument_names = Vec::with_capacity(call.arguments.len());
        for a in &call.arguments {
            let arg_node = graph.expression(a.expression).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid arg expr {}", a.expression.0))
            })?;
            let Deferred::Ready(f) = &arg_node.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on aggregate argument".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), f)?;
            argument_names.push(arrow_field.name().clone());
            argument_fields.push(Arc::new(arrow_field));
            let constant = match &arg_node.kind {
                ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                _ => None,
            };
            argument_constants.push(constant);
        }
        let filter = match call.filter {
            Some(f) => {
                let raw_f =
                    build_physical_expression(graph, f, &input_schema, kernels, bound_functions)?;
                let (new_input, rewritten) = extract_async_exprs(input, vec![raw_f])?;
                let (new_input, rewritten) = stage_input_file_metadata(new_input, rewritten)?;
                let (new_input, mut rewritten) = stage_seeded_random_calls(new_input, rewritten)?;
                input = new_input;
                input_schema = input.schema();
                Some(rewritten.remove(0))
            }
            None => None,
        };
        let order_by = build_physical_sort_exprs(
            graph,
            &call.order_by,
            &input_schema,
            kernels,
            bound_functions,
        )?;
        let bound_function = if let Some(bound_id) = parse_leased_udaf_id(&primitive_name) {
            let implementation = bound_functions.bound_function(bound_id).ok_or_else(|| {
                PlanBackendError::MissingBinding(format!(
                    "missing leased aggregate UDF {}",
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
        let ctx = AggregateFunctionKernelContext {
            input_schema: Arc::clone(&input_schema),
            argument_expressions,
            argument_fields,
            argument_constants,
            argument_names,
            return_field,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            filter,
            order_by,
            ansi_mode: graph.context().semantic.ansi_mode,
            session_timezone: session_timezone.clone(),
            policy_options: crate::registry::FunctionPolicyOptions::from_semantic(
                &graph.context().semantic,
            ),
            bound_function,
        };
        let kernel = kernels.build_aggregate_kernel(
            &primitive_name,
            definition.primitive.version,
            definition,
            &ctx,
        )?;
        match kernel.aggregate {
            Some(aggregate) => {
                let agg_idx = aggr_exprs.len();
                aggr_exprs.push(aggregate);
                filter_exprs.push(kernel.filter);
                output_slots.push(AggOutputSlot::Aggregate {
                    agg_idx,
                    post_expr: kernel.post_expr,
                });
            }
            None => {
                output_slots.push(AggOutputSlot::Constant(
                    kernel
                        .post_expr
                        .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Null))),
                ));
            }
        }
    }

    // Ensure global aggregates with only constant-folded outputs still emit one row.
    if aggr_exprs.is_empty() && num_groups == 0 {
        let dummy = AggregateExprBuilder::new(
            datafusion::functions_aggregate::count::count_udaf(),
            vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
        )
        .schema(Arc::clone(&input_schema))
        .alias("__dummy_count")
        .build()?;
        aggr_exprs.push(Arc::new(dummy));
        filter_exprs.push(None);
    }

    let mut layer_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(group_layers.len());
    for layer_groups in group_layers {
        if split_single_sets {
            let mask = &layer_groups[0];
            let mut active_group_exprs = Vec::new();
            let mut active_indices: Vec<Option<usize>> = Vec::with_capacity(num_groups);
            for (g, pair) in group_expr.iter().enumerate() {
                if !mask[g] {
                    active_indices.push(Some(active_group_exprs.len()));
                    active_group_exprs.push(pair.clone());
                } else {
                    active_indices.push(None);
                }
            }
            let active_num_groups = active_group_exprs.len();
            let mut layer_aggr_exprs = aggr_exprs.clone();
            let mut layer_filter_exprs = filter_exprs.clone();
            if layer_aggr_exprs.is_empty() && active_num_groups == 0 {
                let dummy = AggregateExprBuilder::new(
                    datafusion::functions_aggregate::count::count_udaf(),
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
                )
                .schema(Arc::clone(&input_schema))
                .alias("__dummy_count")
                .build()?;
                layer_aggr_exprs.push(Arc::new(dummy));
                layer_filter_exprs.push(None);
            }
            let group_by = PhysicalGroupBy::new_single(active_group_exprs);
            let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                layer_aggr_exprs,
                layer_filter_exprs,
                Arc::clone(&input),
                Arc::clone(&input_schema),
            )?);

            let agg_schema = agg_exec.schema();
            let mut proj_exprs = Vec::with_capacity(expected_schema.fields().len());
            let mut out_i = 0usize;
            if agg.with_grouping_expressions {
                for g in 0..num_groups {
                    let expected_field = expected_schema.field(out_i);
                    let phys: Arc<dyn PhysicalExpr> = match active_indices[g] {
                        Some(active_pos) => {
                            let src_field = agg_schema.field(active_pos);
                            Arc::new(Column::new(src_field.name(), active_pos))
                        }
                        None => Arc::clone(&null_expr[g].0),
                    };
                    proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
                    out_i += 1;
                }
            }
            for slot in &output_slots {
                let expected_field = expected_schema.field(out_i);
                let phys = match slot {
                    AggOutputSlot::Aggregate { agg_idx, post_expr } => {
                        let col_idx = active_num_groups + *agg_idx;
                        let src_field = agg_schema.field(col_idx);
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), col_idx));
                        match post_expr {
                            Some(post) => substitute_slot_column(Arc::clone(post), &col)?,
                            None => col,
                        }
                    }
                    AggOutputSlot::Constant(expr) => Arc::clone(expr),
                    AggOutputSlot::Grouping {
                        arg_positions,
                        is_grouping_id,
                        ..
                    } => {
                        let val: u64 = if !is_grouping_id {
                            u64::from(mask[arg_positions[0]])
                        } else if arg_positions.is_empty() {
                            mask.iter()
                                .fold(0u64, |acc, &b| (acc.wrapping_shl(1)) | u64::from(b))
                        } else {
                            arg_positions.iter().fold(0u64, |acc, &pos| {
                                (acc.wrapping_shl(1)) | u64::from(mask[pos])
                            })
                        };
                        Arc::new(CastExpr::new(
                            Arc::new(Literal::new(ScalarValue::UInt64(Some(val)))),
                            expected_field.data_type().clone(),
                            None,
                        ))
                    }
                };
                proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
                out_i += 1;
            }
            let proj = ProjectionExec::try_new_with_schema_metadata(
                proj_exprs,
                agg_exec,
                expected_schema,
            )?;
            layer_plans.push(Arc::new(proj));
            continue;
        }
        let group_by = PhysicalGroupBy::new(
            group_expr.clone(),
            null_expr.clone(),
            layer_groups,
            has_grouping_sets,
        );
        let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            aggr_exprs.clone(),
            filter_exprs.clone(),
            Arc::clone(&input),
            Arc::clone(&input_schema),
        )?);

        // Project to exact expected schema (handling `!with_grouping_expressions`, naming, and post-expr).
        let agg_schema = agg_exec.schema();
        let mut proj_exprs = Vec::with_capacity(expected_schema.fields().len());
        let mut out_i = 0usize;
        if agg.with_grouping_expressions {
            for g in 0..num_groups {
                let expected_field = expected_schema.field(out_i);
                let src_field = agg_schema.field(g);
                let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), g));
                proj_exprs.push(ProjectionExpr::new(col, expected_field.name().clone()));
                out_i += 1;
            }
        }
        for slot in &output_slots {
            let expected_field = expected_schema.field(out_i);
            let phys = match slot {
                AggOutputSlot::Aggregate { agg_idx, post_expr } => {
                    let agg_col_idx = agg_col_base + *agg_idx;
                    let src_field = agg_schema.field(agg_col_idx);
                    let col: Arc<dyn PhysicalExpr> =
                        Arc::new(Column::new(src_field.name(), agg_col_idx));
                    match post_expr {
                        Some(post) => substitute_slot_column(Arc::clone(post), &col)?,
                        None => col,
                    }
                }
                AggOutputSlot::Constant(expr) => Arc::clone(expr),
                AggOutputSlot::Grouping {
                    arg_positions,
                    is_grouping_id,
                    num_groups,
                    duplicate_sets,
                } => build_grouping_bitmask_expr(
                    &agg_schema,
                    *num_groups,
                    arg_positions,
                    *is_grouping_id,
                    *duplicate_sets,
                    expected_field.data_type(),
                )?,
            };
            proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
            out_i += 1;
        }
        let proj =
            ProjectionExec::try_new_with_schema_metadata(proj_exprs, agg_exec, expected_schema)?;
        layer_plans.push(Arc::new(proj));
    }
    if layer_plans.len() == 1 {
        Ok(layer_plans.remove(0))
    } else {
        Ok(UnionExec::try_new(layer_plans)?)
    }
}

fn substitute_slot_column(
    expr: Arc<dyn PhysicalExpr>,
    replacement: &Arc<dyn PhysicalExpr>,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if let Some(col) = node.downcast_ref::<Column>()
            && col.index() == 0
            && col.name() == "__agg_result"
        {
            return Ok(Transformed::yes(Arc::clone(replacement)));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}

type GroupBySpecs = (
    Vec<(Arc<dyn PhysicalExpr>, String)>,
    Vec<ExpressionId>,
    Vec<Vec<bool>>,
    bool,
);

fn has_duplicate_grouping_sets(groups: &[Vec<bool>]) -> bool {
    for i in 0..groups.len() {
        for j in (i + 1)..groups.len() {
            if groups[i] == groups[j] {
                return true;
            }
        }
    }
    false
}

fn max_grouping_set_multiplicity(groups: &[Vec<bool>]) -> usize {
    let mut max_count = 0usize;
    for g in groups {
        let count = groups.iter().filter(|other| *other == g).count();
        if count > max_count {
            max_count = count;
        }
    }
    max_count
}

fn partition_duplicate_grouping_sets(groups: &[Vec<bool>]) -> Vec<Vec<Vec<bool>>> {
    let mut layers: Vec<Vec<Vec<bool>>> = Vec::new();
    for g in groups {
        if let Some(layer) = layers
            .iter_mut()
            .find(|layer| !layer.iter().any(|existing| existing == g))
        {
            layer.push(g.clone());
        } else {
            layers.push(vec![g.clone()]);
        }
    }
    layers
}

fn build_grouping_bitmask_expr(
    agg_schema: &arrow_schema::Schema,
    num_groups: usize,
    arg_positions: &[usize],
    is_grouping_id: bool,
    duplicate_sets: bool,
    target_type: &arrow_schema::DataType,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let grouping_id_field = agg_schema.field(num_groups);
    let raw_col: Arc<dyn PhysicalExpr> =
        Arc::new(Column::new(grouping_id_field.name(), num_groups));
    let grouping_u64: Arc<dyn PhysicalExpr> =
        Arc::new(CastExpr::new(raw_col, arrow_schema::DataType::UInt64, None));
    let expr_u64: Arc<dyn PhysicalExpr> = if !is_grouping_id {
        let pos = arg_positions[0];
        let bitmap_index = num_groups - 1 - pos;
        let masked: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            grouping_u64,
            Operator::BitwiseAnd,
            Arc::new(Literal::new(ScalarValue::UInt64(Some(
                1u64 << bitmap_index,
            )))),
        ));
        if bitmap_index == 0 {
            masked
        } else {
            Arc::new(BinaryExpr::new(
                masked,
                Operator::BitwiseShiftRight,
                Arc::new(Literal::new(ScalarValue::UInt64(Some(bitmap_index as u64)))),
            ))
        }
    } else if arg_positions.is_empty() {
        if duplicate_sets {
            let mask = if num_groups == 0 {
                0u64
            } else if num_groups >= 64 {
                u64::MAX
            } else {
                u64::MAX >> (64 - num_groups)
            };
            Arc::new(BinaryExpr::new(
                grouping_u64,
                Operator::BitwiseAnd,
                Arc::new(Literal::new(ScalarValue::UInt64(Some(mask)))),
            ))
        } else {
            grouping_u64
        }
    } else {
        let m = arg_positions.len();
        let mut acc: Option<Arc<dyn PhysicalExpr>> = None;
        for (k, &pos) in arg_positions.iter().enumerate() {
            let src_bit = num_groups - 1 - pos;
            let dst_bit = m - 1 - k;
            let masked: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::clone(&grouping_u64),
                Operator::BitwiseAnd,
                Arc::new(Literal::new(ScalarValue::UInt64(Some(1u64 << src_bit)))),
            ));
            let bit: Arc<dyn PhysicalExpr> = if src_bit > dst_bit {
                Arc::new(BinaryExpr::new(
                    masked,
                    Operator::BitwiseShiftRight,
                    Arc::new(Literal::new(ScalarValue::UInt64(Some(
                        (src_bit - dst_bit) as u64,
                    )))),
                ))
            } else if dst_bit > src_bit {
                Arc::new(BinaryExpr::new(
                    masked,
                    Operator::BitwiseShiftLeft,
                    Arc::new(Literal::new(ScalarValue::UInt64(Some(
                        (dst_bit - src_bit) as u64,
                    )))),
                ))
            } else {
                masked
            };
            acc = Some(match acc {
                Some(prev) => Arc::new(BinaryExpr::new(prev, Operator::BitwiseOr, bit)),
                None => bit,
            });
        }
        acc.unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::UInt64(Some(0)))))
    };
    Ok(Arc::new(CastExpr::new(expr_u64, target_type.clone(), None)))
}

fn build_group_by(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    expected_schema: &arrow_schema::Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<GroupBySpecs> {
    let mut flat_ids: Vec<ExpressionId> = Vec::new();
    let mut current_masks: Vec<Vec<bool>> = vec![Vec::new()];
    let mut has_grouping_set_expr = false;

    for &expr_id in grouping {
        let expr_node = graph.expression(expr_id).ok_or_else(|| {
            PlanBackendError::Admission(format!("invalid grouping expr {}", expr_id.0))
        })?;
        match &expr_node.kind {
            ExpressionKind::GroupingSet(gs) => {
                has_grouping_set_expr = true;
                let (sub_ids, sub_masks) = expand_grouping_set_masks(graph, gs);
                let mut next_masks = Vec::with_capacity(current_masks.len() * sub_masks.len());
                for base in &current_masks {
                    for sub in &sub_masks {
                        let mut combined = Vec::with_capacity(base.len() + sub.len());
                        combined.extend_from_slice(base);
                        combined.extend_from_slice(sub);
                        next_masks.push(combined);
                    }
                }
                flat_ids.extend(sub_ids);
                current_masks = next_masks;
            }
            _ => {
                flat_ids.push(expr_id);
                for mask in &mut current_masks {
                    mask.push(false);
                }
            }
        }
    }

    let group_exprs = build_named_group_list(
        graph,
        &flat_ids,
        expected_schema,
        with_grouping_expressions,
        input_schema,
        kernels,
        bound_functions,
    )?;
    if current_masks.is_empty() {
        current_masks.push(vec![false; flat_ids.len()]);
    }
    Ok((group_exprs, flat_ids, current_masks, has_grouping_set_expr))
}

fn expand_grouping_set_masks(
    graph: &PlanGraph,
    gs: &GroupingSetExpr,
) -> (Vec<ExpressionId>, Vec<Vec<bool>>) {
    match gs {
        GroupingSetExpr::Rollup(items) => {
            let n = items.len();
            let mut masks = Vec::with_capacity(n + 1);
            for k in (0..=n).rev() {
                let mut mask = vec![true; n];
                for m in mask.iter_mut().take(k) {
                    *m = false;
                }
                masks.push(mask);
            }
            (items.clone(), masks)
        }
        GroupingSetExpr::Cube(items) => {
            let n = items.len();
            let total = 1usize << n;
            let mut masks = Vec::with_capacity(total);
            for bits in 0..total {
                let mut mask = Vec::with_capacity(n);
                for bit in 0..n {
                    mask.push(((bits >> bit) & 1) == 1);
                }
                masks.push(mask);
            }
            (items.clone(), masks)
        }
        GroupingSetExpr::GroupingSets(sets) => {
            let mut unique_ids: Vec<ExpressionId> = Vec::new();
            for set in sets {
                for &id in set {
                    if !unique_ids
                        .iter()
                        .any(|&u| exprs_structurally_equal(graph, u, id))
                    {
                        unique_ids.push(id);
                    }
                }
            }
            let mut masks = Vec::with_capacity(sets.len());
            for set in sets {
                let mut mask = vec![true; unique_ids.len()];
                for &id in set {
                    if let Some(pos) = unique_ids
                        .iter()
                        .position(|&u| exprs_structurally_equal(graph, u, id))
                    {
                        mask[pos] = false;
                    }
                }
                masks.push(mask);
            }
            (unique_ids, masks)
        }
    }
}

fn exprs_structurally_equal(graph: &PlanGraph, left: ExpressionId, right: ExpressionId) -> bool {
    if left == right {
        return true;
    }
    let mut stack = vec![(left, right)];
    let mut steps = 0usize;
    while let Some((a_id, b_id)) = stack.pop() {
        if a_id == b_id {
            continue;
        }
        if steps >= 128 {
            return false;
        }
        steps += 1;
        let (Some(a), Some(b)) = (graph.expression(a_id), graph.expression(b_id)) else {
            return false;
        };
        match (&a.kind, &b.kind) {
            (ExpressionKind::Column(ca), ExpressionKind::Column(cb)) => {
                if ca != cb {
                    return false;
                }
            }
            (ExpressionKind::Literal(la), ExpressionKind::Literal(lb)) => {
                if la.data_type != lb.data_type {
                    return false;
                }
                match (la.value, lb.value) {
                    (None, None) => {}
                    (Some(va), Some(vb)) => {
                        if graph.value(va) != graph.value(vb) {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            (
                ExpressionKind::Unary {
                    operator: oa,
                    expression: ea,
                },
                ExpressionKind::Unary {
                    operator: ob,
                    expression: eb,
                },
            ) => {
                if oa != ob {
                    return false;
                }
                stack.push((*ea, *eb));
            }
            (
                ExpressionKind::Binary {
                    operator: oa,
                    left: la,
                    right: ra,
                },
                ExpressionKind::Binary {
                    operator: ob,
                    left: lb,
                    right: rb,
                },
            ) => {
                if oa != ob {
                    return false;
                }
                stack.push((*ra, *rb));
                stack.push((*la, *lb));
            }
            (ExpressionKind::Cast(ca), ExpressionKind::Cast(cb)) => {
                if ca.target_type != cb.target_type || ca.is_try != cb.is_try {
                    return false;
                }
                stack.push((ca.expression, cb.expression));
            }
            (ExpressionKind::GetStructField(ga), ExpressionKind::GetStructField(gb)) => {
                if ga.field_name != gb.field_name {
                    return false;
                }
                stack.push((ga.expression, gb.expression));
            }
            (ExpressionKind::FunctionCall(fa), ExpressionKind::FunctionCall(fb)) => {
                if fa.function != fb.function
                    || fa.is_distinct != fb.is_distinct
                    || fa.arguments.len() != fb.arguments.len()
                {
                    return false;
                }
                for (aa, ab) in fa.arguments.iter().zip(fb.arguments.iter()) {
                    stack.push((aa.expression, ab.expression));
                }
            }
            _ => return false,
        }
    }
    true
}

fn build_named_group_list(
    graph: &PlanGraph,
    ids: &[sail_plan_core::graph::ExpressionId],
    expected_schema: &arrow_schema::Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Vec<(Arc<dyn PhysicalExpr>, String)>> {
    ids.iter()
        .enumerate()
        .map(|(i, &id)| {
            let phys =
                build_physical_expression(graph, id, input_schema, kernels, bound_functions)?;
            let name = if with_grouping_expressions {
                expected_schema
                    .fields()
                    .get(i)
                    .map(|f| f.name().clone())
                    .unwrap_or_else(|| format!("__group_{i}"))
            } else {
                format!("__group_{i}")
            };
            Ok((phys, name))
        })
        .collect()
}

/// Returns whether any aggregate function in `agg` depends on the input row order
/// (such as `first`, `last`, `collect_list`, `array_agg`, `string_agg`, or `jev_*`).
fn aggregate_requires_input_order(graph: &PlanGraph, agg: &Aggregate) -> bool {
    for &expr_id in &agg.aggregates {
        let Some(expr_node) = graph.expression(expr_id) else {
            return true;
        };
        let ExpressionKind::FunctionCall(call) = &expr_node.kind else {
            return true;
        };
        let Deferred::Ready(function_id) = call.function else {
            return true;
        };
        let Some(def) = graph.resources().function(function_id) else {
            return true;
        };
        let Some(name) = graph.symbols().get(def.primitive.name) else {
            return true;
        };
        let short = name.strip_prefix("spark.agg.").unwrap_or(name);
        let order_irrelevant = matches!(
            short,
            "count"
                | "count_if"
                | "sum"
                | "try_sum"
                | "avg"
                | "mean"
                | "try_avg"
                | "min"
                | "max"
                | "bit_and"
                | "bit_or"
                | "bit_xor"
                | "bool_and"
                | "bool_or"
                | "every"
                | "some"
                | "any"
                | "approx_count_distinct"
                | "approx_percentile"
                | "percentile_approx"
                | "percentile"
                | "median"
                | "var_pop"
                | "var_samp"
                | "variance"
                | "stddev"
                | "stddev_pop"
                | "stddev_samp"
                | "std"
                | "covar_pop"
                | "covar_samp"
                | "corr"
                | "kurtosis"
                | "skewness"
                | "product"
                | "histogram_numeric"
                | "hll_sketch_agg"
                | "theta_sketch_agg"
                | "bitmap_construct_agg"
                | "bitmap_or_agg"
                | "grouping"
                | "grouping_id"
                | "collect_set"
        );
        if !order_irrelevant {
            return true;
        }
    }
    false
}
