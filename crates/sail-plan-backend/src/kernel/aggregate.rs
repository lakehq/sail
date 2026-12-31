// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateMode, LimitOptions, PhysicalGroupBy,
};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::Operator;
use datafusion_physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use sail_plan_core::graph::{
    Aggregate, AggregateMode as PlanAggregateMode, AggregateOutputSlot, Deferred, ExpressionId,
    ExpressionKind, FunctionKind, FunctionPrimitiveKey, PlanGraph, RelationId, RelationKind,
};

use crate::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::random::stage_seeded_random_calls;
use crate::kernel::sort::build_physical_sort_exprs;
use crate::registry::{
    AggregateFunctionKernelContext, BoundFunctionImplementation, BoundFunctionLookup,
    FunctionKernels, FunctionPolicyOptions, parse_leased_udaf_id,
};

#[derive(Clone)]
enum AggOutputSlot {
    Aggregate {
        agg_idx: usize,
        post_expression: Option<Arc<dyn PhysicalExpr>>,
    },
    Constant(Arc<dyn PhysicalExpr>),
    Grouping {
        arg_positions: Vec<usize>,
        is_grouping_id: bool,
        num_groups: usize,
        duplicate_sets: bool,
    },
}

/// Metadata recorded when lowering a `Partial` aggregate so the matching `Final` /
/// `FinalPartitioned` aggregate can construct `AggregateExec(Final)` with exact state schema and
/// post-projection.
pub(crate) struct PartialAggregateBuildMeta {
    group_by: PhysicalGroupBy,
    aggr_exprs: Vec<Arc<AggregateFunctionExpr>>,
    orig_input_schema: Arc<Schema>,
    output_slots: Vec<AggOutputSlot>,
    agg_col_base: usize,
}

pub(crate) fn find_descendant_partial_aggregate(
    graph: &PlanGraph,
    start: RelationId,
) -> Option<RelationId> {
    let mut current = start;
    let mut steps = 0usize;
    let limit = graph.relations().len();
    while steps < limit {
        steps += 1;
        let rel = graph.relation(current)?;
        match &rel.kind {
            RelationKind::Aggregate(agg) if agg.mode == PlanAggregateMode::Partial => {
                return Some(current);
            }
            _ => {
                current = rel.kind.single_input()?;
            }
        }
    }
    None
}
/// Builds an `AggregateExec` (with optional post-projection for naming/post-expr/grouping visibility).
pub fn build_aggregate_execution_plan(
    graph: &PlanGraph,
    relation_id: RelationId,
    agg: &Aggregate,
    expected_schema: &Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
    partial_meta: &mut HashMap<RelationId, PartialAggregateBuildMeta>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    // Handle `Final` / `FinalPartitioned` by referencing the metadata recorded at the matching
    // `Partial` aggregate node.
    if matches!(
        agg.mode,
        PlanAggregateMode::Final | PlanAggregateMode::FinalPartitioned
    ) {
        let partial_id = find_descendant_partial_aggregate(graph, agg.input).ok_or_else(|| {
            PlanBackendError::Admission(
                "missing descendant Partial aggregate for Final aggregate".to_string(),
            )
        })?;
        let meta = partial_meta.get(&partial_id).ok_or_else(|| {
            PlanBackendError::Admission(format!(
                "missing Partial aggregate metadata for relation {}",
                partial_id.0
            ))
        })?;
        let df_mode = match agg.mode {
            PlanAggregateMode::FinalPartitioned => AggregateMode::FinalPartitioned,
            _ => AggregateMode::Final,
        };
        let input: Arc<dyn ExecutionPlan> = if df_mode == AggregateMode::Final
            && input.output_partitioning().partition_count() > 1
        {
            Arc::new(CoalescePartitionsExec::new(input))
        } else {
            input
        };
        let mut agg_exec = AggregateExec::try_new(
            df_mode,
            meta.group_by.as_final(),
            meta.aggr_exprs.clone(),
            vec![None; meta.aggr_exprs.len()],
            input,
            Arc::clone(&meta.orig_input_schema),
        )?;
        if let Some(lim) = agg.limit {
            #[expect(deprecated)]
            {
                agg_exec = agg_exec.with_limit_options(Some(LimitOptions::new(lim as usize)));
            }
        }
        let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(agg_exec);
        let agg_schema = agg_exec.schema();
        let slot_mapping = agg.slot_mapping.as_ref().ok_or_else(|| {
            PlanBackendError::Admission(
                "missing portable aggregate slot mapping at Final aggregate".to_string(),
            )
        })?;
        let mut proj_exprs = Vec::with_capacity(slot_mapping.output_slots.len());
        for (out_i, out_slot) in slot_mapping.output_slots.iter().enumerate() {
            let expected_field = expected_schema.field(out_i);
            let phys: Arc<dyn PhysicalExpr> = match *out_slot {
                AggregateOutputSlot::GroupingExpression(g) => {
                    let g = g as usize;
                    let src_field = agg_schema.field(g);
                    Arc::new(Column::new(src_field.name(), g))
                }
                AggregateOutputSlot::AggregateExpression(a) => match &meta.output_slots[a as usize]
                {
                    AggOutputSlot::Aggregate {
                        agg_idx,
                        post_expression,
                    } => {
                        let agg_col_idx = meta.agg_col_base + *agg_idx;
                        let src_field = agg_schema.field(agg_col_idx);
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), agg_col_idx));
                        match post_expression {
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
                },
            };
            proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
        }
        let proj =
            ProjectionExec::try_new_with_schema_metadata(proj_exprs, agg_exec, expected_schema)?;
        return Ok(Arc::new(proj));
    }

    let input_schema = input.schema();
    let slot_mapping = agg.slot_mapping.as_ref().ok_or_else(|| {
        PlanBackendError::Admission(
            "missing portable aggregate slot mapping at backend construction".to_string(),
        )
    })?;
    let group_expr = build_named_group_list(
        graph,
        slot_mapping.flat_group_expressions.as_slice(),
        expected_schema,
        agg.with_grouping_expressions,
        &input_schema,
        kernels,
        bound_functions,
    )?;
    let groups = slot_mapping.grouping_set_masks.clone();
    let has_grouping_sets = slot_mapping.has_grouping_sets;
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
        if definition.kind != FunctionKind::Aggregate {
            return Err(PlanBackendError::Admission(format!(
                "expected aggregate function kind, got {:?}",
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
            let arg_positions: Vec<usize> = slot_mapping
                .grouping_function_argument_slots
                .get(idx)
                .and_then(|slots| slots.as_ref())
                .ok_or_else(|| {
                    PlanBackendError::Admission(
                        "grouping column is not in grouping columns".to_string(),
                    )
                })?
                .iter()
                .map(|&pos| pos as usize)
                .collect();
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
        let out_slot = slot_mapping
            .output_slots
            .iter()
            .position(|slot| {
                matches!(
                    slot,
                    AggregateOutputSlot::AggregateExpression(a) if *a as usize == idx
                )
            })
            .unwrap_or(idx);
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
        for arg_expr in &argument_expressions {
            let mut found_partition_fn: Option<String> = None;
            let _ = arg_expr.apply(|e| {
                if let Some(sf) = e.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
                    && matches!(
                        sf.name(),
                        "spark_partition_id" | "monotonically_increasing_id"
                    )
                {
                    found_partition_fn = Some(sf.name().to_string());
                    return Ok(datafusion_common::tree_node::TreeNodeRecursion::Stop);
                }
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            });
            if let Some(fn_name) = found_partition_fn {
                return Err(PlanBackendError::Analysis(format!(
                    "[AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION] Aggregate function cannot contain non-deterministic expression `{fn_name}`"
                )));
            }
        }
        let (new_input, argument_expressions) = extract_async_exprs(input, argument_expressions)?;
        let (new_input, argument_expressions) =
            stage_input_file_metadata(new_input, argument_expressions)?;
        let (new_input, mut argument_expressions) =
            stage_seeded_random_calls(new_input, argument_expressions)?;
        input = new_input;
        input_schema = input.schema();
        let mut argument_fields = Vec::with_capacity(call.arguments.len());
        let mut argument_constants = Vec::with_capacity(call.arguments.len());
        let mut argument_names = Vec::with_capacity(call.arguments.len());
        for (arg_idx, a) in call.arguments.iter().enumerate() {
            let arg_node = graph.expression(a.expression).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid arg expr {}", a.expression.0))
            })?;
            let Deferred::Ready(f) = &arg_node.field else {
                return Err(PlanBackendError::Admission(
                    "missing ready field on aggregate argument".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), f)?;
            if call.is_distinct
                && sail_function::scalar::normalize_float_keys::NormalizeFloatKeys::has_float(
                    arrow_field.data_type(),
                )
            {
                let norm_udf = Arc::new(datafusion_expr::ScalarUDF::from(
                    sail_function::scalar::normalize_float_keys::NormalizeFloatKeys::nan_and_zero(),
                ));
                let norm_name = norm_udf.name().to_string();
                let orig_expr = Arc::clone(&argument_expressions[arg_idx]);
                argument_expressions[arg_idx] =
                    Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
                        &norm_name,
                        norm_udf,
                        vec![orig_expr],
                        Arc::new(arrow_field.clone()),
                        Arc::new(datafusion::config::ConfigOptions::default()),
                    ));
            }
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
            policy_options: FunctionPolicyOptions::from_semantic(&graph.context().semantic),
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
                    post_expression: kernel.post_expression,
                });
            }
            None => {
                output_slots.push(AggOutputSlot::Constant(
                    kernel
                        .post_expression
                        .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Null))),
                ));
            }
        }
    }

    // Ensure global aggregates with only constant-folded outputs still emit one row.
    if aggr_exprs.is_empty() && num_groups == 0 {
        let dummy = AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
        )
        .schema(Arc::clone(&input_schema))
        .alias("__dummy_count")
        .build()?;
        aggr_exprs.push(Arc::new(dummy));
        filter_exprs.push(None);
    }

    let mut layer_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(group_layers.len());
    let multi_layer = group_layers.len() > 1;
    for (layer_idx, layer_groups) in group_layers.into_iter().enumerate() {
        let layer_base_input = if multi_layer && layer_idx > 0 {
            datafusion::physical_plan::execution_plan::reset_plan_states(Arc::clone(&input))?
        } else {
            Arc::clone(&input)
        };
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
                    count_udaf(),
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
                )
                .schema(Arc::clone(&input_schema))
                .alias("__dummy_count")
                .build()?;
                layer_aggr_exprs.push(Arc::new(dummy));
                layer_filter_exprs.push(None);
            }
            let group_by = PhysicalGroupBy::new_single(active_group_exprs);
            let layer_input: Arc<dyn ExecutionPlan> =
                if layer_base_input.output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(layer_base_input))
                } else {
                    layer_base_input
                };
            let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                layer_aggr_exprs,
                layer_filter_exprs,
                layer_input,
                Arc::clone(&input_schema),
            )?);

            let agg_schema = agg_exec.schema();
            let mut proj_exprs = Vec::with_capacity(slot_mapping.output_slots.len());
            for (out_i, out_slot) in slot_mapping.output_slots.iter().enumerate() {
                let expected_field = expected_schema.field(out_i);
                let phys: Arc<dyn PhysicalExpr> = match *out_slot {
                    AggregateOutputSlot::GroupingExpression(g) => {
                        let g = g as usize;
                        match active_indices[g] {
                            Some(active_pos) => {
                                let src_field = agg_schema.field(active_pos);
                                Arc::new(Column::new(src_field.name(), active_pos))
                            }
                            None => Arc::clone(&null_expr[g].0),
                        }
                    }
                    AggregateOutputSlot::AggregateExpression(a) => {
                        match &output_slots[a as usize] {
                            AggOutputSlot::Aggregate {
                                agg_idx,
                                post_expression,
                            } => {
                                let col_idx = active_num_groups + *agg_idx;
                                let src_field = agg_schema.field(col_idx);
                                let col: Arc<dyn PhysicalExpr> =
                                    Arc::new(Column::new(src_field.name(), col_idx));
                                match post_expression {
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
                        }
                    }
                };
                proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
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
        if agg.mode == PlanAggregateMode::Partial {
            let (partial_input, partial_aggr_exprs) =
                maybe_presort_for_ordered_aggregates(Arc::clone(&input), &aggr_exprs)?;
            let mut partial_exec = AggregateExec::try_new(
                AggregateMode::Partial,
                group_by.clone(),
                partial_aggr_exprs,
                filter_exprs.clone(),
                partial_input,
                Arc::clone(&input_schema),
            )?;
            if let Some(lim) = agg.limit {
                #[expect(deprecated)]
                {
                    partial_exec =
                        partial_exec.with_limit_options(Some(LimitOptions::new(lim as usize)));
                }
            }
            partial_meta.insert(
                relation_id,
                PartialAggregateBuildMeta {
                    group_by,
                    aggr_exprs,
                    orig_input_schema: Arc::clone(&input_schema),
                    output_slots,
                    agg_col_base,
                },
            );
            return Ok(Arc::new(partial_exec));
        }

        let df_mode = match agg.mode {
            PlanAggregateMode::SinglePartitioned => AggregateMode::SinglePartitioned,
            _ => AggregateMode::Single,
        };
        let agg_input: Arc<dyn ExecutionPlan> = if df_mode == AggregateMode::Single
            && layer_base_input.output_partitioning().partition_count() > 1
        {
            Arc::new(CoalescePartitionsExec::new(layer_base_input))
        } else {
            layer_base_input
        };
        let mut agg_exec_inner = AggregateExec::try_new(
            df_mode,
            group_by,
            aggr_exprs.clone(),
            filter_exprs.clone(),
            agg_input,
            Arc::clone(&input_schema),
        )?;
        if let Some(lim) = agg.limit {
            #[expect(deprecated)]
            {
                agg_exec_inner =
                    agg_exec_inner.with_limit_options(Some(LimitOptions::new(lim as usize)));
            }
        }
        let agg_exec: Arc<dyn ExecutionPlan> = Arc::new(agg_exec_inner);

        // Project to exact expected schema directly from portable `slot_mapping.output_slots`.
        let agg_schema = agg_exec.schema();
        let mut proj_exprs = Vec::with_capacity(slot_mapping.output_slots.len());
        for (out_i, out_slot) in slot_mapping.output_slots.iter().enumerate() {
            let expected_field = expected_schema.field(out_i);
            let phys: Arc<dyn PhysicalExpr> = match *out_slot {
                AggregateOutputSlot::GroupingExpression(g) => {
                    let g = g as usize;
                    let src_field = agg_schema.field(g);
                    Arc::new(Column::new(src_field.name(), g))
                }
                AggregateOutputSlot::AggregateExpression(a) => match &output_slots[a as usize] {
                    AggOutputSlot::Aggregate {
                        agg_idx,
                        post_expression,
                    } => {
                        let agg_col_idx = agg_col_base + *agg_idx;
                        let src_field = agg_schema.field(agg_col_idx);
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), agg_col_idx));
                        match post_expression {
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
                },
            };
            proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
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

type PresortedAggregateInput = (Arc<dyn ExecutionPlan>, Vec<Arc<AggregateFunctionExpr>>);

fn maybe_presort_for_ordered_aggregates(
    input: Arc<dyn ExecutionPlan>,
    aggr_exprs: &[Arc<AggregateFunctionExpr>],
) -> PlanBackendResult<PresortedAggregateInput> {
    let mut common_order: Option<Vec<PhysicalSortExpr>> = None;
    let mut any_ordered = false;
    for expr in aggr_exprs {
        let order_bys = expr.order_bys();
        if order_bys.is_empty() {
            continue;
        }
        any_ordered = true;
        if !expr.order_sensitivity().is_beneficial() {
            return Ok((input, aggr_exprs.to_vec()));
        }
        match &common_order {
            None => common_order = Some(order_bys.to_vec()),
            Some(existing) if existing.as_slice() == order_bys => {}
            Some(_) => return Ok((input, aggr_exprs.to_vec())),
        }
    }
    if !any_ordered {
        return Ok((input, aggr_exprs.to_vec()));
    }
    let Some(order_vec) = common_order else {
        return Ok((input, aggr_exprs.to_vec()));
    };
    let Some(lex) = LexOrdering::new(order_vec) else {
        return Ok((input, aggr_exprs.to_vec()));
    };
    let sorted_input: Arc<dyn ExecutionPlan> = if input
        .equivalence_properties()
        .ordering_satisfy(lex.clone())?
    {
        input
    } else {
        let preserve = input.output_partitioning().partition_count() > 1;
        Arc::new(SortExec::new(lex, input).with_preserve_partitioning(preserve))
    };
    let mut updated = Vec::with_capacity(aggr_exprs.len());
    for expr in aggr_exprs {
        if !expr.order_bys().is_empty() && expr.order_sensitivity().is_beneficial() {
            if let Some(beneficial) = Arc::clone(expr).with_beneficial_ordering(true)? {
                updated.push(Arc::new(beneficial));
            } else {
                updated.push(Arc::clone(expr));
            }
        } else {
            updated.push(Arc::clone(expr));
        }
    }
    Ok((sorted_input, updated))
}

pub(crate) fn substitute_slot_column(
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
    agg_schema: &Schema,
    num_groups: usize,
    arg_positions: &[usize],
    is_grouping_id: bool,
    duplicate_sets: bool,
    target_type: &DataType,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let grouping_id_field = agg_schema.field(num_groups);
    let raw_col: Arc<dyn PhysicalExpr> =
        Arc::new(Column::new(grouping_id_field.name(), num_groups));
    let grouping_u64: Arc<dyn PhysicalExpr> =
        Arc::new(CastExpr::new(raw_col, DataType::UInt64, None));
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

fn build_named_group_list(
    graph: &PlanGraph,
    ids: &[ExpressionId],
    expected_schema: &Schema,
    with_grouping_expressions: bool,
    input_schema: &Arc<Schema>,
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
