// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::SessionState;
use datafusion::logical_expr::logical_plan::{
    Aggregate as DfAggregate, Limit as DfLimit, Projection as DfProjection,
};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlan, TableScanBuilder, col, lit};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::union::UnionExec;
use datafusion_common::{DFSchema, ScalarValue, TableReference};
use datafusion_expr::expr::AggregateFunction;
use datafusion_physical_expr::PhysicalExpr;
use sail_common_datafusion::logical_rewriter::LogicalRewriter;
use sail_plan_core::graph::{
    Aggregate, AggregateMode as PlanAggregateMode, AggregateOutputSlot, Deferred, ExpressionKind,
    FunctionKind, Limit, PlanGraph, Project, RelationId, RelationKind, Scan, SelectItem,
};

use crate::arrow::{
    field_to_arrow, relation_schema_to_internal_arrow, require_symbol, typed_value_to_scalar,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::finalize::{finalize_provider_execution_plan, without_datafusion_optimizers};
use crate::kernel::aggregate::{find_descendant_partial_aggregate, substitute_slot_column};
use crate::kernel::expression::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
    build_physical_expression, physical_expr_to_datafusion_expr,
};
use crate::kernel::project::project_to_schema;
use crate::registry::{
    AggregateFunctionKernelContext, BoundFunctionImplementation, ExecutionLease, FunctionKernels,
    build_binding_key, parse_leased_udaf_id,
};

enum MetaAggSlot {
    Aggregate {
        agg_idx: usize,
        post_expression: Option<Arc<dyn PhysicalExpr>>,
    },
    Constant(Arc<dyn PhysicalExpr>),
}

/// Attempts to evaluate an empty-projection `Limit` (such as `isEmpty()` or `SELECT 1 ... LIMIT n`
/// after column pruning) using the format metadata rewriter without reading Parquet data files.
pub(crate) async fn try_build_metadata_empty_limit(
    graph: &PlanGraph,
    limit: &Limit,
    expected_schema: &arrow_schema::Schema,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(fetch) = limit.resolved_fetch else {
        return Ok(None);
    };
    try_build_metadata_empty_limit_bounds(
        graph,
        limit.input,
        limit.resolved_skip,
        fetch,
        expected_schema,
        lease,
        kernels,
        state,
    )
    .await
}

pub(crate) async fn try_build_metadata_empty_limit_bounds(
    graph: &PlanGraph,
    input: RelationId,
    skip: Option<u64>,
    fetch: u64,
    expected_schema: &arrow_schema::Schema,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    if !expected_schema.fields().is_empty() {
        return Ok(None);
    }
    let Some((input_lp, rewriter)) =
        build_scan_chain_logical_plan(graph, input, true, lease, kernels)?
    else {
        return Ok(None);
    };
    if !input_lp.schema().fields().is_empty() {
        return Ok(None);
    }
    let skip_expr = skip.map(|s| Box::new(lit(s as i64)));
    let fetch_expr = Some(Box::new(lit(fetch as i64)));
    let limit_lp = LogicalPlan::Limit(DfLimit {
        skip: skip_expr,
        fetch: fetch_expr,
        input: Arc::new(input_lp),
    });
    let no_opt_state = without_datafusion_optimizers(state);
    let transformed = rewriter.rewrite(limit_lp, &no_opt_state).await?;
    if !transformed.transformed || matches!(transformed.data, LogicalPlan::Limit(_)) {
        return Ok(None);
    }
    let exec = plan_metadata_logical_plan(&transformed.data, &no_opt_state).await?;
    let exec = finalize_provider_execution_plan(exec, state.config_options().as_ref())?;
    Ok(Some(project_to_schema(exec, expected_schema)?))
}

/// Attempts to evaluate a top-level `Aggregate` (`Single`, `SinglePartitioned`, `Final`, or
/// `FinalPartitioned`) using the format metadata rewriter before any underlying `Scan` is built.
pub(crate) async fn try_build_metadata_aggregate_relation(
    graph: &PlanGraph,
    agg: &Aggregate,
    expected_schema: &arrow_schema::Schema,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    if agg.limit.is_some() || agg.mode == PlanAggregateMode::Partial {
        return Ok(None);
    }
    let src_agg = match agg.mode {
        PlanAggregateMode::Final | PlanAggregateMode::FinalPartitioned => {
            let Some(partial_id) = find_descendant_partial_aggregate(graph, agg.input) else {
                return Ok(None);
            };
            match graph.relation(partial_id).map(|r| &r.kind) {
                Some(RelationKind::Aggregate(partial)) => partial,
                _ => return Ok(None),
            }
        }
        PlanAggregateMode::Single | PlanAggregateMode::SinglePartitioned => agg,
        PlanAggregateMode::Partial => return Ok(None),
    };
    let Some(slot_mapping) = agg.slot_mapping.as_ref() else {
        return Ok(None);
    };
    let Some(src_slot_mapping) = src_agg.slot_mapping.as_ref() else {
        return Ok(None);
    };
    if slot_mapping.has_grouping_sets || src_slot_mapping.has_grouping_sets {
        return Ok(None);
    }
    let Some((input_lp, rewriter)) =
        build_scan_chain_logical_plan(graph, src_agg.input, false, lease, kernels)?
    else {
        return Ok(None);
    };
    let Some(Deferred::Ready(input_rs)) = graph.relation(src_agg.input).map(|r| &r.schema) else {
        return Ok(None);
    };
    let input_schema = Arc::new(relation_schema_to_internal_arrow(
        graph.symbols(),
        graph.data_types(),
        input_rs,
    )?);

    let mut df_group_exprs = Vec::with_capacity(src_slot_mapping.flat_group_expressions.len());
    for (g_idx, &expr_id) in src_slot_mapping.flat_group_expressions.iter().enumerate() {
        let phys = build_physical_expression(graph, expr_id, &input_schema, kernels, lease)?;
        let Some(df_expr) = physical_expr_to_datafusion_expr(&phys) else {
            return Ok(None);
        };
        if matches!(df_expr, DfExpr::Column(_)) {
            df_group_exprs.push(df_expr);
        } else {
            df_group_exprs.push(df_expr.alias(format!("__sail_meta_grp_{g_idx}")));
        }
    }

    let session_timezone = graph.context().semantic.session_timezone.clone();
    let mut df_aggr_exprs = Vec::with_capacity(src_agg.aggregates.len());
    let mut output_slots = Vec::with_capacity(src_agg.aggregates.len());

    for (idx, &expr_id) in src_agg.aggregates.iter().enumerate() {
        let Some(expr_node) = graph.expression(expr_id) else {
            return Ok(None);
        };
        let ExpressionKind::FunctionCall(call) = &expr_node.kind else {
            return Ok(None);
        };
        if call.filter.is_some() || !call.order_by.is_empty() || call.ignore_nulls == Some(true) {
            return Ok(None);
        }
        let Deferred::Ready(function_id) = call.function else {
            return Ok(None);
        };
        let Some(definition) = graph.resources().function(function_id) else {
            return Ok(None);
        };
        if definition.kind != FunctionKind::Aggregate {
            return Ok(None);
        }
        let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
        if primitive_name == "spark.agg.grouping" || primitive_name == "spark.agg.grouping_id" {
            return Ok(None);
        }
        let Deferred::Ready(return_field) = &expr_node.field else {
            return Ok(None);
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
            .map(|a| build_physical_expression(graph, a.expression, &input_schema, kernels, lease))
            .collect::<PlanBackendResult<Vec<_>>>()?;
        let mut argument_fields = Vec::with_capacity(call.arguments.len());
        let mut argument_constants = Vec::with_capacity(call.arguments.len());
        let mut argument_names = Vec::with_capacity(call.arguments.len());
        for (arg_idx, a) in call.arguments.iter().enumerate() {
            let Some(arg_node) = graph.expression(a.expression) else {
                return Ok(None);
            };
            let Deferred::Ready(f) = &arg_node.field else {
                return Ok(None);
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
        let bound_function = if let Some(bound_id) = parse_leased_udaf_id(&primitive_name) {
            match lease.bound_function(bound_id) {
                Some(implementation @ BoundFunctionImplementation::Aggregate(_)) => {
                    Some(implementation.clone())
                }
                _ => return Ok(None),
            }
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
            filter: None,
            order_by: Vec::new(),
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
            Some(agg_fn) => {
                if kernel.filter.is_some()
                    || !agg_fn.order_bys().is_empty()
                    || agg_fn.ignore_nulls()
                {
                    return Ok(None);
                }
                let mut df_args = Vec::with_capacity(agg_fn.expressions().len());
                for arg in agg_fn.expressions() {
                    let Some(df_arg) = physical_expr_to_datafusion_expr(&arg) else {
                        return Ok(None);
                    };
                    df_args.push(df_arg);
                }
                let agg_idx = df_aggr_exprs.len();
                let df_agg = DfExpr::AggregateFunction(AggregateFunction::new_udf(
                    Arc::new(agg_fn.fun().clone()),
                    df_args,
                    agg_fn.is_distinct(),
                    None,
                    Vec::new(),
                    None,
                ))
                .alias(format!("__sail_meta_agg_{agg_idx}"));
                df_aggr_exprs.push(df_agg);
                output_slots.push(MetaAggSlot::Aggregate {
                    agg_idx,
                    post_expression: kernel.post_expression,
                });
            }
            None => {
                output_slots.push(MetaAggSlot::Constant(
                    kernel
                        .post_expression
                        .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Null))),
                ));
            }
        }
    }

    if df_group_exprs.is_empty() && df_aggr_exprs.is_empty() {
        return Ok(None);
    }

    let orig_aggr_len = df_aggr_exprs.len();
    let agg_col_base = df_group_exprs.len();
    let agg_lp = LogicalPlan::Aggregate(DfAggregate::try_new(
        Arc::new(input_lp),
        df_group_exprs,
        df_aggr_exprs,
    )?);

    let no_opt_state = without_datafusion_optimizers(state);
    let transformed = rewriter.rewrite(agg_lp, &no_opt_state).await?;
    if !transformed.transformed || !is_effective_metadata_rewrite(&transformed.data, orig_aggr_len)
    {
        return Ok(None);
    }

    let agg_exec = plan_metadata_logical_plan(&transformed.data, &no_opt_state).await?;
    let agg_exec = finalize_provider_execution_plan(agg_exec, state.config_options().as_ref())?;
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
                MetaAggSlot::Aggregate {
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
                MetaAggSlot::Constant(expr) => Arc::clone(expr),
            },
        };
        proj_exprs.push(ProjectionExpr::new(phys, expected_field.name().clone()));
    }
    let proj = ProjectionExec::try_new_with_schema_metadata(proj_exprs, agg_exec, expected_schema)?;
    Ok(Some(Arc::new(proj)))
}

fn is_effective_metadata_rewrite(plan: &LogicalPlan, orig_aggr_len: usize) -> bool {
    match plan {
        LogicalPlan::Aggregate(agg) => {
            if agg.aggr_expr.len() < orig_aggr_len {
                return true;
            }
            let mut has_non_scan_source = false;
            let _ = plan.apply(|node| {
                if matches!(
                    node,
                    LogicalPlan::EmptyRelation(_)
                        | LogicalPlan::Union(_)
                        | LogicalPlan::Extension(_)
                ) {
                    has_non_scan_source = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            has_non_scan_source
        }
        _ => true,
    }
}

/// Converts a small rewritten metadata `LogicalPlan` (`EmptyRelation`, `Projection`, `Filter`,
/// `Union`, `Aggregate`, leaf `TableScan`, or leaf `Extension`) directly into an `ExecutionPlan`
/// without invoking DataFusion optimizer rules or premature sanity checks.
fn plan_metadata_logical_plan<'a>(
    plan: &'a LogicalPlan,
    no_opt_state: &'a SessionState,
) -> futures::future::BoxFuture<'a, PlanBackendResult<Arc<dyn ExecutionPlan>>> {
    Box::pin(async move {
        let planning_ctx = PhysicalPlanningContext::default();
        match plan {
            LogicalPlan::EmptyRelation(empty) => {
                let schema = Arc::new(empty.schema.as_arrow().clone());
                if empty.produce_one_row {
                    Ok(Arc::new(PlaceholderRowExec::new(schema)) as Arc<dyn ExecutionPlan>)
                } else {
                    Ok(Arc::new(EmptyExec::new(schema)) as Arc<dyn ExecutionPlan>)
                }
            }
            LogicalPlan::SubqueryAlias(alias) => {
                plan_metadata_logical_plan(alias.input.as_ref(), no_opt_state).await
            }
            LogicalPlan::Projection(proj) => {
                let input = plan_metadata_logical_plan(proj.input.as_ref(), no_opt_state).await?;
                let input_df_schema = proj.input.schema();
                let mut exprs = Vec::with_capacity(proj.expr.len());
                for (df_expr, field) in proj.expr.iter().zip(proj.schema.fields().iter()) {
                    let phys = create_physical_expr(
                        df_expr,
                        input_df_schema.as_ref(),
                        no_opt_state.execution_props(),
                        &planning_ctx,
                    )?;
                    exprs.push(ProjectionExpr::new(phys, field.name().clone()));
                }
                let target_schema = proj.schema.as_arrow();
                Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
                    exprs,
                    input,
                    target_schema,
                )?) as Arc<dyn ExecutionPlan>)
            }
            LogicalPlan::Filter(filter) => {
                let input = plan_metadata_logical_plan(filter.input.as_ref(), no_opt_state).await?;
                let phys = create_physical_expr(
                    &filter.predicate,
                    filter.input.schema().as_ref(),
                    no_opt_state.execution_props(),
                    &planning_ctx,
                )?;
                Ok(Arc::new(FilterExec::try_new(phys, input)?) as Arc<dyn ExecutionPlan>)
            }
            LogicalPlan::Union(union) => {
                let mut children = Vec::with_capacity(union.inputs.len());
                for child in &union.inputs {
                    children.push(plan_metadata_logical_plan(child.as_ref(), no_opt_state).await?);
                }
                Ok(UnionExec::try_new(children)?)
            }
            LogicalPlan::Aggregate(agg) => {
                let input = plan_metadata_logical_plan(agg.input.as_ref(), no_opt_state).await?;
                let input_df_schema = agg.input.schema();
                let input_arrow_schema = input.schema();
                let mut group_exprs = Vec::with_capacity(agg.group_expr.len());
                for (idx, expr) in agg.group_expr.iter().enumerate() {
                    let phys = create_physical_expr(
                        expr,
                        input_df_schema.as_ref(),
                        no_opt_state.execution_props(),
                        &planning_ctx,
                    )?;
                    let name = agg.schema.field(idx).name().clone();
                    group_exprs.push((phys, name));
                }
                let mut aggr_exprs: Vec<Arc<AggregateFunctionExpr>> =
                    Vec::with_capacity(agg.aggr_expr.len());
                let mut filter_exprs = Vec::with_capacity(agg.aggr_expr.len());
                let group_len = agg.group_expr.len();
                for (idx, expr) in agg.aggr_expr.iter().enumerate() {
                    let name = agg.schema.field(group_len + idx).name().clone();
                    let unwrapped = match expr {
                        DfExpr::Alias(a) => a.expr.as_ref(),
                        other => other,
                    };
                    let DfExpr::AggregateFunction(func) = unwrapped else {
                        return Err(PlanBackendError::Admission(format!(
                            "unsupported metadata aggregate expression: {expr}"
                        )));
                    };
                    let args = func
                        .params
                        .args
                        .iter()
                        .map(|a| {
                            create_physical_expr(
                                a,
                                input_df_schema.as_ref(),
                                no_opt_state.execution_props(),
                                &planning_ctx,
                            )
                        })
                        .collect::<datafusion_common::Result<Vec<_>>>()?;
                    let filter = func
                        .params
                        .filter
                        .as_ref()
                        .map(|f| {
                            create_physical_expr(
                                f,
                                input_df_schema.as_ref(),
                                no_opt_state.execution_props(),
                                &planning_ctx,
                            )
                        })
                        .transpose()?;
                    let mut builder = AggregateExprBuilder::new(Arc::clone(&func.func), args)
                        .schema(Arc::clone(&input_arrow_schema))
                        .alias(name);
                    if func.params.distinct {
                        builder = builder.distinct();
                    }
                    aggr_exprs.push(Arc::new(builder.build()?));
                    filter_exprs.push(filter);
                }
                let exec = AggregateExec::try_new(
                    AggregateMode::Single,
                    PhysicalGroupBy::new_single(group_exprs),
                    aggr_exprs,
                    filter_exprs,
                    input,
                    input_arrow_schema,
                )?;
                Ok(Arc::new(exec) as Arc<dyn ExecutionPlan>)
            }
            LogicalPlan::TableScan(_) | LogicalPlan::Extension(_) => {
                Ok(no_opt_state.create_physical_plan(plan).await?)
            }
            other => Ok(no_opt_state.create_physical_plan(other).await?),
        }
    })
}

fn build_scan_chain_logical_plan(
    graph: &PlanGraph,
    start_rel: RelationId,
    allow_local_limit: bool,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Option<(LogicalPlan, Box<dyn LogicalRewriter>)>> {
    let mut projects: Vec<(RelationId, &Project)> = Vec::new();
    let mut extra_filters: Vec<(RelationId, sail_plan_core::graph::ExpressionId)> = Vec::new();
    let mut current = start_rel;
    let max_steps = graph.relations().len();
    let mut steps = 0usize;
    let (scan_id, scan): (RelationId, &Scan) = loop {
        if steps >= max_steps {
            return Ok(None);
        }
        steps += 1;
        let Some(rel) = graph.relation(current) else {
            return Ok(None);
        };
        match &rel.kind {
            RelationKind::Scan(scan) => break (current, scan),
            RelationKind::Project(proj) => {
                if !extra_filters.is_empty() {
                    return Ok(None);
                }
                projects.push((current, proj));
                current = proj.input;
            }
            RelationKind::Filter(flt) => {
                extra_filters.push((flt.input, flt.predicate));
                current = flt.input;
            }
            RelationKind::Cooperative(c) => {
                current = c.input;
            }
            RelationKind::Repartition(r) => {
                current = r.input;
            }
            RelationKind::LocalLimit(ll) if allow_local_limit => {
                current = ll.input;
            }
            _ => return Ok(None),
        }
    };

    let Deferred::Ready(source_id) = scan.source else {
        return Ok(None);
    };
    let Deferred::Ready(snapshot_id) = scan.snapshot else {
        return Ok(None);
    };
    let Deferred::Ready(read) = &scan.read else {
        return Ok(None);
    };
    let key = build_binding_key(graph, source_id, snapshot_id)?;
    let Some(pinned) = lease.source(&key) else {
        return Ok(None);
    };
    let Some((data_source, table_source)) = pinned.provider.metadata_scan_source() else {
        return Ok(None);
    };
    let Some(rewriter) = data_source.metadata_rewriter() else {
        return Ok(None);
    };

    let projection: Option<Vec<usize>> = read
        .projection
        .as_ref()
        .map(|cols| cols.iter().map(|&c| c as usize).collect());
    let mut pushed_filters = Vec::with_capacity(read.pushed_filters.len() + extra_filters.len());
    for filter in &read.pushed_filters {
        let df_filter = match build_datafusion_expression_for_schema(
            graph,
            filter.expression,
            &pinned.arrow_schema,
            None,
            kernels,
            lease,
        ) {
            Ok(Some(expr)) => Some(expr),
            _ => build_datafusion_filter_expression(
                graph,
                filter.expression,
                pinned.arrow_schema.as_ref(),
                None,
            )?,
        };
        let Some(df_filter) = df_filter else {
            return Ok(None);
        };
        pushed_filters.push(df_filter);
    }

    let Some(Deferred::Ready(scan_rs)) = graph.relation(scan_id).map(|r| &r.schema) else {
        return Ok(None);
    };
    // Map any unpushed Filter directly above Scan into `TableScan.filters` using real column names.
    if !extra_filters.is_empty() {
        let scan_proj_schema = match &projection {
            Some(indices) => Arc::new(pinned.arrow_schema.project(indices)?),
            None => Arc::clone(&pinned.arrow_schema),
        };
        for &(_flt_input, pred_id) in extra_filters.iter().rev() {
            let Some(df_filter) = build_datafusion_expression_for_schema(
                graph,
                pred_id,
                &scan_proj_schema,
                Some(scan_rs),
                kernels,
                lease,
            )?
            else {
                return Ok(None);
            };
            pushed_filters.push(df_filter);
        }
    }

    let table_name = TableReference::bare(key.identifier.clone());
    let scan_lp = LogicalPlan::TableScan(
        TableScanBuilder::new(table_name, table_source)
            .with_projection(projection)
            .with_filters(pushed_filters)
            .with_fetch(read.limit.map(|n| n as usize))
            .build()?,
    );

    let mut current_lp = if scan_rs.attributes.is_empty() {
        scan_lp
    } else {
        let scan_cols = scan_lp.schema().columns();
        if scan_cols.len() != scan_rs.attributes.len() {
            return Ok(None);
        }
        let rename_exprs: Vec<DfExpr> = scan_cols
            .into_iter()
            .zip(scan_rs.attributes.iter())
            .map(|(c, attr)| col(c).alias(format!("#{}", attr.id.0)))
            .collect();
        LogicalPlan::Projection(DfProjection::try_new(rename_exprs, Arc::new(scan_lp))?)
    };

    for &(proj_id, proj) in projects.iter().rev() {
        let Some(Deferred::Ready(child_rs)) = graph.relation(proj.input).map(|r| &r.schema) else {
            return Ok(None);
        };
        let Some(Deferred::Ready(proj_rs)) = graph.relation(proj_id).map(|r| &r.schema) else {
            return Ok(None);
        };
        if proj.items.len() != proj_rs.attributes.len() {
            return Ok(None);
        }
        if proj_rs.attributes.is_empty() {
            current_lp = LogicalPlan::Projection(DfProjection::try_new_with_schema(
                Vec::new(),
                Arc::new(current_lp),
                Arc::new(DFSchema::empty()),
            )?);
            continue;
        }
        let child_arrow_schema = Arc::new(relation_schema_to_internal_arrow(
            graph.symbols(),
            graph.data_types(),
            child_rs,
        )?);
        let mut exprs = Vec::with_capacity(proj.items.len());
        for (item, attr) in proj.items.iter().zip(proj_rs.attributes.iter()) {
            let SelectItem::Expression { expression, .. } = item else {
                return Ok(None);
            };
            let Some(df_expr) = build_datafusion_expression_for_schema(
                graph,
                *expression,
                &child_arrow_schema,
                Some(child_rs),
                kernels,
                lease,
            )?
            else {
                return Ok(None);
            };
            exprs.push(df_expr.alias(format!("#{}", attr.id.0)));
        }
        current_lp = LogicalPlan::Projection(DfProjection::try_new(exprs, Arc::new(current_lp))?);
    }

    Ok(Some((current_lp, rewriter)))
}
