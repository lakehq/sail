// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;

use datafusion_common::ScalarValue;
use futures::TryStreamExt;
use sail_common_datafusion::display::{ArrayFormatter, FormatOptions};
use sail_plan_analyzer::analysis::ExternalPivotResolution;
use sail_plan_backend::arrow::{
    data_type_from_arrow, relation_schema_to_arrow, scalar_to_typed_value, typed_value_to_scalar,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, ColumnReference, DataType, Deferred, Empty, Expression, ExpressionId,
    ExpressionKind, FunctionKind, Limit, Origin, PivotValueSyntax, PlanGraph, PlanRoot, Project,
    Relation, RelationId, RelationKind, ResolvedPivotValue, SelectItem, SurfaceRelationOp,
    SymbolTable, TypedValue, Value, ValueStore,
};
use sail_plan_engine::runtime::{PivotLookupRequest, ScopeId};

use crate::compile::{PlanningMetrics, StepObserver, analyze_graph_with_operation_observed};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::execute::execute_graph_with_operation_observed;
use crate::operation::PlanningOperation;
use crate::services::function::{
    ConstantEvalOutcome, evaluate_constant_expression, expression_is_foldable_constant,
};

/// Resolves a pending `PivotSyntax` node from its self-contained portable subgraph in a dedicated
/// child operation scope:
/// - validates pivot aggregate expressions using discovered capabilities,
/// - derives pivot column types and aggregate output fields via portable graph analysis,
/// - evaluates explicit pivot values under constant foldability checks, or
/// - executes a scoped distinct-value read honoring `spark.sql.pivotMaxValues` when values are
///   omitted.
pub(crate) async fn resolve_pivot_request(
    op: &PlanningOperation,
    pivot_scope: ScopeId,
    request: &PivotLookupRequest,
    metrics: &mut PlanningMetrics,
    mut observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<ExternalPivotResolution> {
    let fragment = request.pivot_fragment.as_ref();
    let PlanRoot::Relation(root_id) = fragment.root() else {
        return Err(PlanServiceError::InvalidInput(
            "pivot request fragment must be rooted at a relation".to_string(),
        ));
    };
    let pivot = match fragment.relation(root_id).map(|r| &r.kind) {
        Some(RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(pivot))) => pivot.clone(),
        Some(RelationKind::SurfaceOp(
            SurfaceRelationOp::StatSummary { input, .. }
            | SurfaceRelationOp::StatDescribe { input, .. },
        )) => {
            return resolve_stat_summary_schema(
                op,
                pivot_scope,
                fragment,
                *input,
                metrics,
                observer,
            )
            .await;
        }
        Some(RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab {
            input,
            right_column,
            ..
        })) => {
            return resolve_stat_crosstab_values(
                op,
                pivot_scope,
                fragment,
                *input,
                *right_column,
                metrics,
                observer,
            )
            .await;
        }
        _ => {
            return Err(PlanServiceError::InvalidInput(
                "pivot request fragment root must be a PivotSyntax or Stat relation".to_string(),
            ));
        }
    };

    if pivot.columns.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "pivot column required".to_string(),
        ));
    }

    for &agg_expr in &pivot.aggregate {
        validate_pivot_aggregate_expr(fragment, agg_expr)?;
    }

    // 1. Analyze pivot column types against `pivot.input`.
    let mut pivot_col_graph = build_project_subgraph(fragment, pivot.input, &pivot.columns)?;
    let mut col_op = op.child_with_pinned_resources();
    pivot_col_graph.set_operation_id(col_op.eval_context.operation_id);
    let pivot_col_analyzed = analyze_graph_with_operation_observed(
        &mut col_op,
        pivot_col_graph,
        metrics,
        Some(pivot_scope),
        observer.as_deref_mut(),
    )
    .await?;
    let pivot_col_schema = analyzed_relation_arrow_schema(pivot_col_analyzed.graph())?;
    drop(col_op);

    let pivot_col_types: Vec<arrow_schema::DataType> = pivot_col_schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    let pivot_col_display_name = pivot_col_schema
        .fields()
        .first()
        .map(|f| f.name().clone())
        .unwrap_or_else(|| "pivot".to_string());

    // 2. Analyze aggregate output fields against `pivot.input` (for `pivotFirst` eligibility and
    //    multi-aggregate column naming).
    let mut agg_graph =
        build_aggregate_subgraph(fragment, pivot.input, &[], &pivot.aggregate, false)?;
    let mut agg_op = op.child_with_pinned_resources();
    agg_graph.set_operation_id(agg_op.eval_context.operation_id);
    let agg_analyzed = analyze_graph_with_operation_observed(
        &mut agg_op,
        agg_graph,
        metrics,
        Some(pivot_scope),
        observer.as_deref_mut(),
    )
    .await?;
    let agg_schema = analyzed_relation_arrow_schema(agg_analyzed.graph())?;
    drop(agg_op);

    let uses_pivot_first = agg_schema
        .fields()
        .iter()
        .all(|f| spark_pivot_first_supports_data_type(f.data_type()));
    let aggregate_names: Vec<String> = agg_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    // 3. Resolve pivot values: either constant evaluation (explicit) or scoped distinct read
    //    with `spark.sql.pivotMaxValues` enforcement (omitted).
    let column_arity = pivot.columns.len();
    let value_ctx = PivotValueContext {
        op,
        pivot_scope,
        fragment,
        pivot_col_types: &pivot_col_types,
    };
    let resolved_pairs: Vec<(Vec<ScalarValue>, String)> = if pivot.values.is_empty() {
        discover_distinct_pivot_values(
            &value_ctx,
            pivot.input,
            &pivot.columns,
            &pivot_col_display_name,
            metrics,
            observer,
        )
        .await?
    } else {
        evaluate_explicit_pivot_values(&value_ctx, &pivot.values, column_arity, metrics, observer)
            .await?
    };

    // 4. Pack resolved types, aggregate names, and typed scalar values into a self-contained
    //    portable `ExternalPivotResolution`.
    pack_pivot_resolution(
        &pivot_col_types,
        &aggregate_names,
        uses_pivot_first,
        &resolved_pairs,
    )
}

struct PivotValueContext<'a> {
    op: &'a PlanningOperation,
    pivot_scope: ScopeId,
    fragment: &'a PlanGraph,
    pivot_col_types: &'a [arrow_schema::DataType],
}

fn validate_pivot_aggregate_expr(graph: &PlanGraph, root: ExpressionId) -> PlanServiceResult<()> {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::FunctionCall(call) => {
                let is_agg = match &call.function {
                    Deferred::Pending(syntax) => matches!(
                        syntax.capabilities,
                        Deferred::Ready(caps) if caps.is_aggregate
                    ),
                    Deferred::Ready(fn_id) => graph
                        .resources()
                        .function(*fn_id)
                        .is_some_and(|def| def.kind == FunctionKind::Aggregate),
                };
                if is_agg {
                    continue;
                }
                for arg in &call.arguments {
                    stack.push(arg.expression);
                }
            }
            ExpressionKind::Column(ColumnReference::Unresolved(col)) => {
                let name = graph.symbols().get(col.name).unwrap_or_default();
                return Err(PlanServiceError::InvalidInput(format!(
                    "Aggregate expression required for pivot, but '{name}' did not appear in any \
                     aggregate function."
                )));
            }
            ExpressionKind::Alias(alias) => stack.push(alias.expression),
            ExpressionKind::Cast(cast) => stack.push(cast.expression),
            ExpressionKind::GetStructField(gsf) => stack.push(gsf.expression),
            _ => expr.push_children(&mut stack),
        }
    }
    Ok(())
}

fn build_project_subgraph(
    fragment: &PlanGraph,
    input: RelationId,
    exprs: &[ExpressionId],
) -> PlanServiceResult<PlanGraph> {
    let mut graph = fragment.clone();
    let items: Vec<SelectItem> = exprs
        .iter()
        .map(|&expression| SelectItem::Expression {
            expression,
            alias: None,
            metadata: None,
        })
        .collect();
    let proj_id = graph
        .add_relation_detached(Relation::new(
            RelationKind::Project(Project { input, items }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    graph
        .set_relation_root(proj_id)
        .map_err(PlanBackendError::from)?;
    Ok(graph.compact().map_err(PlanBackendError::from)?)
}

fn build_aggregate_subgraph(
    fragment: &PlanGraph,
    input: RelationId,
    grouping: &[ExpressionId],
    aggregates: &[ExpressionId],
    with_grouping_expressions: bool,
) -> PlanServiceResult<PlanGraph> {
    let mut graph = fragment.clone();
    let agg_id = graph
        .add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input,
                grouping: grouping.to_vec(),
                aggregates: aggregates.to_vec(),
                aggregate_aliases: vec![None; aggregates.len()],
                having: None,
                with_grouping_expressions,
                mode: AggregateMode::Single,
                limit: None,
                slot_mapping: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    graph
        .set_relation_root(agg_id)
        .map_err(PlanBackendError::from)?;
    Ok(graph.compact().map_err(PlanBackendError::from)?)
}

fn analyzed_relation_arrow_schema(graph: &PlanGraph) -> PlanServiceResult<arrow_schema::Schema> {
    let PlanRoot::Relation(root_id) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "expected analyzed relation root for pivot".to_string(),
        ));
    };
    let relation = graph.relation(root_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("invalid analyzed pivot relation root".to_string())
    })?;
    let Deferred::Ready(relation_schema) = &relation.schema else {
        return Err(PlanServiceError::InvalidInput(
            "analyzed pivot relation schema is not ready".to_string(),
        ));
    };
    Ok(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        relation_schema,
    )?)
}

fn spark_pivot_first_supports_data_type(data_type: &arrow_schema::DataType) -> bool {
    matches!(
        data_type,
        arrow_schema::DataType::Boolean
            | arrow_schema::DataType::Int8
            | arrow_schema::DataType::Int16
            | arrow_schema::DataType::Int32
            | arrow_schema::DataType::Int64
            | arrow_schema::DataType::UInt8
            | arrow_schema::DataType::UInt16
            | arrow_schema::DataType::UInt32
            | arrow_schema::DataType::UInt64
            | arrow_schema::DataType::Float16
            | arrow_schema::DataType::Float32
            | arrow_schema::DataType::Float64
            | arrow_schema::DataType::Decimal32(_, _)
            | arrow_schema::DataType::Decimal64(_, _)
            | arrow_schema::DataType::Decimal128(_, _)
            | arrow_schema::DataType::Decimal256(_, _)
    )
}

async fn discover_distinct_pivot_values(
    ctx: &PivotValueContext<'_>,
    input: RelationId,
    columns: &[ExpressionId],
    pivot_col_display_name: &str,
    metrics: &mut PlanningMetrics,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<Vec<(Vec<ScalarValue>, String)>> {
    let max_values = ctx.op.config.pivot_max_values;
    let column_arity = columns.len();
    let mut distinct_graph = build_distinct_limit_subgraph(
        ctx.fragment,
        input,
        columns,
        max_values.saturating_add(1) as i64,
    )?;
    let distinct_op = ctx.op.child_with_pinned_resources();
    distinct_graph.set_operation_id(distinct_op.eval_context.operation_id);
    let mut stream = execute_graph_with_operation_observed(
        distinct_op,
        distinct_graph,
        metrics,
        Some(ctx.pivot_scope),
        observer,
    )
    .await?;
    let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if batch.num_columns() >= column_arity {
            for row in 0..batch.num_rows() {
                let mut tuple = Vec::with_capacity(column_arity);
                for col_idx in 0..column_arity {
                    tuple.push(ScalarValue::try_from_array(batch.column(col_idx), row)?);
                }
                rows.push(tuple);
            }
        }
    }
    if rows.len() > max_values {
        return Err(PlanServiceError::InvalidInput(format!(
            "The pivot column {pivot_col_display_name} has more than {max_values} distinct \
             values, this could indicate an error. If this was intended, set \
             spark.sql.pivotMaxValues to at least the number of distinct values of the pivot \
             column."
        )));
    }
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = x
                .partial_cmp(y)
                .unwrap_or_else(|| x.to_string().cmp(&y.to_string()));
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
    let mut out = Vec::with_capacity(rows.len());
    for tuple in rows {
        let alias = format_pivot_tuple_alias(&tuple, None)?;
        let casted = cast_pivot_tuple(tuple, ctx.pivot_col_types)?;
        out.push((casted, alias));
    }
    Ok(out)
}

fn build_distinct_limit_subgraph(
    fragment: &PlanGraph,
    input: RelationId,
    columns: &[ExpressionId],
    limit_count: i64,
) -> PlanServiceResult<PlanGraph> {
    let mut graph = fragment.clone();
    let agg_id = graph
        .add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input,
                grouping: columns.to_vec(),
                aggregates: Vec::new(),
                aggregate_aliases: Vec::new(),
                having: None,
                with_grouping_expressions: true,
                mode: AggregateMode::Single,
                limit: None,
                slot_mapping: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    let int64_ty = graph
        .add_data_type(DataType::Int64)
        .map_err(PlanBackendError::from)?;
    let limit_val = graph
        .add_value(Value::Int64(limit_count))
        .map_err(PlanBackendError::from)?;
    let fetch_expr = graph
        .add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int64_ty,
                value: Some(limit_val),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    let limit_id = graph
        .add_relation_detached(Relation::new(
            RelationKind::Limit(Limit {
                input: agg_id,
                skip: None,
                fetch: Some(fetch_expr),
                resolved_skip: None,
                resolved_fetch: Some(limit_count.max(0) as u64),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    graph
        .set_relation_root(limit_id)
        .map_err(PlanBackendError::from)?;
    Ok(graph.compact().map_err(PlanBackendError::from)?)
}

async fn evaluate_explicit_pivot_values(
    ctx: &PivotValueContext<'_>,
    values: &[PivotValueSyntax],
    column_arity: usize,
    metrics: &mut PlanningMetrics,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<Vec<(Vec<ScalarValue>, String)>> {
    let mut flat_exprs = Vec::with_capacity(values.len() * column_arity);
    let mut explicit_aliases = Vec::with_capacity(values.len());
    for pv in values {
        if pv.values.len() != column_arity {
            return Err(PlanServiceError::InvalidInput(format!(
                "pivot value has {} expressions, but pivot column has {}",
                pv.values.len(),
                column_arity
            )));
        }
        flat_exprs.extend(pv.values.iter().copied());
        let alias = pv
            .alias
            .and_then(|sym| ctx.fragment.symbols().get(sym).map(ToString::to_string));
        explicit_aliases.push(alias);
    }

    // Evaluate directly from `fragment` when every explicit pivot value is already a ready
    // literal or typed foldable constant, avoiding synthetic projections over Empty.
    let all_ready_literals = flat_exprs.iter().all(|&expr_id| {
        ctx.fragment.expression(expr_id).is_some_and(|e| {
            matches!(e.kind, ExpressionKind::Literal(_))
                || (e.field.is_ready() && expression_is_foldable_constant(ctx.fragment, expr_id))
        })
    });

    let flat_scalars = if all_ready_literals {
        let mut scalars = Vec::with_capacity(flat_exprs.len());
        for &expr_id in &flat_exprs {
            if let Some(expr) = ctx.fragment.expression(expr_id)
                && let ExpressionKind::Literal(tv) = expr.kind
            {
                scalars.push(typed_value_to_scalar(ctx.fragment, tv)?);
                continue;
            }
            let scalar = match evaluate_constant_expression(
                ctx.fragment,
                expr_id,
                ctx.op.kernels.as_ref(),
                &ctx.op.registry,
            ) {
                ConstantEvalOutcome::Value(s) => s,
                ConstantEvalOutcome::Error(err) => return Err(err),
                ConstantEvalOutcome::NotFoldable => {
                    return Err(PlanServiceError::InvalidInput(
                        "pivot value must be a foldable constant expression".to_string(),
                    ));
                }
            };
            scalars.push(scalar);
        }
        scalars
    } else {
        // Analyze untyped constant expressions (such as casts or function calls) in a scoped
        // child operation carrying the parent snapshot and observer.
        let mut eval_graph = ctx.fragment.clone();
        let empty_id = eval_graph
            .add_relation_detached(Relation::new(
                RelationKind::Empty(Empty {
                    produce_one_row: true,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        let items: Vec<SelectItem> = flat_exprs
            .iter()
            .map(|&expression| SelectItem::Expression {
                expression,
                alias: None,
                metadata: None,
            })
            .collect();
        let proj_id = eval_graph
            .add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: empty_id,
                    items,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        eval_graph
            .set_relation_root(proj_id)
            .map_err(PlanBackendError::from)?;
        let mut eval_graph = eval_graph.compact().map_err(PlanBackendError::from)?;

        let mut eval_op = ctx.op.child_with_pinned_resources();
        eval_graph.set_operation_id(eval_op.eval_context.operation_id);
        let analyzed = analyze_graph_with_operation_observed(
            &mut eval_op,
            eval_graph,
            metrics,
            Some(ctx.pivot_scope),
            observer,
        )
        .await?;
        let analyzed_graph = analyzed.graph();
        let PlanRoot::Relation(analyzed_root) = analyzed_graph.root() else {
            return Err(PlanServiceError::InvalidInput(
                "failed to evaluate pivot value expressions".to_string(),
            ));
        };
        let proj_items = match analyzed_graph.relation(analyzed_root).map(|r| &r.kind) {
            Some(RelationKind::Project(project)) => &project.items,
            _ => {
                return Err(PlanServiceError::InvalidInput(
                    "failed to evaluate pivot value expressions".to_string(),
                ));
            }
        };

        let mut scalars = Vec::with_capacity(proj_items.len());
        for item in proj_items {
            let SelectItem::Expression { expression, .. } = item else {
                return Err(PlanServiceError::InvalidInput(
                    "pivot value must be a foldable constant expression".to_string(),
                ));
            };
            if !expression_is_foldable_constant(analyzed_graph, *expression) {
                return Err(PlanServiceError::InvalidInput(
                    "pivot value must be a foldable constant expression".to_string(),
                ));
            }
            let scalar = match evaluate_constant_expression(
                analyzed_graph,
                *expression,
                eval_op.kernels.as_ref(),
                &eval_op.registry,
            ) {
                ConstantEvalOutcome::Value(s) => s,
                ConstantEvalOutcome::Error(err) => return Err(err),
                ConstantEvalOutcome::NotFoldable => {
                    return Err(PlanServiceError::InvalidInput(
                        "pivot value must be a foldable constant expression".to_string(),
                    ));
                }
            };
            scalars.push(scalar);
        }
        drop(eval_op);
        scalars
    };

    let mut resolved = Vec::with_capacity(explicit_aliases.len());
    for (i, explicit_alias) in explicit_aliases.into_iter().enumerate() {
        let start = i * column_arity;
        let end = start + column_arity;
        if end > flat_scalars.len() {
            return Err(PlanServiceError::InvalidInput(
                "failed to evaluate pivot value expressions".to_string(),
            ));
        }
        let raw_tuple = flat_scalars[start..end].to_vec();
        let alias = format_pivot_tuple_alias(&raw_tuple, explicit_alias)?;
        let casted = cast_pivot_tuple(raw_tuple, ctx.pivot_col_types)?;
        resolved.push((casted, alias));
    }
    Ok(resolved)
}

fn cast_pivot_tuple(
    tuple: Vec<ScalarValue>,
    pivot_col_types: &[arrow_schema::DataType],
) -> PlanServiceResult<Vec<ScalarValue>> {
    let mut casted = Vec::with_capacity(tuple.len());
    for (scalar, col_type) in tuple.into_iter().zip(pivot_col_types.iter()) {
        if scalar.is_null() {
            casted.push(ScalarValue::try_from(col_type).unwrap_or(ScalarValue::Null));
        } else {
            let val = scalar
                .cast_to(col_type)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            casted.push(val);
        }
    }
    Ok(casted)
}

fn format_pivot_tuple_alias(
    scalars: &[ScalarValue],
    explicit_alias: Option<String>,
) -> PlanServiceResult<String> {
    if let Some(alias) = explicit_alias {
        return Ok(alias);
    }
    if scalars.len() == 1 {
        return format_spark_pivot_value_alias(&scalars[0]);
    }
    let mut parts = Vec::with_capacity(scalars.len());
    for s in scalars {
        parts.push(format_spark_pivot_value_alias(s)?);
    }
    Ok(format!("{{{}}}", parts.join(", ")))
}

fn format_spark_pivot_value_alias(scalar: &ScalarValue) -> PlanServiceResult<String> {
    if scalar.is_null() {
        return Ok("null".to_string());
    }
    let array = scalar
        .to_array()
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let formatter = ArrayFormatter::try_new(array.as_ref(), &FormatOptions::default())
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    formatter
        .value(0)
        .try_to_string()
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))
}

fn pack_pivot_resolution(
    pivot_col_types: &[arrow_schema::DataType],
    aggregate_names: &[String],
    uses_pivot_first: bool,
    resolved_pairs: &[(Vec<ScalarValue>, String)],
) -> PlanServiceResult<ExternalPivotResolution> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let mut values = ValueStore::new();

    let mut portable_col_types = Vec::with_capacity(pivot_col_types.len());
    for dt in pivot_col_types {
        portable_col_types.push(data_type_from_arrow(&mut symbols, &mut data_types, dt)?);
    }
    let mut portable_agg_names = Vec::with_capacity(aggregate_names.len());
    for name in aggregate_names {
        portable_agg_names.push(symbols.intern(name).map_err(PlanBackendError::from)?);
    }
    let mut portable_values = Vec::with_capacity(resolved_pairs.len());
    for (tuple, alias_str) in resolved_pairs {
        let alias = symbols.intern(alias_str).map_err(PlanBackendError::from)?;
        let mut tvs = Vec::with_capacity(tuple.len());
        for scalar in tuple {
            let tv = scalar_to_typed_value(&mut symbols, &mut data_types, &mut values, scalar)?;
            tvs.push(tv);
        }
        portable_values.push(ResolvedPivotValue { values: tvs, alias });
    }
    Ok(ExternalPivotResolution {
        symbols,
        data_types,
        values,
        pivot_col_types: portable_col_types,
        aggregate_names: portable_agg_names,
        uses_pivot_first,
        pivot_values: portable_values,
    })
}
async fn resolve_stat_summary_schema(
    op: &PlanningOperation,
    pivot_scope: ScopeId,
    fragment: &PlanGraph,
    input: RelationId,
    metrics: &mut PlanningMetrics,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<ExternalPivotResolution> {
    let mut input_graph = fragment.clone();
    input_graph
        .set_relation_root(input)
        .map_err(PlanBackendError::from)?;
    let mut input_graph = input_graph.compact().map_err(PlanBackendError::from)?;
    let mut sub_op = op.child_with_pinned_resources();
    input_graph.set_operation_id(sub_op.eval_context.operation_id);
    let analyzed = analyze_graph_with_operation_observed(
        &mut sub_op,
        input_graph,
        metrics,
        Some(pivot_scope),
        observer,
    )
    .await?;
    let schema = analyzed_relation_arrow_schema(analyzed.graph())?;
    drop(sub_op);

    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let mut aggregate_names = Vec::with_capacity(schema.fields().len());
    let mut pivot_col_types = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        aggregate_names.push(
            symbols
                .intern(field.name())
                .map_err(PlanBackendError::from)?,
        );
        pivot_col_types.push(data_type_from_arrow(
            &mut symbols,
            &mut data_types,
            field.data_type(),
        )?);
    }
    Ok(ExternalPivotResolution {
        symbols,
        data_types,
        values: ValueStore::new(),
        pivot_col_types,
        aggregate_names,
        uses_pivot_first: false,
        pivot_values: Vec::new(),
    })
}

async fn resolve_stat_crosstab_values(
    op: &PlanningOperation,
    pivot_scope: ScopeId,
    fragment: &PlanGraph,
    input: RelationId,
    right_column: sail_plan_core::graph::SymbolId,
    metrics: &mut PlanningMetrics,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<ExternalPivotResolution> {
    let mut graph = fragment.clone();
    let col_expr = graph
        .add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(
                sail_plan_core::graph::UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: right_column,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                },
            )),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    let utf8_ty = graph
        .add_data_type(DataType::Utf8)
        .map_err(PlanBackendError::from)?;
    let cast_expr = graph
        .add_expression(Expression::new(
            ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                expression: col_expr,
                target_type: utf8_ty,
                naming: sail_plan_core::graph::CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    let agg_id = graph
        .add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input,
                grouping: vec![cast_expr],
                aggregates: Vec::new(),
                aggregate_aliases: Vec::new(),
                having: None,
                with_grouping_expressions: true,
                mode: AggregateMode::Single,
                limit: None,
                slot_mapping: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    graph
        .set_relation_root(agg_id)
        .map_err(PlanBackendError::from)?;
    let mut distinct_graph = graph.compact().map_err(PlanBackendError::from)?;
    let distinct_op = op.child_with_pinned_resources();
    distinct_graph.set_operation_id(distinct_op.eval_context.operation_id);
    let mut stream = execute_graph_with_operation_observed(
        distinct_op,
        distinct_graph,
        metrics,
        Some(pivot_scope),
        observer,
    )
    .await?;

    let mut distinct_values = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if batch.num_columns() > 0 {
            let col = batch.column(0);
            for row in 0..batch.num_rows() {
                if !col.is_null(row) {
                    let scalar = ScalarValue::try_from_array(col, row)?;
                    if let Some(s) = scalar.try_as_str().flatten()
                        && !distinct_values.iter().any(|existing| existing == s)
                    {
                        distinct_values.push(s.to_string());
                    }
                }
            }
        }
    }

    let mut symbols = SymbolTable::new();
    let mut aggregate_names = Vec::with_capacity(distinct_values.len());
    for val in &distinct_values {
        aggregate_names.push(symbols.intern(val).map_err(PlanBackendError::from)?);
    }
    Ok(ExternalPivotResolution {
        symbols,
        data_types: Vec::new(),
        values: ValueStore::new(),
        pivot_col_types: Vec::new(),
        aggregate_names,
        uses_pivot_first: false,
        pivot_values: Vec::new(),
    })
}
