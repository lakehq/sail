// SPDX-License-Identifier: Apache-2.0

//! Session-aware rewriting of temporal casts, comparisons, and finite-offset temporal `RANGE`
//! window `ORDER BY` expressions across logical plans and subqueries.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::Field;
use datafusion::common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, internal_datafusion_err};
use datafusion_expr::expr::{Cast, Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Projection, Subquery, Union, Values, Window};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, MaterializedCte, MaterializedCtePlan};
use sail_common_datafusion::array::record_batch::normalize_field_timestamps_to_utc;
use sail_common_datafusion::metadata::coerce_nested_type;
use sail_common_datafusion::type_coercion::binary_type_coercion::type_union_coercion;
use sail_logical_plan::session_timestamp::{
    SessionTimestampRewriter, extract_timestamp_range_order_timezone,
    is_timestamp_range_order_logical_expr, wrap_timestamp_range_order,
};

use crate::type_coercion::{plan_expression_schema, with_materialized_cte_scan_schema};

/// Rewrites implicit and explicit temporal casts, unwraps bijective-monotone temporal comparisons,
/// marks finite-offset temporal `RANGE` window `ORDER BY` keys, and propagates resulting schema
/// and nullability updates bottom-up across the plan and all nested subqueries.
pub(crate) fn convert_session_timestamp_casts(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    static EMPTY_SCHEMA: LazyLock<DFSchema> = LazyLock::new(DFSchema::empty);
    let rewriter = SessionTimestampRewriter::try_new(config)?;
    Ok(rewrite_plan_bottom_up(plan, &EMPTY_SCHEMA, &rewriter)?.data)
}

#[recursive::recursive]
fn rewrite_plan_bottom_up(
    plan: LogicalPlan,
    external_schema: &DFSchema,
    rewriter: &SessionTimestampRewriter<'_>,
) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = plan {
        static EMPTY_SCHEMA: LazyLock<DFSchema> = LazyLock::new(DFSchema::empty);
        let body = rewrite_plan_bottom_up(Arc::unwrap_or_clone(cte.cte), &EMPTY_SCHEMA, rewriter)?;
        let continuation_input = if body.transformed {
            with_materialized_cte_scan_schema(
                Arc::unwrap_or_clone(cte.continuation),
                cte.id,
                body.data.schema(),
            )?
        } else {
            Arc::unwrap_or_clone(cte.continuation)
        };
        let continuation = rewrite_plan_bottom_up(continuation_input, external_schema, rewriter)?;
        let transformed = body.transformed || continuation.transformed;
        return Ok(Transformed::new_transformed(
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(MaterializedCte {
                cte: Arc::new(body.data),
                continuation: Arc::new(continuation.data),
                ..cte
            })),
            transformed,
        ));
    }

    let children_result =
        plan.map_children(|child| rewrite_plan_bottom_up(child, external_schema, rewriter))?;
    let children_changed = children_result.transformed;
    let plan = children_result.data;

    let expr_result = if children_changed || needs_node_expr_rewrite(&plan, external_schema)? {
        let schema = plan_expression_schema(&plan, external_schema)?;
        let name_preserver = NamePreserver::new(&plan);
        let rewrite_one = |expr: Expr| -> Result<Transformed<Expr>> {
            let saved_name = name_preserver.save(&expr);
            let subq_rewritten = rewrite_subqueries_in_expr(expr, &schema, rewriter)?;
            let subq_changed = subq_rewritten.transformed;
            let expr_rewritten = rewriter.rewrite_expr(subq_rewritten.data, &schema)?;
            let changed = subq_changed || expr_rewritten.transformed;
            Ok(Transformed::new_transformed(
                saved_name.restore(expr_rewritten.data),
                changed,
            ))
        };
        plan.map_expressions(|expr| {
            if let Expr::GroupingSet(_) = &expr {
                expr.map_children(rewrite_one)
            } else {
                rewrite_one(expr)
            }
        })?
    } else {
        Transformed::no(plan)
    };

    let mut any_changed = children_changed || expr_result.transformed;
    let mut plan = expr_result.data;

    if let LogicalPlan::Window(window) = plan {
        let (window, window_synced) = sync_window_timestamp_range_order(window)?;
        any_changed |= window_synced;
        plan = LogicalPlan::Window(window);
    }

    if !any_changed {
        return Ok(Transformed::no(plan));
    }

    let plan = match plan {
        LogicalPlan::Values(values) => LogicalPlan::Values(recompute_values_schema(values)?),
        LogicalPlan::Union(union_plan) => LogicalPlan::Union(recompute_union_schema(union_plan)?),
        other => other.recompute_schema()?,
    };

    Ok(Transformed::yes(plan))
}

fn needs_node_expr_rewrite(plan: &LogicalPlan, external_schema: &DFSchema) -> Result<bool> {
    if matches!(plan, LogicalPlan::Window(_)) {
        return Ok(true);
    }
    let has_external = !external_schema.fields().is_empty();
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|e| {
            found = matches!(
                e,
                Expr::Cast(_)
                    | Expr::TryCast(_)
                    | Expr::WindowFunction(_)
                    | Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
            ) || (has_external && matches!(e, Expr::OuterReferenceColumn(_, _)));
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

fn rewrite_subqueries_in_expr(
    expr: Expr,
    schema: &DFSchema,
    rewriter: &SessionTimestampRewriter<'_>,
) -> Result<Transformed<Expr>> {
    expr.transform_up(|e| match e {
        Expr::OuterReferenceColumn(field, col) => {
            if let Ok((_, ext_field)) = schema.qualified_field_from_column(&col)
                && ext_field.as_ref() != field.as_ref()
            {
                return Ok(Transformed::yes(Expr::OuterReferenceColumn(
                    Arc::clone(ext_field),
                    col,
                )));
            }
            Ok(Transformed::no(Expr::OuterReferenceColumn(field, col)))
        }
        Expr::ScalarSubquery(Subquery {
            subquery,
            outer_ref_columns,
            spans,
        }) => {
            let sub_res = rewrite_plan_bottom_up(Arc::unwrap_or_clone(subquery), schema, rewriter)?;
            let (outer_ref_columns, refs_changed) = refresh_outer_refs(outer_ref_columns, schema);
            let changed = sub_res.transformed || refs_changed;
            Ok(Transformed::new_transformed(
                Expr::ScalarSubquery(Subquery {
                    subquery: Arc::new(sub_res.data),
                    outer_ref_columns,
                    spans,
                }),
                changed,
            ))
        }
        Expr::Exists(Exists { subquery, negated }) => {
            let sub_res =
                rewrite_plan_bottom_up(Arc::unwrap_or_clone(subquery.subquery), schema, rewriter)?;
            let (outer_ref_columns, refs_changed) =
                refresh_outer_refs(subquery.outer_ref_columns, schema);
            let changed = sub_res.transformed || refs_changed;
            Ok(Transformed::new_transformed(
                Expr::Exists(Exists {
                    subquery: Subquery {
                        subquery: Arc::new(sub_res.data),
                        outer_ref_columns,
                        spans: subquery.spans,
                    },
                    negated,
                }),
                changed,
            ))
        }
        Expr::InSubquery(InSubquery {
            expr,
            subquery,
            negated,
        }) => {
            let sub_res =
                rewrite_plan_bottom_up(Arc::unwrap_or_clone(subquery.subquery), schema, rewriter)?;
            let (outer_ref_columns, refs_changed) =
                refresh_outer_refs(subquery.outer_ref_columns, schema);
            let changed = sub_res.transformed || refs_changed;
            Ok(Transformed::new_transformed(
                Expr::InSubquery(InSubquery::new(
                    expr,
                    Subquery {
                        subquery: Arc::new(sub_res.data),
                        outer_ref_columns,
                        spans: subquery.spans,
                    },
                    negated,
                )),
                changed,
            ))
        }
        Expr::SetComparison(SetComparison {
            expr,
            subquery,
            op,
            quantifier,
        }) => {
            let sub_res =
                rewrite_plan_bottom_up(Arc::unwrap_or_clone(subquery.subquery), schema, rewriter)?;
            let (outer_ref_columns, refs_changed) =
                refresh_outer_refs(subquery.outer_ref_columns, schema);
            let changed = sub_res.transformed || refs_changed;
            Ok(Transformed::new_transformed(
                Expr::SetComparison(SetComparison::new(
                    expr,
                    Subquery {
                        subquery: Arc::new(sub_res.data),
                        outer_ref_columns,
                        spans: subquery.spans,
                    },
                    op,
                    quantifier,
                )),
                changed,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
}

fn refresh_outer_refs(outer_refs: Vec<Expr>, schema: &DFSchema) -> (Vec<Expr>, bool) {
    let mut changed = false;
    let updated = outer_refs
        .into_iter()
        .map(|e| match e {
            Expr::OuterReferenceColumn(field, col) => {
                if let Ok((_, ext_field)) = schema.qualified_field_from_column(&col)
                    && ext_field.as_ref() != field.as_ref()
                {
                    changed = true;
                    Expr::OuterReferenceColumn(Arc::clone(ext_field), col)
                } else {
                    Expr::OuterReferenceColumn(field, col)
                }
            }
            other => other,
        })
        .collect();
    (updated, changed)
}

/// Ensures that when any window expression in a `LogicalPlan::Window` node wraps `order_by[0]` in
/// `TimestampRangeOrder`, sibling window expressions sharing that node wrap `order_by[0]`
/// identically so `Window::try_new` and physical `WindowAggExec` see a uniform sort key.
fn sync_window_timestamp_range_order(mut window: Window) -> Result<(Window, bool)> {
    let mut marker_tz = None;
    for expr in &window.window_expr {
        let _ = expr.apply(|e| {
            if let Expr::WindowFunction(wf) = e
                && let Some(first_sort) = wf.params.order_by.first()
                && let Some(tz_opt) = extract_timestamp_range_order_timezone(&first_sort.expr)
            {
                marker_tz = Some(tz_opt);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if marker_tz.is_some() {
            break;
        }
    }
    let Some(tz_opt) = marker_tz else {
        return Ok((window, false));
    };

    let mut changed = false;
    let plan_for_names = LogicalPlan::Window(window.clone());
    let name_preserver = NamePreserver::new(&plan_for_names);
    window.window_expr = window
        .window_expr
        .into_iter()
        .map(|expr| {
            let saved = name_preserver.save(&expr);
            let res = expr.transform_up(|mut e| {
                if let Expr::WindowFunction(ref mut wf) = e
                    && let Some(first_sort) = wf.params.order_by.first_mut()
                    && !is_timestamp_range_order_logical_expr(&first_sort.expr)
                {
                    let inner =
                        std::mem::replace(&mut first_sort.expr, datafusion_expr::lit(false));
                    first_sort.expr = wrap_timestamp_range_order(inner, tz_opt.clone());
                    changed = true;
                    return Ok(Transformed::yes(e));
                }
                Ok(Transformed::no(e))
            })?;
            Ok(saved.restore(res.data))
        })
        .collect::<Result<Vec<_>>>()?;

    Ok((window, changed))
}

fn recompute_values_schema(mut values: Values) -> Result<Values> {
    if values.values.is_empty() {
        return Ok(values);
    }
    let empty_df = DFSchema::empty();
    let num_cols = values.schema.fields().len();
    let mut new_qualified_fields = Vec::with_capacity(num_cols);

    for (col_idx, (qualifier, orig_field)) in values.schema.iter().enumerate() {
        let mut col_nullable = orig_field.is_nullable();
        let mut cell_types = Vec::with_capacity(values.values.len());
        for row in &values.values {
            let cell = row.get(col_idx).ok_or_else(|| {
                internal_datafusion_err!(
                    "Values row has {} columns, expected at least {}",
                    row.len(),
                    col_idx + 1
                )
            })?;
            let (_, cell_field) = cell.to_field(&empty_df)?;
            col_nullable |= cell_field.is_nullable();
            cell_types.push(cell_field.data_type().clone());
        }

        let normalized_orig = normalize_field_timestamps_to_utc(orig_field);
        let first_dt = cell_types
            .first()
            .cloned()
            .unwrap_or_else(|| normalized_orig.data_type().clone());
        let mut base_dt = cell_types
            .iter()
            .skip(1)
            .try_fold(first_dt, |acc, dt| type_union_coercion(&acc, dt))
            .unwrap_or_else(|| normalized_orig.data_type().clone());
        if base_dt.is_null() && !normalized_orig.data_type().is_null() {
            base_dt = normalized_orig.data_type().clone();
        }
        let cell_refs = cell_types.iter().collect::<Vec<_>>();
        let unified_dt = coerce_nested_type(base_dt, &cell_refs)?;

        for row in &mut values.values {
            if let Some(cell) = row.get_mut(col_idx) {
                let cell_dt = cell.get_type(&empty_df)?;
                if cell_dt != unified_dt {
                    let prev = std::mem::replace(cell, datafusion_expr::lit(false));
                    *cell = Expr::Cast(Cast::new(Box::new(prev), unified_dt.clone()));
                }
            }
        }

        let mut new_field = Field::new(orig_field.name(), unified_dt, col_nullable);
        new_field.set_metadata(orig_field.metadata().clone());
        new_qualified_fields.push((qualifier.cloned(), Arc::new(new_field)));
    }

    values.schema = Arc::new(DFSchema::new_with_metadata(
        new_qualified_fields,
        values.schema.metadata().clone(),
    )?);
    Ok(values)
}

fn recompute_union_schema(union_plan: Union) -> Result<Union> {
    if union_plan.inputs.is_empty() {
        return Ok(union_plan);
    }
    let num_cols = union_plan.schema.fields().len();
    let mut new_qualified_fields = Vec::with_capacity(num_cols);

    for (col_idx, (qualifier, orig_field)) in union_plan.schema.iter().enumerate() {
        let mut col_nullable = orig_field.is_nullable();
        let mut branch_types = Vec::with_capacity(union_plan.inputs.len());
        for input in &union_plan.inputs {
            let branch_field = input.schema().fields().get(col_idx).ok_or_else(|| {
                internal_datafusion_err!(
                    "Union input has {} fields, expected {}",
                    input.schema().fields().len(),
                    num_cols
                )
            })?;
            col_nullable |= branch_field.is_nullable();
            branch_types.push(branch_field.data_type().clone());
        }

        let normalized_orig = normalize_field_timestamps_to_utc(orig_field);
        let first_dt = branch_types
            .first()
            .cloned()
            .unwrap_or_else(|| normalized_orig.data_type().clone());
        let base_dt = branch_types
            .iter()
            .skip(1)
            .try_fold(first_dt, |acc, dt| type_union_coercion(&acc, dt))
            .unwrap_or_else(|| normalized_orig.data_type().clone());
        let branch_refs = branch_types.iter().collect::<Vec<_>>();
        let unified_dt = coerce_nested_type(base_dt, &branch_refs)?;

        let mut new_field = Field::new(orig_field.name(), unified_dt, col_nullable);
        new_field.set_metadata(orig_field.metadata().clone());
        new_qualified_fields.push((qualifier.cloned(), Arc::new(new_field)));
    }

    let new_schema = Arc::new(DFSchema::new_with_metadata(
        new_qualified_fields,
        union_plan.schema.metadata().clone(),
    )?);

    let new_inputs = union_plan
        .inputs
        .into_iter()
        .map(|input| {
            let needs_cast = input
                .schema()
                .fields()
                .iter()
                .zip(new_schema.fields().iter())
                .any(|(src_f, dst_f)| src_f.data_type() != dst_f.data_type());
            if !needs_cast {
                return Ok(input);
            }
            let exprs = (0..num_cols)
                .map(|i| {
                    let (q, src_f) = input.schema().qualified_field(i);
                    let dst_f = new_schema.field(i);
                    let col_expr = Expr::Column(Column::from((q, src_f)));
                    let expr = if src_f.data_type() != dst_f.data_type() {
                        Expr::Cast(Cast::new(Box::new(col_expr), dst_f.data_type().clone()))
                    } else {
                        col_expr
                    };
                    expr.alias(dst_f.name())
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs, input,
            )?)))
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Union {
        inputs: new_inputs,
        schema: new_schema,
    })
}
