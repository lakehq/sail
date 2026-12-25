// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::optimizer::simplify_expressions::{
    ExprSimplifier, SimplifyExpressions as DataFusionSimplifyExpressions,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{Alias, Cast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Extension, Projection};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    AggregateUDF, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, WindowFunctionDefinition,
    WriteOp, lit,
};
use sail_common_datafusion::array::relabel::{
    can_relabel_allowing_dropped_type_metadata, relabel_array,
};
use sail_common_datafusion::utils::scalar::scalar_from_array;
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::hll_sketch::HllSketchAgg;
use sail_logical_plan::row_level::RowLevelWriteNode;

use crate::nested_cast::rewrite_plan_casts;

/// Extend the existing simplification pass with exact numeric widening comparisons.
#[derive(Debug, Default)]
pub struct SimplifyExpressions(DataFusionSimplifyExpressions);

impl OptimizerRule for SimplifyExpressions {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Folding first exposes constants written as casts or constant expressions.
        rewrite_plan_casts(plan)?
            .transform_data(|plan| {
                let ansi_mode = sail_common_datafusion::session::time_zone::session_ansi_mode(
                    &config.options(),
                );
                crate::short_circuit::insert_short_circuit_barriers_node(plan, ansi_mode)
            })?
            .transform_data(|plan| {
                let ansi_mode = sail_common_datafusion::session::time_zone::session_ansi_mode(
                    &config.options(),
                );
                let orig_nested_fields = capture_projection_nested_fields(&plan);
                self.0
                    .rewrite(plan, config)?
                    .transform_data(|plan| {
                        let pruned =
                            crate::short_circuit::prune_infallible_barriers_node(plan, ansi_mode)?;
                        if !pruned.transformed {
                            return Ok(pruned);
                        }
                        let resimplified = self.0.rewrite(pruned.data, config)?;
                        Ok(Transformed::yes(resimplified.data))
                    })?
                    .transform_data(|plan| simplify_row_level_commit_predicates(plan, config))?
                    .transform_data(|plan| {
                        restore_projection_nested_types(plan, orig_nested_fields)
                    })?
                    .transform_data(collapse_single_tick_preimages)?
                    .transform_data(sync_explicit_cast_nullability)
            })?
            .transform_data(|plan| {
                let mut candidate = false;
                plan.apply_expressions(|expr| {
                    candidate = expr.exists(|expr| {
                        let Expr::BinaryExpr(binary) = expr else {
                            return Ok(false);
                        };
                        let pair = |value: &Expr, literal: &Expr| {
                            matches!(value, Expr::Cast(_) | Expr::TryCast(_))
                                && matches!(
                                    literal,
                                    Expr::Literal(
                                        ScalarValue::Float32(_) | ScalarValue::Float64(_),
                                        _
                                    )
                                )
                        };
                        Ok(pair(&binary.left, &binary.right) || pair(&binary.right, &binary.left))
                    })?;
                    Ok(if candidate {
                        TreeNodeRecursion::Stop
                    } else {
                        TreeNodeRecursion::Continue
                    })
                })?;
                if !candidate {
                    return Ok(Transformed::no(plan));
                }
                let schema = plan_expr_schema(&plan)?;
                let names = NamePreserver::new(&plan);
                let rewrite = |expr: Expr| {
                    let name = names.save(&expr);
                    expr.transform_up(|expr| unwrap_comparison(expr, &schema))
                        .map(|result| result.update_data(|expr| name.restore(expr)))
                };
                plan.map_expressions(|expr| {
                    if matches!(expr, Expr::GroupingSet(_)) {
                        expr.map_children(rewrite)
                    } else {
                        rewrite(expr)
                    }
                })
            })?
            .transform_data(bind_sketch_aggregate_configs)
    }
}

pub(crate) fn plan_expr_schema(plan: &LogicalPlan) -> Result<DFSchema> {
    if let LogicalPlan::Dml(dml) = plan
        && let WriteOp::MergeInto(_) = &dml.op
    {
        dml.merge_schema()
    } else if !plan.inputs().is_empty() {
        Ok(merge_schema(&plan.inputs()))
    } else if let LogicalPlan::TableScan(scan) = plan {
        DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())
    } else {
        Ok(DFSchema::empty())
    }
}

pub(crate) fn is_single_tick_interval(lo: &ScalarValue, hi: &ScalarValue) -> bool {
    match (lo, hi) {
        (ScalarValue::Date32(Some(a)), ScalarValue::Date32(Some(b)))
        | (ScalarValue::Time32Second(Some(a)), ScalarValue::Time32Second(Some(b)))
        | (ScalarValue::Time32Millisecond(Some(a)), ScalarValue::Time32Millisecond(Some(b))) => {
            a.checked_add(1) == Some(*b)
        }
        (ScalarValue::Date64(Some(a)), ScalarValue::Date64(Some(b)))
        | (ScalarValue::Time64Microsecond(Some(a)), ScalarValue::Time64Microsecond(Some(b)))
        | (ScalarValue::Time64Nanosecond(Some(a)), ScalarValue::Time64Nanosecond(Some(b)))
        | (ScalarValue::TimestampSecond(Some(a), _), ScalarValue::TimestampSecond(Some(b), _))
        | (
            ScalarValue::TimestampMillisecond(Some(a), _),
            ScalarValue::TimestampMillisecond(Some(b), _),
        )
        | (
            ScalarValue::TimestampMicrosecond(Some(a), _),
            ScalarValue::TimestampMicrosecond(Some(b), _),
        )
        | (
            ScalarValue::TimestampNanosecond(Some(a), _),
            ScalarValue::TimestampNanosecond(Some(b), _),
        ) => a.checked_add(1) == Some(*b),
        _ => false,
    }
}

fn extract_single_tick_bound(
    bin: &BinaryExpr,
    expected_op: Operator,
) -> Option<(&Expr, &ScalarValue)> {
    if bin.op == expected_op
        && let Expr::Literal(sv, _) = bin.right.as_ref()
    {
        return Some((bin.left.as_ref(), sv));
    }
    let flipped = match expected_op {
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        _ => return None,
    };
    if bin.op == flipped
        && let Expr::Literal(sv, _) = bin.left.as_ref()
    {
        return Some((bin.right.as_ref(), sv));
    }
    None
}

fn try_collapse_single_tick_binary(expr: &Expr) -> Option<Expr> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    let (Expr::BinaryExpr(lhs), Expr::BinaryExpr(rhs)) = (left.as_ref(), right.as_ref()) else {
        return None;
    };
    match op {
        Operator::And => {
            let ((e1, lo), (e2, hi)) = extract_single_tick_bound(lhs, Operator::GtEq)
                .zip(extract_single_tick_bound(rhs, Operator::Lt))
                .or_else(|| {
                    extract_single_tick_bound(rhs, Operator::GtEq)
                        .zip(extract_single_tick_bound(lhs, Operator::Lt))
                })?;
            (e1 == e2 && !e1.is_volatile() && is_single_tick_interval(lo, hi))
                .then(|| e1.clone().eq(lit(lo.clone())))
        }
        Operator::Or => {
            let ((e1, lo), (e2, hi)) = extract_single_tick_bound(lhs, Operator::Lt)
                .zip(extract_single_tick_bound(rhs, Operator::GtEq))
                .or_else(|| {
                    extract_single_tick_bound(rhs, Operator::Lt)
                        .zip(extract_single_tick_bound(lhs, Operator::GtEq))
                })?;
            (e1 == e2 && !e1.is_volatile() && is_single_tick_interval(lo, hi))
                .then(|| e1.clone().not_eq(lit(lo.clone())))
        }
        _ => None,
    }
}

/// Collapses half-open single-tick preimages `(e >= w AND e < w + 1)` into `e = w` (and
/// `(e < w OR e >= w + 1)` into `e != w`) after DataFusion's `udf_preimage` expansion so
/// Parquet Bloom filter (`SBFL`), dictionary equality pushdown, and equijoin extraction apply.
fn collapse_single_tick_preimages(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut candidate = false;
    plan.apply_expressions(|expr| {
        candidate = expr.exists(|e| Ok(try_collapse_single_tick_binary(e).is_some()))?;
        Ok(if candidate {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !candidate {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    let rewrite = |expr: Expr| {
        let name = names.save(&expr);
        expr.transform_up(|e| match try_collapse_single_tick_binary(&e) {
            Some(collapsed) => Ok(Transformed::yes(collapsed)),
            None => Ok(Transformed::no(e)),
        })
        .map(|res| res.update_data(|e| name.restore(e)))
    };
    plan.map_expressions(|expr| {
        if matches!(expr, Expr::GroupingSet(_)) {
            expr.map_children(rewrite)
        } else {
            rewrite(expr)
        }
    })
}

fn is_explicit_cast_target(field: &Field) -> bool {
    !(field.name().is_empty() && field.is_nullable() && field.metadata().is_empty())
}

fn sync_explicit_cast_field(field: FieldRef, inner: &Expr, schema: &DFSchema) -> (FieldRef, bool) {
    if is_explicit_cast_target(&field)
        && let Ok(inner_nullable) = inner.nullable(schema)
        && inner_nullable != field.is_nullable()
    {
        let mut synced = field.as_ref().clone().with_nullable(inner_nullable);
        if !is_explicit_cast_target(&synced) {
            synced = synced.with_name("cast");
        }
        return (Arc::new(synced), true);
    }
    (field, false)
}

pub fn sync_explicit_cast_fields_in_expr(
    expr: Expr,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    expr.transform_up(|expr| match expr {
        Expr::Cast(Cast { expr: inner, field }) => {
            let (field, changed) = sync_explicit_cast_field(field, &inner, schema);
            Ok(Transformed::new_transformed(
                Expr::Cast(Cast::new_from_field(inner, field)),
                changed,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
}

fn sync_explicit_cast_nullability(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Extension(ref ext) = plan
        && let Some(node) = ext.node.as_any().downcast_ref::<RowLevelWriteNode>()
    {
        let res = node.map_commit_predicates(|expr, schema| {
            Ok(sync_explicit_cast_fields_in_expr(expr, schema)?.data)
        })?;
        return if res.transformed {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(res.data),
            })))
        } else {
            Ok(Transformed::no(plan))
        };
    }
    let mut has_explicit_cast = false;
    plan.apply_expressions(|expr| {
        has_explicit_cast = expr.exists(|e| {
            Ok(matches!(
                e,
                Expr::Cast(Cast { field, .. }) if is_explicit_cast_target(field)
            ))
        })?;
        Ok(if has_explicit_cast {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !has_explicit_cast {
        return Ok(Transformed::no(plan));
    }
    let schema = plan_expr_schema(&plan)?;
    let names = NamePreserver::new(&plan);
    let rewrite = |expr: Expr| {
        let name = names.save(&expr);
        sync_explicit_cast_fields_in_expr(expr, &schema)
            .map(|result| result.update_data(|expr| name.restore(expr)))
    };
    plan.map_expressions(|expr| {
        if matches!(expr, Expr::GroupingSet(_)) {
            expr.map_children(rewrite)
        } else {
            rewrite(expr)
        }
    })
}

fn simplify_row_level_commit_predicates(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Extension(ext) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let Some(node) = ext.node.as_any().downcast_ref::<RowLevelWriteNode>() else {
        return Ok(Transformed::no(plan));
    };
    let res = node.map_commit_predicates(|expr, schema| {
        let info = SimplifyContext::builder()
            .with_schema(Arc::clone(schema))
            .with_config_options(config.options())
            .with_query_execution_start_time(config.query_execution_start_time())
            .build();
        let simplified = ExprSimplifier::new(info)
            .with_canonicalize(false)
            .simplify(expr)?;
        let collapsed = simplified
            .transform_up(|e| match try_collapse_single_tick_binary(&e) {
                Some(c) => Ok(Transformed::yes(c)),
                None => Ok(Transformed::no(e)),
            })?
            .data;
        Ok(sync_explicit_cast_fields_in_expr(collapsed, schema)?.data)
    })?;
    if !res.transformed {
        return Ok(Transformed::no(plan));
    }
    Ok(Transformed::yes(LogicalPlan::Extension(Extension {
        node: Arc::new(res.data),
    })))
}

fn is_nested_or_ree(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value) => is_nested_or_ree(value),
        DataType::RunEndEncoded(_, _) => true,
        other => other.is_nested(),
    }
}

fn capture_projection_nested_fields(plan: &LogicalPlan) -> Option<Vec<Option<FieldRef>>> {
    let LogicalPlan::Projection(proj) = plan else {
        return None;
    };
    if !proj
        .schema
        .fields()
        .iter()
        .any(|f| is_nested_or_ree(f.data_type()))
    {
        return None;
    }
    let input_schema = proj.input.schema();
    let fields: Vec<Option<FieldRef>> = proj
        .expr
        .iter()
        .map(|expr| {
            expr.to_field(input_schema)
                .ok()
                .map(|(_, field)| field)
                .filter(|field| is_nested_or_ree(field.data_type()))
        })
        .collect();
    fields.iter().any(Option::is_some).then_some(fields)
}

fn restore_projection_nested_types(
    plan: LogicalPlan,
    orig_nested_fields: Option<Vec<Option<FieldRef>>>,
) -> Result<Transformed<LogicalPlan>> {
    let Some(orig_fields) = orig_nested_fields else {
        return Ok(Transformed::no(plan));
    };
    let LogicalPlan::Projection(proj) = plan else {
        return Ok(Transformed::no(plan));
    };
    if proj.expr.len() != orig_fields.len() {
        return Ok(Transformed::no(LogicalPlan::Projection(proj)));
    }
    let input_schema = proj.input.schema();
    let needs_restore =
        proj.expr
            .iter()
            .zip(&orig_fields)
            .any(|(expr, orig_field)| match orig_field {
                Some(expected) => expr.get_type(input_schema).is_ok_and(|actual| {
                    &actual != expected.data_type()
                        && can_relabel_allowing_dropped_type_metadata(&actual, expected.data_type())
                }),
                None => false,
            });
    if !needs_restore {
        return Ok(Transformed::no(LogicalPlan::Projection(proj)));
    }
    let names = NamePreserver::new_for_projection();
    let new_exprs = proj
        .expr
        .into_iter()
        .zip(orig_fields)
        .map(|(expr, orig_field)| {
            let Some(expected_field) = orig_field else {
                return Ok(expr);
            };
            let (_, actual_field) = expr.to_field(input_schema)?;
            let expected = expected_field.data_type();
            if actual_field.data_type() == expected
                || !can_relabel_allowing_dropped_type_metadata(actual_field.data_type(), expected)
            {
                return Ok(expr);
            }
            let make_cast = |other: Expr| {
                if expected_field.metadata().is_empty() {
                    Expr::Cast(Cast::new(Box::new(other), expected.clone()))
                } else {
                    let target = Arc::new(
                        Field::new("cast", expected.clone(), actual_field.is_nullable())
                            .with_metadata(expected_field.metadata().clone()),
                    );
                    Expr::Cast(Cast::new_from_field(Box::new(other), target))
                }
            };
            let saved_name = (!matches!(expr, Expr::Alias(_))).then(|| names.save(&expr));
            let (inner, alias) = match expr {
                Expr::Alias(Alias {
                    expr,
                    relation,
                    name,
                    metadata,
                }) => (*expr, Some((relation, name, metadata))),
                other => (other, None),
            };
            let restored = match inner {
                Expr::Literal(sv, lit_meta) => {
                    let relabeled = sv
                        .to_array_of_size(1)
                        .and_then(|arr| relabel_array(&arr, expected))
                        .and_then(|arr| scalar_from_array(&arr, 0));
                    match relabeled {
                        Ok(new_sv) if new_sv.data_type() == *expected => {
                            Expr::Literal(new_sv, lit_meta)
                        }
                        _ => make_cast(Expr::Literal(sv, lit_meta)),
                    }
                }
                other => make_cast(other),
            };
            Ok(match (alias, saved_name) {
                (Some((relation, name, metadata)), _) => {
                    restored.alias_qualified_with_metadata(relation, name, metadata)
                }
                (None, Some(saved)) => saved.restore(restored),
                (None, None) => restored,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new(new_exprs, proj.input)?,
    )))
}

fn is_unbound_sketch_udaf(func: &AggregateUDF) -> bool {
    func.inner()
        .downcast_ref::<CountMinSketch>()
        .is_some_and(|udaf| udaf.config().is_none())
        || func
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .is_some_and(|udaf| udaf.lg_config_k().is_none())
}

fn bind_sketch_udaf(func: &AggregateUDF, args: &[Expr]) -> Option<Arc<AggregateUDF>> {
    if let Some(udaf) = func.inner().downcast_ref::<CountMinSketch>() {
        return udaf
            .try_bind_args(args)
            .map(|bound| Arc::new(AggregateUDF::from(bound)));
    }
    if let Some(udaf) = func.inner().downcast_ref::<HllSketchAgg>() {
        return udaf
            .try_bind_args(args)
            .map(|bound| Arc::new(AggregateUDF::from(bound)));
    }
    None
}

fn bind_sketch_expr(expr: Expr) -> Result<Transformed<Expr>> {
    match expr {
        Expr::AggregateFunction(mut agg) => {
            if let Some(bound) = bind_sketch_udaf(&agg.func, &agg.params.args) {
                agg.func = bound;
                Ok(Transformed::yes(Expr::AggregateFunction(agg)))
            } else {
                Ok(Transformed::no(Expr::AggregateFunction(agg)))
            }
        }
        Expr::WindowFunction(mut window) => {
            if let WindowFunctionDefinition::AggregateUDF(ref func) = window.fun
                && let Some(bound) = bind_sketch_udaf(func, &window.params.args)
            {
                window.fun = WindowFunctionDefinition::AggregateUDF(bound);
                Ok(Transformed::yes(Expr::WindowFunction(window)))
            } else {
                Ok(Transformed::no(Expr::WindowFunction(window)))
            }
        }
        other => Ok(Transformed::no(other)),
    }
}

fn bind_sketch_aggregate_configs(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let mut candidate = false;
    plan.apply_expressions(|expr| {
        candidate = expr.exists(|expr| match expr {
            Expr::AggregateFunction(agg) => Ok(is_unbound_sketch_udaf(&agg.func)),
            Expr::WindowFunction(window) => match &window.fun {
                WindowFunctionDefinition::AggregateUDF(func) => Ok(is_unbound_sketch_udaf(func)),
                _ => Ok(false),
            },
            _ => Ok(false),
        })?;
        Ok(if candidate {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !candidate {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    let rewrite = |expr: Expr| {
        let name = names.save(&expr);
        expr.transform_up(bind_sketch_expr)
            .map(|result| result.update_data(|expr| name.restore(expr)))
    };
    plan.map_expressions(|expr| {
        if matches!(expr, Expr::GroupingSet(_)) {
            expr.map_children(rewrite)
        } else {
            rewrite(expr)
        }
    })
}

fn unwrap_comparison(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(binary) = &expr else {
        return Ok(Transformed::no(expr));
    };
    if !matches!(
        binary.op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    ) {
        return Ok(Transformed::no(expr));
    }
    let operands = unwrap_pair(&binary.left, &binary.right, schema).or_else(|| {
        unwrap_pair(&binary.right, &binary.left, schema).map(|(value, literal)| (literal, value))
    });
    match operands {
        Some((left, right)) => Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            binary.op,
            Box::new(right),
        )))),
        None => Ok(Transformed::no(expr)),
    }
}

fn unwrap_pair(cast: &Expr, literal: &Expr, schema: &DFSchema) -> Option<(Expr, Expr)> {
    use datafusion::arrow::datatypes::DataType;

    let (value, target) = match cast {
        Expr::Cast(cast) => (&cast.expr, cast.field.data_type()),
        Expr::TryCast(cast) => {
            // Physical TRY_CAST is nullable even for total casts of nonnullable inputs.
            if !cast.expr.nullable(schema).ok()? {
                return None;
            }
            (&cast.expr, cast.field.data_type())
        }
        _ => return None,
    };
    let Expr::Literal(literal, _) = literal else {
        return None;
    };
    let source = value.get_type(schema).ok()?;
    // Spark's UnwrapCastInBinaryComparison excludes INT->FLOAT and BIGINT->FLOAT/DOUBLE.
    if !matches!(
        (&source, target),
        (DataType::Int8 | DataType::Int16, DataType::Float32)
            | (
                DataType::Int8 | DataType::Int16 | DataType::Int32,
                DataType::Float64
            )
            | (DataType::Float32, DataType::Float64)
    ) || literal.data_type() != *target
    {
        return None;
    }
    // NaN widening can quiet signaling payloads, so a round trip is insufficient
    // to prove that moving a NaN literal preserves its comparison class.
    if !matches!(literal, ScalarValue::Float32(Some(x)) if x.is_finite())
        && !matches!(literal, ScalarValue::Float64(Some(x)) if x.is_finite())
    {
        return None;
    }
    let narrowed = literal.cast_to(&source).ok()?;
    let roundtrip = narrowed.cast_to(target).ok()?;
    let exact = match (literal, roundtrip) {
        (ScalarValue::Float32(Some(a)), ScalarValue::Float32(Some(b))) => {
            a.to_bits() == b.to_bits()
        }
        (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b))) => {
            a.to_bits() == b.to_bits()
        }
        _ => false,
    };
    exact.then(|| (value.as_ref().clone(), lit(narrowed)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Float32Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
    use datafusion_expr::{cast, col, try_cast};

    use super::*;

    fn schema(data_type: DataType) -> Result<DFSchema> {
        DFSchema::try_from(Schema::new(vec![Field::new("x", data_type, true)]))
    }

    #[test]
    fn exact_float_widening_comparisons_preserve_every_operator_and_nulls() -> Result<()> {
        let schema = schema(DataType::Float32)?;
        let raw: ArrayRef = Arc::new(Float32Array::from(vec![
            None,
            Some(f32::NEG_INFINITY),
            Some(f32::from_bits(0xff80_0001)),
            Some(-f32::MAX),
            Some(-1.5),
            Some(-0.0),
            Some(0.0),
            Some(f32::from_bits(1)),
            Some(1.5),
            Some(f32::MAX),
            Some(f32::INFINITY),
            Some(f32::from_bits(0x7f80_0001)),
            Some(f32::from_bits(0x7fc0_0001)),
            Some(f32::from_bits(0x7fc0_0002)),
        ]));
        let batch = RecordBatch::try_new(Arc::new(schema.as_arrow().clone()), vec![raw])?;
        for literal in [
            0.0_f64,
            -0.0,
            1.5,
            -1.5,
            f64::from(f32::from_bits(1)),
            f64::from(f32::MAX),
        ] {
            for op in [
                Operator::Eq,
                Operator::NotEq,
                Operator::Lt,
                Operator::LtEq,
                Operator::Gt,
                Operator::GtEq,
                Operator::IsDistinctFrom,
                Operator::IsNotDistinctFrom,
            ] {
                for reversed in [false, true] {
                    for value in [
                        cast(col("x"), DataType::Float64),
                        try_cast(col("x"), DataType::Float64),
                    ] {
                        let (left, right) = if reversed {
                            (lit(literal), value)
                        } else {
                            (value, lit(literal))
                        };
                        let original =
                            Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)));
                        let optimized = unwrap_comparison(original.clone(), &schema)?;
                        assert!(optimized.transformed, "{original:?}");
                        let evaluate = |expr: &Expr| -> Result<ArrayRef> {
                            create_physical_expr(
                                expr,
                                &schema,
                                &ExecutionProps::new(),
                                &PhysicalPlanningContext::default(),
                            )?
                            .evaluate(&batch)?
                            .into_array(batch.num_rows())
                        };
                        let original_values = evaluate(&original)?;
                        let optimized_values = evaluate(&optimized.data)?;
                        assert_eq!(
                            original_values.as_ref(),
                            optimized_values.as_ref(),
                            "{original:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn exact_integral_widening_literals_and_ineligible_casts() -> Result<()> {
        for (from, to, good, bad) in [
            (
                DataType::Int8,
                DataType::Float32,
                lit(127.0_f32),
                lit(128.0_f32),
            ),
            (
                DataType::Int16,
                DataType::Float32,
                lit(32767.0_f32),
                lit(32768.0_f32),
            ),
            (
                DataType::Int8,
                DataType::Float64,
                lit(-128.0_f64),
                lit(-129.0_f64),
            ),
            (
                DataType::Int16,
                DataType::Float64,
                lit(-32768.0_f64),
                lit(-32769.0_f64),
            ),
            (
                DataType::Int32,
                DataType::Float64,
                lit(f64::from(i32::MAX)),
                lit(f64::from(i32::MAX) + 1.0),
            ),
        ] {
            let schema = schema(from)?;
            let value = cast(col("x"), to);
            assert!(unwrap_pair(&value, &good, &schema).is_some());
            assert!(unwrap_pair(&value, &bad, &schema).is_none());
            let fractional = match good {
                Expr::Literal(ScalarValue::Float32(_), _) => lit(1.5_f32),
                _ => lit(1.5_f64),
            };
            assert!(unwrap_pair(&value, &fractional, &schema).is_none());
        }
        for (from, to) in [
            (DataType::Int32, DataType::Float32),
            (DataType::Int64, DataType::Float32),
            (DataType::Int64, DataType::Float64),
            (DataType::Float64, DataType::Float32),
        ] {
            let schema = schema(from)?;
            let literal = if to == DataType::Float32 {
                lit(1.0_f32)
            } else {
                lit(1.0_f64)
            };
            assert!(unwrap_pair(&cast(col("x"), to), &literal, &schema).is_none());
        }
        let schema = schema(DataType::Float32)?;
        for literal in [
            1.1_f64,
            f64::from(f32::MAX) * 2.0,
            f64::from(f32::from_bits(1)) / 2.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            assert!(
                unwrap_pair(&cast(col("x"), DataType::Float64), &lit(literal), &schema).is_none()
            );
        }
        assert!(
            unwrap_pair(
                &cast(col("x"), DataType::Float64),
                &lit(ScalarValue::Float64(None)),
                &schema,
            )
            .is_none()
        );
        Ok(())
    }
    #[test]
    fn nonnullable_try_cast_comparisons_keep_their_physical_schema() -> Result<()> {
        let schema =
            DFSchema::try_from(Schema::new(vec![Field::new("x", DataType::Float32, false)]))?;
        let original = try_cast(col("x"), DataType::Float64).gt(lit(1.5_f64));
        let optimized = unwrap_comparison(original.clone(), &schema)?;
        assert!(!optimized.transformed);
        let physical = |expr: &Expr| {
            create_physical_expr(
                expr,
                &schema,
                &ExecutionProps::new(),
                &PhysicalPlanningContext::default(),
            )
        };
        assert!(physical(&original)?.nullable(schema.as_arrow())?);
        assert!(physical(&optimized.data)?.nullable(schema.as_arrow())?);
        let ordinary = cast(col("x"), DataType::Float64).gt(lit(1.5_f64));
        let ordinary = unwrap_comparison(ordinary, &schema)?;
        assert!(ordinary.transformed);
        assert!(!physical(&ordinary.data)?.nullable(schema.as_arrow())?);
        Ok(())
    }

    #[test]
    fn binds_count_min_sketch_and_hll_sketch_configs() -> Result<()> {
        use datafusion::optimizer::OptimizerContext;
        use datafusion_expr::{EmptyRelation, LogicalPlanBuilder};
        use sail_function::sketch::DEFAULT_HLL_LG_CONFIG_K as DEFAULT_LG_CONFIG_K;

        let table = EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema(DataType::Int64)?),
        };
        let cms_agg = AggregateUDF::from(CountMinSketch::new()).call(vec![
            col("x"),
            lit(0.1_f64) + lit(0.1_f64),
            lit(0.95_f64),
            lit(42_i32),
        ]);
        let hll_agg = AggregateUDF::from(HllSketchAgg::new()).call(vec![col("x"), lit(14_i32)]);
        let hll_default_agg = AggregateUDF::from(HllSketchAgg::new()).call(vec![col("x")]);
        let invalid_cms = AggregateUDF::from(CountMinSketch::new()).call(vec![
            col("x"),
            lit(-0.1_f64),
            lit(0.95_f64),
            lit(42_i32),
        ]);
        let invalid_hll = AggregateUDF::from(HllSketchAgg::new()).call(vec![col("x"), lit(99_i32)]);

        let agg_plan = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(table.clone()))
            .aggregate(
                Vec::<Expr>::new(),
                vec![cms_agg, hll_agg, hll_default_agg, invalid_cms, invalid_hll],
            )?
            .build()?;
        let optimized = SimplifyExpressions::default()
            .rewrite(agg_plan, &OptimizerContext::new())?
            .data;
        let LogicalPlan::Aggregate(agg) = optimized else {
            return datafusion_common::internal_err!("expected Aggregate plan");
        };
        let funcs: Vec<&AggregateUDF> = agg
            .aggr_expr
            .iter()
            .filter_map(|expr| match expr {
                Expr::AggregateFunction(f) => Some(f.func.as_ref()),
                Expr::Alias(alias) => match alias.expr.as_ref() {
                    Expr::AggregateFunction(f) => Some(f.func.as_ref()),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        let cms = funcs[0]
            .inner()
            .downcast_ref::<CountMinSketch>()
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("expected CountMinSketch")
            })?;
        let cfg = cms
            .config()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected bound config"))?;
        assert_eq!(cfg.eps(), 0.2_f64);
        assert_eq!(cfg.confidence(), 0.95_f64);
        assert_eq!(cfg.seed(), 42);
        assert!(matches!(
            funcs[0].default_value(&DataType::Binary)?,
            ScalarValue::Binary(Some(bytes)) if !bytes.is_empty()
        ));

        let hll = funcs[1]
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected HllSketchAgg"))?;
        assert_eq!(hll.lg_config_k(), Some(14));

        let hll_default = funcs[2]
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected HllSketchAgg"))?;
        assert_eq!(hll_default.lg_config_k(), Some(DEFAULT_LG_CONFIG_K as u8));

        let invalid_cms = funcs[3]
            .inner()
            .downcast_ref::<CountMinSketch>()
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("expected CountMinSketch")
            })?;
        assert_eq!(invalid_cms.config(), None);

        assert!(matches!(
            funcs[1].default_value(&DataType::Binary)?,
            ScalarValue::Binary(Some(bytes)) if !bytes.is_empty()
        ));
        assert!(matches!(
            funcs[2].default_value(&DataType::Binary)?,
            ScalarValue::Binary(Some(bytes)) if !bytes.is_empty()
        ));
        assert!(funcs[3].default_value(&DataType::Binary).is_err());

        let invalid_hll = funcs[4]
            .inner()
            .downcast_ref::<HllSketchAgg>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected HllSketchAgg"))?;
        assert_eq!(invalid_hll.lg_config_k(), None);
        assert!(funcs[4].default_value(&DataType::Binary).is_err());

        // Also verify WindowFunction(AggregateUDF(_)) binding.
        let win_expr = Expr::WindowFunction(Box::new(datafusion_expr::expr::WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(
                CountMinSketch::new(),
            ))),
            vec![col("x"), lit(0.1_f64), lit(0.9_f64), lit(7_i32)],
        )));
        let win_plan = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(table))
            .window(vec![win_expr])?
            .build()?;
        let optimized_win = SimplifyExpressions::default()
            .rewrite(win_plan, &OptimizerContext::new())?
            .data;
        let LogicalPlan::Window(win) = optimized_win else {
            return datafusion_common::internal_err!("expected Window plan");
        };
        let win_cms = match &win.window_expr[0] {
            Expr::WindowFunction(w) => match &w.fun {
                WindowFunctionDefinition::AggregateUDF(f) => {
                    f.inner().downcast_ref::<CountMinSketch>()
                }
                _ => None,
            },
            Expr::Alias(a) => match a.expr.as_ref() {
                Expr::WindowFunction(w) => match &w.fun {
                    WindowFunctionDefinition::AggregateUDF(f) => {
                        f.inner().downcast_ref::<CountMinSketch>()
                    }
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        }
        .ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("expected Window CountMinSketch")
        })?;
        let win_cfg = win_cms.config().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("expected bound window config")
        })?;
        assert_eq!(win_cfg.eps(), 0.1_f64);
        assert_eq!(win_cfg.confidence(), 0.9_f64);
        assert_eq!(win_cfg.seed(), 7);
        Ok(())
    }
}
