// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::optimizer::simplify_expressions::{
    ExprSimplifier, SimplifyContext, SimplifyExpressions as DataFusionSimplifyExpressions,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, ScalarValue, TableReference, internal_err,
};
use datafusion_expr::expr::LambdaVariable;
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    AggregateUDF, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF,
    WindowFunctionDefinition, WriteOp, lit,
};
use sail_common_datafusion::array::relabel::relabel_scalar;
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::hll_sketch::HllSketchAgg;
use sail_function::scalar::r#struct::struct_rename::StructRename;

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
                simplify_plan_preserving_nested_nullability(&self.0, plan, config)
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
                let schema = match &plan {
                    LogicalPlan::TableScan(scan) => DFSchema::try_from_qualified_schema(
                        scan.table_name.clone(),
                        &scan.source.schema(),
                    )?,
                    _ => merge_schema(&plan.inputs()),
                };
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
            .transform_data(rewrite_plan_casts)?
            .transform_data(bind_sketch_aggregate_configs)
    }
}

fn has_nullable_nested_field(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => {
            field.is_nullable() || has_nullable_nested_field(field.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| field.is_nullable() || has_nullable_nested_field(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| field.is_nullable() || has_nullable_nested_field(field.data_type())),
        DataType::Dictionary(_, value_type) => has_nullable_nested_field(value_type),
        _ => false,
    }
}

fn is_nested_field_tightening_or_eq(source: &Field, target: &Field) -> bool {
    source.name() == target.name()
        && source.metadata() == target.metadata()
        && (!source.is_nullable() || target.is_nullable())
        && is_nested_nullability_tightening_or_eq(source.data_type(), target.data_type())
}

fn is_nested_nullability_tightening_or_eq(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(sa), DataType::Struct(ta)) => {
            sa.len() == ta.len()
                && sa
                    .iter()
                    .zip(ta.iter())
                    .all(|(sf, tf)| is_nested_field_tightening_or_eq(sf, tf))
        }
        (DataType::List(sf), DataType::List(tf))
        | (DataType::LargeList(sf), DataType::LargeList(tf))
        | (DataType::ListView(sf), DataType::ListView(tf))
        | (DataType::LargeListView(sf), DataType::LargeListView(tf)) => {
            is_nested_field_tightening_or_eq(sf, tf)
        }
        (DataType::FixedSizeList(sf, sn), DataType::FixedSizeList(tf, tn)) => {
            sn == tn && is_nested_field_tightening_or_eq(sf, tf)
        }
        (DataType::Map(sf, ss), DataType::Map(tf, ts)) => {
            ss == ts && is_nested_field_tightening_or_eq(sf, tf)
        }
        (DataType::Union(sa, sm), DataType::Union(ta, tm)) => {
            sm == tm
                && sa.len() == ta.len()
                && sa.iter().zip(ta.iter()).all(|((sid, sf), (tid, tf))| {
                    sid == tid && is_nested_field_tightening_or_eq(sf, tf)
                })
        }
        (DataType::Dictionary(sk, sv), DataType::Dictionary(tk, tv)) => {
            sk == tk && is_nested_nullability_tightening_or_eq(sv, tv)
        }
        (DataType::RunEndEncoded(sr, sv), DataType::RunEndEncoded(tr, tv)) => {
            sr == tr && is_nested_field_tightening_or_eq(sv, tv)
        }
        _ => source == target,
    }
}

fn differs_only_by_nested_nullability(source: &DataType, target: &DataType) -> bool {
    source != target && is_nested_nullability_tightening_or_eq(source, target)
}

fn retype_literal_in_place(expr: &Expr, target_field: &FieldRef) -> Option<Expr> {
    let target_dt = target_field.data_type();
    match expr {
        Expr::Literal(scalar, _) => {
            let retyped = relabel_scalar(scalar, target_dt).ok()?;
            (&retyped.data_type() == target_dt).then(|| {
                let meta = (!target_field.metadata().is_empty())
                    .then(|| FieldMetadata::from(target_field.metadata()));
                Expr::Literal(retyped, meta)
            })
        }
        Expr::Alias(alias) => {
            let inner = retype_literal_in_place(&alias.expr, target_field)?;
            let mut updated = alias.clone();
            updated.expr = Box::new(inner);
            Some(Expr::Alias(updated))
        }
        _ => None,
    }
}

fn restore_nested_type(expr: Expr, current_dt: &DataType, target_field: &FieldRef) -> Expr {
    if !differs_only_by_nested_nullability(current_dt, target_field.data_type()) {
        return expr;
    }
    if let Some(retyped) = retype_literal_in_place(&expr, target_field) {
        return retyped;
    }
    let mut rename = StructRename::new(target_field.data_type().clone());
    if !target_field.metadata().is_empty() {
        rename = rename.with_target_metadata(target_field.metadata());
    }
    ScalarUDF::from(rename).call(vec![expr])
}

fn plan_schema_for_simplify(plan: &LogicalPlan) -> Result<DFSchemaRef> {
    if let LogicalPlan::Dml(dml) = plan
        && let WriteOp::MergeInto(_) = &dml.op
    {
        return Ok(Arc::new(dml.merge_schema()?));
    }
    if !plan.inputs().is_empty() {
        return Ok(Arc::new(merge_schema(&plan.inputs())));
    }
    if let LogicalPlan::TableScan(scan) = plan {
        return Ok(Arc::new(DFSchema::try_from_qualified_schema(
            scan.table_name.clone(),
            &scan.source.schema(),
        )?));
    }
    Ok(Arc::new(DFSchema::empty()))
}

fn may_have_nested_field(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, _) => true,
        DataType::Dictionary(_, value_type) => may_have_nested_field(value_type),
        other => other.is_nested(),
    }
}

fn plan_may_produce_nested_type(plan: &LogicalPlan, schema: &DFSchema) -> Result<bool> {
    if schema
        .fields()
        .iter()
        .any(|f| may_have_nested_field(f.data_type()))
    {
        return Ok(true);
    }
    let mut found = false;
    plan.apply_expressions(|expr| {
        found = expr.exists(|node| {
            Ok(match node {
                Expr::Literal(sv, _) => may_have_nested_field(&sv.data_type()),
                Expr::Cast(c) => may_have_nested_field(c.field.data_type()),
                Expr::TryCast(c) => may_have_nested_field(c.field.data_type()),
                Expr::OuterReferenceColumn(f, _) | Expr::ScalarVariable(f, _) => {
                    may_have_nested_field(f.data_type())
                }
                Expr::Placeholder(p) => p
                    .field
                    .as_ref()
                    .is_some_and(|f| may_have_nested_field(f.data_type())),
                Expr::ScalarSubquery(subq) => subq
                    .subquery
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| may_have_nested_field(f.data_type())),
                Expr::HigherOrderFunction(_) => true,
                Expr::ScalarFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) => {
                    node.get_type(schema)
                        .map_or(true, |dt| may_have_nested_field(&dt))
                }
                _ => false,
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

fn unalias_expr_ref(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

const UNBOUND_LAMBDA_VAR_SENTINEL: &str = "__sail_unbound_lambda_var";

#[derive(Clone, Copy, PartialEq, Eq)]
enum UnboundLambdaScan {
    None,
    Maskable,
    Unmaskable,
}

fn is_lambda_mask_sentinel(col: &Column) -> bool {
    matches!(
        col.relation.as_ref(),
        Some(TableReference::Bare { table }) if table.as_ref() == UNBOUND_LAMBDA_VAR_SENTINEL
    )
}

fn scan_unbound_lambda_vars(expr: &Expr) -> UnboundLambdaScan {
    fn visit<'a>(expr: &'a Expr, bound: &mut Vec<&'a str>) -> UnboundLambdaScan {
        match expr {
            Expr::OuterReferenceColumn(_, col) if is_lambda_mask_sentinel(col) => {
                UnboundLambdaScan::Unmaskable
            }
            Expr::LambdaVariable(lv) => {
                if bound.contains(&lv.name.as_str()) {
                    UnboundLambdaScan::None
                } else if lv.field.is_some() {
                    UnboundLambdaScan::Maskable
                } else {
                    UnboundLambdaScan::Unmaskable
                }
            }
            Expr::Lambda(lambda) => {
                let prev_len = bound.len();
                bound.extend(lambda.params.iter().map(String::as_str));
                let status = visit(&lambda.body, bound);
                bound.truncate(prev_len);
                status
            }
            _ => {
                let mut status = UnboundLambdaScan::None;
                let _ = expr.apply_children(|child| match visit(child, bound) {
                    UnboundLambdaScan::None => Ok(TreeNodeRecursion::Continue),
                    UnboundLambdaScan::Maskable => {
                        status = UnboundLambdaScan::Maskable;
                        Ok(TreeNodeRecursion::Continue)
                    }
                    UnboundLambdaScan::Unmaskable => {
                        status = UnboundLambdaScan::Unmaskable;
                        Ok(TreeNodeRecursion::Stop)
                    }
                });
                status
            }
        }
    }
    visit(expr, &mut Vec::new())
}

fn mask_unbound_lambda_vars(expr: Expr) -> Result<(Expr, Vec<LambdaVariable>)> {
    fn visit(expr: Expr, bound: &mut Vec<String>, saved: &mut Vec<LambdaVariable>) -> Result<Expr> {
        match expr {
            Expr::OuterReferenceColumn(_, ref col) if is_lambda_mask_sentinel(col) => {
                internal_err!("unexpected unbound lambda variable sentinel in expression")
            }
            Expr::LambdaVariable(lv) => {
                if bound.iter().any(|name| name == &lv.name) {
                    return Ok(Expr::LambdaVariable(lv));
                }
                let Some(field) = lv.field.clone() else {
                    return internal_err!(
                        "unbound lambda variable `{}` missing resolved field",
                        lv.name
                    );
                };
                let idx = match saved.iter().position(|existing| existing == &lv) {
                    Some(idx) => idx,
                    None => {
                        let idx = saved.len();
                        saved.push(lv);
                        idx
                    }
                };
                Ok(Expr::OuterReferenceColumn(
                    field,
                    Column::new(Some(UNBOUND_LAMBDA_VAR_SENTINEL), idx.to_string()),
                ))
            }
            Expr::Lambda(mut lambda) => {
                let prev_len = bound.len();
                bound.extend(lambda.params.iter().cloned());
                let body = visit(*lambda.body, bound, saved)?;
                bound.truncate(prev_len);
                *lambda.body = body;
                Ok(Expr::Lambda(lambda))
            }
            other => Ok(other
                .map_children(|child| Ok(Transformed::yes(visit(child, bound, saved)?)))?
                .data),
        }
    }

    let mut bound = Vec::new();
    let mut saved = Vec::new();
    let masked = visit(expr, &mut bound, &mut saved)?;
    Ok((masked, saved))
}

fn unmask_lambda_vars(expr: Expr, saved: &[LambdaVariable]) -> Result<Expr> {
    if saved.is_empty() {
        return Ok(expr);
    }
    Ok(expr
        .transform_up(|node| {
            if let Expr::OuterReferenceColumn(_, ref col) = node
                && is_lambda_mask_sentinel(col)
                && let Ok(idx) = col.name.parse::<usize>()
                && let Some(lv) = saved.get(idx)
            {
                return Ok(Transformed::yes(Expr::LambdaVariable(lv.clone())));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

/// Simplifies expressions in `plan` in a single bottom-up pass while preserving pre-simplification
/// nested child nullability on every nested-producing sub-expression. Constant-folded nested
/// literals are relabeled zero-copy in place so parent constant expressions fold on the same pass.
fn simplify_plan_preserving_nested_nullability(
    df_rule: &DataFusionSimplifyExpressions,
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let schema = plan_schema_for_simplify(&plan)?;
    if !plan_may_produce_nested_type(&plan, schema.as_ref())? {
        return df_rule.rewrite(plan, config);
    }

    let is_join = matches!(plan, LogicalPlan::Join(_));
    let info = SimplifyContext::builder()
        .with_schema(Arc::clone(&schema))
        .with_config_options(config.options())
        .with_query_execution_start_time(config.query_execution_start_time())
        .build();
    let simplifier = ExprSimplifier::new(info).with_canonicalize(!is_join);
    let names = NamePreserver::new(&plan);

    let rewrite_one = |expr: Expr| -> Result<Transformed<Expr>> {
        let name = names.save(&expr);
        let has_hof = expr.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))?;
        let expr = if has_hof {
            expr.resolve_lambda_variables(schema.as_ref())?.data
        } else {
            expr
        };

        let bottom_up = expr.transform_up(|node| {
            if matches!(
                node,
                Expr::Literal(_, _)
                    | Expr::Column(_)
                    | Expr::LambdaVariable(_)
                    | Expr::OuterReferenceColumn(_, _)
                    | Expr::Alias(_)
                    | Expr::Lambda(_)
            ) {
                return Ok(Transformed::no(node));
            }
            let Ok((_, before_field)) = node.to_field(schema.as_ref()) else {
                return Ok(Transformed::no(node));
            };
            if !has_nullable_nested_field(before_field.data_type()) {
                return Ok(Transformed::no(node));
            }
            let (simplifier_input, saved_lambda_vars) = if has_hof {
                match scan_unbound_lambda_vars(&node) {
                    UnboundLambdaScan::None => (node, Vec::new()),
                    UnboundLambdaScan::Unmaskable => return Ok(Transformed::no(node)),
                    UnboundLambdaScan::Maskable => mask_unbound_lambda_vars(node)?,
                }
            } else {
                (node, Vec::new())
            };
            let res = simplifier
                .simplify_with_cycle_count_transformed(simplifier_input)?
                .0;
            let unmasked = unmask_lambda_vars(res.data, &saved_lambda_vars)?;
            if !res.transformed {
                return Ok(Transformed::no(unmasked));
            }
            let restored = match unmasked.get_type(schema.as_ref()) {
                Ok(after_dt) => restore_nested_type(unmasked, &after_dt, &before_field),
                Err(_) => unmasked,
            };
            Ok(Transformed::yes(restored))
        })?;

        let root_already_handled = unalias_expr_ref(&bottom_up.data)
            .to_field(schema.as_ref())
            .is_ok_and(|(_, f)| has_nullable_nested_field(f.data_type()));
        let (data, transformed) = if root_already_handled {
            (bottom_up.data, bottom_up.transformed)
        } else {
            let root = simplifier
                .simplify_with_cycle_count_transformed(bottom_up.data)?
                .0;
            (root.data, bottom_up.transformed || root.transformed)
        };
        Ok(Transformed::new_transformed(
            name.restore(data),
            transformed,
        ))
    };

    let mapped = plan.map_expressions(|expr| {
        if matches!(expr, Expr::GroupingSet(_)) {
            expr.map_children(&rewrite_one)
        } else {
            rewrite_one(expr)
        }
    })?;
    let mut transformed = mapped.transformed;
    let mut plan = mapped.data;

    if matches!(plan, LogicalPlan::Aggregate(_)) {
        let agg_res = df_rule.rewrite(plan, config)?;
        transformed |= agg_res.transformed;
        plan = agg_res.data;
    }

    Ok(Transformed::new_transformed(plan, transformed))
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
