// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::optimizer::simplify_expressions::{
    ExprSimplifier, SimplifyContext, SimplifyExpressions as DataFusionSimplifyExpressions,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, DFSchemaRef, Result, ScalarValue};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Aggregate, Distinct, DistinctOn, Projection, Window};
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    AggregateUDF, ArrayFunctionArgument, ArrayFunctionSignature, BinaryExpr, Expr, ExprSchemable,
    LogicalPlan, Operator, ScalarUDF, TypeSignature, WindowFunctionDefinition, WriteOp, lit,
};
use sail_common_datafusion::metadata::{coerced_type_field, overlay_type_metadata};
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::hll_sketch::HllSketchAgg;
use sail_function::scalar::r#struct::struct_rename::{StructRename, retype_scalar_nested_fields};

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
                let pre_output_schema = Arc::clone(plan.schema());
                let simplified = simplify_and_harmonize_plan(&self.0, plan, config)?;
                if !simplified.transformed {
                    return Ok(simplified);
                }
                let plan =
                    restore_plan_output_nested_nullability(simplified.data, &pre_output_schema)?
                        .data;
                Ok(Transformed::yes(plan))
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

fn union_nested_field_nullability(a: &Field, b: &Field) -> Option<FieldRef> {
    if a.name() != b.name() || a.metadata() != b.metadata() {
        return None;
    }
    let dt = union_nested_nullability(a.data_type(), b.data_type())?;
    Some(Arc::new(
        Field::new(a.name(), dt, a.is_nullable() || b.is_nullable())
            .with_metadata(a.metadata().clone()),
    ))
}

fn union_nested_nullability(a: &DataType, b: &DataType) -> Option<DataType> {
    if a == b {
        return Some(a.clone());
    }
    match (a, b) {
        (DataType::Struct(fa), DataType::Struct(fb)) if fa.len() == fb.len() => {
            let fields = fa
                .iter()
                .zip(fb.iter())
                .map(|(sa, sb)| union_nested_field_nullability(sa, sb))
                .collect::<Option<Vec<_>>>()?;
            Some(DataType::Struct(fields.into()))
        }
        (DataType::List(fa), DataType::List(fb)) => {
            Some(DataType::List(union_nested_field_nullability(fa, fb)?))
        }
        (DataType::LargeList(fa), DataType::LargeList(fb)) => {
            Some(DataType::LargeList(union_nested_field_nullability(fa, fb)?))
        }
        (DataType::FixedSizeList(fa, sa), DataType::FixedSizeList(fb, sb)) if sa == sb => Some(
            DataType::FixedSizeList(union_nested_field_nullability(fa, fb)?, *sa),
        ),
        (DataType::ListView(fa), DataType::ListView(fb)) => {
            Some(DataType::ListView(union_nested_field_nullability(fa, fb)?))
        }
        (DataType::LargeListView(fa), DataType::LargeListView(fb)) => Some(
            DataType::LargeListView(union_nested_field_nullability(fa, fb)?),
        ),
        (DataType::Map(fa, sa), DataType::Map(fb, sb)) if sa == sb => {
            Some(DataType::Map(union_nested_field_nullability(fa, fb)?, *sa))
        }
        (DataType::Dictionary(ka, va), DataType::Dictionary(kb, vb)) if ka == kb => Some(
            DataType::Dictionary(ka.clone(), Box::new(union_nested_nullability(va, vb)?)),
        ),
        (DataType::RunEndEncoded(ra, va), DataType::RunEndEncoded(rb, vb)) if ra == rb => Some(
            DataType::RunEndEncoded(Arc::clone(ra), union_nested_field_nullability(va, vb)?),
        ),
        _ => None,
    }
}

fn union_all_nested_nullability(types: &[DataType]) -> Option<DataType> {
    let first = types.first()?;
    if !first.is_nested() {
        return None;
    }
    let mut acc = first.clone();
    for dt in types.iter().skip(1) {
        acc = union_nested_nullability(&acc, dt)?;
    }
    types.iter().any(|dt| dt != &acc).then_some(acc)
}

fn retype_literal_in_place(
    expr: &Expr,
    target_dt: &DataType,
    target_field: Option<&FieldRef>,
) -> Option<Expr> {
    match expr {
        Expr::Literal(scalar, lit_meta) => {
            let retyped = retype_scalar_nested_fields(scalar, target_dt).ok()?;
            (&retyped.data_type() == target_dt).then(|| {
                let meta = match target_field {
                    Some(tf) => {
                        (!tf.metadata().is_empty()).then(|| FieldMetadata::from(tf.metadata()))
                    }
                    None => lit_meta.clone(),
                };
                Expr::Literal(retyped, meta)
            })
        }
        Expr::Alias(alias) => {
            let inner = retype_literal_in_place(&alias.expr, target_dt, target_field)?;
            let mut updated = alias.clone();
            updated.expr = Box::new(inner);
            Some(Expr::Alias(updated))
        }
        _ => None,
    }
}

fn restore_nested_type(
    expr: Expr,
    current_dt: &DataType,
    target_dt: &DataType,
    target_field: Option<&FieldRef>,
) -> Expr {
    if !differs_only_by_nested_nullability(current_dt, target_dt) {
        return expr;
    }
    if let Some(retyped) = retype_literal_in_place(&expr, target_dt, target_field) {
        return retyped;
    }
    let mut rename = StructRename::new(target_dt.clone());
    if let Some(tf) = target_field
        && !tf.metadata().is_empty()
    {
        rename = rename.with_target_metadata(tf.metadata());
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

fn harmonize_expr_slots(slots: &mut [&mut Expr], schema: &DFSchema) -> bool {
    if slots.len() < 2 {
        return false;
    }
    let Some(types) = slots
        .iter()
        .map(|e| e.get_type(schema).ok())
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let Some(common) = union_all_nested_nullability(&types) else {
        return false;
    };
    let mut changed = false;
    for (slot, dt) in slots.iter_mut().zip(types) {
        if differs_only_by_nested_nullability(&dt, &common) {
            let prev = std::mem::replace(*slot, Expr::Literal(ScalarValue::Null, None));
            **slot = restore_nested_type(prev, &dt, &common, None);
            changed = true;
        }
    }
    changed
}

fn harmonize_cross_schema_pair(
    lhs: &mut Expr,
    left_schema: &DFSchema,
    rhs: &mut Expr,
    right_schema: &DFSchema,
) {
    let (Ok(lt), Ok(rt)) = (lhs.get_type(left_schema), rhs.get_type(right_schema)) else {
        return;
    };
    if lt == rt {
        return;
    }
    let Some(common) = union_nested_nullability(&lt, &rt) else {
        return;
    };
    let prev_l = std::mem::replace(lhs, Expr::Literal(ScalarValue::Null, None));
    *lhs = restore_nested_type(prev_l, &lt, &common, None);
    let prev_r = std::mem::replace(rhs, Expr::Literal(ScalarValue::Null, None));
    *rhs = restore_nested_type(prev_r, &rt, &common, None);
}

fn harmonize_array_arg_types(
    arg_fields: &[FieldRef],
    arg_kinds: &[ArrayFunctionArgument],
) -> Option<Vec<DataType>> {
    if arg_fields.len() != arg_kinds.len() {
        return None;
    }
    let mut elem_types = Vec::with_capacity(arg_fields.len());
    for (field, kind) in arg_fields.iter().zip(arg_kinds) {
        match kind {
            ArrayFunctionArgument::Array => match field.data_type() {
                DataType::List(f)
                | DataType::LargeList(f)
                | DataType::FixedSizeList(f, _)
                | DataType::ListView(f)
                | DataType::LargeListView(f) => {
                    if !f.data_type().is_null() {
                        elem_types.push(f.data_type().clone());
                    }
                }
                DataType::Null => {}
                _ => return None,
            },
            ArrayFunctionArgument::Element => {
                if !field.data_type().is_null() {
                    elem_types.push(field.data_type().clone());
                }
            }
            ArrayFunctionArgument::Index | ArrayFunctionArgument::String => {}
        }
    }
    if elem_types.len() < 2 {
        return None;
    }
    let common_elem = union_all_nested_nullability(&elem_types)?;
    let replace_list_elem = |dt: &DataType| -> DataType {
        let with_elem = |f: &FieldRef| {
            if f.data_type().is_null() {
                Arc::clone(f)
            } else {
                Arc::new(f.as_ref().clone().with_data_type(common_elem.clone()))
            }
        };
        match dt {
            DataType::List(f) => DataType::List(with_elem(f)),
            DataType::LargeList(f) => DataType::LargeList(with_elem(f)),
            DataType::FixedSizeList(f, n) => DataType::FixedSizeList(with_elem(f), *n),
            DataType::ListView(f) => DataType::ListView(with_elem(f)),
            DataType::LargeListView(f) => DataType::LargeListView(with_elem(f)),
            other => other.clone(),
        }
    };
    Some(
        arg_fields
            .iter()
            .zip(arg_kinds)
            .map(|(field, kind)| match kind {
                ArrayFunctionArgument::Array => replace_list_elem(field.data_type()),
                ArrayFunctionArgument::Element if !field.data_type().is_null() => {
                    common_elem.clone()
                }
                _ => field.data_type().clone(),
            })
            .collect(),
    )
}

fn harmonize_signature_arg_types(
    sig: &TypeSignature,
    arg_fields: &[FieldRef],
) -> Option<Vec<DataType>> {
    match sig {
        TypeSignature::ArraySignature(ArrayFunctionSignature::Array { arguments, .. }) => {
            harmonize_array_arg_types(arg_fields, arguments)
        }
        TypeSignature::Comparable(n) if *n == arg_fields.len() => {
            let non_null: Vec<DataType> = arg_fields
                .iter()
                .map(|f| f.data_type())
                .filter(|dt| !dt.is_null())
                .cloned()
                .collect();
            let common = union_all_nested_nullability(&non_null)?;
            Some(
                arg_fields
                    .iter()
                    .map(|f| {
                        if f.data_type().is_null() {
                            DataType::Null
                        } else {
                            common.clone()
                        }
                    })
                    .collect(),
            )
        }
        TypeSignature::OneOf(sigs) => sigs
            .iter()
            .find_map(|s| harmonize_signature_arg_types(s, arg_fields)),
        _ => None,
    }
}

fn udf_harmonized_target_types<F: datafusion_expr::type_coercion::functions::UDFCoercionExt>(
    arg_fields: &[FieldRef],
    udf: &F,
) -> Option<Vec<DataType>> {
    if let Some(types) = harmonize_signature_arg_types(&udf.signature().type_signature, arg_fields)
    {
        return Some(types);
    }
    if (udf.name() == "spark_concat"
        && arg_fields
            .iter()
            .all(|f| matches!(f.data_type(), DataType::List(_))))
        || (udf.name() == "array_intersect" && arg_fields.len() == 2)
    {
        let kinds = vec![ArrayFunctionArgument::Array; arg_fields.len()];
        if let Some(types) = harmonize_array_arg_types(arg_fields, &kinds) {
            return Some(types);
        }
    }
    let target_fields = fields_with_udf(arg_fields, udf).ok()?;
    if target_fields.len() != arg_fields.len() {
        return None;
    }
    Some(
        arg_fields
            .iter()
            .zip(target_fields.iter())
            .map(|(cur, tgt)| {
                if cur.data_type() == tgt.data_type() {
                    return cur.data_type().clone();
                }
                match coerced_type_field(tgt.as_ref(), &[cur.as_ref()]) {
                    Ok(typed) => overlay_type_metadata(cur.as_ref(), &typed)
                        .data_type()
                        .clone(),
                    Err(_) => tgt.data_type().clone(),
                }
            })
            .collect(),
    )
}

fn harmonize_udf_args<F: datafusion_expr::type_coercion::functions::UDFCoercionExt>(
    args: Vec<Expr>,
    udf: &F,
    schema: &DFSchema,
) -> (Vec<Expr>, bool) {
    if args.len() < 2 {
        return (args, false);
    }
    let Some(arg_fields) = args
        .iter()
        .map(|a| a.to_field(schema).ok().map(|(_, f)| f))
        .collect::<Option<Vec<_>>>()
    else {
        return (args, false);
    };
    if arg_fields
        .iter()
        .filter(|f| f.data_type().is_nested())
        .count()
        < 2
    {
        return (args, false);
    }
    let Some(target_types) = udf_harmonized_target_types(&arg_fields, udf) else {
        return (args, false);
    };
    let mut changed = false;
    let out = args
        .into_iter()
        .zip(arg_fields.iter().zip(target_types.iter()))
        .map(|(arg, (cur, tgt_dt))| {
            if differs_only_by_nested_nullability(cur.data_type(), tgt_dt) {
                changed = true;
                restore_nested_type(arg, cur.data_type(), tgt_dt, None)
            } else {
                arg
            }
        })
        .collect();
    (out, changed)
}

fn harmonize_expr_node(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (out, changed) = match expr {
        Expr::BinaryExpr(mut binary)
            if matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
                    | Operator::AtArrow
                    | Operator::ArrowAt
            ) =>
        {
            let changed = harmonize_expr_slots(&mut [&mut binary.left, &mut binary.right], schema);
            (Expr::BinaryExpr(binary), changed)
        }
        Expr::Case(mut case) => {
            let mut changed = false;
            if let Some(ref mut base) = case.expr {
                let mut when_slots: Vec<&mut Expr> =
                    Vec::with_capacity(1 + case.when_then_expr.len());
                when_slots.push(base.as_mut());
                for (w, _) in &mut case.when_then_expr {
                    when_slots.push(w.as_mut());
                }
                changed |= harmonize_expr_slots(&mut when_slots, schema);
            }
            let mut then_slots: Vec<&mut Expr> = Vec::with_capacity(1 + case.when_then_expr.len());
            for (_, t) in &mut case.when_then_expr {
                then_slots.push(t.as_mut());
            }
            if let Some(ref mut else_expr) = case.else_expr {
                then_slots.push(else_expr.as_mut());
            }
            changed |= harmonize_expr_slots(&mut then_slots, schema);
            (Expr::Case(case), changed)
        }
        Expr::InList(mut in_list) => {
            let mut slots: Vec<&mut Expr> = Vec::with_capacity(1 + in_list.list.len());
            slots.push(in_list.expr.as_mut());
            for item in &mut in_list.list {
                slots.push(item);
            }
            let changed = harmonize_expr_slots(&mut slots, schema);
            (Expr::InList(in_list), changed)
        }
        Expr::Between(mut between) => {
            let changed = harmonize_expr_slots(
                &mut [&mut between.expr, &mut between.low, &mut between.high],
                schema,
            );
            (Expr::Between(between), changed)
        }
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let (new_args, changed) = harmonize_udf_args(args, func.as_ref(), schema);
            (
                Expr::ScalarFunction(ScalarFunction::new_udf(func, new_args)),
                changed,
            )
        }
        Expr::AggregateFunction(mut agg) => {
            let (new_args, changed) =
                harmonize_udf_args(agg.params.args, agg.func.as_ref(), schema);
            agg.params.args = new_args;
            (Expr::AggregateFunction(agg), changed)
        }
        Expr::WindowFunction(mut win) => {
            let (new_args, changed) = match &win.fun {
                WindowFunctionDefinition::AggregateUDF(func) => {
                    harmonize_udf_args(win.params.args, func.as_ref(), schema)
                }
                WindowFunctionDefinition::WindowUDF(func) => {
                    harmonize_udf_args(win.params.args, func.as_ref(), schema)
                }
            };
            win.params.args = new_args;
            (Expr::WindowFunction(win), changed)
        }
        other => (other, false),
    };
    Ok(if changed {
        Transformed::yes(out)
    } else {
        Transformed::no(out)
    })
}

fn has_multi_arg_array_signature(sig: &TypeSignature) -> bool {
    match sig {
        TypeSignature::ArraySignature(ArrayFunctionSignature::Array { arguments, .. }) => {
            arguments.len() >= 2
        }
        TypeSignature::OneOf(sigs) => sigs.iter().any(has_multi_arg_array_signature),
        _ => false,
    }
}

fn is_strict_nested_udf<F: datafusion_expr::type_coercion::functions::UDFCoercionExt>(
    udf: &F,
) -> bool {
    udf.name() == "spark_concat" || has_multi_arg_array_signature(&udf.signature().type_signature)
}

fn simplify_expr_with_strict_udfs(
    simplifier: &ExprSimplifier,
    expr: Expr,
    schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    let mut pre_changed = false;
    let has_strict = expr.exists(|e| {
        Ok(
            matches!(e, Expr::ScalarFunction(sf) if sf.args.len() >= 2 && is_strict_nested_udf(sf.func.as_ref())),
        )
    })?;
    let expr = if has_strict {
        let pre = expr.transform_up(|node| match node {
            Expr::ScalarFunction(ScalarFunction { func, args })
                if args.len() >= 2 && is_strict_nested_udf(func.as_ref()) =>
            {
                let mut args_changed = false;
                let simplified_args = args
                    .into_iter()
                    .map(|arg| {
                        let res = simplifier.simplify_with_cycle_count_transformed(arg)?.0;
                        args_changed |= res.transformed;
                        Ok(res.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let (harmonized_args, harm_changed) =
                    harmonize_udf_args(simplified_args, func.as_ref(), schema);
                let out = Expr::ScalarFunction(ScalarFunction::new_udf(func, harmonized_args));
                Ok(if args_changed || harm_changed {
                    Transformed::yes(out)
                } else {
                    Transformed::no(out)
                })
            }
            other => Ok(Transformed::no(other)),
        })?;
        pre_changed = pre.transformed;
        pre.data
    } else {
        expr
    };
    let simplified = simplifier.simplify_with_cycle_count_transformed(expr)?.0;
    Ok(Transformed::new_transformed(
        simplified.data,
        pre_changed || simplified.transformed,
    ))
}

fn may_produce_nested_type(expr: &Expr, schema_has_nested: bool) -> Result<bool> {
    expr.exists(|node| {
        Ok(match node {
            #[expect(deprecated)]
            Expr::Column(_) | Expr::Wildcard { .. } => schema_has_nested,
            Expr::Literal(sv, _) => sv.data_type().is_nested(),
            Expr::Cast(c) => c.field.data_type().is_nested(),
            Expr::TryCast(c) => c.field.data_type().is_nested(),
            Expr::OuterReferenceColumn(f, _) | Expr::ScalarVariable(f, _) => {
                f.data_type().is_nested()
            }
            Expr::Placeholder(p) => p.field.as_ref().is_some_and(|f| f.data_type().is_nested()),
            Expr::ScalarSubquery(subq) => subq
                .subquery
                .schema()
                .fields()
                .iter()
                .any(|f| f.data_type().is_nested()),
            Expr::ScalarFunction(_)
            | Expr::AggregateFunction(_)
            | Expr::WindowFunction(_)
            | Expr::HigherOrderFunction(_) => true,
            _ => false,
        })
    })
}

fn unalias_expr_ref(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

fn is_linear_aggregate_candidate(agg_fn: &datafusion_expr::expr::AggregateFunction) -> bool {
    let params = &agg_fn.params;
    !params.distinct
        && params.filter.is_none()
        && params.order_by.is_empty()
        && params.null_treatment.is_none()
        && matches!(
            params.args.as_slice(),
            [Expr::BinaryExpr(b)]
                if matches!(b.left.as_ref(), Expr::Literal(..))
                    || matches!(b.right.as_ref(), Expr::Literal(..))
        )
}

fn aggregate_needs_df_post_pass(agg: &Aggregate) -> bool {
    let mut linear_candidates = 0usize;
    for expr in &agg.aggr_expr {
        let Expr::AggregateFunction(agg_fn) = unalias_expr_ref(expr) else {
            return true;
        };
        if is_linear_aggregate_candidate(agg_fn) {
            linear_candidates += 1;
            if linear_candidates >= 2 {
                return true;
            }
        }
    }
    false
}

/// Simplifies expressions in `plan` while harmonizing sibling nested container expressions whose
/// child nullability tightened asymmetrically during `ConstEvaluator` before `plan.map_expressions`
/// recomputes the node schema.
fn simplify_and_harmonize_plan(
    df_rule: &DataFusionSimplifyExpressions,
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let schema = plan_schema_for_simplify(&plan)?;
    let schema_has_nested = schema.fields().iter().any(|f| f.data_type().is_nested());
    let is_join = matches!(plan, LogicalPlan::Join(_));
    let info = SimplifyContext::builder()
        .with_schema(Arc::clone(&schema))
        .with_config_options(config.options())
        .with_query_execution_start_time(config.query_execution_start_time())
        .build();
    let simplifier = ExprSimplifier::new(info).with_canonicalize(!is_join);
    let names = NamePreserver::new(&plan);
    const MAX_HARMONIZE_SIMPLIFY_CYCLES: usize = 6;

    let rewrite_one = |expr: Expr| -> Result<Transformed<Expr>> {
        let name = names.save(&expr);
        let initial = simplify_expr_with_strict_udfs(&simplifier, expr, schema.as_ref())?;
        if !initial.transformed {
            return Ok(Transformed::no(name.restore(initial.data)));
        }
        let mut data = initial.data;
        if !may_produce_nested_type(&data, schema_has_nested)? {
            return Ok(Transformed::yes(name.restore(data)));
        }
        let mut needs_final_harmonize = false;

        for _ in 0..MAX_HARMONIZE_SIMPLIFY_CYCLES {
            if data.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))? {
                data = data.resolve_lambda_variables(schema.as_ref())?.data;
            }
            let harmonized = data.transform_up(|e| harmonize_expr_node(e, schema.as_ref()))?;
            data = harmonized.data;
            needs_final_harmonize = false;
            if !harmonized.transformed {
                break;
            }
            // If harmonizing constant nested literals made an enclosing constant expression
            // evaluatable, fold it and re-harmonize any newly folded outer container.
            let Ok(folded) =
                simplify_expr_with_strict_udfs(&simplifier, data.clone(), schema.as_ref())
            else {
                break;
            };
            if !folded.transformed || folded.data == data {
                break;
            }
            data = folded.data;
            needs_final_harmonize = true;
        }

        if needs_final_harmonize {
            if data.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))? {
                data = data.resolve_lambda_variables(schema.as_ref())?.data;
            }
            data = data
                .transform_up(|e| harmonize_expr_node(e, schema.as_ref()))?
                .data;
        }

        Ok(Transformed::yes(name.restore(data)))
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

    if let LogicalPlan::Aggregate(agg) = &plan
        && aggregate_needs_df_post_pass(agg)
    {
        let agg_res = df_rule.rewrite(plan, config)?;
        transformed |= agg_res.transformed;
        plan = agg_res.data;
    }

    if transformed {
        match &mut plan {
            LogicalPlan::Join(join) => {
                for (lhs, rhs) in &mut join.on {
                    harmonize_cross_schema_pair(lhs, join.left.schema(), rhs, join.right.schema());
                }
            }
            LogicalPlan::AsOfJoin(join) => {
                for (lhs, rhs) in &mut join.on {
                    harmonize_cross_schema_pair(lhs, join.left.schema(), rhs, join.right.schema());
                }
                harmonize_cross_schema_pair(
                    &mut join.match_condition.left,
                    join.left.schema(),
                    &mut join.match_condition.right,
                    join.right.schema(),
                );
            }
            _ => {}
        }
    }

    Ok(if transformed {
        Transformed::yes(plan)
    } else {
        Transformed::no(plan)
    })
}

fn project_to_pre_output_schema(
    plan: LogicalPlan,
    pre_output_schema: &DFSchemaRef,
) -> Result<LogicalPlan> {
    let proj_exprs = pre_output_schema
        .iter()
        .zip(plan.schema().iter())
        .map(|((pre_qual, pre_field), (cur_qual, cur_field))| {
            let col_expr = Expr::Column(Column::from((cur_qual, cur_field)));
            if differs_only_by_nested_nullability(cur_field.data_type(), pre_field.data_type()) {
                restore_nested_type(
                    col_expr,
                    cur_field.data_type(),
                    pre_field.data_type(),
                    Some(pre_field),
                )
                .alias_qualified(pre_qual.cloned(), pre_field.name())
            } else if cur_qual == pre_qual && cur_field.name() == pre_field.name() {
                col_expr
            } else {
                col_expr.alias_qualified(pre_qual.cloned(), pre_field.name())
            }
        })
        .collect::<Vec<_>>();
    Ok(LogicalPlan::Projection(Projection::try_new(
        proj_exprs,
        Arc::new(plan),
    )?))
}

/// Restores nested child nullability on a plan node's output expressions when constant folding
/// inside `SimplifyExpressions` tightened a nested `Field`'s `nullable` flag from `true` to `false`.
fn restore_plan_output_nested_nullability(
    plan: LogicalPlan,
    pre_output_schema: &DFSchemaRef,
) -> Result<Transformed<LogicalPlan>> {
    if !pre_output_schema
        .fields()
        .iter()
        .any(|f| has_nullable_nested_field(f.data_type()))
    {
        return Ok(Transformed::no(plan));
    }

    match plan {
        LogicalPlan::Projection(proj) => {
            if proj.expr.len() != pre_output_schema.fields().len() {
                return Ok(Transformed::no(LogicalPlan::Projection(proj)));
            }
            let Projection {
                expr,
                input,
                schema,
                ..
            } = proj;
            let names = NamePreserver::new_for_projection();
            let mut changed = false;
            let new_exprs = expr
                .into_iter()
                .zip(pre_output_schema.fields())
                .map(|(e, pre_field)| {
                    if has_nullable_nested_field(pre_field.data_type())
                        && let Ok(post_dt) = e.get_type(input.schema())
                        && differs_only_by_nested_nullability(&post_dt, pre_field.data_type())
                    {
                        changed = true;
                        let saved = names.save(&e);
                        saved.restore(restore_nested_type(
                            e,
                            &post_dt,
                            pre_field.data_type(),
                            Some(pre_field),
                        ))
                    } else {
                        e
                    }
                })
                .collect::<Vec<_>>();
            if changed {
                Ok(Transformed::yes(LogicalPlan::Projection(
                    Projection::try_new(new_exprs, input)?,
                )))
            } else {
                Ok(Transformed::no(LogicalPlan::Projection(
                    Projection::try_new_with_schema(new_exprs, input, schema)?,
                )))
            }
        }
        LogicalPlan::Values(mut vals) => {
            let empty = DFSchema::empty();
            let mut changed = false;
            let schema = Arc::clone(&vals.schema);
            vals.values = vals
                .values
                .into_iter()
                .map(|row| {
                    if row.len() != schema.fields().len() {
                        return row;
                    }
                    row.into_iter()
                        .zip(schema.fields())
                        .map(|(e, pre_field)| {
                            if has_nullable_nested_field(pre_field.data_type())
                                && let Ok(post_dt) = e.get_type(&empty)
                                && differs_only_by_nested_nullability(
                                    &post_dt,
                                    pre_field.data_type(),
                                )
                            {
                                changed = true;
                                restore_nested_type(
                                    e,
                                    &post_dt,
                                    pre_field.data_type(),
                                    Some(pre_field),
                                )
                            } else {
                                e
                            }
                        })
                        .collect()
                })
                .collect();
            let out = LogicalPlan::Values(vals);
            Ok(if changed {
                Transformed::yes(out)
            } else {
                Transformed::no(out)
            })
        }
        LogicalPlan::Distinct(Distinct::On(mut dist)) => {
            if dist.select_expr.len() != pre_output_schema.fields().len() {
                return Ok(Transformed::no(LogicalPlan::Distinct(Distinct::On(dist))));
            }
            let names = NamePreserver::new_for_projection();
            let mut changed = false;
            let input_schema = Arc::clone(dist.input.schema());
            dist.select_expr = dist
                .select_expr
                .into_iter()
                .zip(pre_output_schema.fields())
                .map(|(e, pre_field)| {
                    if has_nullable_nested_field(pre_field.data_type())
                        && let Ok(post_dt) = e.get_type(&input_schema)
                        && differs_only_by_nested_nullability(&post_dt, pre_field.data_type())
                    {
                        changed = true;
                        let saved = names.save(&e);
                        saved.restore(restore_nested_type(
                            e,
                            &post_dt,
                            pre_field.data_type(),
                            Some(pre_field),
                        ))
                    } else {
                        e
                    }
                })
                .collect::<Vec<_>>();
            if changed {
                Ok(Transformed::yes(LogicalPlan::Distinct(Distinct::On(
                    DistinctOn::try_new(
                        dist.on_expr,
                        dist.select_expr,
                        dist.sort_expr,
                        dist.input,
                    )?,
                ))))
            } else {
                Ok(Transformed::no(LogicalPlan::Distinct(Distinct::On(dist))))
            }
        }
        LogicalPlan::Aggregate(Aggregate {
            input,
            group_expr,
            aggr_expr,
            schema,
            ..
        }) => {
            let mut group_changed = false;
            let has_grouping_set = matches!(group_expr.as_slice(), [Expr::GroupingSet(_)]);
            let group_expr = if !has_grouping_set
                && group_expr.len() + aggr_expr.len() == pre_output_schema.fields().len()
            {
                let temp_plan = LogicalPlan::Aggregate(Aggregate::try_new_with_schema(
                    Arc::clone(&input),
                    group_expr,
                    aggr_expr.clone(),
                    Arc::clone(&schema),
                )?);
                let names = NamePreserver::new(&temp_plan);
                let LogicalPlan::Aggregate(Aggregate { group_expr, .. }) = temp_plan else {
                    return Ok(Transformed::no(temp_plan));
                };
                group_expr
                    .into_iter()
                    .zip(pre_output_schema.fields())
                    .map(|(e, pre_field)| {
                        if has_nullable_nested_field(pre_field.data_type())
                            && let Ok(post_dt) = e.get_type(input.schema())
                            && differs_only_by_nested_nullability(&post_dt, pre_field.data_type())
                        {
                            group_changed = true;
                            let saved = names.save(&e);
                            saved.restore(restore_nested_type(
                                e,
                                &post_dt,
                                pre_field.data_type(),
                                Some(pre_field),
                            ))
                        } else {
                            e
                        }
                    })
                    .collect()
            } else {
                group_expr
            };
            let derived =
                Aggregate::try_new(Arc::clone(&input), group_expr.clone(), aggr_expr.clone())?;
            let needs_outer_proj = derived.schema.fields().len()
                == pre_output_schema.fields().len()
                && derived
                    .schema
                    .fields()
                    .iter()
                    .zip(pre_output_schema.fields())
                    .any(|(cur, pre)| {
                        differs_only_by_nested_nullability(cur.data_type(), pre.data_type())
                    });
            if needs_outer_proj {
                Ok(Transformed::yes(project_to_pre_output_schema(
                    LogicalPlan::Aggregate(derived),
                    pre_output_schema,
                )?))
            } else {
                let out = LogicalPlan::Aggregate(Aggregate::try_new_with_schema(
                    input, group_expr, aggr_expr, schema,
                )?);
                Ok(if group_changed {
                    Transformed::yes(out)
                } else {
                    Transformed::no(out)
                })
            }
        }
        LogicalPlan::Window(win) => {
            let offset = win.input.schema().fields().len();
            let needs_outer_proj = offset + win.window_expr.len()
                == pre_output_schema.fields().len()
                && win
                    .window_expr
                    .iter()
                    .zip(pre_output_schema.fields().iter().skip(offset))
                    .any(|(e, pre_field)| {
                        has_nullable_nested_field(pre_field.data_type())
                            && e.get_type(win.input.schema()).is_ok_and(|dt| {
                                differs_only_by_nested_nullability(&dt, pre_field.data_type())
                            })
                    });
            if needs_outer_proj {
                let inner = LogicalPlan::Window(Window::try_new(win.window_expr, win.input)?);
                Ok(Transformed::yes(project_to_pre_output_schema(
                    inner,
                    pre_output_schema,
                )?))
            } else {
                Ok(Transformed::no(LogicalPlan::Window(win)))
            }
        }
        other => {
            let needs_outer_proj = other.schema().fields().len()
                == pre_output_schema.fields().len()
                && other
                    .schema()
                    .fields()
                    .iter()
                    .zip(pre_output_schema.fields())
                    .any(|(cur, pre)| {
                        differs_only_by_nested_nullability(cur.data_type(), pre.data_type())
                    });
            if needs_outer_proj {
                Ok(Transformed::yes(project_to_pre_output_schema(
                    other,
                    pre_output_schema,
                )?))
            } else {
                Ok(Transformed::no(other))
            }
        }
    }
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
