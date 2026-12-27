// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr_common::casts::try_cast_literal_to_type;
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, lit};
use sail_common::datetime::parse::parse_special_datetime;
use sail_common_datafusion::datasource::MergeInfo;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_function::scalar::conversion::spark_cast::SparkCast;
use sail_function::scalar::datetime::date::Date;

// Bound per-key memory and the size of the metadata predicate sent to workers.
const MAX_DISTINCT_KEYS: usize = 64;

/// Necessary conditions for a target file to contain an equality match.
/// These select whole files, including their nonmatching rows for copy-on-write.
pub fn merge_key_file_predicates(info: &MergeInfo) -> Vec<Expr> {
    if !info.options.not_matched_by_source_clauses.is_empty() {
        return vec![];
    }
    let evaluator = LiteralEvaluator::new();
    info.options
        .join_key_pairs
        .iter()
        .filter_map(|(target, source)| {
            let Expr::Column(target) = target else {
                return None;
            };
            let target_idx = info.target.schema().index_of_column(target).ok()?;
            let key_type = info.target.schema().field(target_idx).data_type();
            let source_type = source.get_type(info.source.schema()).ok()?;
            if !(key_type == &source_type
                || (key_type.is_signed_integer() && source_type.is_signed_integer()))
                || !(key_type.is_integer()
                    || matches!(
                        key_type,
                        DataType::Date32
                            | DataType::Utf8
                            | DataType::Utf8View
                            | DataType::LargeUtf8
                    ))
            {
                return None;
            }
            let values = inline_expr_values(source, Some(&info.source), &evaluator)?;
            let values = bounded_distinct(values.into_iter().map(|value| {
                if value.data_type() != source_type {
                    return None;
                }
                if key_type == &source_type {
                    Some(value)
                } else {
                    try_cast_literal_to_type(&value, key_type)
                }
            }))?;
            let literals: Vec<_> = values
                .into_iter()
                .filter(|v| !v.is_null())
                .map(lit)
                .collect();
            let name = info.options.resolved_target_field_names.get(target_idx)?;
            Some(if literals.is_empty() {
                lit(false)
            } else {
                Expr::Column(Column::from_name(name)).in_list(literals, false)
            })
        })
        .collect()
}

fn bounded_distinct(values: impl Iterator<Item = Option<ScalarValue>>) -> Option<Vec<ScalarValue>> {
    let mut seen = HashSet::new();
    let mut distinct = vec![];
    for value in values {
        let value = value?;
        if seen.insert(value.clone()) {
            if seen.len() > MAX_DISTINCT_KEYS {
                return None;
            }
            distinct.push(value);
        }
    }
    Some(distinct)
}

fn source_column_values(
    plan: &LogicalPlan,
    index: usize,
    evaluator: &LiteralEvaluator,
) -> Option<Vec<ScalarValue>> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => source_column_values(&alias.input, index, evaluator),
        LogicalPlan::Filter(filter) => split_conjunction(&filter.predicate)
            .into_iter()
            .find_map(|expr| filter_key_values(expr, filter.input.schema(), index))
            .or_else(|| source_column_values(&filter.input, index, evaluator)),
        LogicalPlan::TableScan(scan) => {
            let input = scan.source.get_logical_plan()?;
            let index = scan
                .projection
                .as_ref()
                .map_or(index, |indices| indices[index]);
            source_column_values(&input, index, evaluator)
        }
        LogicalPlan::Projection(projection) => inline_expr_values(
            projection.expr.get(index)?,
            Some(&projection.input),
            evaluator,
        ),
        LogicalPlan::Values(values) => bounded_distinct(
            values
                .values
                .iter()
                .map(|row| inline_expr_values(row.get(index)?, None, evaluator)?.pop()),
        ),
        _ => None,
    }
}

// A source-side equality or IN also bounds keys read from a stored relation.
fn filter_key_values(expr: &Expr, schema: &DFSchema, index: usize) -> Option<Vec<ScalarValue>> {
    let is_key = |expr: &Expr| match expr {
        Expr::Column(column) => schema.index_of_column(column).ok() == Some(index),
        _ => false,
    };
    let literal = |expr: &Expr| match expr {
        Expr::Literal(value, _) if &value.data_type() == schema.field(index).data_type() => {
            Some(value.clone())
        }
        _ => None,
    };
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            let value = if is_key(&binary.left) {
                &binary.right
            } else if is_key(&binary.right) {
                &binary.left
            } else {
                return None;
            };
            Some(vec![literal(value)?])
        }
        Expr::InList(list) if !list.negated && is_key(&list.expr) => {
            bounded_distinct(list.list.iter().map(literal))
        }
        _ => None,
    }
}

fn inline_expr_values(
    expr: &Expr,
    input: Option<&LogicalPlan>,
    evaluator: &LiteralEvaluator,
) -> Option<Vec<ScalarValue>> {
    match expr {
        Expr::Alias(alias) => inline_expr_values(&alias.expr, input, evaluator),
        Expr::Column(column) => {
            let input = input?;
            source_column_values(
                input,
                input.schema().index_of_column(column).ok()?,
                evaluator,
            )
        }
        Expr::Literal(value, _) => Some(vec![value.clone()]),
        Expr::Cast(cast) if cast.field.data_type().is_integer() => {
            inline_expr_values(&cast.expr, input, evaluator)?
                .iter()
                .map(|value| {
                    // Integer casts have no session-dependent or temporal semantics.
                    if value.data_type().is_integer() {
                        try_cast_literal_to_type(value, cast.field.data_type())
                    } else {
                        None
                    }
                })
                .collect()
        }
        Expr::Cast(cast) if *cast.field.data_type() == DataType::Date32 => {
            let is_literal_arg = matches!(cast.expr.as_ref(), Expr::Literal(_, _));
            inline_expr_values(&cast.expr, input, evaluator)?
                .into_iter()
                .map(|value| {
                    // `Expr::Cast` carries no session timezone, so only evaluate source types
                    // whose conversion to `Date32` is timezone-independent.
                    if !matches!(
                        value,
                        ScalarValue::Null
                            | ScalarValue::Date32(_)
                            | ScalarValue::Date64(_)
                            | ScalarValue::Utf8(_)
                            | ScalarValue::LargeUtf8(_)
                            | ScalarValue::Utf8View(_)
                            | ScalarValue::TimestampSecond(_, None)
                            | ScalarValue::TimestampMillisecond(_, None)
                            | ScalarValue::TimestampMicrosecond(_, None)
                            | ScalarValue::TimestampNanosecond(_, None)
                    ) {
                        return None;
                    }
                    eval_spark_cast_value(
                        value,
                        Arc::clone(&cast.field),
                        is_literal_arg,
                        Some(Arc::from("UTC")),
                        true,
                        false,
                        evaluator,
                    )
                })
                .collect()
        }
        Expr::ScalarFunction(function) if function.func.inner().is::<Date>() => {
            let [arg, fmt @ Expr::Literal(_, _)] = function.args.as_slice() else {
                return None;
            };
            inline_expr_values(arg, input, evaluator)?
                .into_iter()
                .map(|value| {
                    evaluator
                        .evaluate(&function.func.call(vec![lit(value), fmt.clone()]))
                        .ok()
                })
                .collect()
        }
        Expr::ScalarFunction(function) if function.func.inner().is::<SparkCast>() => {
            let spark_cast = function.func.inner().downcast_ref::<SparkCast>()?;
            let timezone: Option<Arc<str>> = spark_cast.timezone().map(Arc::from);
            let [arg] = function.args.as_slice() else {
                return None;
            };
            let is_literal_arg = matches!(arg, Expr::Literal(_, _));
            inline_expr_values(arg, input, evaluator)?
                .into_iter()
                .map(|value| {
                    if timezone.is_none()
                        && matches!(
                            value,
                            ScalarValue::TimestampSecond(_, Some(_))
                                | ScalarValue::TimestampMillisecond(_, Some(_))
                                | ScalarValue::TimestampMicrosecond(_, Some(_))
                                | ScalarValue::TimestampNanosecond(_, Some(_))
                        )
                    {
                        return None;
                    }
                    eval_spark_cast_value(
                        value,
                        Arc::clone(spark_cast.target_field()),
                        is_literal_arg,
                        timezone.clone().or_else(|| Some(Arc::from("UTC"))),
                        spark_cast.ansi_mode(),
                        spark_cast.is_try(),
                        evaluator,
                    )
                })
                .collect()
        }
        _ => None,
    }
}

fn eval_spark_cast_value(
    value: ScalarValue,
    target_field: FieldRef,
    is_literal_arg: bool,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    is_try: bool,
    evaluator: &LiteralEvaluator,
) -> Option<ScalarValue> {
    let is_special = !is_literal_arg
        && matches!(
            &value,
            ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s))
                if parse_special_datetime(s).is_some()
        );
    if is_special {
        return None;
    }
    let value_dt = value.data_type();
    let lit_expr = lit(value);
    let probe = SparkCast::for_cast(
        &Field::new("", value_dt, true),
        target_field,
        Some(&lit_expr),
        timezone,
        ansi_mode,
        is_try,
    );
    if probe.uses_query_start() {
        return None;
    }
    evaluator
        .evaluate(&ScalarUDF::from(probe).call(vec![lit_expr]))
        .ok()
}
