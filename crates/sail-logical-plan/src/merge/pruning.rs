// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::logical_expr_common::casts::try_cast_literal_to_type;
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, Operator, lit};
use sail_common_datafusion::datasource::MergeInfo;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::session::time_zone::set_spark_session_time_zone;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::TimestampUnitDownscale;

use crate::session_timestamp::rewrite_session_timestamp_expr;

// Bound per-key memory and the size of the metadata predicate sent to workers.
const MAX_DISTINCT_KEYS: usize = 64;

/// Necessary conditions for a target file to contain an equality match.
/// These select whole files, including their nonmatching rows for copy-on-write.
pub fn merge_key_file_predicates(info: &MergeInfo) -> Vec<Expr> {
    if !info.options.not_matched_by_source_clauses.is_empty() {
        return vec![];
    }
    let mut config = ConfigOptions::default();
    if !info.options.session_timezone.is_empty()
        && set_spark_session_time_zone(&mut config, &info.options.session_timezone).is_err()
    {
        return vec![];
    }
    let config = Arc::new(config);
    let evaluator = LiteralEvaluator::with_config_options(Arc::clone(&config));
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
            let values =
                inline_expr_values(source, Some(&info.source), &evaluator, config.as_ref())?;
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
    config: &ConfigOptions,
) -> Option<Vec<ScalarValue>> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            source_column_values(&alias.input, index, evaluator, config)
        }
        LogicalPlan::Filter(filter) => split_conjunction(&filter.predicate)
            .into_iter()
            .find_map(|expr| filter_key_values(expr, filter.input.schema(), index))
            .or_else(|| source_column_values(&filter.input, index, evaluator, config)),
        LogicalPlan::TableScan(scan) => {
            let input = scan.source.get_logical_plan()?;
            let index = match &scan.projection {
                Some(indices) => *indices.get(index)?,
                None => index,
            };
            source_column_values(&input, index, evaluator, config)
        }
        LogicalPlan::Projection(projection) => inline_expr_values(
            projection.expr.get(index)?,
            Some(&projection.input),
            evaluator,
            config,
        ),
        LogicalPlan::Values(values) => bounded_distinct(
            values
                .values
                .iter()
                .map(|row| inline_expr_values(row.get(index)?, None, evaluator, config)?.pop()),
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
    config: &ConfigOptions,
) -> Option<Vec<ScalarValue>> {
    match expr {
        Expr::Alias(alias) => inline_expr_values(&alias.expr, input, evaluator, config),
        Expr::Column(column) => {
            let input = input?;
            source_column_values(
                input,
                input.schema().index_of_column(column).ok()?,
                evaluator,
                config,
            )
        }
        Expr::Literal(value, _) => Some(vec![value.clone()]),
        Expr::Cast(cast) if cast.field.data_type().is_integer() => {
            inline_expr_values(&cast.expr, input, evaluator, config)?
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
        Expr::Cast(_) => {
            let empty_schema;
            let schema = match input {
                Some(plan) => plan.schema().as_ref(),
                None => {
                    empty_schema = DFSchema::empty();
                    &empty_schema
                }
            };
            let rewritten = rewrite_session_timestamp_expr(expr.clone(), schema, config).ok()?;
            if &rewritten == expr {
                return None;
            }
            inline_expr_values(&rewritten, input, evaluator, config)
        }
        Expr::ScalarFunction(function)
            if function.func.inner().is::<Date>()
                || function.func.inner().is::<Timestamp>()
                || function.func.inner().is::<TimestampUnitDownscale>()
                || function.func.inner().is::<ToUtf8>()
                || function.func.inner().is::<ToLargeUtf8>()
                || function.func.inner().is::<ToUtf8View>()
                || function
                    .func
                    .inner()
                    .downcast_ref::<ConvertTz>()
                    .is_some_and(|c| {
                        matches!(c.mode(), ConvertTzMode::Cast | ConvertTzMode::TryCast)
                    }) =>
        {
            let [arg] = function.args.as_slice() else {
                return None;
            };
            inline_expr_values(arg, input, evaluator, config)?
                .into_iter()
                .map(|value| {
                    evaluator
                        .evaluate(&function.func.call(vec![lit(value)]))
                        .ok()
                })
                .collect()
        }
        _ => None,
    }
}
