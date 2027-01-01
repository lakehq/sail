// SPDX-License-Identifier: Apache-2.0

//! Portable `ExpressionFragment` expansions for safe single-evaluation built-in compositions
//! and logical type metadata preservation rules.

use std::collections::HashMap;

use arrow_schema::FieldRef;
use sail_common::metadata::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY,
    SPARK_TIME_PRECISION_METADATA_KEY,
};
use sail_plan_backend::arrow::data_type_from_arrow;
use sail_plan_backend::registry::FunctionBindInput;
use sail_plan_core::graph::{
    self, BinaryOperator, CaseExpression, CastExpression, CastNaming, Deferred, Expression,
    ExpressionFragment, ExpressionId, ExpressionKind, ExpressionProperties, Origin, PlanContext,
    SymbolTable, UnaryOperator, ValueStore,
};

use crate::kernel::scalar::common_branch_type;

/// Returns `true` if `key` carries logical type metadata (Spark intervals, UDTs, or Arrow
/// extension types) that type-preserving functions must forward.
pub(crate) fn is_type_metadata_key(key: &str) -> bool {
    matches!(
        key,
        SAIL_SPARK_INTERVAL_METADATA_KEY
            | SAIL_SPARK_UDT_METADATA_KEY
            | SPARK_TIME_PRECISION_METADATA_KEY
            | "ARROW:extension:name"
            | "ARROW:extension:metadata"
    )
}

/// Preserves Spark interval, UDT, and Arrow extension metadata for type-preserving aggregates
/// (such as `min`, `max`, `first`, `last`, `any_value`, `sum`, `try_sum`) while stripping
/// non-type metadata for type-changing aggregates.
pub(crate) fn preserve_aggregate_type_metadata(
    canonical: &str,
    field: &arrow_schema::Field,
    arg_fields: &[FieldRef],
) -> arrow_schema::Field {
    let mut meta: HashMap<String, String> = field
        .metadata()
        .iter()
        .filter(|(k, _)| is_type_metadata_key(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let preserves_first_argument = matches!(
        canonical,
        "min"
            | "max"
            | "first"
            | "first_value"
            | "last"
            | "last_value"
            | "any_value"
            | "min_by"
            | "max_by"
            | "sum"
            | "try_sum"
    );
    if preserves_first_argument
        && let Some(first_argument) = arg_fields.first()
        && first_argument.data_type() == field.data_type()
    {
        for (k, v) in first_argument.metadata() {
            if is_type_metadata_key(k) {
                meta.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }
    field.clone().with_metadata(meta)
}

/// Preserves Spark interval, UDT, time precision, and Arrow extension metadata for type-preserving
/// scalar calls (such as `coalesce`, `nvl`, `ifnull`, `nvl2`, `nullif`, `positive`, `if`, `iff`,
/// `greatest`, `least`, `case`, `when`) when the logical return type matches the source branches.
pub(crate) fn preserve_scalar_type_metadata(
    canonical: &str,
    field: &arrow_schema::Field,
    arg_fields: &[FieldRef],
) -> arrow_schema::Field {
    let mut meta: HashMap<String, String> = field
        .metadata()
        .iter()
        .filter(|(k, _)| is_type_metadata_key(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let branches: Option<Vec<&FieldRef>> = match canonical {
        "nullif" | "positive" => Some(arg_fields.iter().take(1).collect()),
        "nvl2" | "if" | "iff" => Some(arg_fields.iter().skip(1).collect()),
        "coalesce" | "nvl" | "ifnull" | "greatest" | "least" => Some(arg_fields.iter().collect()),
        "case" | "when" => {
            let mut value_branches = Vec::new();
            for (idx, arg) in arg_fields.iter().enumerate() {
                if idx % 2 == 1 || (arg_fields.len() % 2 == 1 && idx + 1 == arg_fields.len()) {
                    value_branches.push(arg);
                }
            }
            Some(value_branches)
        }
        _ => None,
    };
    if let Some(branches) = branches {
        let non_time_source = branches
            .iter()
            .copied()
            .find(|arg| arg.data_type() == field.data_type());
        if let Some(arg) = non_time_source {
            for (k, v) in arg.metadata() {
                if is_type_metadata_key(k) && k != SPARK_TIME_PRECISION_METADATA_KEY {
                    meta.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
        }
        meta.remove(SPARK_TIME_PRECISION_METADATA_KEY);
        let output_leaf =
            sail_common_datafusion::data_type::unwrap_dictionary_and_ree(field.data_type());
        if let Some(default_p) =
            sail_common_datafusion::metadata::time_precision_for_data_type(output_leaf)
        {
            let max_p = branches
                .iter()
                .filter(|arg| !arg.data_type().is_null())
                .filter_map(|arg| sail_common_datafusion::metadata::field_time_precision(arg))
                .max();
            if let Some(p) = max_p
                && p < default_p
            {
                meta.insert(SPARK_TIME_PRECISION_METADATA_KEY.to_string(), p.to_string());
            }
        }
    } else if sail_common_datafusion::metadata::time_precision_for_data_type(
        sail_common_datafusion::data_type::unwrap_dictionary_and_ree(field.data_type()),
    )
    .is_none()
    {
        meta.remove(SPARK_TIME_PRECISION_METADATA_KEY);
    }
    field.clone().with_metadata(meta)
}

/// Attempts to build a safe, single-evaluation portable `ExpressionFragment` using
/// `ArgumentSlot(i)` for built-in compositions that preserve source names, evaluation count,
/// null semantics, ANSI errors, and conditional laziness.
/// Returns `None` when the call should remain an executable primitive kernel.
pub(crate) fn try_build_safe_expansion(
    canonical: &str,
    input: &FunctionBindInput<'_>,
    return_field: &arrow_schema::Field,
) -> Option<ExpressionFragment> {
    if input.argument_lambdas.iter().any(Option::is_some) {
        return None;
    }
    // Only expand when every argument type can round-trip losslessly into portable `DataType`.
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let mut param_fields = Vec::with_capacity(input.argument_fields.len());
    for (idx, field) in input.argument_fields.iter().enumerate() {
        let dt = data_type_from_arrow(&mut symbols, &mut data_types, field.data_type()).ok()?;
        let param_name = symbols.intern(&format!("__arg_{idx}")).ok()?;
        param_fields.push(graph::Field::new(param_name, dt, field.is_nullable()));
    }
    let ret_dt =
        data_type_from_arrow(&mut symbols, &mut data_types, return_field.data_type()).ok()?;
    let ret_name = symbols.intern(return_field.name()).ok()?;
    let cast_name = symbols.intern("cast").ok()?;
    let bool_dt = data_type_from_arrow(
        &mut symbols,
        &mut data_types,
        &arrow_schema::DataType::Boolean,
    )
    .ok()?;
    let bool_name = symbols.intern("bool").ok()?;

    let make_slot = |slot: u32, idx: usize| -> Expression {
        Expression {
            kind: ExpressionKind::ArgumentSlot(slot),
            field: Deferred::Ready(param_fields[idx].clone()),
            properties: Deferred::Ready(ExpressionProperties {
                constant: input.argument_constants[idx].is_some(),
                volatile: false,
                fallible: false,
            }),
            origin: Origin::none(),
        }
    };

    let mut expressions = Vec::new();
    let root = match canonical {
        "isnull" if input.argument_fields.len() == 1 => {
            expressions.push(make_slot(0, 0));
            expressions.push(Expression {
                kind: ExpressionKind::Unary {
                    operator: UnaryOperator::IsNull,
                    expression: ExpressionId(0),
                },
                field: Deferred::Ready(graph::Field::new(bool_name, bool_dt, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            });
            ExpressionId(1)
        }
        "isnotnull" if input.argument_fields.len() == 1 => {
            expressions.push(make_slot(0, 0));
            expressions.push(Expression {
                kind: ExpressionKind::Unary {
                    operator: UnaryOperator::IsNotNull,
                    expression: ExpressionId(0),
                },
                field: Deferred::Ready(graph::Field::new(bool_name, bool_dt, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            });
            ExpressionId(1)
        }
        "not"
            if input.argument_fields.len() == 1
                && *input.argument_fields[0].data_type() == arrow_schema::DataType::Boolean =>
        {
            expressions.push(make_slot(0, 0));
            expressions.push(Expression {
                kind: ExpressionKind::Unary {
                    operator: UnaryOperator::Not,
                    expression: ExpressionId(0),
                },
                field: Deferred::Ready(graph::Field::new(
                    bool_name,
                    bool_dt,
                    input.argument_fields[0].is_nullable(),
                )),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            });
            ExpressionId(1)
        }
        "nvl2" if input.argument_fields.len() == 3 => {
            // `nvl2(a, b, c)` -> `CASE WHEN a IS NOT NULL THEN cast(b) ELSE cast(c) END`.
            // Each argument slot is referenced exactly once, preserving lazy branch evaluation.
            let common = common_branch_type(
                &[
                    input.argument_fields[1].clone(),
                    input.argument_fields[2].clone(),
                ],
                &input.session_timezone,
            )
            .ok()?;
            if common != *return_field.data_type() {
                return None;
            }
            // Avoid expanding when branch types contain `Null`/Complex/Interval metadata differences
            // that require DataFusion kernel cast handling.
            if matches!(common, arrow_schema::DataType::Null)
                || !input.argument_fields[1].metadata().is_empty()
                || !input.argument_fields[2].metadata().is_empty()
            {
                return None;
            }
            expressions.push(make_slot(0, 0)); // 0: a
            expressions.push(Expression {
                kind: ExpressionKind::Unary {
                    operator: UnaryOperator::IsNotNull,
                    expression: ExpressionId(0),
                },
                field: Deferred::Ready(graph::Field::new(bool_name, bool_dt, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            }); // 1: a IS NOT NULL
            let b_idx = expressions.len() as u32;
            expressions.push(make_slot(1, 1));
            let then_id = if *input.argument_fields[1].data_type() == common {
                ExpressionId(b_idx)
            } else {
                let id = ExpressionId(expressions.len() as u32);
                expressions.push(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: ExpressionId(b_idx),
                        target_type: ret_dt,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    field: Deferred::Ready(graph::Field::new(
                        cast_name,
                        ret_dt,
                        input.argument_fields[1].is_nullable(),
                    )),
                    properties: Deferred::Ready(ExpressionProperties {
                        constant: input.argument_constants[1].is_some(),
                        volatile: false,
                        fallible: input.ansi_mode,
                    }),
                    origin: Origin::none(),
                });
                id
            };
            let c_idx = expressions.len() as u32;
            expressions.push(make_slot(2, 2));
            let else_id = if *input.argument_fields[2].data_type() == common {
                ExpressionId(c_idx)
            } else {
                let id = ExpressionId(expressions.len() as u32);
                expressions.push(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: ExpressionId(c_idx),
                        target_type: ret_dt,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    field: Deferred::Ready(graph::Field::new(
                        cast_name,
                        ret_dt,
                        input.argument_fields[2].is_nullable(),
                    )),
                    properties: Deferred::Ready(ExpressionProperties {
                        constant: input.argument_constants[2].is_some(),
                        volatile: false,
                        fallible: input.ansi_mode,
                    }),
                    origin: Origin::none(),
                });
                id
            };
            let case_id = ExpressionId(expressions.len() as u32);
            expressions.push(Expression {
                kind: ExpressionKind::Case(CaseExpression {
                    operand: None,
                    when_then: vec![(ExpressionId(1), then_id)],
                    else_expression: Some(else_id),
                }),
                field: Deferred::Ready(graph::Field::new(
                    ret_name,
                    ret_dt,
                    return_field.is_nullable(),
                )),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            });
            case_id
        }
        "equal_null"
            if input.argument_fields.len() == 2
                && input.argument_fields[0].data_type() == input.argument_fields[1].data_type()
                && !matches!(
                    input.argument_fields[0].data_type(),
                    arrow_schema::DataType::Null
                        | arrow_schema::DataType::Struct(_)
                        | arrow_schema::DataType::List(_)
                        | arrow_schema::DataType::LargeList(_)
                        | arrow_schema::DataType::Map(_, _)
                ) =>
        {
            expressions.push(make_slot(0, 0));
            expressions.push(make_slot(1, 1));
            expressions.push(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::IsNotDistinctFrom,
                    left: ExpressionId(0),
                    right: ExpressionId(1),
                },
                field: Deferred::Ready(graph::Field::new(bool_name, bool_dt, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: Origin::none(),
            });
            ExpressionId(2)
        }
        _ => return None,
    };

    let fragment = ExpressionFragment {
        context: PlanContext::default(),
        input_schema: None,
        parameters: param_fields,
        symbols,
        data_types,
        values: ValueStore::new(),
        expressions,
        functions: Vec::new(),
        roots: vec![root],
        output_field: Some(graph::Field::new(
            ret_name,
            ret_dt,
            return_field.is_nullable(),
        )),
        origin: Origin::none(),
    };
    fragment.validate().ok()?;
    Some(fragment)
}
