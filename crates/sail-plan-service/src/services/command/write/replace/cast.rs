// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::expr_fn::{character_length, concat, isnan, lpad, right, to_hex, trunc};
use datafusion::functions::regex::expr_fn::regexp_replace;
use datafusion_common::{Result, ScalarValue, plan_datafusion_err, plan_err};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    Expr, HigherOrderUDF, ScalarUDF, bitwise_shift_left, bitwise_shift_right, cast, lit, try_cast,
    when,
};
use sail_common::utils::datetime::MICROS_PER_SECOND;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::MapFromEntries;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::variant_get::VariantGet;

use crate::config::StoreAssignmentPolicy;
use crate::services::command::write::assignment::strict_store_assignment_compatible;
use crate::services::command::write::replace::ReplaceMatchingContext;
use crate::services::command::write::replace::types::can_cast_to_variant;

pub(in crate::services::command::write::replace) fn replace_matching_cast(
    ctx: &ReplaceMatchingContext<'_>,
    value: Expr,
    from_field: &Field,
    to_field: &Field,
) -> Result<Option<Expr>> {
    let (from, to) = (from_field.data_type(), to_field.data_type());
    let from_variant = is_variant_storage_field(from_field);
    let to_variant = is_variant_storage_field(to_field);
    if from_variant && to_variant {
        return Ok(None);
    }
    if from.is_null() || (!from_variant && !to_variant && from == to) {
        return Ok(None);
    }
    let policy = ctx.config.store_assignment_policy;
    let legacy = policy == StoreAssignmentPolicy::Legacy;
    let zone: Arc<str> = Arc::from(ctx.config.session_timezone.as_str());
    let invalid = |kind: &str| {
        plan_datafusion_err!(
            "[DATATYPE_MISMATCH.CAST_{kind}] Cannot cast {from} to {to} for REPLACE USING or REPLACE ON"
        )
    };
    if to_variant {
        if !can_cast_to_variant(from_field, false) {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        if policy == StoreAssignmentPolicy::Strict {
            return plan_err!("[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to VARIANT");
        }
        return Ok(Some(
            ScalarUDF::new_from_impl(CastToVariant::new()).call(vec![value]),
        ));
    }
    if from_variant {
        if to.is_nested() {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        if policy == StoreAssignmentPolicy::Strict {
            return plan_err!("[CANNOT_UP_CAST_DATATYPE] Cannot up cast VARIANT to {to}");
        }
        let service = ctx.session_ctx.extension::<PlanService>()?;
        let data_type_string = service
            .plan_formatter()
            .data_type_to_simple_string(to)
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        return Ok(Some(
            ScalarUDF::new_from_impl(VariantGet::new(legacy, Arc::clone(&zone))).call(vec![
                value,
                lit("$"),
                lit(data_type_string),
            ]),
        ));
    }
    let result = match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            let mut seen = HashSet::with_capacity(src.len());
            let duplicate_names = src.iter().any(|f| !seen.insert(f.name().as_str()));
            let (source, source_names) = if duplicate_names {
                let names = (0..src.len())
                    .map(|index| format!("__sail_cast_{index}"))
                    .collect::<Vec<_>>();
                let renamed_fields = src
                    .iter()
                    .zip(&names)
                    .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                    .collect();
                (
                    ScalarUDF::from(StructRename::new(DataType::Struct(renamed_fields)))
                        .call(vec![value.clone()]),
                    names,
                )
            } else {
                (
                    value.clone(),
                    src.iter().map(|f| f.name().clone()).collect(),
                )
            };
            let mut changed = false;
            let mut fields = Vec::with_capacity(src.len());
            for ((s, name), t) in src.iter().zip(source_names).zip(dst) {
                let child = source.clone().field(name);
                let child_source = if from_field.is_nullable() && !s.is_nullable() {
                    Arc::new(s.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(s)
                };
                let child = match replace_matching_cast(ctx, child.clone(), &child_source, t)? {
                    Some(converted) => {
                        changed = true;
                        cast(converted, t.data_type().clone())
                    }
                    None if is_variant_storage_field(s) && is_variant_storage_field(t) => {
                        if s.data_type() == t.data_type() {
                            child
                        } else {
                            cast(child, t.data_type().clone())
                        }
                    }
                    None => cast_struct_positionally(child, s.data_type(), t.data_type(), false),
                };
                fields.push(child);
            }
            if !changed {
                return Ok(None);
            }
            let names = dst.iter().map(|f| f.name().clone()).collect();
            let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(fields);
            let tightened =
                ScalarUDF::from(StructRename::new(to.clone())).call(vec![rebuilt, lit(true)]);
            when(value.is_null(), lit(ScalarValue::try_new_null(to)?))
                .otherwise(cast(tightened, to.clone()))?
        }
        (
            DataType::List(s) | DataType::LargeList(s),
            DataType::List(t) | DataType::LargeList(t),
        ) => {
            let parameter = "__sail_value".to_string();
            let element =
                Expr::LambdaVariable(LambdaVariable::new(parameter.clone(), Some(Arc::clone(s))));
            let Some(body) = replace_matching_cast(ctx, element, s, t)? else {
                return Ok(None);
            };
            let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                vec![value, Expr::Lambda(Lambda::new(vec![parameter], body))],
            ));
            let cast_target = match to {
                DataType::List(t_elem) if !t_elem.is_nullable() => {
                    DataType::List(Arc::new(t_elem.as_ref().clone().with_nullable(true)))
                }
                DataType::LargeList(t_elem) if !t_elem.is_nullable() => {
                    DataType::LargeList(Arc::new(t_elem.as_ref().clone().with_nullable(true)))
                }
                other => other.clone(),
            };
            cast(transformed, cast_target)
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            let entries = ScalarUDF::from(MapEntries::new()).call(vec![value]);
            let s_list = Field::new(
                "entries",
                DataType::List(Arc::clone(s)),
                from_field.is_nullable(),
            );
            let t_list = Field::new(
                "entries",
                DataType::List(Arc::new(t.as_ref().clone().with_nullable(true))),
                to_field.is_nullable(),
            );
            let Some(converted) = replace_matching_cast(ctx, entries, &s_list, &t_list)? else {
                return Ok(None);
            };
            ScalarUDF::from(MapFromEntries::new(
                ctx.config.map_key_dedup_policy_last_win,
            ))
            .call(vec![converted])
        }
        _ if policy == StoreAssignmentPolicy::Strict
            && !strict_store_assignment_compatible(from, to) =>
        {
            return plan_err!("[CANNOT_UP_CAST_DATATYPE] Cannot up cast {from} to {to}");
        }
        (_, DataType::List(_) | DataType::LargeList(_)) => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (DataType::Date32, _) if legacy && (to.is_numeric() || to == &DataType::Boolean) => {
            lit(ScalarValue::try_new_null(to)?)
        }
        (DataType::Date32, _) if to.is_numeric() => {
            return Err(invalid("WITH_FUNC_SUGGESTION"));
        }
        (_, DataType::Date32) if from.is_numeric() => {
            return Err(invalid(if legacy {
                "WITHOUT_SUGGESTION"
            } else {
                "WITH_FUNC_SUGGESTION"
            }));
        }
        (DataType::Timestamp(_, None), _) if to.is_numeric() => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (_, DataType::Timestamp(_, None)) if from.is_numeric() => {
            return Err(invalid("WITHOUT_SUGGESTION"));
        }
        (_, DataType::Boolean) if from.is_decimal() => {
            value.not_eq(lit(ScalarValue::new_zero(from)?))
        }
        (DataType::Boolean, _) if to.is_decimal() => {
            let integer = cast(value, DataType::Int8);
            if legacy {
                try_cast(integer, to.clone())
            } else {
                cast(integer, to.clone())
            }
        }
        (DataType::Timestamp(_, Some(_)), DataType::Boolean) if legacy => {
            cast(value, DataType::Int64).not_eq(lit(0_i64))
        }
        (DataType::Boolean, DataType::Timestamp(_, Some(_))) if legacy => {
            cast(cast(value, DataType::Int64), to.clone())
        }
        _ if from.is_signed_integer() && to.is_binary() => {
            if !legacy {
                return Err(invalid("WITH_CONF_SUGGESTION"));
            }
            let width = lit(2 * from.primitive_width().unwrap_or_default() as i64);
            let hex = right(to_hex(value), width.clone());
            ScalarUDF::from(UnHex::new()).call(vec![lpad(vec![hex, width, lit("0")])])
        }
        _ if from.is_numeric() && to.is_binary() => return Err(invalid("WITHOUT_SUGGESTION")),
        (_, DataType::Date32) if from.is_string() => {
            ScalarUDF::from(Date::new(legacy)).call(vec![value])
        }
        (_, DataType::Timestamp(TimeUnit::Microsecond, tz))
            if from.is_numeric() || from.is_string() =>
        {
            ScalarUDF::from(Timestamp::try_new(
                tz.as_ref().map(|_| Arc::clone(&zone)),
                !legacy,
                false,
            )?)
            .call(vec![value])
        }
        (DataType::Date32 | DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_))) => {
            cast_timestamp_ntz_to_ltz(value, &zone, legacy)
        }
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
            cast_timestamp_ltz_to_ntz(value, &zone, legacy)
        }
        (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), _) if to.is_numeric() => {
            let micros = cast(value, DataType::Int64);
            let seconds = if to.is_integer() {
                let negative_remainder = (micros.clone() % lit(MICROS_PER_SECOND)).lt(lit(0_i64));
                micros / lit(MICROS_PER_SECOND) - cast(negative_remainder, DataType::Int64)
            } else if to.is_decimal() {
                cast(micros, DataType::Decimal128(19, 0))
                    * lit(ScalarValue::Decimal128(Some(1), 6, 6))
            } else {
                cast(micros, DataType::Float64) / lit(MICROS_PER_SECOND as f64)
            };
            if legacy {
                try_cast(seconds, to.clone())
            } else {
                cast(seconds, to.clone())
            }
        }
        (DataType::Float32 | DataType::Float64, DataType::Decimal128(p, s)) => {
            ScalarUDF::from(FloatToDecimal::new(*p, *s, legacy)).call(vec![value])
        }
        (DataType::Decimal128(_, scale), _) if legacy && *scale > 6 && to.is_string() => {
            legacy_decimal_string(value, *scale)?
        }
        _ if to.is_string()
            && (from.is_nested()
                || from.is_floating()
                || matches!(from, DataType::Timestamp(_, _))) =>
        {
            ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(&zone)))).call(vec![value])
        }
        _ if from.is_string() && to.is_floating() => {
            let value = regexp_replace(value, lit(r"([0-9.])[dDfF]\s*$"), lit("${1}"), None);
            if legacy {
                try_cast(value, to.clone())
            } else {
                cast(value, to.clone())
            }
        }
        (_, DataType::Int8 | DataType::Int16 | DataType::Int32) if legacy && from.is_string() => {
            let integer = ScalarUDF::from(CastStringToInt32::new()).call(vec![value]);
            try_cast(integer, to.clone())
        }
        (_, DataType::Int64) if legacy && from.is_string() => {
            let value = regexp_replace(
                value,
                lit(r"^\s*([+-]?)([0-9]*)\.[0-9]*\s*$"),
                lit("${1}0${2}"),
                None,
            );
            try_cast(value, to.clone())
        }
        _ if legacy && from.is_numeric() && to.is_decimal() => try_cast(value, to.clone()),
        _ if legacy && from.is_string() && (to.is_numeric() || to == &DataType::Boolean) => {
            try_cast(value, to.clone())
        }
        _ if legacy
            && to.is_signed_integer()
            && (from.is_signed_integer() || from.is_floating() || from.is_decimal()) =>
        {
            legacy_integer_assignment(value, from, to)?
        }
        _ => return Ok(None),
    };
    Ok(Some(result))
}

pub(in crate::services::command::write::replace) fn cast_struct_positionally(
    expr: Expr,
    from: &DataType,
    to: &DataType,
    is_try: bool,
) -> Expr {
    let target = relax_struct_nullability_for_cast(from, &unique_struct_field_names(to));
    let renamed_type = build_rename_target_type(from, &target);
    let prepare_for_cast = &target != to && renamed_type != target;
    let renamed = if &renamed_type != from || prepare_for_cast {
        let arguments = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::new_from_impl(StructRename::new(renamed_type.clone())).call(arguments)
    } else {
        expr
    };
    let converted = if renamed_type == target {
        renamed
    } else if is_try {
        try_cast(renamed, target.clone())
    } else {
        cast(renamed, target.clone())
    };
    if &target != to {
        ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![converted])
    } else {
        converted
    }
}

pub(in crate::services::command::write::replace) fn relax_struct_nullability_for_cast(
    from: &DataType,
    to: &DataType,
) -> DataType {
    if is_marked_variant_storage_type(from) && is_marked_variant_storage_type(to) {
        return from.clone();
    }
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            let fields = dst
                .iter()
                .map(|t| {
                    if let Some(s) = src.iter().find(|sf| sf.name() == t.name()) {
                        let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
                        let nullable = s.is_nullable() || t.is_nullable();
                        Arc::new(
                            t.as_ref()
                                .clone()
                                .with_data_type(dt)
                                .with_nullable(nullable),
                        )
                    } else {
                        Arc::new(t.as_ref().clone().with_nullable(true))
                    }
                })
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(s), DataType::List(t)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            DataType::List(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (DataType::LargeList(s), DataType::LargeList(t)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            let nullable = s.is_nullable() || t.is_nullable();
            DataType::LargeList(Arc::new(
                t.as_ref()
                    .clone()
                    .with_data_type(dt)
                    .with_nullable(nullable),
            ))
        }
        (DataType::Map(s, sorted), DataType::Map(t, _)) => {
            let dt = relax_struct_nullability_for_cast(s.data_type(), t.data_type());
            DataType::Map(Arc::new(t.as_ref().clone().with_data_type(dt)), *sorted)
        }
        _ => to.clone(),
    }
}

fn legacy_decimal_string(value: Expr, scale: i8) -> Result<Expr> {
    let plain = cast(value, DataType::Utf8);
    let small = plain
        .clone()
        .like(lit("0.000000%"))
        .or(plain.clone().like(lit("-0.000000%")));
    let digits = regexp_replace(plain.clone(), lit(r"^-?0\.0*([0-9]+)$"), lit("$1"), None);
    let exponent = character_length(digits.clone()) - lit(i32::from(scale) + 1);
    let mantissa = regexp_replace(digits, lit(r"^([0-9])([0-9]+)$"), lit("$1.$2"), None);
    let sign = when(plain.clone().like(lit("-%")), lit("-")).otherwise(lit(""))?;
    let scientific = concat(vec![
        sign,
        mantissa,
        lit("E"),
        cast(exponent, DataType::Utf8),
    ]);
    when(small, scientific).otherwise(plain)
}

fn legacy_integer_assignment(value: Expr, from: &DataType, to: &DataType) -> Result<Expr> {
    let integer = if from.is_floating() {
        let (min, max) = if *to == DataType::Int64 {
            (i64::MIN, i64::MAX)
        } else {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        };
        let value = cast(value, DataType::Float64);
        when(isnan(value.clone()), lit(0_i64))
            .when(value.clone().gt_eq(lit(max as f64)), lit(max))
            .when(value.clone().lt_eq(lit(min as f64)), lit(min))
            .otherwise(try_cast(value, DataType::Int64))?
    } else if matches!(from, DataType::Decimal128(p, s) if i16::from(*p) - i16::from(*s) >= 19) {
        let modulus = lit(ScalarValue::Decimal128(Some(1_i128 << 64), 20, 0));
        let whole = cast(trunc(vec![value]), DataType::Decimal128(38, 0));
        let rem = whole % modulus.clone();
        let signed = when(rem.clone().gt(lit(i64::MAX)), rem.clone() - modulus.clone())
            .when(rem.clone().lt(lit(i64::MIN)), rem.clone() + modulus)
            .otherwise(rem)?;
        cast(signed, DataType::Int64)
    } else {
        cast(value, DataType::Int64)
    };
    let shift = match to {
        DataType::Int8 => 56_i64,
        DataType::Int16 => 48,
        DataType::Int32 => 32,
        _ => return Ok(integer),
    };
    let signed = bitwise_shift_right(bitwise_shift_left(integer, lit(shift)), lit(shift));
    Ok(cast(signed, to.clone()))
}

fn unique_struct_field_names(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let mut seen = HashSet::with_capacity(fields.len());
            let mut out = Vec::with_capacity(fields.len());
            for (idx, f) in fields.iter().enumerate() {
                let child_dt = unique_struct_field_names(f.data_type());
                let name = if seen.insert(f.name().clone()) {
                    f.name().clone()
                } else {
                    format!("__sail_dup_{idx}_{}", f.name())
                };
                out.push(Arc::new(
                    f.as_ref().clone().with_name(name).with_data_type(child_dt),
                ));
            }
            DataType::Struct(out.into())
        }
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(f.data_type())),
        )),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(f.data_type())),
        )),
        DataType::Map(f, sorted) => DataType::Map(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(unique_struct_field_names(f.data_type())),
            ),
            *sorted,
        ),
        other => other.clone(),
    }
}

fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    if is_marked_variant_storage_type(from) && is_marked_variant_storage_type(to) {
        return from.clone();
    }
    match (from, to) {
        (DataType::Struct(src), DataType::Struct(dst)) if src.len() == dst.len() => {
            let fields = src
                .iter()
                .zip(dst.iter())
                .map(|(s, t)| {
                    let dt = build_rename_target_type(s.data_type(), t.data_type());
                    Arc::new(s.as_ref().clone().with_name(t.name()).with_data_type(dt))
                })
                .collect();
            DataType::Struct(fields)
        }
        (DataType::List(s), DataType::List(t)) => {
            DataType::List(Arc::new(s.as_ref().clone().with_data_type(
                build_rename_target_type(s.data_type(), t.data_type()),
            )))
        }
        (DataType::LargeList(s), DataType::LargeList(t)) => DataType::LargeList(Arc::new(
            s.as_ref()
                .clone()
                .with_data_type(build_rename_target_type(s.data_type(), t.data_type())),
        )),
        (DataType::Map(s, sorted), DataType::Map(t, _)) => DataType::Map(
            Arc::new(
                s.as_ref()
                    .clone()
                    .with_data_type(build_rename_target_type(s.data_type(), t.data_type())),
            ),
            *sorted,
        ),
        _ => from.clone(),
    }
}
