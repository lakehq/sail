// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::functions_nested::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{ExprSchemable, HigherOrderUDF, ScalarUDF, cast, expr, lit, when};
use datafusion_functions::core::get_field;
use sail_common_datafusion::data_type::{
    has_aligned_field_names, has_unique_field_names, list_element_field,
    struct_names_same_unique_set, unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_expr_to_field, cast_with_type_metadata, coerced_type_field,
    data_type_contains_time, field_has_type_metadata, fields_have_same_logical_type,
    widen_mixed_time_arguments,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, time_coercion,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use sail_function::scalar::map::map_keys::MapKeys;
use sail_function::scalar::map::str_to_map::StrToMap;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;

use super::array::widen_time_array_element;
use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::{
    coerce_timestamp_ntz_array_element, coerce_timestamp_ntz_values,
};

fn map(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    if !input.arguments.len().is_multiple_of(2) {
        return Err(PlanError::InvalidArgument(format!(
            "map(k1, v1, k2, v2, ...): expect number of args to be multiple of 2, got {}",
            input.arguments.len()
        )));
    }

    let schema = input.function_context.schema;
    let (pairs, remainder) = input.arguments.as_chunks::<2>();
    debug_assert!(remainder.is_empty());
    let (keys, values): (Vec<_>, Vec<_>) = pairs
        .iter()
        .map(|[key, value]| (key.clone(), value.clone()))
        .unzip();
    let (keys, values) = if input.function_context.plan_config.ansi_mode {
        (
            coerce_ansi_map_strings(keys, schema)?,
            coerce_ansi_map_strings(values, schema)?,
        )
    } else {
        (keys, values)
    };
    let timezone = &input.function_context.plan_config.session_timezone;
    let keys = coerce_timestamp_ntz_values(keys, schema, timezone)?;
    let values = coerce_timestamp_ntz_values(values, schema, timezone)?;
    let keys = widen_mixed_time_arguments(keys, schema);
    let values = widen_mixed_time_arguments(values, schema);

    let array = ScalarUDF::from(ArrayFromValues::new());
    let keys = array.call(keys);
    let values = array.call(values);
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn coerce_ansi_map_strings(
    arguments: Vec<expr::Expr>,
    schema: &DFSchemaRef,
) -> PlanResult<Vec<expr::Expr>> {
    let fields = arguments
        .iter()
        .map(|argument| argument.to_field(schema.as_ref()).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    if !fields.iter().any(|f| f.data_type().is_string()) {
        return Ok(arguments);
    }
    let target = fields
        .iter()
        .try_fold(DataType::Null, |previous, field| {
            ansi_map_common_type(&previous, field.data_type())
        })
        .ok_or_else(|| PlanError::analysis("map arguments have incompatible types"))?;
    let field_refs: Vec<&Field> = fields.iter().map(AsRef::as_ref).collect();
    let target_field = coerced_type_field(&Field::new("cast", target.clone(), true), &field_refs)?;
    let has_top_level_meta = TYPE_METADATA_KEYS
        .iter()
        .any(|&key| target_field.metadata().contains_key(key));
    arguments
        .into_iter()
        .zip(fields)
        .map(|(argument, src_field)| {
            let source = src_field.data_type();
            if source.is_null() || fields_have_same_logical_type(src_field.as_ref(), &target_field)
            {
                return Ok(argument);
            }
            let converted = cast_expr_to_field(argument, src_field.as_ref(), &target_field);
            if source.is_string() && !target.is_binary() {
                // Spark retains nullable metadata for string-to-atomic casts in ANSI mode.
                let nullable_expr = when(lit(true), converted).end()?;
                if has_top_level_meta {
                    Ok(cast_with_type_metadata(nullable_expr, &target_field))
                } else {
                    Ok(nullable_expr)
                }
            } else {
                Ok(converted)
            }
        })
        .collect()
}

fn ansi_map_common_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if left == right || right.is_null() {
        return Some(left.clone());
    }
    if left.is_null() {
        return Some(right.clone());
    }
    if left.is_string() != right.is_string() {
        let atomic = if left.is_string() { right } else { left };
        return if atomic.is_integer() {
            Some(DataType::Int64)
        } else if atomic.is_numeric() {
            Some(DataType::Float64)
        } else if atomic.is_nested()
            || matches!(atomic, DataType::Interval(_) | DataType::Duration(_))
        {
            None
        } else {
            Some(atomic.clone())
        };
    }
    if left.is_numeric() && right.is_numeric() && (left.is_floating() || right.is_floating()) {
        return Some(DataType::Float64);
    }
    comparison_coercion(left, right)
}

fn map_from_arrays(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let (keys, values) = input.arguments.two()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })
}

fn map_from_entries(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let entries = input.arguments.one()?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(MapFromEntries::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![entries],
        function_context: input.function_context,
    })
}

fn map_entries(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let map = input.arguments.one()?;
    Ok(ScalarUDF::from(MapEntries::new()).call(vec![map]))
}

fn map_keys_expr(map: expr::Expr) -> expr::Expr {
    ScalarUDF::from(MapKeys::new()).call(vec![map])
}

/// Computes Spark's `findWiderTypeForTwo` for `map_concat` when at least one side contains
/// `TIME(0..9)`:
/// - Non-ANSI mode promotes `STRING + TIME(p)` to `STRING`.
/// - ANSI mode promotes `STRING + TIME(p)` to `TIME(p)`, except on direct `Map` keys where
///   `Cast.forceNullable(StringType, TimeType) == true` rejects the coercion.
fn wider_map_concat_time_type(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    let l = unwrap_dictionary_and_ree(left);
    let r = unwrap_dictionary_and_ree(right);
    if l == r {
        return Some(l.clone());
    }
    if l.is_null() {
        return Some(r.clone());
    }
    if r.is_null() {
        return Some(l.clone());
    }
    match (l, r) {
        (DataType::Time32(_) | DataType::Time64(_), DataType::Time32(_) | DataType::Time64(_)) => {
            time_coercion(l, r)
        }
        (s, t @ (DataType::Time32(_) | DataType::Time64(_)))
        | (t @ (DataType::Time32(_) | DataType::Time64(_)), s)
            if s.is_string() =>
        {
            Some(if ansi_mode { t.clone() } else { s.clone() })
        }
        (l_list, r_list)
            if let (Some(lf), Some(rf)) =
                (list_element_field(l_list), list_element_field(r_list)) =>
        {
            if let (DataType::FixedSizeList(_, ls), DataType::FixedSizeList(_, rs)) =
                (l_list, r_list)
                && ls != rs
            {
                return None;
            }
            let elem = wider_map_concat_time_type(lf.data_type(), rf.data_type(), ansi_mode)?;
            let force_null =
                ansi_mode && (lf.data_type().is_string() != rf.data_type().is_string());
            let field = Arc::new(Field::new(
                lf.name(),
                elem,
                lf.is_nullable() || rf.is_nullable() || force_null,
            ));
            Some(match (l_list, r_list) {
                (DataType::LargeList(_), _) | (_, DataType::LargeList(_)) => {
                    DataType::LargeList(field)
                }
                (DataType::LargeListView(_), _) | (_, DataType::LargeListView(_)) => {
                    DataType::LargeListView(field)
                }
                (DataType::ListView(_), DataType::ListView(_)) => DataType::ListView(field),
                (DataType::FixedSizeList(_, sz), DataType::FixedSizeList(_, _)) => {
                    DataType::FixedSizeList(field, *sz)
                }
                _ => DataType::List(field),
            })
        }
        (DataType::Struct(lf), DataType::Struct(rf))
            if lf.len() == rf.len()
                && (has_aligned_field_names(lf, rf) || struct_names_same_unique_set(lf, rf)) =>
        {
            let aligned = has_aligned_field_names(lf, rf);
            let fields = lf
                .iter()
                .enumerate()
                .map(|(i, l_child)| {
                    let r_child = if aligned {
                        rf.get(i)?
                    } else {
                        rf.iter().find(|r| r.name() == l_child.name())?
                    };
                    let dt = wider_map_concat_time_type(
                        l_child.data_type(),
                        r_child.data_type(),
                        ansi_mode,
                    )?;
                    let force_null = ansi_mode
                        && (l_child.data_type().is_string() != r_child.data_type().is_string());
                    Some(Arc::new(Field::new(
                        l_child.name(),
                        dt,
                        l_child.is_nullable() || r_child.is_nullable() || force_null,
                    )))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(DataType::Struct(fields.into()))
        }
        (DataType::Map(le, l_sorted), DataType::Map(re, r_sorted)) => {
            let (DataType::Struct(lkv), DataType::Struct(rkv)) = (le.data_type(), re.data_type())
            else {
                return None;
            };
            let ([lk, lv], [rk, rv]) = (lkv.as_ref(), rkv.as_ref()) else {
                return None;
            };
            let k = wider_map_concat_time_type(lk.data_type(), rk.data_type(), ansi_mode)?;
            if ansi_mode
                && matches!(
                    unwrap_dictionary_and_ree(&k),
                    DataType::Time32(_) | DataType::Time64(_)
                )
                && (unwrap_dictionary_and_ree(lk.data_type()).is_string()
                    || unwrap_dictionary_and_ree(rk.data_type()).is_string())
            {
                return None;
            }
            let v = wider_map_concat_time_type(lv.data_type(), rv.data_type(), ansi_mode)?;
            let val_force_null =
                ansi_mode && (lv.data_type().is_string() != rv.data_type().is_string());
            let entries = Field::new(
                le.name(),
                DataType::Struct(
                    vec![
                        Arc::new(Field::new(lk.name(), k, false)),
                        Arc::new(Field::new(
                            lv.name(),
                            v,
                            lv.is_nullable() || rv.is_nullable() || val_force_null,
                        )),
                    ]
                    .into(),
                ),
                false,
            );
            Some(DataType::Map(Arc::new(entries), *l_sorted && *r_sorted))
        }
        _ if !data_type_contains_time(l) && !data_type_contains_time(r) => {
            if !ansi_mode
                && (l.is_string() || r.is_string())
                && !l.is_nested()
                && !r.is_nested()
                && !matches!(
                    l,
                    DataType::Boolean
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                )
                && !matches!(
                    r,
                    DataType::Boolean
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                )
            {
                Some(DataType::Utf8)
            } else {
                comparison_coercion(l, r)
            }
        }
        _ => None,
    }
}

/// Rewrites `TIME -> STRING` leaves inside `expr` using Spark's `ToUtf8` family so
/// non-ANSI `map_concat` formats `TIME(0..9)` without Arrow's 3-digit fractional zero padding.
fn rewrite_time_to_string_cast(
    expr: &expr::Expr,
    source_type: &DataType,
    source_nullable: bool,
    target_type: &DataType,
    depth: usize,
) -> PlanResult<Option<expr::Expr>> {
    if !data_type_contains_time(source_type) {
        return Ok(None);
    }
    let source_leaf = unwrap_dictionary_and_ree(source_type);
    let target_leaf = unwrap_dictionary_and_ree(target_type);
    let unpacked = || {
        if source_type == source_leaf {
            expr.clone()
        } else {
            cast(expr.clone(), source_leaf.clone())
        }
    };
    let rewritten = match (source_leaf, target_leaf) {
        (
            DataType::Time32(_) | DataType::Time64(_),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => {
            let udf = match target_leaf {
                DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new()),
                DataType::Utf8View => ScalarUDF::from(ToUtf8View::new()),
                _ => ScalarUDF::from(ToUtf8::new()),
            };
            udf.call(vec![unpacked()])
        }
        (s_list, t_list)
            if let (Some(sf), Some(tf)) =
                (list_element_field(s_list), list_element_field(t_list)) =>
        {
            let param_name = format!("__sail_map_concat_elem_{depth}");
            let param_expr = expr::Expr::LambdaVariable(LambdaVariable::new(
                param_name.clone(),
                Some(Arc::clone(sf)),
            ));
            let Some(body) = rewrite_time_to_string_cast(
                &param_expr,
                sf.data_type(),
                sf.is_nullable(),
                tf.data_type(),
                depth + 1,
            )?
            else {
                return Ok(None);
            };
            let list_expr = match s_list {
                DataType::List(_) | DataType::LargeList(_) => unpacked(),
                DataType::LargeListView(_) => cast(unpacked(), DataType::LargeList(Arc::clone(sf))),
                _ => cast(unpacked(), DataType::List(Arc::clone(sf))),
            };
            expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                vec![
                    list_expr,
                    expr::Expr::Lambda(Lambda::new(vec![param_name], body)),
                ],
            ))
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            let unpacked_val = unpacked();
            let by_name = !has_aligned_field_names(sf, tf) && struct_names_same_unique_set(sf, tf);
            let (extract_base, extract_names) = if by_name || has_unique_field_names(sf) {
                let names = sf.iter().map(|f| f.name().clone()).collect::<Vec<_>>();
                (unpacked_val.clone(), names)
            } else {
                let unique_names = (0..sf.len())
                    .map(|idx| format!("__sail_map_concat_field_{depth}_{idx}"))
                    .collect::<Vec<_>>();
                let unique_fields = sf
                    .iter()
                    .zip(&unique_names)
                    .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name)))
                    .collect::<Vec<_>>();
                let renamed = ScalarUDF::from(StructRename::new(DataType::Struct(Fields::from(
                    unique_fields,
                ))))
                .call(vec![unpacked_val.clone()]);
                (renamed, unique_names)
            };
            let targets_by_name: HashMap<&str, _> = if by_name {
                tf.iter().map(|f| (f.name().as_str(), f)).collect()
            } else {
                HashMap::new()
            };
            let mut changed = false;
            let mut children = Vec::with_capacity(sf.len());
            for (idx, (field, extract_name)) in sf.iter().zip(&extract_names).enumerate() {
                let child = get_field().call(vec![extract_base.clone(), lit(extract_name.clone())]);
                let matched_target = if by_name {
                    targets_by_name.get(field.name().as_str()).copied()
                } else {
                    tf.get(idx)
                };
                let rewritten = match matched_target {
                    Some(target_field) => rewrite_time_to_string_cast(
                        &child,
                        field.data_type(),
                        field.is_nullable(),
                        target_field.data_type(),
                        depth + 1,
                    )?,
                    None => None,
                };
                changed |= rewritten.is_some();
                children.push(rewritten.unwrap_or(child));
            }
            if !changed {
                return Ok(None);
            }
            let names = sf.iter().map(|f| f.name().clone()).collect();
            let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(children);
            if source_nullable {
                when(unpacked_val.is_null(), lit(ScalarValue::Null)).otherwise(rebuilt)?
            } else {
                rebuilt
            }
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
            else {
                return Ok(None);
            };
            let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref()) else {
                return Ok(None);
            };
            let key_param = format!("__sail_map_concat_k_{depth}");
            let val_param = format!("__sail_map_concat_v_{depth}");
            let key_expr = expr::Expr::LambdaVariable(LambdaVariable::new(
                key_param.clone(),
                Some(Arc::clone(sk)),
            ));
            let val_expr = expr::Expr::LambdaVariable(LambdaVariable::new(
                val_param.clone(),
                Some(Arc::clone(sv)),
            ));
            let key_body = rewrite_time_to_string_cast(
                &key_expr,
                sk.data_type(),
                sk.is_nullable(),
                tk.data_type(),
                depth + 1,
            )?;
            let val_body = rewrite_time_to_string_cast(
                &val_expr,
                sv.data_type(),
                sv.is_nullable(),
                tv.data_type(),
                depth + 1,
            )?;
            if key_body.is_none() && val_body.is_none() {
                return Ok(None);
            }
            let mut map_expr = unpacked();
            if let Some(val_body) = val_body {
                map_expr = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
                    Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())),
                    vec![
                        map_expr,
                        expr::Expr::Lambda(Lambda::new(
                            vec![key_param.clone(), val_param.clone()],
                            val_body,
                        )),
                    ],
                ));
            }
            if let Some(key_body) = key_body {
                map_expr = expr::Expr::HigherOrderFunction(HigherOrderFunction::new(
                    Arc::new(HigherOrderUDF::new_from_impl(
                        TransformKeys::new_preserving_duplicates(),
                    )),
                    vec![
                        map_expr,
                        expr::Expr::Lambda(Lambda::new(vec![key_param, val_param], key_body)),
                    ],
                ));
            }
            map_expr
        }
        _ => return Ok(None),
    };
    Ok(Some(rewritten))
}

fn concat_map_lists_preserving_metadata(
    lists: Vec<expr::Expr>,
    schema: &DFSchemaRef,
    ansi_mode: bool,
    is_key: bool,
) -> PlanResult<expr::Expr> {
    let fields = lists
        .iter()
        .map(|list| list.to_field(schema.as_ref()).map(|(_, f)| f))
        .collect::<Result<Vec<_>, _>>()?;
    let any_time = fields
        .iter()
        .any(|f| data_type_contains_time(f.data_type()));
    let lists = if any_time {
        let mut elem_fields: Vec<&Field> = Vec::with_capacity(fields.len());
        let mut use_large_list = false;
        for f in &fields {
            if f.data_type().is_null() {
                continue;
            }
            let dt = unwrap_dictionary_and_ree(f.data_type());
            if matches!(dt, DataType::LargeList(_) | DataType::LargeListView(_)) {
                use_large_list = true;
            }
            let Some(elem) = list_element_field(dt) else {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Input to `map_concat` should all be \
                     the same type.",
                ));
            };
            elem_fields.push(elem.as_ref());
        }
        if let Some(common_elem_dt) = elem_fields
            .iter()
            .try_fold(None::<DataType>, |acc, f| match acc {
                None => Some(Some(f.data_type().clone())),
                Some(prev) => wider_map_concat_time_type(&prev, f.data_type(), ansi_mode).map(Some),
            })
            .flatten()
        {
            if is_key
                && ansi_mode
                && matches!(
                    unwrap_dictionary_and_ree(&common_elem_dt),
                    DataType::Time32(_) | DataType::Time64(_)
                )
                && elem_fields
                    .iter()
                    .any(|f| unwrap_dictionary_and_ree(f.data_type()).is_string())
            {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Input to `map_concat` should all be \
                     the same type.",
                ));
            }
            let elem_nullable = !is_key || elem_fields.iter().any(|f| f.is_nullable());
            let target_elem = coerced_type_field(
                &Field::new("item", common_elem_dt, elem_nullable),
                &elem_fields,
            )?;
            let target_list_dt = if use_large_list {
                DataType::LargeList(Arc::new(target_elem))
            } else {
                DataType::List(Arc::new(target_elem))
            };
            lists
                .into_iter()
                .zip(fields.iter())
                .map(|(list, f)| {
                    if f.data_type().is_null() || f.data_type() == &target_list_dt {
                        return Ok(list);
                    }
                    let list = if !ansi_mode
                        && let Some(rewritten) = rewrite_time_to_string_cast(
                            &list,
                            f.data_type(),
                            f.is_nullable(),
                            &target_list_dt,
                            0,
                        )? {
                        rewritten
                    } else {
                        list
                    };
                    let (_, cur_field) = list.to_field(schema.as_ref())?;
                    if cur_field.data_type() != &target_list_dt
                        && can_cast_types(cur_field.data_type(), &target_list_dt)
                    {
                        Ok(cast(list, target_list_dt.clone()))
                    } else {
                        Ok(list)
                    }
                })
                .collect::<PlanResult<Vec<_>>>()?
        } else {
            return Err(PlanError::analysis(
                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Input to `map_concat` should all be \
                 the same type.",
            ));
        }
    } else {
        lists
    };
    let concatenated = expr_fn::array_concat(lists);
    let post_fields = if any_time {
        match &concatenated {
            expr::Expr::ScalarFunction(sf) => sf
                .args
                .iter()
                .map(|list| list.to_field(schema.as_ref()).map(|(_, f)| f))
                .collect::<Result<Vec<_>, _>>()?,
            _ => fields,
        }
    } else {
        fields
    };
    if !post_fields
        .iter()
        .any(|f| field_has_type_metadata(f.as_ref()))
    {
        return Ok(concatenated);
    }
    let post_refs: Vec<&Field> = post_fields.iter().map(AsRef::as_ref).collect();
    let (_, concat_field) = concatenated.to_field(schema.as_ref())?;
    let target_field = coerced_type_field(concat_field.as_ref(), &post_refs)?;
    if target_field.data_type() == concat_field.data_type() {
        Ok(concatenated)
    } else {
        Ok(cast(concatenated, target_field.data_type().clone()))
    }
}

fn map_concat(mut input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use datafusion_expr::Expr;

    use crate::function::common::ScalarFunctionBuilder as F;

    // If any input is NULL, return NULL
    // This is done by creating a CASE expression that checks each input for NULL
    if input.arguments.is_empty() {
        return Ok(lit(ScalarValue::Null));
    }
    input.arguments = coerce_timestamp_ntz_values(
        input.arguments,
        input.function_context.schema,
        &input.function_context.plan_config.session_timezone,
    )?;

    // Build the result expression
    let (keys, values): (Vec<_>, Vec<_>) = input
        .arguments
        .iter()
        .map(|map| (map_keys_expr(map.clone()), expr_fn::map_values(map.clone())))
        .unzip();

    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let keys =
        concat_map_lists_preserving_metadata(keys, input.function_context.schema, ansi_mode, true)?;
    let values = concat_map_lists_preserving_metadata(
        values,
        input.function_context.schema,
        ansi_mode,
        false,
    )?;
    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    let result = F::udf(MapFromArrays::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![keys, values],
        function_context: input.function_context,
    })?;

    // Wrap the result with CASE to handle NULLs:
    // CASE WHEN arg1 IS NULL OR arg2 IS NULL OR ... THEN NULL ELSE result END
    // We already checked that arguments is not empty, so reduce will always return Some
    match input
        .arguments
        .iter()
        .map(|arg| arg.clone().is_null())
        .reduce(|a, b| a.or(b))
    {
        Some(null_check) => Ok(Expr::Case(expr::Case {
            expr: None,
            when_then_expr: vec![(Box::new(null_check), Box::new(lit(ScalarValue::Null)))],
            else_expr: Some(Box::new(result)),
        })),
        _ => {
            // This should never happen because we checked arguments is not empty
            Ok(result)
        }
    }
}

fn map_contains_key(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let schema = input.function_context.schema;
    let (map, key) = input.arguments.two()?;
    let (keys, key) = coerce_timestamp_ntz_array_element(
        map_keys_expr(map),
        key,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let (keys, key) = widen_time_array_element(keys, key, schema, "map_contains_key")?;
    Ok(expr_fn::array_has(keys, key))
}

fn str_to_map(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    use crate::function::common::ScalarFunctionBuilder as F;

    let (strs, delims) = input.arguments.at_least_one()?;

    let pair_delims = delims.first().cloned().unwrap_or(lit(","));
    let key_value_delims = delims.get(1).cloned().unwrap_or(lit(":"));

    let last_value_wins =
        input.function_context.plan_config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
    F::udf(StrToMap::new(last_value_wins))(ScalarFunctionInput {
        arguments: vec![strs, pair_delims, key_value_delims],
        function_context: input.function_context,
    })
}

pub(super) fn list_built_in_map_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("map", F::custom(map)),
        ("map_concat", F::custom(map_concat)),
        ("map_contains_key", F::custom(map_contains_key)),
        ("map_entries", F::custom(map_entries)),
        ("map_from_arrays", F::custom(map_from_arrays)),
        ("map_from_entries", F::custom(map_from_entries)),
        ("map_keys", F::unary(map_keys_expr)),
        ("map_values", F::unary(expr_fn::map_values)),
        ("str_to_map", F::custom(str_to_map)),
    ]
}
