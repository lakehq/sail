// SPDX-License-Identifier: Apache-2.0

//! Spark-compatible `STRING -> TIME(0..9)` casting across scalar and nested Arrow containers.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit, UnionFields};
use datafusion_common::cast::{as_large_string_array, as_string_array, as_string_view_array};
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::calendar::{
    NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, truncate_nanos,
};
use sail_common::datetime::parse::parse_time_nanoseconds;

use crate::array::container_walk::{StructMatchMode, WalkConfig, walk_arrow_array};
use crate::data_type::{
    has_aligned_field_names, has_unique_field_names, list_element_field,
    normalize_map_entries_nullability, struct_names_same_unique_set, unpacked_values_nullable,
    unwrap_encoded_field,
};
use crate::metadata::{
    field_time_precision, field_with_type_metadata, sync_top_level_type_metadata,
};

fn invalid_time_cast_error(value: &str, precision: u8) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast to \
         \"TIME({precision})\" because it is malformed. Correct the value as per the syntax, or \
         change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
    ))
}

/// Parses a Spark `TIME` string and truncates fractional seconds toward zero to
/// `target_precision` (`0..=9`), returning signed ticks in `unit`.
#[inline]
pub fn parse_time_string_to_ticks(
    value: &str,
    unit: TimeUnit,
    target_precision: u8,
) -> Option<i64> {
    let nanos = parse_time_nanoseconds(value)?;
    let truncated = truncate_nanos(nanos, target_precision);
    Some(match unit {
        TimeUnit::Second => truncated / NANOS_PER_SECOND,
        TimeUnit::Millisecond => truncated / NANOS_PER_MILLI,
        TimeUnit::Microsecond => truncated / NANOS_PER_MICRO,
        TimeUnit::Nanosecond => truncated,
    })
}

fn parse_string_iter_i64<'a>(
    iter: impl Iterator<Item = Option<&'a str>>,
    unit: TimeUnit,
    precision: u8,
    safe: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<Vec<Option<i64>>> {
    iter.enumerate()
        .map(|(idx, opt)| {
            if active_mask.is_some_and(|m| m.is_null(idx)) {
                return Ok(None);
            }
            let Some(value) = opt else {
                return Ok(None);
            };
            match parse_time_string_to_ticks(value, unit, precision) {
                Some(ticks) => Ok(Some(ticks)),
                None if safe => Ok(None),
                None => Err(invalid_time_cast_error(value, precision)),
            }
        })
        .collect()
}

fn parse_string_iter_i32<'a>(
    iter: impl Iterator<Item = Option<&'a str>>,
    unit: TimeUnit,
    precision: u8,
    safe: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<Vec<Option<i32>>> {
    iter.enumerate()
        .map(|(idx, opt)| {
            if active_mask.is_some_and(|m| m.is_null(idx)) {
                return Ok(None);
            }
            let Some(value) = opt else {
                return Ok(None);
            };
            match parse_time_string_to_ticks(value, unit, precision)
                .and_then(|ticks| i32::try_from(ticks).ok())
            {
                Some(ticks) => Ok(Some(ticks)),
                None if safe => Ok(None),
                None => Err(invalid_time_cast_error(value, precision)),
            }
        })
        .collect()
}

/// Converts a leaf Arrow string array (`Utf8`, `LargeUtf8`, `Utf8View`) into a `Time32` or
/// `Time64` array matching `target_field`'s unit and `SPARK::time::precision`, skipping slots
/// masked inactive by `active_mask`.
pub fn cast_string_array_to_time_leaf(
    array: &ArrayRef,
    target_field: &Field,
    safe: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let precision = field_time_precision(target_field).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Target field for string-to-time cast is not a TIME type: {}",
            target_field.data_type()
        ))
    })?;
    match target_field.data_type() {
        DataType::Time32(unit @ TimeUnit::Second) => {
            let values = match array.data_type() {
                DataType::Utf8 => parse_string_iter_i32(
                    as_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::LargeUtf8 => parse_string_iter_i32(
                    as_large_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::Utf8View => parse_string_iter_i32(
                    as_string_view_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported source type for string-to-time cast: {other}"
                    )));
                }
            };
            Ok(Arc::new(Time32SecondArray::from(values)))
        }
        DataType::Time32(unit @ TimeUnit::Millisecond) => {
            let values = match array.data_type() {
                DataType::Utf8 => parse_string_iter_i32(
                    as_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::LargeUtf8 => parse_string_iter_i32(
                    as_large_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::Utf8View => parse_string_iter_i32(
                    as_string_view_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported source type for string-to-time cast: {other}"
                    )));
                }
            };
            Ok(Arc::new(Time32MillisecondArray::from(values)))
        }
        DataType::Time64(unit @ TimeUnit::Microsecond) => {
            let values = match array.data_type() {
                DataType::Utf8 => parse_string_iter_i64(
                    as_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::LargeUtf8 => parse_string_iter_i64(
                    as_large_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::Utf8View => parse_string_iter_i64(
                    as_string_view_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported source type for string-to-time cast: {other}"
                    )));
                }
            };
            Ok(Arc::new(Time64MicrosecondArray::from(values)))
        }
        DataType::Time64(unit @ TimeUnit::Nanosecond) => {
            let values = match array.data_type() {
                DataType::Utf8 => parse_string_iter_i64(
                    as_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::LargeUtf8 => parse_string_iter_i64(
                    as_large_string_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                DataType::Utf8View => parse_string_iter_i64(
                    as_string_view_array(array)?.iter(),
                    *unit,
                    precision,
                    safe,
                    active_mask,
                )?,
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unsupported source type for string-to-time cast: {other}"
                    )));
                }
            };
            Ok(Arc::new(Time64NanosecondArray::from(values)))
        }
        other => Err(DataFusionError::Internal(format!(
            "Unsupported target type for string-to-time cast: {other}"
        ))),
    }
}

fn match_target_struct_field<'a>(
    source_fields: &Fields,
    target_fields: &'a Fields,
    source_index: usize,
    source_field: &Field,
    struct_matching: StructMatchMode,
) -> Option<&'a FieldRef> {
    let use_positional = match struct_matching {
        StructMatchMode::Positional => true,
        StructMatchMode::ByNameCaseInsensitive => false,
        StructMatchMode::ArrowCast => {
            if has_aligned_field_names(source_fields, target_fields) {
                true
            } else {
                !(has_unique_field_names(source_fields)
                    && has_unique_field_names(target_fields)
                    && (target_fields
                        .iter()
                        .all(|tf| source_fields.iter().any(|sf| sf.name() == tf.name()))
                        || (!source_fields.is_empty()
                            && source_fields
                                .iter()
                                .all(|sf| target_fields.iter().any(|tf| tf.name() == sf.name())))))
            }
        }
        StructMatchMode::Coercion => !struct_names_same_unique_set(source_fields, target_fields),
    };
    if use_positional {
        (source_fields.len() == target_fields.len())
            .then(|| target_fields.get(source_index))
            .flatten()
    } else {
        target_fields
            .iter()
            .find(|tf| tf.name() == source_field.name())
            .or_else(|| {
                (struct_matching == StructMatchMode::ByNameCaseInsensitive).then(|| {
                    target_fields.iter().find(|tf| {
                        sail_common::utils::string::spark_case_insensitive_name_eq(
                            tf.name(),
                            source_field.name(),
                        )
                    })
                })?
            })
    }
}

/// Returns `true` when converting `source` to `target` involves at least one leaf conversion
/// from `Utf8`/`LargeUtf8`/`Utf8View` to `Time32`/`Time64` (at top level or inside any nested
/// Arrow container or encoding).
pub fn field_has_string_to_time_leaf(
    source: &Field,
    target: &Field,
    struct_matching: StructMatchMode,
) -> bool {
    if crate::schema::is_opaque_storage_field(source)
        || crate::schema::is_opaque_storage_field(target)
    {
        return false;
    }
    let src_leaf = unwrap_encoded_field(source);
    let tgt_leaf = unwrap_encoded_field(target);
    if src_leaf.data_type().is_string()
        && matches!(
            tgt_leaf.data_type(),
            DataType::Time32(_) | DataType::Time64(_)
        )
    {
        return true;
    }
    match (src_leaf.data_type(), tgt_leaf.data_type()) {
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            sf.iter().enumerate().any(|(idx, s_child)| {
                match_target_struct_field(sf, tf, idx, s_child.as_ref(), struct_matching)
                    .is_some_and(|t_child| {
                        field_has_string_to_time_leaf(
                            s_child.as_ref(),
                            t_child.as_ref(),
                            struct_matching,
                        )
                    })
            })
        }
        (DataType::FixedSizeList(sf, s_sz), DataType::FixedSizeList(tf, t_sz)) => {
            s_sz == t_sz && field_has_string_to_time_leaf(sf.as_ref(), tf.as_ref(), struct_matching)
        }
        (s_dt, t_dt)
            if let (Some(sf), Some(tf)) = (list_element_field(s_dt), list_element_field(t_dt)) =>
        {
            field_has_string_to_time_leaf(sf.as_ref(), tf.as_ref(), struct_matching)
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            if let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                field_has_string_to_time_leaf(sk.as_ref(), tk.as_ref(), struct_matching)
                    || field_has_string_to_time_leaf(sv.as_ref(), tv.as_ref(), struct_matching)
            } else {
                false
            }
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            sf.iter().zip(tf.iter()).any(|((_, sc), (_, tc))| {
                field_has_string_to_time_leaf(sc.as_ref(), tc.as_ref(), struct_matching)
            })
        }
        _ => false,
    }
}

/// Builds a positionally-aligned target [`Field`] whose structure mirrors `source` while
/// replacing only `STRING -> TIME(p)` leaves with `target`'s `TIME(p)` leaf fields (matching
/// struct fields according to `struct_matching`).
fn align_string_to_time_target(
    source: &Field,
    target: &Field,
    struct_matching: StructMatchMode,
) -> Field {
    if !field_has_string_to_time_leaf(source, target, struct_matching) {
        return source.clone();
    }
    match (source.data_type(), target.data_type()) {
        (DataType::Dictionary(_, sv), DataType::Dictionary(tk, tv)) => {
            let val_src = Field::new("value", sv.as_ref().clone(), source.is_nullable())
                .with_metadata(source.metadata().clone());
            let val_tgt = Field::new("value", tv.as_ref().clone(), target.is_nullable())
                .with_metadata(target.metadata().clone());
            let aligned_val = align_string_to_time_target(&val_src, &val_tgt, struct_matching);
            field_with_type_metadata(source.name(), &aligned_val, target.is_nullable())
                .with_data_type(DataType::Dictionary(
                    tk.clone(),
                    Box::new(aligned_val.data_type().clone()),
                ))
        }
        (DataType::Dictionary(_, sv), _) => {
            let val_src = Field::new(source.name(), sv.as_ref().clone(), source.is_nullable())
                .with_metadata(source.metadata().clone());
            align_string_to_time_target(&val_src, target, struct_matching)
        }
        (DataType::RunEndEncoded(_, sv), DataType::RunEndEncoded(tr, tv)) => {
            let mut val_src = sv.as_ref().clone();
            if !source.metadata().is_empty() {
                let mut meta = val_src.metadata().clone();
                meta.extend(
                    source
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_src = val_src.with_metadata(meta);
            }
            let mut val_tgt = tv.as_ref().clone();
            if !target.metadata().is_empty() {
                let mut meta = val_tgt.metadata().clone();
                meta.extend(
                    target
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_tgt = val_tgt.with_metadata(meta);
            }
            let aligned_val = align_string_to_time_target(&val_src, &val_tgt, struct_matching);
            field_with_type_metadata(source.name(), &aligned_val, target.is_nullable())
                .with_data_type(DataType::RunEndEncoded(
                    Arc::clone(tr),
                    Arc::new(aligned_val),
                ))
        }
        (DataType::RunEndEncoded(_, sv), _) => {
            let mut val_src = sv.as_ref().clone().with_name(source.name());
            if !source.metadata().is_empty() {
                let mut meta = val_src.metadata().clone();
                meta.extend(
                    source
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_src = val_src.with_metadata(meta);
            }
            align_string_to_time_target(&val_src, target, struct_matching)
        }
        (_, DataType::Dictionary(tk, tv)) => {
            let val_tgt = Field::new("value", tv.as_ref().clone(), target.is_nullable())
                .with_metadata(target.metadata().clone());
            let aligned_val = align_string_to_time_target(source, &val_tgt, struct_matching);
            field_with_type_metadata(source.name(), &aligned_val, target.is_nullable())
                .with_data_type(DataType::Dictionary(
                    tk.clone(),
                    Box::new(aligned_val.data_type().clone()),
                ))
        }
        (_, DataType::RunEndEncoded(tr, tv)) => {
            let mut val_tgt = tv.as_ref().clone();
            if !target.metadata().is_empty() {
                let mut meta = val_tgt.metadata().clone();
                meta.extend(
                    target
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_tgt = val_tgt.with_metadata(meta);
            }
            let aligned_val = align_string_to_time_target(source, &val_tgt, struct_matching);
            field_with_type_metadata(source.name(), &aligned_val, target.is_nullable())
                .with_data_type(DataType::RunEndEncoded(
                    Arc::clone(tr),
                    Arc::new(aligned_val),
                ))
        }
        (s_dt, DataType::Time32(_) | DataType::Time64(_)) if s_dt.is_string() => {
            field_with_type_metadata(source.name(), target, target.is_nullable())
        }
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            let fields: Fields = sf
                .iter()
                .enumerate()
                .map(|(idx, s_child)| {
                    if let Some(t_child) =
                        match_target_struct_field(sf, tf, idx, s_child.as_ref(), struct_matching)
                    {
                        Arc::new(align_string_to_time_target(
                            s_child.as_ref(),
                            t_child.as_ref(),
                            struct_matching,
                        ))
                    } else {
                        Arc::clone(s_child)
                    }
                })
                .collect();
            source
                .clone()
                .with_data_type(DataType::Struct(fields))
                .with_nullable(target.is_nullable())
        }
        (s_dt, t_dt)
            if let (Some(sf), Some(tf)) = (list_element_field(s_dt), list_element_field(t_dt)) =>
        {
            let elem = Arc::new(align_string_to_time_target(
                sf.as_ref(),
                tf.as_ref(),
                struct_matching,
            ));
            let dt = match s_dt {
                DataType::List(_) => DataType::List(elem),
                DataType::LargeList(_) => DataType::LargeList(elem),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(elem, *size),
                DataType::ListView(_) => DataType::ListView(elem),
                DataType::LargeListView(_) => DataType::LargeListView(elem),
                _ => s_dt.clone(),
            };
            source
                .clone()
                .with_data_type(dt)
                .with_nullable(target.is_nullable())
        }
        (DataType::Map(se, sorted), DataType::Map(te, _)) => {
            let entries = if let (DataType::Struct(skv), DataType::Struct(tkv)) =
                (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                let k = Arc::new(align_string_to_time_target(
                    sk.as_ref(),
                    tk.as_ref(),
                    struct_matching,
                ));
                let v = Arc::new(align_string_to_time_target(
                    sv.as_ref(),
                    tv.as_ref(),
                    struct_matching,
                ));
                normalize_map_entries_nullability(
                    se.as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(Fields::from(vec![k, v]))),
                    false,
                )
            } else {
                se.as_ref().clone()
            };
            source
                .clone()
                .with_data_type(DataType::Map(Arc::new(entries), *sorted))
                .with_nullable(target.is_nullable())
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            let (type_ids, fields): (Vec<i8>, Vec<FieldRef>) = sf
                .iter()
                .zip(tf.iter())
                .map(|((tid, sc), (_, tc))| {
                    (
                        tid,
                        Arc::new(align_string_to_time_target(
                            sc.as_ref(),
                            tc.as_ref(),
                            struct_matching,
                        )),
                    )
                })
                .unzip();
            let dt = UnionFields::try_new(type_ids, fields)
                .map(|uf| DataType::Union(uf, *sm))
                .unwrap_or_else(|_| source.data_type().clone());
            source
                .clone()
                .with_data_type(dt)
                .with_nullable(target.is_nullable())
        }
        _ => source.clone(),
    }
}

/// Computes the exact runtime output [`Field`] for converting `source` against a positionally
/// aligned `target` field, preserving non-type metadata and bubbling nullability upward whenever
/// `safe` can introduce nulls under a non-nullable nested target field (such as a `Map` key).
pub fn string_to_time_output_field(source: &Field, target: &Field, safe: bool) -> Field {
    string_to_time_output_field_inner(source, target, safe, true).0
}

fn string_to_time_output_field_inner(
    source: &Field,
    target: &Field,
    safe: bool,
    is_top_level: bool,
) -> (Field, bool) {
    if !field_has_string_to_time_leaf(source, target, StructMatchMode::Positional) {
        return (source.clone(), false);
    }

    match (source.data_type(), target.data_type()) {
        (DataType::Dictionary(_, sv), DataType::Dictionary(tk, tv)) => {
            let val_src = Field::new("value", sv.as_ref().clone(), source.is_nullable())
                .with_metadata(source.metadata().clone());
            let val_tgt = Field::new("value", tv.as_ref().clone(), target.is_nullable())
                .with_metadata(target.metadata().clone());
            let (out_val, child_bubble) =
                string_to_time_output_field_inner(&val_src, &val_tgt, safe, true);
            let need_null = source.is_nullable() || out_val.is_nullable() || child_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            let meta = sync_top_level_type_metadata(source.metadata(), out_val.metadata());
            let field = Field::new(
                source.name(),
                DataType::Dictionary(tk.clone(), Box::new(out_val.data_type().clone())),
                nullable,
            );
            let field = if meta.is_empty() {
                field
            } else {
                field.with_metadata(meta)
            };
            (field, bubble)
        }
        (DataType::Dictionary(_, sv), _) => {
            let val_src = Field::new(
                source.name(),
                sv.as_ref().clone(),
                source.is_nullable() || unpacked_values_nullable(source.data_type()),
            )
            .with_metadata(source.metadata().clone());
            string_to_time_output_field_inner(&val_src, target, safe, is_top_level)
        }
        (DataType::RunEndEncoded(_, sv), DataType::RunEndEncoded(tr, tv)) => {
            let mut val_src = sv.as_ref().clone();
            if !source.metadata().is_empty() {
                let mut meta = val_src.metadata().clone();
                meta.extend(
                    source
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_src = val_src.with_metadata(meta);
            }
            let mut val_tgt = tv.as_ref().clone();
            if !target.metadata().is_empty() {
                let mut meta = val_tgt.metadata().clone();
                meta.extend(
                    target
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_tgt = val_tgt.with_metadata(meta);
            }
            let (out_val, child_bubble) =
                string_to_time_output_field_inner(&val_src, &val_tgt, safe, false);
            let need_null = source.is_nullable() || child_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            let meta = sync_top_level_type_metadata(source.metadata(), out_val.metadata());
            let field = Field::new(
                source.name(),
                DataType::RunEndEncoded(Arc::clone(tr), Arc::new(out_val)),
                nullable,
            );
            let field = if meta.is_empty() {
                field
            } else {
                field.with_metadata(meta)
            };
            (field, bubble)
        }
        (DataType::RunEndEncoded(_, sv), _) => {
            let mut val_src = sv.as_ref().clone().with_name(source.name()).with_nullable(
                source.is_nullable() || unpacked_values_nullable(source.data_type()),
            );
            if !source.metadata().is_empty() {
                let mut meta = val_src.metadata().clone();
                meta.extend(
                    source
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_src = val_src.with_metadata(meta);
            }
            string_to_time_output_field_inner(&val_src, target, safe, is_top_level)
        }
        (_, DataType::Dictionary(tk, tv)) => {
            let val_tgt = Field::new("value", tv.as_ref().clone(), target.is_nullable())
                .with_metadata(target.metadata().clone());
            let (out_val, child_bubble) =
                string_to_time_output_field_inner(source, &val_tgt, safe, true);
            let need_null = source.is_nullable() || out_val.is_nullable() || child_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            let meta = sync_top_level_type_metadata(source.metadata(), out_val.metadata());
            let field = Field::new(
                source.name(),
                DataType::Dictionary(tk.clone(), Box::new(out_val.data_type().clone())),
                nullable,
            );
            let field = if meta.is_empty() {
                field
            } else {
                field.with_metadata(meta)
            };
            (field, bubble)
        }
        (_, DataType::RunEndEncoded(tr, tv)) => {
            let mut val_tgt = tv.as_ref().clone();
            if !target.metadata().is_empty() {
                let mut meta = val_tgt.metadata().clone();
                meta.extend(
                    target
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone())),
                );
                val_tgt = val_tgt.with_metadata(meta);
            }
            let (out_val, child_bubble) =
                string_to_time_output_field_inner(source, &val_tgt, safe, false);
            let need_null = source.is_nullable() || child_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            let meta = sync_top_level_type_metadata(source.metadata(), out_val.metadata());
            let field = Field::new(
                source.name(),
                DataType::RunEndEncoded(Arc::clone(tr), Arc::new(out_val)),
                nullable,
            );
            let field = if meta.is_empty() {
                field
            } else {
                field.with_metadata(meta)
            };
            (field, bubble)
        }
        (s_dt, DataType::Time32(_) | DataType::Time64(_)) if s_dt.is_string() => {
            let meta = sync_top_level_type_metadata(source.metadata(), target.metadata());
            let may_produce_null = source.is_nullable() || safe;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (may_produce_null, false)
            } else {
                (false, may_produce_null)
            };
            let field = Field::new(source.name(), target.data_type().clone(), nullable);
            let field = if meta.is_empty() {
                field
            } else {
                field.with_metadata(meta)
            };
            (field, bubble)
        }
        (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == tf.len() => {
            let mut any_bubble = false;
            let fields: Fields = sf
                .iter()
                .zip(tf.iter())
                .map(|(sc, tc)| {
                    let (out_child, child_bubble) =
                        string_to_time_output_field_inner(sc.as_ref(), tc.as_ref(), safe, false);
                    any_bubble |= child_bubble;
                    Arc::new(out_child)
                })
                .collect();
            let need_null = source.is_nullable() || any_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            (
                source
                    .clone()
                    .with_data_type(DataType::Struct(fields))
                    .with_nullable(nullable),
                bubble,
            )
        }
        (s_dt, t_dt)
            if let (Some(sf), Some(tf)) = (list_element_field(s_dt), list_element_field(t_dt)) =>
        {
            let (elem, child_bubble) =
                string_to_time_output_field_inner(sf.as_ref(), tf.as_ref(), safe, false);
            let elem = Arc::new(elem);
            let dt = match s_dt {
                DataType::List(_) => DataType::List(elem),
                DataType::LargeList(_) => DataType::LargeList(elem),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(elem, *size),
                DataType::ListView(_) => DataType::ListView(elem),
                DataType::LargeListView(_) => DataType::LargeListView(elem),
                _ => s_dt.clone(),
            };
            let need_null = source.is_nullable() || child_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            (
                source.clone().with_data_type(dt).with_nullable(nullable),
                bubble,
            )
        }
        (DataType::Map(se, sorted), DataType::Map(te, _)) => {
            let (entries, entries_bubble) = if let (DataType::Struct(skv), DataType::Struct(tkv)) =
                (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                let (k, kb) =
                    string_to_time_output_field_inner(sk.as_ref(), tk.as_ref(), safe, false);
                let (v, vb) =
                    string_to_time_output_field_inner(sv.as_ref(), tv.as_ref(), safe, false);
                let normalized = normalize_map_entries_nullability(
                    se.as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(Fields::from(vec![
                            Arc::new(k),
                            Arc::new(v),
                        ]))),
                    false,
                );
                (normalized, kb || vb)
            } else {
                (se.as_ref().clone(), false)
            };
            let need_null = source.is_nullable() || entries_bubble;
            let (nullable, bubble) = if is_top_level || target.is_nullable() {
                (need_null, false)
            } else {
                (false, need_null)
            };
            (
                source
                    .clone()
                    .with_data_type(DataType::Map(Arc::new(entries), *sorted))
                    .with_nullable(nullable),
                bubble,
            )
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            let (type_ids, fields): (Vec<i8>, Vec<FieldRef>) = sf
                .iter()
                .zip(tf.iter())
                .map(|((tid, sc), (_, tc))| {
                    let (out_child, _) =
                        string_to_time_output_field_inner(sc.as_ref(), tc.as_ref(), safe, false);
                    (tid, Arc::new(out_child))
                })
                .unzip();
            let dt = UnionFields::try_new(type_ids, fields)
                .map(|uf| DataType::Union(uf, *sm))
                .unwrap_or_else(|_| source.data_type().clone());
            (source.clone().with_data_type(dt), false)
        }
        _ => (source.clone(), false),
    }
}

/// Scalar UDF that converts `STRING` (`Utf8` / `LargeUtf8` / `Utf8View`) leaves to Spark
/// `TIME(0..9)` (`Time32` / `Time64`) across top-level values and arbitrarily nested Arrow
/// containers/encodings while leaving all other leaves untouched for downstream casts (`ConvertTz`,
/// `TimeTruncate`, `StructRename`, etc.).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StringToTimeCast {
    signature: Signature,
    target: FieldRef,
    safe: bool,
}

impl StringToTimeCast {
    pub fn new(target: FieldRef, safe: bool) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            target,
            safe,
        }
    }

    pub fn target(&self) -> &FieldRef {
        &self.target
    }

    pub fn safe(&self) -> bool {
        self.safe
    }
}

impl ScalarUDFImpl for StringToTimeCast {
    fn name(&self) -> &str {
        "string_to_time_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [source] = args.arg_fields else {
            return exec_err!("string_to_time_cast expects one argument");
        };
        Ok(Arc::new(
            string_to_time_output_field(source, &self.target, self.safe).with_name(self.name()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return exec_err!("string_to_time_cast expects one argument");
        };
        let [source_field] = args.arg_fields.as_slice() else {
            return exec_err!("string_to_time_cast expects one argument field");
        };
        let scalar = matches!(source, ColumnarValue::Scalar(_));
        let array = source.to_array(if scalar { 1 } else { args.number_rows })?;
        let cast_options = CastOptions {
            safe: self.safe,
            ..Default::default()
        };
        let output = walk_arrow_array(
            &array,
            source_field,
            &args.return_field,
            None,
            WalkConfig {
                cast_options: &cast_options,
                mask_inactive: true,
                compact_inactive_buffers: false,
                try_cast_bubble_up: self.safe,
                struct_matching: StructMatchMode::Positional,
            },
            &mut |arr, _sf, tf, active_mask| {
                if arr.data_type() == tf.data_type() {
                    return Ok(Some(Arc::clone(arr)));
                }
                if matches!(
                    arr.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) && matches!(tf.data_type(), DataType::Time32(_) | DataType::Time64(_))
                {
                    return Ok(Some(cast_string_array_to_time_leaf(
                        arr,
                        tf,
                        self.safe,
                        active_mask,
                    )?));
                }
                Ok(None)
            },
        )?;
        if scalar {
            Ok(ColumnarValue::Scalar(
                crate::utils::scalar::scalar_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

/// Wraps `expr` in [`StringToTimeCast`] when converting `src_field` to `target_field` contains
/// any `STRING -> TIME(p)` leaf (at top level or inside nested containers/encodings), returning
/// the resulting expression and its exact post-conversion [`Field`].
pub fn string_to_time_expr_and_field(
    expr: Expr,
    src_field: &Field,
    target_field: &Field,
    safe: bool,
    struct_matching: StructMatchMode,
) -> (Expr, Option<Field>) {
    if field_has_string_to_time_leaf(src_field, target_field, struct_matching) {
        let aligned_target = Arc::new(align_string_to_time_target(
            src_field,
            target_field,
            struct_matching,
        ));
        let out_field = string_to_time_output_field(src_field, &aligned_target, safe);
        (
            ScalarUDF::from(StringToTimeCast::new(aligned_target, safe)).call(vec![expr]),
            Some(out_field),
        )
    } else {
        (expr, None)
    }
}

/// Wraps `expr` in [`StringToTimeCast`] when converting `src_field` to `target_field` contains
/// any `STRING -> TIME(p)` leaf (at top level or inside nested containers/encodings).
pub fn string_to_time_expr_if_needed(
    expr: Expr,
    src_field: &Field,
    target_field: &Field,
    safe: bool,
    struct_matching: StructMatchMode,
) -> Expr {
    string_to_time_expr_and_field(expr, src_field, target_field, safe, struct_matching).0
}
