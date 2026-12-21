// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, new_null_array};
use arrow::buffer::NullBuffer;
use arrow::compute::kernels::nullif::nullif;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, UnionFields};
use datafusion_common::config::ConfigOptions;
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::nested_struct::{cast_column, requires_nested_struct_cast};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_functions::core::greatest::GreatestFunc;
use datafusion_functions::core::least::LeastFunc;
use datafusion_functions::core::nullif::NullIfFunc;
use datafusion_physical_expr_common::datum::compare_with_eq;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::array::transform::{
    MapArrayOptions, can_relabel_zero_copy, equals_datatype_aligned, map_arrow_array_with_fields,
    mask_primitive_inactive_slots, relabel_array,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    coerce_nested_type, coerced_type_field, field_time_precision, field_with_type_metadata,
    widest_interval_metadata,
};
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, comparison_coercion_with_session_timezone,
};
use sail_common_datafusion::utils::scalar::scalar_from_array;

use crate::scalar::conditional::coalesce::{is_all_null_or_fixed16, is_all_null_or_time};
use crate::scalar::datetime::lower_cast::is_session_timezone_sensitive_cast;
use crate::scalar::datetime::timestamp_cast::ContainerTemporalCast;
use crate::scalar::datetime::utils::common::unpack_array_if_encoded;

fn cast_array_to_type(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    let src_dt = array.data_type();
    if src_dt == target_type {
        return Ok(Arc::clone(array));
    }
    if src_dt.is_null() {
        return Ok(new_null_array(target_type, array.len()));
    }
    if equals_datatype_aligned(src_dt, target_type) && can_relabel_zero_copy(src_dt, target_type) {
        return relabel_array(array, target_type);
    }
    // Upstream `arrow-cast 60.2.0` (`pack_array_to_dictionary_via_primitive`) casts non-dictionary
    // temporal inputs directly to raw `Int32`/`Int64` ticks without scaling units to `value_type`
    // first. Scale to `value_type` before dictionary packing.
    let pre_casted_holder;
    let array = if !matches!(src_dt, DataType::Dictionary(_, _))
        && let DataType::Dictionary(_, value_type) = target_type
        && src_dt != value_type.as_ref()
    {
        pre_casted_holder = cast_array_to_type(array, value_type)?;
        &pre_casted_holder
    } else {
        array
    };
    let src_dt = array.data_type();
    let casted = if requires_nested_struct_cast(src_dt, target_type) {
        cast_column(array, target_type, &DEFAULT_CAST_OPTIONS)?
    } else {
        cast_with_options(array.as_ref(), target_type, &DEFAULT_CAST_OPTIONS)?
    };
    if casted.data_type() != target_type
        && equals_datatype_aligned(casted.data_type(), target_type)
        && can_relabel_zero_copy(casted.data_type(), target_type)
    {
        relabel_array(&casted, target_type)
    } else {
        Ok(casted)
    }
}

fn cast_scalar_to_type(scalar: ScalarValue, target_type: &DataType) -> Result<ScalarValue> {
    let src_dt = scalar.data_type();
    if &src_dt == target_type {
        return Ok(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type);
    }
    if let (
        ScalarValue::RunEndEncoded(_, _, inner),
        DataType::RunEndEncoded(run_ends_field, values_field),
    ) = (&scalar, target_type)
    {
        let inner_casted = cast_scalar_to_type((**inner).clone(), values_field.data_type())?;
        return Ok(ScalarValue::RunEndEncoded(
            Arc::clone(run_ends_field),
            Arc::clone(values_field),
            Box::new(inner_casted),
        ));
    }
    if equals_datatype_aligned(&src_dt, target_type) && can_relabel_zero_copy(&src_dt, target_type)
    {
        let array = scalar.to_array_of_size(1)?;
        let relabeled = relabel_array(&array, target_type)?;
        return scalar_from_array(&relabeled, 0);
    }
    let scalar = if !matches!(src_dt, DataType::Dictionary(_, _))
        && let DataType::Dictionary(_, value_type) = target_type
        && &src_dt != value_type.as_ref()
    {
        cast_scalar_to_type(scalar, value_type)?
    } else {
        scalar
    };
    let src_dt = scalar.data_type();
    let casted = if requires_nested_struct_cast(&src_dt, target_type) {
        let array = scalar.to_array_of_size(1)?;
        let casted = cast_column(&array, target_type, &DEFAULT_CAST_OPTIONS)?;
        scalar_from_array(&casted, 0)?
    } else {
        scalar.cast_to(target_type)?
    };
    if &casted.data_type() != target_type {
        if let (
            ScalarValue::RunEndEncoded(_, _, inner),
            DataType::RunEndEncoded(run_ends_field, values_field),
        ) = (&casted, target_type)
        {
            let inner_casted = cast_scalar_to_type((**inner).clone(), values_field.data_type())?;
            return Ok(ScalarValue::RunEndEncoded(
                Arc::clone(run_ends_field),
                Arc::clone(values_field),
                Box::new(inner_casted),
            ));
        }
        if equals_datatype_aligned(&casted.data_type(), target_type)
            && can_relabel_zero_copy(&casted.data_type(), target_type)
        {
            let array = casted.to_array_of_size(1)?;
            let relabeled = relabel_array(&array, target_type)?;
            return scalar_from_array(&relabeled, 0);
        }
    }
    Ok(casted)
}

pub(super) fn cast_array_to_field(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ArrayRef> {
    let target_type = target_field.data_type();
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    if array.data_type().is_null() {
        return Ok(new_null_array(target_type, array.len()));
    }
    if is_session_timezone_sensitive_cast(array.data_type(), target_type) {
        let (tz_id, _, ansi_mode) = SparkSessionTimeZone::resolve(config_options)?;
        // Top-level nullability of `target_field` reflects the combined expression output, not
        // whether an individual argument conversion may yield NULL under non-ANSI mode.
        let cast_target = Arc::new(target_field.clone().with_nullable(true));
        let udf = ContainerTemporalCast::new(
            Arc::clone(&cast_target),
            Some(Arc::from(tz_id)),
            ansi_mode,
            false,
        );
        let arg_field = Arc::new(
            source_field
                .cloned()
                .unwrap_or_else(|| Field::new("arg", array.data_type().clone(), true)),
        );
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(array))],
            arg_fields: vec![arg_field],
            number_rows: array.len(),
            return_field: cast_target,
            config_options: Arc::clone(config_options),
        })?;
        return out.into_array(array.len());
    }
    cast_array_to_type(array, target_type)
}

pub(super) fn cast_scalar_to_field(
    scalar: ScalarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ScalarValue> {
    let target_type = target_field.data_type();
    let src_dt = scalar.data_type();
    if &src_dt == target_type {
        return Ok(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type);
    }
    if is_session_timezone_sensitive_cast(&src_dt, target_type) {
        let array = scalar.to_array_of_size(1)?;
        let out = cast_array_to_field(&array, source_field, target_field, config_options)?;
        let casted = scalar_from_array(&out, 0)?;
        return if &casted.data_type() == target_type {
            Ok(casted)
        } else {
            cast_scalar_to_type(casted, target_type)
        };
    }
    cast_scalar_to_type(scalar, target_type)
}

fn align_columnar_to_field(
    value: ColumnarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(cast_array_to_field(
            &array,
            source_field,
            target_field,
            config_options,
        )?)),
        ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(cast_scalar_to_field(
            scalar,
            source_field,
            target_field,
            config_options,
        )?)),
    }
}

fn has_mismatched_struct_field_names(lhs: &DataType, rhs: &DataType) -> bool {
    let lhs = unwrap_dictionary_and_ree(lhs);
    let rhs = unwrap_dictionary_and_ree(rhs);
    match (lhs, rhs) {
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            lf.len() == rf.len()
                && lf.iter().zip(rf.iter()).any(|(l, r)| {
                    l.name() != r.name()
                        || has_mismatched_struct_field_names(l.data_type(), r.data_type())
                })
        }
        (
            DataType::List(l)
            | DataType::LargeList(l)
            | DataType::FixedSizeList(l, _)
            | DataType::ListView(l)
            | DataType::LargeListView(l),
            DataType::List(r)
            | DataType::LargeList(r)
            | DataType::FixedSizeList(r, _)
            | DataType::ListView(r)
            | DataType::LargeListView(r),
        ) => has_mismatched_struct_field_names(l.data_type(), r.data_type()),
        (DataType::Map(l, _), DataType::Map(r, _)) => match (l.data_type(), r.data_type()) {
            // Map entry structs are always positional (key at 0, value at 1); check structs
            // nested inside map keys or values.
            (DataType::Struct(lf), DataType::Struct(rf)) if lf.len() == rf.len() => lf
                .iter()
                .zip(rf.iter())
                .any(|(l, r)| has_mismatched_struct_field_names(l.data_type(), r.data_type())),
            (lt, rt) => has_mismatched_struct_field_names(lt, rt),
        },
        (DataType::Union(lf, _), DataType::Union(rf, _)) => lf.iter().any(|(lid, l)| {
            rf.iter()
                .find(|(rid, _)| *rid == lid)
                .is_some_and(|(_, r)| {
                    has_mismatched_struct_field_names(l.data_type(), r.data_type())
                })
        }),
        _ => false,
    }
}

fn has_duplicate_struct_field_names(dt: &DataType) -> bool {
    match dt {
        DataType::Struct(fields) => {
            let mut seen = HashSet::with_capacity(fields.len());
            fields.iter().any(|f| {
                !seen.insert(f.name().as_str()) || has_duplicate_struct_field_names(f.data_type())
            })
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::RunEndEncoded(_, f) => has_duplicate_struct_field_names(f.data_type()),
        DataType::Map(f, _) => match f.data_type() {
            DataType::Struct(fields) => fields
                .iter()
                .any(|f| has_duplicate_struct_field_names(f.data_type())),
            other => has_duplicate_struct_field_names(other),
        },
        DataType::Dictionary(_, v) => has_duplicate_struct_field_names(v),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| has_duplicate_struct_field_names(f.data_type())),
        _ => false,
    }
}

fn needs_positional_struct_walk(src: &DataType, tgt: &DataType) -> bool {
    has_mismatched_struct_field_names(src, tgt)
        || (has_duplicate_struct_field_names(src)
            && !matches!(
                tgt,
                DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
            ))
}

fn list_elem_field(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

fn same_or_view_list_shell(src: &DataType, tgt: &DataType) -> bool {
    matches!(
        (src, tgt),
        (DataType::List(_), DataType::List(_))
            | (DataType::LargeList(_), DataType::LargeList(_))
            | (
                DataType::ListView(_),
                DataType::List(_) | DataType::ListView(_)
            )
            | (
                DataType::LargeListView(_),
                DataType::LargeList(_) | DataType::LargeListView(_)
            )
    ) || matches!(
        (src, tgt),
        (DataType::FixedSizeList(_, a), DataType::FixedSizeList(_, b)) if a == b
    )
}

fn with_list_elem(dt: &DataType, elem: FieldRef) -> DataType {
    match dt {
        DataType::List(_) => DataType::List(elem),
        DataType::LargeList(_) => DataType::LargeList(elem),
        DataType::FixedSizeList(_, n) => DataType::FixedSizeList(elem, *n),
        DataType::ListView(_) => DataType::ListView(elem),
        DataType::LargeListView(_) => DataType::LargeListView(elem),
        other => other.clone(),
    }
}

fn unwrap_encoded_field(field: &Field) -> Field {
    let mut dt = field.data_type();
    let mut nullable = field.is_nullable();
    let mut meta = field.metadata().clone();
    loop {
        match dt {
            DataType::Dictionary(_, value_type) => {
                dt = value_type.as_ref();
            }
            DataType::RunEndEncoded(_, value_field) => {
                nullable |= value_field.is_nullable();
                for (k, v) in value_field.metadata() {
                    if !meta.contains_key(k) {
                        meta.insert(k.clone(), v.clone());
                    }
                }
                dt = value_field.data_type();
            }
            _ => {
                return Field::new(field.name(), dt.clone(), nullable).with_metadata(meta);
            }
        }
    }
}

fn positional_comparison_field(
    lhs: &Field,
    rhs: &Field,
    session_time_zone: Option<&str>,
) -> Result<Option<Field>> {
    if !has_mismatched_struct_field_names(lhs.data_type(), rhs.data_type()) {
        let Some(cmp_dt) = comparison_coercion_with_session_timezone(
            lhs.data_type(),
            rhs.data_type(),
            session_time_zone,
        ) else {
            return Ok(None);
        };
        let cmp_dt = coerce_nested_type(cmp_dt, &[lhs.data_type(), rhs.data_type()])?;
        let nullable = lhs.is_nullable()
            || rhs.is_nullable()
            || lhs.data_type() != &cmp_dt
            || rhs.data_type() != &cmp_dt;
        let cmp_field = coerced_type_field(&Field::new(lhs.name(), cmp_dt, nullable), &[lhs, rhs])?;
        return Ok(Some(cmp_field));
    }

    let lhs_unwrapped;
    let lhs = if matches!(
        lhs.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        lhs_unwrapped = unwrap_encoded_field(lhs);
        &lhs_unwrapped
    } else {
        lhs
    };
    let rhs_unwrapped;
    let rhs = if matches!(
        rhs.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        rhs_unwrapped = unwrap_encoded_field(rhs);
        &rhs_unwrapped
    } else {
        rhs
    };

    let nullable = lhs.is_nullable() || rhs.is_nullable();
    let target_dt = match (lhs.data_type(), rhs.data_type()) {
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            if lf.len() != rf.len() {
                return Ok(None);
            }
            let mut fields = Vec::with_capacity(lf.len());
            for (l, r) in lf.iter().zip(rf.iter()) {
                let Some(child) = positional_comparison_field(l, r, session_time_zone)? else {
                    return Ok(None);
                };
                let child_nullable = l.is_nullable()
                    || r.is_nullable()
                    || child.is_nullable()
                    || l.data_type() != child.data_type()
                    || r.data_type() != child.data_type();
                fields.push(Arc::new(
                    child
                        .with_name(l.name().clone())
                        .with_nullable(child_nullable),
                ));
            }
            DataType::Struct(fields.into())
        }
        (l_dt, r_dt)
            if let (Some(l_elem), Some(r_elem)) =
                (list_elem_field(l_dt), list_elem_field(r_dt)) =>
        {
            let Some(elem) = positional_comparison_field(l_elem, r_elem, session_time_zone)? else {
                return Ok(None);
            };
            let elem_nullable = l_elem.is_nullable()
                || r_elem.is_nullable()
                || elem.is_nullable()
                || l_elem.data_type() != elem.data_type()
                || r_elem.data_type() != elem.data_type();
            let elem_field = Arc::new(
                elem.with_name(l_elem.name().clone())
                    .with_nullable(elem_nullable),
            );
            match (l_dt, r_dt) {
                (DataType::FixedSizeList(_, ls), DataType::FixedSizeList(_, rs)) if ls == rs => {
                    DataType::FixedSizeList(elem_field, *ls)
                }
                (DataType::LargeList(_) | DataType::LargeListView(_), _)
                | (_, DataType::LargeList(_) | DataType::LargeListView(_)) => {
                    DataType::LargeList(elem_field)
                }
                _ => DataType::List(elem_field),
            }
        }
        (DataType::Map(l_entry, l_sorted), DataType::Map(r_entry, r_sorted)) => {
            let (DataType::Struct(lf), DataType::Struct(rf)) =
                (l_entry.data_type(), r_entry.data_type())
            else {
                return Ok(None);
            };
            if lf.len() != 2 || rf.len() != 2 {
                return Ok(None);
            }
            let (Some(l_key), Some(l_val)) = (lf.first(), lf.get(1)) else {
                return Ok(None);
            };
            let (Some(r_key), Some(r_val)) = (rf.first(), rf.get(1)) else {
                return Ok(None);
            };
            let Some(key) = positional_comparison_field(l_key, r_key, session_time_zone)? else {
                return Ok(None);
            };
            let Some(val) = positional_comparison_field(l_val, r_val, session_time_zone)? else {
                return Ok(None);
            };
            let val_nullable = l_val.is_nullable()
                || r_val.is_nullable()
                || val.is_nullable()
                || l_val.data_type() != val.data_type()
                || r_val.data_type() != val.data_type();
            let entry_fields = vec![
                Arc::new(key.with_name(l_key.name().clone()).with_nullable(false)),
                Arc::new(
                    val.with_name(l_val.name().clone())
                        .with_nullable(val_nullable),
                ),
            ];
            let entry = Arc::new(Field::new(
                l_entry.name(),
                DataType::Struct(entry_fields.into()),
                false,
            ));
            DataType::Map(entry, *l_sorted && *r_sorted)
        }
        (DataType::Union(lf, lm), DataType::Union(rf, rm))
            if lm == rm
                && lf.len() == rf.len()
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|((lid, _), (rid, _))| lid == rid) =>
        {
            let mut type_ids = Vec::with_capacity(lf.len());
            let mut fields = Vec::with_capacity(lf.len());
            for ((id, l), (_, r)) in lf.iter().zip(rf.iter()) {
                let Some(child) = positional_comparison_field(l, r, session_time_zone)? else {
                    return Ok(None);
                };
                let child_nullable = l.is_nullable()
                    || r.is_nullable()
                    || child.is_nullable()
                    || l.data_type() != child.data_type()
                    || r.data_type() != child.data_type();
                type_ids.push(id);
                fields.push(Arc::new(
                    child
                        .with_name(l.name().clone())
                        .with_nullable(child_nullable),
                ));
            }
            DataType::Union(UnionFields::try_new(type_ids, fields)?, *lm)
        }
        _ => return Ok(None),
    };
    Ok(Some(Field::new(lhs.name(), target_dt, nullable)))
}

fn mask_inactive_slots_for_cast(
    array: &ArrayRef,
    target_field: &Field,
    active: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let Some(mask) = active.filter(|m| m.null_count() > 0) else {
        return Ok(Arc::clone(array));
    };
    if !target_field.is_nullable() {
        return mask_primitive_inactive_slots(array, mask);
    }
    let array = match array.data_type() {
        DataType::RunEndEncoded(_, values) if !values.is_nullable() => {
            unpack_array_if_encoded(array)?
        }
        _ => Arc::clone(array),
    };
    if matches!(
        array.data_type(),
        DataType::Union(fields, _) if !fields.iter().any(|(_, f)| f.is_nullable())
    ) {
        return Ok(array);
    }
    Ok(nullif(
        array.as_ref(),
        &BooleanArray::new(!mask.inner(), None),
    )?)
}

fn cast_array_to_field_positionally(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ArrayRef> {
    let target_type = target_field.data_type();
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    if array.data_type().is_null() {
        return Ok(new_null_array(target_type, array.len()));
    }
    if !needs_positional_struct_walk(array.data_type(), target_type) {
        return cast_array_to_field(array, source_field, target_field, config_options);
    }
    let (_, _, ansi_mode) = SparkSessionTimeZone::resolve(config_options)?;
    let options = MapArrayOptions {
        cast_options: CastOptions {
            safe: !ansi_mode,
            ..Default::default()
        },
        mask_inactive_slots: true,
        mask_same_type: false,
        match_struct_fields_by_name: false,
    };
    let fallback_source = Field::new("arg", array.data_type().clone(), true);
    let source_field = source_field.unwrap_or(&fallback_source);
    map_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        None,
        &options,
        &|leaf, sf, tf, active| {
            if leaf.data_type() == tf.data_type()
                && !matches!(
                    (field_time_precision(sf), field_time_precision(tf)),
                    (Some(sp), Some(tp)) if sp > tp
                )
            {
                return Ok(Some(Arc::clone(leaf)));
            }
            if needs_positional_struct_walk(leaf.data_type(), tf.data_type()) {
                if list_elem_field(leaf.data_type()).is_some()
                    && let Some(tgt_elem) = list_elem_field(tf.data_type())
                    && !same_or_view_list_shell(leaf.data_type(), tf.data_type())
                {
                    let same_shell_dt = with_list_elem(leaf.data_type(), Arc::clone(tgt_elem));
                    let same_shell_field = tf.clone().with_data_type(same_shell_dt);
                    let inner_aligned = cast_array_to_field_positionally(
                        leaf,
                        Some(sf),
                        &same_shell_field,
                        config_options,
                    )?;
                    let masked = mask_inactive_slots_for_cast(&inner_aligned, tf, active)?;
                    return Ok(Some(cast_array_to_field(
                        &masked,
                        Some(&same_shell_field),
                        tf,
                        config_options,
                    )?));
                }
                return Ok(None);
            }
            let masked = mask_inactive_slots_for_cast(leaf, tf, active)?;
            let casted = cast_array_to_field(&masked, Some(sf), tf, config_options)?;
            Ok(Some(casted))
        },
    )
}

fn cast_scalar_to_field_positionally(
    scalar: ScalarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ScalarValue> {
    let target_type = target_field.data_type();
    let src_dt = scalar.data_type();
    if &src_dt == target_type {
        return Ok(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type);
    }
    if !needs_positional_struct_walk(&src_dt, target_type) {
        return cast_scalar_to_field(scalar, source_field, target_field, config_options);
    }
    let array = scalar.to_array_of_size(1)?;
    let casted =
        cast_array_to_field_positionally(&array, source_field, target_field, config_options)?;
    scalar_from_array(&casted, 0)
}

fn align_columnar_to_field_positionally(
    value: ColumnarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(cast_array_to_field_positionally(
            &array,
            source_field,
            target_field,
            config_options,
        )?)),
        ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(
            cast_scalar_to_field_positionally(scalar, source_field, target_field, config_options)?,
        )),
    }
}

fn contains_time_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Time32(_) | DataType::Time64(_) => true,
        DataType::Dictionary(_, value_type) => contains_time_type(value_type),
        DataType::RunEndEncoded(_, child)
        | DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::ListView(child)
        | DataType::LargeListView(child)
        | DataType::Map(child, _) => contains_time_type(child.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_time_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_time_type(f.data_type())),
        _ => false,
    }
}

fn resolve_greatest_least_type(name: &str, arg_types: &[DataType]) -> Result<DataType> {
    let Some((first, rest)) = arg_types.split_first() else {
        return plan_err!("{name} was called without any arguments. It requires at least 1.");
    };
    let mut common = first.clone();
    for dt in rest {
        let Some(next) = comparison_coercion(&common, dt) else {
            return plan_err!("Cannot find a common type for arguments to {name}");
        };
        common = next;
    }
    let sources = arg_types.iter().collect::<Vec<_>>();
    coerce_nested_type(common, &sources)
}

fn coerce_greatest_least_types(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    let common = resolve_greatest_least_type(name, arg_types)?;
    if is_all_null_or_fixed16(arg_types) || is_all_null_or_time(arg_types) {
        return Ok(arg_types.to_vec());
    }
    Ok(vec![common; arg_types.len()])
}

fn greatest_least_return_field(name: &str, args: ReturnFieldArgs) -> Result<FieldRef> {
    let arg_types = args
        .arg_fields
        .iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();
    let common = resolve_greatest_least_type(name, &arg_types)?;
    let sources = args
        .arg_fields
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>();
    let mut field = coerced_type_field(&Field::new(name, common, true), &sources)?;
    if matches!(
        unwrap_dictionary_and_ree(field.data_type()),
        DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
    ) {
        let fields = args
            .arg_fields
            .iter()
            .map(|f| f.as_ref())
            .zip(args.scalar_arguments.iter().copied());
        match widest_interval_metadata(fields)? {
            Some(interval) => {
                field
                    .metadata_mut()
                    .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), interval);
            }
            None => {
                field
                    .metadata_mut()
                    .remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
            }
        }
    }
    Ok(Arc::new(field))
}

fn invoke_greatest_least(
    delegate: &impl ScalarUDFImpl,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let target_type = args.return_field.data_type().clone();
    if args.args.iter().all(|a| a.data_type() == target_type) {
        return delegate.invoke_with_args(args);
    }
    let aligned_args = args
        .args
        .into_iter()
        .enumerate()
        .map(|(idx, arg)| {
            let source_field = args.arg_fields.get(idx).map(Arc::as_ref);
            align_columnar_to_field(
                arg,
                source_field,
                args.return_field.as_ref(),
                &args.config_options,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let arg_fields = args
        .arg_fields
        .into_iter()
        .map(|f| Arc::new(f.as_ref().clone().with_data_type(target_type.clone())))
        .collect();
    delegate.invoke_with_args(ScalarFunctionArgs {
        args: aligned_args,
        arg_fields,
        number_rows: args.number_rows,
        return_field: args.return_field,
        config_options: args.config_options,
    })
}

/// Spark-compatible `greatest` delegating to DataFusion's `GreatestFunc` while preserving
/// logical-type metadata (including widened `sail:time_precision`, interval qualifiers, and UUID
/// consensus) and supporting cross-unit `TIME` coercion.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkGreatest {
    delegate: GreatestFunc,
}

impl Default for SparkGreatest {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkGreatest {
    pub fn new() -> Self {
        Self {
            delegate: GreatestFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkGreatest {
    fn name(&self) -> &str {
        self.delegate.name()
    }

    fn signature(&self) -> &Signature {
        self.delegate.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        greatest_least_return_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_greatest_least(&self.delegate, args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

/// Spark-compatible `least` delegating to DataFusion's `LeastFunc` while preserving logical-type
/// metadata (including widened `sail:time_precision`, interval qualifiers, and UUID consensus) and
/// supporting cross-unit `TIME` coercion.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkLeast {
    delegate: LeastFunc,
}

impl Default for SparkLeast {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkLeast {
    pub fn new() -> Self {
        Self {
            delegate: LeastFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkLeast {
    fn name(&self) -> &str {
        self.delegate.name()
    }

    fn signature(&self) -> &Signature {
        self.delegate.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        greatest_least_return_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_greatest_least(&self.delegate, args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

/// Spark-compatible `nullif` delegating to DataFusion's `NullIfFunc` while preserving argument
/// 0's logical-type metadata (e.g. `NULLIF(TIME(p1), TIME(p2)) -> TIME(p1)` and nested `TIME`
/// containers) and widening mismatched `TIME` comparison units cleanly at execution time.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkNullIf {
    delegate: NullIfFunc,
    signature: Signature,
}

impl Default for SparkNullIf {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkNullIf {
    pub fn new() -> Self {
        Self {
            delegate: NullIfFunc::new(),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkNullIf {
    fn name(&self) -> &str {
        self.delegate.name()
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
        let [lhs, _rhs] = take_function_args(self.name(), args.arg_fields)?;
        Ok(Arc::new(field_with_type_metadata(
            self.name(),
            lhs.as_ref(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [lhs, rhs] = take_function_args(self.name(), &args.args)?;
        let lhs_dt = lhs.data_type();
        let rhs_dt = rhs.data_type();
        let return_dt = args.return_field.data_type().clone();
        if lhs_dt == rhs_dt && lhs_dt == return_dt {
            return self.delegate.invoke_with_args(args);
        }
        let (tz_id, _, _) = SparkSessionTimeZone::resolve(&args.config_options)?;
        let [lhs_field, rhs_field] = take_function_args(self.name(), &args.arg_fields)?;
        let lhs_field = Arc::clone(lhs_field);
        let rhs_field = Arc::clone(rhs_field);
        let positional = has_mismatched_struct_field_names(&lhs_dt, &rhs_dt);
        let cmp_field = if positional {
            positional_comparison_field(lhs_field.as_ref(), rhs_field.as_ref(), Some(tz_id))?
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "Cannot find a common type for arguments to {}: {lhs_dt} and {rhs_dt}",
                        self.name()
                    )
                })?
        } else {
            let cmp_dt = comparison_coercion_with_session_timezone(&lhs_dt, &rhs_dt, Some(tz_id))
                .ok_or_else(|| {
                exec_datafusion_err!(
                    "Cannot find a common type for arguments to {}: {lhs_dt} and {rhs_dt}",
                    self.name()
                )
            })?;
            let cmp_dt = coerce_nested_type(cmp_dt, &[&lhs_dt, &rhs_dt])?;
            coerced_type_field(
                &Field::new("cmp", cmp_dt, true),
                &[lhs_field.as_ref(), rhs_field.as_ref()],
            )?
        };
        let is_nested = unwrap_dictionary_and_ree(cmp_field.data_type()).is_nested();
        let [lhs, rhs] = take_function_args(self.name(), args.args)?;
        let (lhs_cmp, rhs_cmp) = if positional {
            (
                align_columnar_to_field_positionally(
                    lhs.clone(),
                    Some(lhs_field.as_ref()),
                    &cmp_field,
                    &args.config_options,
                )?,
                align_columnar_to_field_positionally(
                    rhs,
                    Some(rhs_field.as_ref()),
                    &cmp_field,
                    &args.config_options,
                )?,
            )
        } else {
            (
                align_columnar_to_field(
                    lhs.clone(),
                    Some(lhs_field.as_ref()),
                    &cmp_field,
                    &args.config_options,
                )?,
                align_columnar_to_field(
                    rhs,
                    Some(rhs_field.as_ref()),
                    &cmp_field,
                    &args.config_options,
                )?,
            )
        };

        let result = match (lhs, lhs_cmp, rhs_cmp) {
            (
                ColumnarValue::Array(lhs_arr),
                ColumnarValue::Array(lhs_cmp_arr),
                ColumnarValue::Scalar(rhs_cmp_s),
            ) => {
                let rhs_s = rhs_cmp_s.to_scalar()?;
                let eq_array = compare_with_eq(&lhs_cmp_arr, &rhs_s, is_nested)?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Array(lhs_arr),
                ColumnarValue::Array(lhs_cmp_arr),
                ColumnarValue::Array(rhs_cmp_arr),
            ) => {
                let eq_array = compare_with_eq(&lhs_cmp_arr, &rhs_cmp_arr, is_nested)?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Scalar(lhs_s),
                ColumnarValue::Scalar(lhs_cmp_s),
                ColumnarValue::Array(rhs_cmp_arr),
            ) => {
                let lhs_cmp_scalar = lhs_cmp_s.to_scalar()?;
                let eq_array = compare_with_eq(&lhs_cmp_scalar, &rhs_cmp_arr, is_nested)?;
                let lhs_arr = lhs_s.to_array_of_size(rhs_cmp_arr.len())?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Scalar(lhs_s),
                ColumnarValue::Scalar(lhs_cmp_s),
                ColumnarValue::Scalar(rhs_cmp_s),
            ) => {
                let is_equal = if lhs_cmp_s.is_null() || rhs_cmp_s.is_null() {
                    false
                } else {
                    let eq_arr = compare_with_eq(
                        &lhs_cmp_s.to_scalar()?,
                        &rhs_cmp_s.to_scalar()?,
                        is_nested,
                    )?;
                    eq_arr.iter().next() == Some(Some(true))
                };
                if is_equal {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&return_dt)?)
                } else {
                    ColumnarValue::Scalar(lhs_s)
                }
            }
            _ => {
                return exec_err!(
                    "Unexpected columnar value shape in {}: {lhs_dt} and {rhs_dt}",
                    self.name()
                );
            }
        };
        if result.data_type() == return_dt {
            Ok(result)
        } else {
            align_columnar_to_field(
                result,
                Some(lhs_field.as_ref()),
                args.return_field.as_ref(),
                &args.config_options,
            )
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [lhs, rhs] = take_function_args(self.name(), arg_types)?;
        if contains_time_type(lhs) || contains_time_type(rhs) {
            if has_mismatched_struct_field_names(lhs, rhs) {
                let lhs_field = Field::new("lhs", lhs.clone(), true);
                let rhs_field = Field::new("rhs", rhs.clone(), true);
                if positional_comparison_field(&lhs_field, &rhs_field, None)?.is_some() {
                    return Ok(vec![lhs.clone(), rhs.clone()]);
                }
                return plan_err!(
                    "Cannot find a common type for arguments to {}: {lhs} and {rhs}",
                    self.name()
                );
            }
            if let Some(common) = comparison_coercion(lhs, rhs) {
                if rhs.is_null() || equals_datatype_aligned(rhs, &common) {
                    return Ok(vec![lhs.clone(), rhs.clone()]);
                }
                let common = coerce_nested_type(common, &[lhs, rhs])?;
                return Ok(vec![lhs.clone(), common]);
            }
        }
        if lhs.is_null() && rhs.is_null() {
            return Ok(vec![DataType::Utf8View, DataType::Utf8View]);
        }
        let Some(common) = comparison_coercion(lhs, rhs) else {
            return plan_err!(
                "Cannot find a common type for arguments to {}: {lhs} and {rhs}",
                self.name()
            );
        };
        let common = coerce_nested_type(common, &[lhs, rhs])?;
        Ok(vec![common.clone(), common])
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}
