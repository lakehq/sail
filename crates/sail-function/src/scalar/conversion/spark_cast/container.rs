// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, FixedSizeListArray, new_null_array};
use arrow::buffer::NullBuffer;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Metadata, TimeUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
};
use parquet_variant_compute::{GetOptions, variant_get};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::placeholder::placeholder_array;
use sail_common_datafusion::array::record_batch::{
    mask_inactive_slots, relabel_array, transform_arrow_array_with_fields,
};
use sail_common_datafusion::metadata::{field_time_precision, time_precision_for_data_type};
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;
use sail_common_datafusion::uuid::{UuidCast, is_uuid_field};
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};

use super::semantics::{
    fields_match_nested_metadata_and_nullability, is_cross_shell_list_types, list_item_field,
};
use super::temporal::{convert_leaf, convert_to_string_leaf};
use crate::scalar::variant::cast_to_variant::{CastToVariant, align_variant_storage_array};
use crate::scalar::variant::variant_get::VariantGet;

#[derive(Clone)]
pub(crate) struct SparkCastContext {
    pub(crate) timezone_arc: Arc<str>,
    pub(crate) spark_tz: SparkTimeZone,
    pub(crate) ansi_mode: bool,
    pub(crate) is_try: bool,
    pub(crate) allow_special: bool,
    pub(crate) now_utc_micros: i64,
    pub(crate) current_date_days: Option<i32>,
    pub(crate) config_options: Arc<ConfigOptions>,
}

impl SparkCastContext {
    #[inline]
    pub(crate) fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    #[inline]
    pub(crate) fn cast_options(&self) -> CastOptions<'static> {
        CastOptions {
            safe: self.null_on_error(),
            ..Default::default()
        }
    }

    #[inline]
    pub(crate) fn effective_now_micros(&self) -> i64 {
        if self.now_utc_micros != 0 {
            self.now_utc_micros
        } else {
            effective_query_start_utc_micros(&self.config_options, None)
        }
    }

    #[inline]
    pub(crate) fn effective_current_date_days(&self) -> i32 {
        self.current_date_days.unwrap_or_else(|| {
            self.spark_tz
                .current_date_days(self.effective_now_micros())
                .unwrap_or(0)
        })
    }

    #[inline]
    pub(crate) fn without_special(&self) -> Self {
        let mut child = self.clone();
        child.allow_special = false;
        child
    }

    pub(crate) fn invoke(
        &self,
        udf: impl ScalarUDFImpl + 'static,
        array: &ArrayRef,
    ) -> Result<ArrayRef> {
        let arg_field = Field::new("arg", array.data_type().clone(), true);
        self.invoke_with_field(udf, array, &arg_field)
    }

    pub(crate) fn invoke_with_field(
        &self,
        udf: impl ScalarUDFImpl + 'static,
        array: &ArrayRef,
        source_field: &Field,
    ) -> Result<ArrayRef> {
        let udf = ScalarUDF::from(udf);
        let arg_field = if source_field.data_type() == array.data_type() {
            Arc::new(source_field.clone())
        } else {
            Arc::new(
                Field::new("arg", array.data_type().clone(), true)
                    .with_metadata(source_field.metadata().clone()),
            )
        };
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(&arg_field),
            scalar_arguments: &[None],
        })?;
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(array))],
            arg_fields: vec![arg_field],
            number_rows: array.len(),
            return_field: ret_field,
            config_options: Arc::clone(&self.config_options),
        })?
        .to_array(array.len())
    }
}

fn is_container_or_encoding(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Dictionary(_, _)
            | DataType::RunEndEncoded(_, _)
            | DataType::Union(_, _)
    )
}

fn unwrap_schema_encoding<'a>(field: &'a Field, runtime_dt: &DataType) -> (&'a DataType, Metadata) {
    let mut meta = field.metadata().clone();
    let mut schema_dt = field.data_type();
    loop {
        match schema_dt {
            DataType::RunEndEncoded(_, inner)
                if !matches!(runtime_dt, DataType::RunEndEncoded(_, _)) =>
            {
                for (k, v) in inner.metadata() {
                    if !meta.contains_key(k) {
                        meta.insert(k.clone(), v.clone());
                    }
                }
                schema_dt = inner.data_type();
            }
            DataType::Dictionary(_, inner) if !matches!(runtime_dt, DataType::Dictionary(_, _)) => {
                schema_dt = inner.as_ref();
            }
            _ => break,
        }
    }
    (schema_dt, meta)
}

fn reconcile_child_field(schema_field: &Field, runtime_field: &Field) -> FieldRef {
    let runtime_dt = runtime_field.data_type();
    let (schema_dt, mut meta) = unwrap_schema_encoding(schema_field, runtime_dt);
    for (k, v) in runtime_field.metadata() {
        if !meta.contains_key(k) {
            meta.insert(k.clone(), v.clone());
        }
    }
    let dt = reconcile_source_data_type(schema_dt, runtime_dt);
    Arc::new(runtime_field.clone().with_data_type(dt).with_metadata(meta))
}

fn reconcile_struct_fields_positionally(schema_fields: &Fields, runtime_fields: &Fields) -> Fields {
    runtime_fields
        .iter()
        .enumerate()
        .map(|(i, r)| match schema_fields.get(i) {
            Some(s) => reconcile_child_field(s, r),
            None => Arc::clone(r),
        })
        .collect()
}

fn reconcile_source_data_type(schema_dt: &DataType, runtime_dt: &DataType) -> DataType {
    if schema_dt == runtime_dt {
        return schema_dt.clone();
    }
    if let (Some(s), Some(r)) = (list_item_field(schema_dt), list_item_field(runtime_dt)) {
        let item = reconcile_child_field(s, r);
        return match runtime_dt {
            DataType::List(_) => DataType::List(item),
            DataType::LargeList(_) => DataType::LargeList(item),
            DataType::ListView(_) => DataType::ListView(item),
            DataType::LargeListView(_) => DataType::LargeListView(item),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(item, *n),
            _ => runtime_dt.clone(),
        };
    }
    match (schema_dt, runtime_dt) {
        (DataType::Struct(sf), DataType::Struct(rf)) if sf.len() == rf.len() => {
            DataType::Struct(reconcile_struct_fields_positionally(sf, rf))
        }
        (DataType::Map(s, _), DataType::Map(r, sorted)) => {
            DataType::Map(reconcile_child_field(s, r), *sorted)
        }
        (DataType::Union(sf, _), DataType::Union(rf, mode)) => {
            let fields = rf
                .iter()
                .map(|(id, r)| {
                    let reconciled = sf
                        .iter()
                        .find(|(sid, _)| *sid == id)
                        .map(|(_, s)| reconcile_child_field(s, r))
                        .unwrap_or_else(|| Arc::clone(r));
                    (id, reconciled)
                })
                .collect();
            DataType::Union(fields, *mode)
        }
        (DataType::Dictionary(_, sv), DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(sv, rv)))
        }
        (DataType::RunEndEncoded(_, sv), DataType::RunEndEncoded(rre, rv)) => {
            DataType::RunEndEncoded(Arc::clone(rre), reconcile_child_field(sv, rv))
        }
        (DataType::Dictionary(_, sv), r) => reconcile_source_data_type(sv, r),
        (s, DataType::Dictionary(rk, rv)) => {
            DataType::Dictionary(rk.clone(), Box::new(reconcile_source_data_type(s, rv)))
        }
        (DataType::RunEndEncoded(_, sv), r) => reconcile_source_data_type(sv.data_type(), r),
        (s, DataType::RunEndEncoded(rre, rv)) => DataType::RunEndEncoded(
            Arc::clone(rre),
            Arc::new(
                rv.as_ref()
                    .clone()
                    .with_data_type(reconcile_source_data_type(s, rv.data_type())),
            ),
        ),
        _ => runtime_dt.clone(),
    }
}

pub(crate) fn reconcile_source_field(field: &Field, array_type: &DataType) -> Field {
    let (schema_dt, meta) = unwrap_schema_encoding(field, array_type);
    let dt = reconcile_source_data_type(schema_dt, array_type);
    field.clone().with_data_type(dt).with_metadata(meta)
}

/// K4: Zero-copy null-buffer union for inactive container/dictionary slots instead of O(N)
/// `arrow::compute::nullif` value-buffer copying.
#[inline]
pub(crate) fn mask_inactive(array: &ArrayRef, active: Option<&NullBuffer>) -> Result<ArrayRef> {
    match active {
        Some(mask) if mask.null_count() > 0 => mask_inactive_slots(array, mask),
        _ => Ok(Arc::clone(array)),
    }
}

fn ensure_non_nullable_target_respected(
    converted: &ArrayRef,
    output_field: &Field,
    active: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    if output_field.is_nullable() || converted.logical_null_count() == 0 {
        return Ok(Arc::clone(converted));
    }
    let Some(mask) = active else {
        return exec_err!(
            "Cannot cast null value into non-nullable target field '{}' ({})",
            output_field.name(),
            output_field.data_type()
        );
    };
    if let Some(nulls) = converted.logical_nulls() {
        for i in 0..converted.len() {
            if mask.is_valid(i) && nulls.is_null(i) {
                return exec_err!(
                    "Cannot cast null value into non-nullable target field '{}' ({})",
                    output_field.name(),
                    output_field.data_type()
                );
            }
        }
    }
    let hidden = BooleanArray::new(!mask.inner(), None);
    let fill = placeholder_array(output_field.data_type(), converted.len())?;
    Ok(arrow::compute::kernels::zip::zip(
        &hidden,
        &fill.as_ref(),
        &converted.as_ref(),
    )?)
}

pub(crate) fn run_spark_cast(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    cast_options: &CastOptions<'_>,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    // #C3: Never allow SpecialDatetimeValues ('epoch', 'now', 'today', 'tomorrow', 'yesterday')
    // when entering any nested container (`ARRAY`, `STRUCT`, `MAP`, `UNION`).
    let nested_ctx;
    let effective_ctx = if ctx.allow_special
        && (source_field.data_type().is_nested() || target_field.data_type().is_nested())
    {
        nested_ctx = ctx.without_special();
        &nested_ctx
    } else {
        ctx
    };
    transform_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        active,
        cast_options,
        true,
        &mut |a, sf, tf, m| match spark_cast_leaf_dispatch(
            a,
            sf,
            tf,
            m,
            cast_options,
            effective_ctx,
        )? {
            Some(out) => Ok(Some(ensure_non_nullable_target_respected(&out, tf, m)?)),
            None => Ok(None),
        },
    )
}

fn spark_cast_leaf_dispatch(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active: Option<&NullBuffer>,
    cast_options: &CastOptions<'_>,
    ctx: &SparkCastContext,
) -> Result<Option<ArrayRef>> {
    let (src_dt, tgt_dt) = (array.data_type(), target_field.data_type());
    if src_dt == tgt_dt && fields_match_nested_metadata_and_nullability(source_field, target_field)
    {
        return Ok(Some(Arc::clone(array)));
    }
    if src_dt == &DataType::Null {
        return Ok(Some(new_null_array(tgt_dt, array.len())));
    }
    if let DataType::Dictionary(dk, dv) = tgt_dt
        && !matches!(src_dt, DataType::Dictionary(sk, _) if sk == dk)
    {
        let inner = target_field.clone().with_data_type(dv.as_ref().clone());
        let converted = run_spark_cast(array, source_field, &inner, active, cast_options, ctx)?;
        return Ok(Some(cast_with_options(
            converted.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if let DataType::RunEndEncoded(dre, dv) = tgt_dt
        && !matches!(src_dt, DataType::RunEndEncoded(sre, _) if sre.data_type() == dre.data_type())
    {
        let inner = if target_field.metadata().is_empty() {
            dv.as_ref().clone()
        } else {
            let mut meta = dv.metadata().clone();
            meta.extend(
                target_field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone())),
            );
            dv.as_ref().clone().with_metadata(meta)
        };
        let converted = run_spark_cast(array, source_field, &inner, active, cast_options, ctx)?;
        return Ok(Some(cast_with_options(
            converted.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if matches!(
        src_dt,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return Ok(None);
    }
    if is_variant_storage_field(target_field) || is_marked_variant_storage_type(tgt_dt) {
        let masked = mask_inactive(array, active)?;
        if is_variant_storage_field(source_field) || is_marked_variant_storage_type(src_dt) {
            if masked.data_type() == tgt_dt {
                return Ok(Some(masked));
            }
            return Ok(Some(Arc::new(align_variant_storage_array(
                masked.as_ref(),
                tgt_dt,
            )?)));
        }
        let converted = ctx.invoke_with_field(CastToVariant::new(), &masked, source_field)?;
        if converted.data_type() == tgt_dt {
            return Ok(Some(converted));
        }
        return Ok(Some(Arc::new(align_variant_storage_array(
            converted.as_ref(),
            tgt_dt,
        )?)));
    }
    if is_variant_storage_field(source_field) || is_marked_variant_storage_type(src_dt) {
        return Ok(Some(convert_variant_leaf(
            &mask_inactive(array, active)?,
            target_field,
            ctx,
        )?));
    }
    if is_uuid_field(target_field) {
        let udf = UuidCast::new(Arc::new(target_field.clone()), ctx.null_on_error());
        return Ok(Some(ctx.invoke(udf, &mask_inactive(array, active)?)?));
    }
    if matches!(
        tgt_dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        let nested_ctx;
        let fmt_ctx = if ctx.allow_special && src_dt.is_nested() {
            nested_ctx = ctx.without_special();
            &nested_ctx
        } else {
            ctx
        };
        let out = convert_to_string_leaf(
            &mask_inactive(array, active)?,
            source_field,
            tgt_dt,
            fmt_ctx,
        )?;
        return Ok(Some(if matches!(src_dt, DataType::Union(_, _)) {
            mask_inactive(&out, active)?
        } else {
            out
        }));
    }
    if is_cross_shell_list_types(src_dt, tgt_dt)
        && let Some(tgt_item) = list_item_field(tgt_dt)
    {
        let same_shell_dt = match src_dt {
            DataType::List(_) => DataType::List(Arc::clone(tgt_item)),
            DataType::LargeList(_) => DataType::LargeList(Arc::clone(tgt_item)),
            DataType::FixedSizeList(_, n) => DataType::FixedSizeList(Arc::clone(tgt_item), *n),
            DataType::ListView(_) => DataType::ListView(Arc::clone(tgt_item)),
            DataType::LargeListView(_) => DataType::LargeListView(Arc::clone(tgt_item)),
            _ => return internal_err!("expected list-family source type, got {src_dt}"),
        };
        let nested_ctx = ctx.without_special();
        let same_shell = run_spark_cast(
            array,
            source_field,
            &target_field.clone().with_data_type(same_shell_dt),
            active,
            cast_options,
            &nested_ctx,
        )?;
        let same_shell = if matches!(tgt_dt, DataType::FixedSizeList(_, _)) {
            mask_inactive(&same_shell, active)?
        } else {
            same_shell
        };
        if let DataType::FixedSizeList(_, tgt_sz) = tgt_dt
            && !tgt_item.is_nullable()
            && !matches!(src_dt, DataType::FixedSizeList(_, _))
        {
            let nullable_dt = DataType::FixedSizeList(
                Arc::new(tgt_item.as_ref().clone().with_nullable(true)),
                *tgt_sz,
            );
            let casted = cast_with_options(same_shell.as_ref(), &nullable_dt, cast_options)?;
            let fsl = casted
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("expected FixedSizeListArray"))?;
            let elem_len = usize::try_from(*tgt_sz)
                .map_err(|_| exec_datafusion_err!("negative FixedSizeList length: {tgt_sz}"))?;
            let expanded = NullBuffer::union(active, fsl.nulls()).map(|n| n.expand(elem_len));
            let clean =
                ensure_non_nullable_target_respected(fsl.values(), tgt_item, expanded.as_ref())?;
            return Ok(Some(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tgt_item),
                *tgt_sz,
                clean,
                fsl.nulls().cloned(),
                fsl.len(),
            )?)));
        }
        return Ok(Some(cast_with_options(
            same_shell.as_ref(),
            tgt_dt,
            cast_options,
        )?));
    }
    if is_container_or_encoding(src_dt) || is_container_or_encoding(tgt_dt) {
        return Ok(None);
    }
    Ok(Some(convert_leaf(
        array,
        source_field,
        target_field,
        active,
        ctx,
    )?))
}

fn convert_variant_leaf(
    array: &ArrayRef,
    target_field: &Field,
    ctx: &SparkCastContext,
) -> Result<ArrayRef> {
    let type_str = match target_field.data_type() {
        DataType::Boolean => Some("boolean".to_string()),
        DataType::Int8 => Some("tinyint".to_string()),
        DataType::Int16 => Some("smallint".to_string()),
        DataType::Int32 => Some("int".to_string()),
        DataType::Int64 => Some("bigint".to_string()),
        DataType::Float32 => Some("float".to_string()),
        DataType::Float64 => Some("double".to_string()),
        DataType::Decimal128(p, s) => Some(format!("decimal({p},{s})")),
        DataType::Utf8 => Some("string".to_string()),
        DataType::Binary => Some("binary".to_string()),
        DataType::Date32 => Some("date".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Some("timestamp_ltz".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Some("timestamp_ntz".to_string()),
        dt @ (DataType::Time32(_) | DataType::Time64(_)) => field_time_precision(target_field)
            .or_else(|| time_precision_for_data_type(dt))
            .map(|p| format!("time({p})")),
        _ => None,
    };
    if let Some(type_str) = type_str {
        let udf = ScalarUDF::from(VariantGet::new(ctx.is_try, Arc::clone(&ctx.timezone_arc)));
        let (path_sv, type_sv) = (
            ScalarValue::Utf8(Some("$".into())),
            ScalarValue::Utf8(Some(type_str)),
        );
        let arg_fields = vec![
            Arc::new(Field::new("variant", array.data_type().clone(), true)),
            Arc::new(Field::new("path", DataType::Utf8, false)),
            Arc::new(Field::new("type", DataType::Utf8, false)),
        ];
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&path_sv), Some(&type_sv)],
        })?;
        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::clone(array)),
                    ColumnarValue::Scalar(path_sv),
                    ColumnarValue::Scalar(type_sv),
                ],
                arg_fields,
                number_rows: array.len(),
                return_field: ret_field,
                config_options: Arc::clone(&ctx.config_options),
            })?
            .to_array(array.len())?;
        return if out.data_type() != target_field.data_type()
            && matches!(
                (out.data_type(), target_field.data_type()),
                (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) if u1 == u2
            ) {
            relabel_array(&out, target_field.data_type())
        } else {
            Ok(out)
        };
    }
    let mut opts = GetOptions::new().with_as_type(Some(Arc::new(target_field.clone())));
    opts.cast_options.safe = ctx.is_try;
    Ok(variant_get(array, opts)?)
}
