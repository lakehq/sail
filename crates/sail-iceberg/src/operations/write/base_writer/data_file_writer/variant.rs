// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, NaiveDate, NaiveTime};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet_variant::{
    Variant, VariantBuilder, VariantDecimal4, VariantDecimal8, VariantDecimal16,
};
use sail_common_datafusion::variant::{VARIANT_TYPED_VALUE_FIELD_NAME, VARIANT_VALUE_FIELD_NAME};

use super::{bound_cmp, imported_statistics_bounds};
use crate::operations::write::metrics::MetricsMode;
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType};

/// The Variant bound is an object keyed by normalized JSON paths. Even an
/// empty object is useful: Spark uses its presence to select the row reader
/// for shredded data. Never present the object as a scalar min or max.
pub(super) fn bounds(
    file: &ParquetMetaData,
    metadata_index: usize,
    mode: MetricsMode,
) -> Option<(Datum, Datum)> {
    let columns = file.file_metadata().schema_descr().columns();
    let (_, parent) = columns[metadata_index].path().parts().split_last()?;
    let in_group = |i: &usize| columns[*i].path().parts().starts_with(parent);
    let first = (0..metadata_index)
        .rev()
        .take_while(in_group)
        .last()
        .unwrap_or(metadata_index);
    let mut serialized = HashMap::new();
    let mut typed = Vec::new();
    let mut shredded = false;
    for i in (first..columns.len()).take_while(in_group) {
        let path = &columns[i].path().parts()[parent.len()..];
        let (name, container) = path.split_last()?;
        shredded |= path[0] == VARIANT_TYPED_VALUE_FIELD_NAME;
        if name == VARIANT_VALUE_FIELD_NAME {
            serialized.insert(container, i);
        } else if name == VARIANT_TYPED_VALUE_FIELD_NAME && columns[i].max_rep_level() == 0 {
            typed.push((container, i));
        }
    }
    if !shredded {
        return None;
    }
    let mut fields = BTreeMap::new();
    for (container, i) in typed {
        // A non-null serialized fallback may hold values of a different type.
        // The typed leaf's extrema alone would not describe that path.
        if let Some(&fallback) = serialized.get(container)
            && !file.row_groups().iter().all(|rg| {
                let chunk = rg.column(fallback);
                chunk.statistics().is_some_and(|s| {
                    // The single-byte Variant encoding of JSON null carries
                    // no typed value and can coexist with a shredded field.
                    s.null_count_opt() == u64::try_from(chunk.num_values()).ok()
                        || (s.min_bytes_opt() == Some(&[0][..])
                            && s.max_bytes_opt() == Some(&[0][..]))
                })
            })
        {
            continue;
        }
        if let Some(path) = normalized_path(container)
            && let Some(pair) = primitive_bounds(file, i, mode)
        {
            fields.insert(path, (i, pair));
        }
    }

    let encode = |upper: bool| {
        let mut builder = VariantBuilder::new();
        let mut object = builder.try_new_object().ok()?;
        for (path, (index, (lo, hi))) in &fields {
            let datum = if upper { hi } else { lo };
            let value = as_variant(datum, columns[*index].converted_type())?;
            object.try_insert(path, value).ok()?;
        }
        object.finish();
        let (mut metadata, value) = builder.try_finish().ok()?;
        metadata.extend(value);
        Some(Datum::new(
            PrimitiveType::Variant,
            PrimitiveLiteral::Binary(metadata),
        ))
    };
    Some((encode(false)?, encode(true)?))
}

fn normalized_path(container: &[String]) -> Option<String> {
    let mut path = String::from("$");
    let (parts, remainder) = container.as_chunks::<2>();
    for [typed, name] in parts {
        if typed != VARIANT_TYPED_VALUE_FIELD_NAME {
            return None;
        }
        let quoted = serde_json::to_string(name).ok()?;
        path.push_str("['");
        path.push_str(
            &quoted[1..quoted.len() - 1]
                .replace("\\\"", "\"")
                .replace('\'', "\\'"),
        );
        path.push_str("']");
    }
    remainder.is_empty().then_some(path)
}

fn primitive_bounds(
    file: &ParquetMetaData,
    index: usize,
    mode: MetricsMode,
) -> Option<(Datum, Datum)> {
    let column = &file.file_metadata().schema_descr().columns()[index];
    use PhysicalType as T;
    use PrimitiveType as P;
    let ty = match column.physical_type() {
        _ if column.converted_type() == ConvertedType::DECIMAL => P::Decimal {
            precision: column.type_precision().try_into().ok()?,
            scale: column.type_scale().try_into().ok()?,
        },
        T::INT32 if column.converted_type() == ConvertedType::DATE => P::Date,
        T::INT64 if column.converted_type() == ConvertedType::TIME_MICROS => P::Time,
        T::INT64 => match column.logical_type_ref() {
            Some(LogicalType::Timestamp(ts)) if ts.unit == TimeUnit::MICROS => {
                if ts.is_adjusted_to_u_t_c {
                    P::Timestamptz
                } else {
                    P::Timestamp
                }
            }
            Some(LogicalType::Timestamp(ts)) if ts.unit == TimeUnit::NANOS => {
                if ts.is_adjusted_to_u_t_c {
                    P::TimestamptzNs
                } else {
                    P::TimestampNs
                }
            }
            _ => P::Long,
        },
        T::FIXED_LEN_BYTE_ARRAY if matches!(column.logical_type_ref(), Some(LogicalType::Uuid)) => {
            P::Uuid
        }
        T::BOOLEAN => P::Boolean,
        T::INT32 => P::Int,
        T::FLOAT => P::Float,
        T::DOUBLE => P::Double,
        T::BYTE_ARRAY if column.converted_type() == ConvertedType::UTF8 => P::String,
        T::BYTE_ARRAY => P::Binary,
        _ => return None,
    };
    if !super::compatible_import_type(column, &ty) {
        return None;
    }
    let mut lower: Option<Datum> = None;
    let mut upper: Option<Datum> = None;
    for rg in file.row_groups() {
        let chunk = rg.column(index);
        let stats = chunk.statistics()?;
        if stats.null_count_opt() == u64::try_from(chunk.num_values()).ok() {
            continue;
        }
        let (lo, hi) = imported_statistics_bounds(stats, column, &ty);
        let (lo, hi) = (lo?, hi?);
        if lower
            .as_ref()
            .is_none_or(|v| bound_cmp(&lo.literal, &v.literal).is_lt())
        {
            lower = Some(lo);
        }
        if upper
            .as_ref()
            .is_none_or(|v| bound_cmp(&hi.literal, &v.literal).is_gt())
        {
            upper = Some(hi);
        }
    }
    if ty == P::Uuid && lower != upper {
        return None;
    }
    let lo = mode.truncate_bound(lower?, false)?;
    let hi = mode.truncate_bound(upper?, true)?;
    // Omit unsupported paths without losing the other independent bounds.
    as_variant(&lo, column.converted_type())?;
    as_variant(&hi, column.converted_type())?;
    Some((lo, hi))
}

fn as_variant(value: &Datum, converted: ConvertedType) -> Option<Variant<'_, '_>> {
    use PrimitiveLiteral as L;
    use PrimitiveType as P;
    Some(match (&value.r#type, &value.literal) {
        (P::Boolean, L::Boolean(v)) => Variant::from(*v),
        (P::Int, L::Int(v)) => match converted {
            ConvertedType::INT_8 => Variant::Int8((*v).try_into().ok()?),
            ConvertedType::INT_16 => Variant::Int16((*v).try_into().ok()?),
            ConvertedType::INT_32 | ConvertedType::NONE => Variant::Int32(*v),
            _ => return None,
        },
        (P::Long, L::Long(v)) => Variant::Int64(*v),
        (P::Date, L::Int(v)) => Variant::Date(NaiveDate::from_epoch_days(*v)?),
        (P::Time, L::Long(v)) => Variant::Time(NaiveTime::from_num_seconds_from_midnight_opt(
            (v / 1_000_000).try_into().ok()?,
            ((v % 1_000_000) * 1_000).try_into().ok()?,
        )?),
        (P::Timestamp, L::Long(v)) => {
            Variant::TimestampNtzMicros(DateTime::from_timestamp_micros(*v)?.naive_utc())
        }
        (P::Timestamptz, L::Long(v)) => {
            Variant::TimestampMicros(DateTime::from_timestamp_micros(*v)?)
        }
        (P::TimestampNs, L::Long(v)) => {
            Variant::TimestampNtzNanos(DateTime::from_timestamp_nanos(*v).naive_utc())
        }
        (P::TimestamptzNs, L::Long(v)) => {
            Variant::TimestampNanos(DateTime::from_timestamp_nanos(*v))
        }
        (P::Uuid, L::UInt128(v)) => Variant::Uuid(uuid::Uuid::from_u128(*v)),
        (P::Decimal { precision, scale }, L::Int128(v)) => {
            let scale = (*scale).try_into().ok()?;
            match precision {
                1..=9 => {
                    Variant::Decimal4(VariantDecimal4::try_new((*v).try_into().ok()?, scale).ok()?)
                }
                10..=18 => {
                    Variant::Decimal8(VariantDecimal8::try_new((*v).try_into().ok()?, scale).ok()?)
                }
                _ => Variant::Decimal16(VariantDecimal16::try_new(*v, scale).ok()?),
            }
        }
        (P::Float, L::Float(v)) => Variant::Float(v.0),
        (P::Double, L::Double(v)) => Variant::Double(v.0),
        (P::String, L::String(v)) => Variant::from(v.as_str()),
        (P::Binary, L::Binary(v)) => Variant::Binary(v),
        _ => return None,
    })
}
