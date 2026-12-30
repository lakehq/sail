// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, MapArray, OffsetBufferBuilder,
    StringBuilder, StructArray, Time64NanosecondArray, TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::kernels::cast::rescale_decimal;
use arrow::compute::kernels::cast_utils::parse_decimal;
use arrow::datatypes::{DataType, Decimal128Type, FieldRef, Fields};
use chrono::{Datelike, NaiveDate, NaiveDateTime, Timelike};
use datafusion_common::{Result, exec_err, internal_err};
use parquet_variant::{Variant, VariantObject};
use parquet_variant_compute::{VariantArray, VariantArrayBuilder};
use sail_common_datafusion::utils::datetime::SparkZone;
use sail_common_datafusion::variant::is_marked_variant_storage_type;

use super::parse_json::convert_variant_binaryview_to_binary;
use super::variant_get::{variant_strings, write_variant_json};
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::timestamp::TimestampParser;
use crate::scalar::datetime::utils::parse_time_nanoseconds;

const MICROS_PER_SECOND: i64 = 1_000_000;

/// Spark casts each primitive using its actual Variant type. Missing paths, SQL
/// nulls and Variant nulls become SQL null even for strict casts.
pub(super) fn cast_variant_values(
    values: &VariantArray,
    target: &DataType,
    timezone: &SparkZone,
    safe: bool,
) -> Result<ArrayRef> {
    let cast = VariantCast {
        values,
        target,
        timezone,
        safe,
    };
    Ok(match target {
        DataType::Utf8 => return variant_strings(values, timezone, safe),
        DataType::Boolean => Arc::new(cast.map::<BooleanArray, _>(to_boolean)?),
        DataType::Int8 => Arc::new(cast.map::<Int8Array, _>(to_integer)?),
        DataType::Int16 => Arc::new(cast.map::<Int16Array, _>(to_integer)?),
        DataType::Int32 => Arc::new(cast.map::<Int32Array, _>(to_integer)?),
        DataType::Int64 => Arc::new(cast.map::<Int64Array, _>(to_integer)?),
        DataType::Float32 => {
            Arc::new(cast.map::<Float32Array, _>(|v| to_double(v).map(|x| x as f32))?)
        }
        DataType::Float64 => Arc::new(cast.map::<Float64Array, _>(to_double)?),
        DataType::Decimal128(precision, scale) => Arc::new(
            cast.map::<Decimal128Array, _>(|v| to_decimal(v, *precision, *scale))?
                .with_precision_and_scale(*precision, *scale)?,
        ),
        DataType::Binary => Arc::new(cast.map::<BinaryArray, _>(|v| match v {
            Variant::Binary(bytes) => Some(*bytes),
            Variant::String(s) => Some(s.as_bytes()),
            Variant::ShortString(s) => Some(s.as_str().as_bytes()),
            _ => None,
        })?),
        DataType::Date32 => Arc::new(cast.map::<Date32Array, _>(|v| to_date(v, timezone))?),
        DataType::Time32(_) | DataType::Time64(_) => {
            let times = cast.map::<Time64NanosecondArray, _>(|v| to_time(v, timezone))?;
            return Ok(arrow::compute::cast(&times, target)?);
        }
        DataType::Timestamp(_, tz) => {
            let parser = match tz {
                Some(zone) => TimestampParser::Ltz {
                    default_timezone: zone.to_string(),
                },
                None => TimestampParser::Ntz,
            };
            Arc::new(
                cast.map::<TimestampMicrosecondArray, _>(|v| to_timestamp(v, timezone, &parser))?
                    .with_timezone_opt(tz.clone()),
            )
        }
        DataType::List(field) => Arc::new(cast.list(field)?),
        DataType::Struct(_) if is_marked_variant_storage_type(target) => {
            let array = convert_variant_binaryview_to_binary(values.clone().into())?;
            return Ok(arrow::compute::cast(&array, target)?);
        }
        DataType::Struct(fields) => Arc::new(cast.structure(fields)?),
        DataType::Map(field, sorted) => Arc::new(cast.map_entries(field, *sorted)?),
        _ => return internal_err!("unsupported Variant cast target {target}"),
    })
}

struct VariantCast<'a> {
    values: &'a VariantArray,
    target: &'a DataType,
    timezone: &'a SparkZone,
    safe: bool,
}

impl<'a> VariantCast<'a> {
    // Cast the flattened child column in one pass. In try mode an invalid
    // child becomes null without nulling its parent list, object or map.
    fn children(&self, builder: VariantArrayBuilder, field: &FieldRef) -> Result<ArrayRef> {
        cast_variant_values(
            &builder.build(),
            field.data_type(),
            self.timezone,
            self.safe,
        )
    }

    fn list(&self, field: &FieldRef) -> Result<ListArray> {
        let lists = self.map::<Vec<_>, _>(|v| match v {
            Variant::List(list) => Some(list.clone()),
            _ => None,
        })?;
        let valid = NullBuffer::from_iter(lists.iter().map(Option::is_some));
        let mut offsets = OffsetBufferBuilder::<i32>::new(lists.len());
        let mut builder = VariantArrayBuilder::new(lists.len());
        for list in lists {
            offsets.push_length(list.as_ref().map_or(0, |list| list.len()));
            if let Some(list) = list {
                for child in list.iter_try() {
                    builder.append_variant(child?);
                }
            }
        }
        Ok(ListArray::try_new(
            Arc::clone(field),
            offsets.finish(),
            self.children(builder, field)?,
            Some(valid),
        )?)
    }

    fn objects(&self) -> Result<Vec<Option<VariantObject<'a, 'a>>>> {
        self.map(|v| match v {
            Variant::Object(object) => Some(object.clone()),
            _ => None,
        })
    }

    fn structure(&self, fields: &Fields) -> Result<StructArray> {
        let objects = self.objects()?;
        let valid = NullBuffer::from_iter(objects.iter().map(Option::is_some));
        let columns = fields
            .iter()
            .map(|field| {
                let mut builder = VariantArrayBuilder::new(objects.len());
                builder.extend(objects.iter().map(|v| v.as_ref()?.get(field.name())));
                self.children(builder, field)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(StructArray::try_new_with_length(
            fields.clone(),
            columns,
            Some(valid),
            objects.len(),
        )?)
    }

    fn map_entries(&self, field: &FieldRef, sorted: bool) -> Result<MapArray> {
        let DataType::Struct(fields) = field.data_type() else {
            return internal_err!("expected a struct for map entries");
        };
        let [key, value] = fields.as_ref() else {
            return internal_err!("expected two fields for map entries");
        };
        if key.data_type() != &DataType::Utf8 {
            return exec_err!("Variant object keys must be strings");
        }
        let objects = self.objects()?;
        let valid = NullBuffer::from_iter(objects.iter().map(Option::is_some));
        let mut offsets = OffsetBufferBuilder::<i32>::new(objects.len());
        let mut keys = StringBuilder::new();
        let mut builder = VariantArrayBuilder::new(objects.len());
        for object in objects {
            offsets.push_length(object.as_ref().map_or(0, |object| object.len()));
            if let Some(object) = object {
                for item in object.iter_try() {
                    let (key, child) = item?;
                    keys.append_value(key);
                    builder.append_variant(child);
                }
            }
        }
        let children = vec![
            Arc::new(keys.finish()) as ArrayRef,
            self.children(builder, value)?,
        ];
        let entries = StructArray::try_new(fields.clone(), children, None)?;
        Ok(MapArray::try_new(
            Arc::clone(field),
            offsets.finish(),
            entries,
            Some(valid),
            sorted,
        )?)
    }

    fn map<A, T>(&self, convert: impl Fn(&Variant<'a, 'a>) -> Option<T>) -> Result<A>
    where
        A: FromIterator<Option<T>>,
    {
        self.values
            .iter()
            .map(|value| {
                let Some(v) = value else { return Ok(None) };
                if matches!(v, Variant::Null) {
                    return Ok(None);
                }
                let result = convert(&v);
                if result.is_none() && !self.safe {
                    let mut json = Vec::new();
                    write_variant_json(v, self.timezone, &mut json)?;
                    return exec_err!(
                        "[INVALID_VARIANT_CAST] The variant value `{}` cannot be cast into `{}`. \
                         Please use `try_variant_get` instead.",
                        String::from_utf8_lossy(&json),
                        self.target
                    );
                }
                Ok(result)
            })
            .collect()
    }
}

fn to_boolean(v: &Variant) -> Option<bool> {
    if let Some(s) = v.as_string() {
        return match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "1" => Some(true),
            "false" | "f" | "no" | "n" | "0" => Some(false),
            _ => None,
        };
    }
    match v {
        Variant::BooleanTrue | Variant::BooleanFalse => v.as_boolean(),
        Variant::Float(x) => Some(*x != 0.0),
        Variant::Double(x) => Some(*x != 0.0),
        _ => Some(v.as_decimal16()?.integer() != 0),
    }
}

fn to_integer<T: TryFrom<i128>>(v: &Variant) -> Option<T> {
    let value = match v {
        Variant::BooleanTrue => 1,
        Variant::BooleanFalse => 0,
        Variant::Float(x) if x.is_finite() => *x as i128,
        Variant::Double(x) if x.is_finite() => *x as i128,
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => i128::from(ts.timestamp()),
        Variant::String(_) | Variant::ShortString(_) => v.as_string()?.trim().parse().ok()?,
        _ => {
            let d = v.as_decimal16()?;
            d.integer() / 10_i128.pow(u32::from(d.scale()))
        }
    };
    value.try_into().ok()
}

fn to_double(v: &Variant) -> Option<f64> {
    match v {
        Variant::BooleanTrue => Some(1.0),
        Variant::BooleanFalse => Some(0.0),
        Variant::Float(x) => Some(f64::from(*x)),
        Variant::Double(x) => Some(*x),
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => {
            Some(ts.timestamp_micros() as f64 / MICROS_PER_SECOND as f64)
        }
        Variant::String(_) | Variant::ShortString(_) => {
            let raw = v.as_string()?.trim();
            // Java floating point literals accept a single type suffix.
            let number = raw
                .strip_suffix(['f', 'F', 'd', 'D'])
                .filter(|s| s.ends_with(|c: char| c.is_ascii_digit() || c == '.'))
                .unwrap_or(raw);
            number.parse().ok()
        }
        _ => v.as_decimal16()?.to_string().parse().ok(),
    }
}

fn to_decimal(v: &Variant, precision: u8, scale: i8) -> Option<i128> {
    // Keep the unscaled integer intact until the single HALF_UP rounding step.
    let (value, source_scale) = match v {
        Variant::BooleanTrue => (1, 0),
        Variant::BooleanFalse => (0, 0),
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => {
            (i128::from(ts.timestamp_micros()), 6)
        }
        Variant::String(_) | Variant::ShortString(_) => {
            return parse_decimal::<Decimal128Type>(v.as_string()?.trim(), precision, scale).ok();
        }
        Variant::Float(_) | Variant::Double(_) => {
            return parse_decimal::<Decimal128Type>(&to_double(v)?.to_string(), precision, scale)
                .ok();
        }
        _ => {
            let d = v.as_decimal16()?;
            (d.integer(), d.scale() as i8)
        }
    };
    rescale_decimal::<Decimal128Type, Decimal128Type>(value, 38, source_scale, precision, scale)
}

fn to_date(v: &Variant, zone: &SparkZone) -> Option<i32> {
    let date = match v {
        Variant::Date(date) => *date,
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => {
            zone.local_datetime(ts)?.date()
        }
        Variant::TimestampNtzMicros(ts) | Variant::TimestampNtzNanos(ts) => ts.date(),
        _ => return Date::string_to_date32(v.as_string()?, true).ok().flatten(),
    };
    (date - NaiveDate::default()).num_days().try_into().ok()
}

fn to_time(v: &Variant, zone: &SparkZone) -> Option<i64> {
    let time = match v {
        Variant::Time(time) => *time,
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => {
            zone.local_datetime(ts)?.time()
        }
        Variant::TimestampNtzMicros(ts) | Variant::TimestampNtzNanos(ts) => ts.time(),
        _ => return parse_time_nanoseconds(v.as_string()?),
    };
    Some(i64::from(time.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(time.nanosecond()))
}

fn to_timestamp(v: &Variant, zone: &SparkZone, parser: &TimestampParser) -> Option<i64> {
    let ntz = matches!(parser, TimestampParser::Ntz);
    let local = |dt: NaiveDateTime| {
        let micros = dt.and_utc().timestamp_micros();
        if ntz {
            return Some(micros);
        }
        zone.to_utc_micros(
            i64::from(dt.year()),
            dt.month(),
            dt.day(),
            dt.hour(),
            dt.minute(),
            dt.second(),
            dt.nanosecond() / 1000,
            i128::from(micros),
        )
        .ok()
    };
    match v {
        Variant::Date(d) => local(d.and_hms_opt(0, 0, 0)?),
        Variant::TimestampNtzMicros(ts) | Variant::TimestampNtzNanos(ts) => local(*ts),
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) if ntz => {
            local(zone.local_datetime(ts)?)
        }
        Variant::TimestampMicros(ts) | Variant::TimestampNanos(ts) => Some(ts.timestamp_micros()),
        Variant::String(_) | Variant::ShortString(_) => {
            parser.parse_unformatted(v.as_string()?).ok()
        }
        _ if ntz => None,
        Variant::Float(_) | Variant::Double(_) => {
            let micros = to_double(v)? * MICROS_PER_SECOND as f64;
            micros
                .is_finite()
                .then_some(micros as i128)?
                .try_into()
                .ok()
        }
        _ => {
            // Numeric values are seconds. Truncate sub-microsecond digits
            // before narrowing to i64, checking overflow for both long and decimal.
            let d = v.as_decimal16()?;
            let scale = u32::from(d.scale());
            let micros = if scale > 6 {
                d.integer() / 10_i128.pow(scale - 6)
            } else {
                d.integer().checked_mul(10_i128.pow(6 - scale))?
            };
            micros.try_into().ok()
        }
    }
}
