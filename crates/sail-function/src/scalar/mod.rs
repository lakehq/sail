// SPDX-License-Identifier: Apache-2.0

pub mod array;
pub mod collection;
pub mod conditional;
pub mod conversion;
pub mod correlation_cast;
pub mod csv;
pub mod datetime;
pub mod explode;
pub mod geo;
pub mod hash;
pub mod jev;
pub mod json;
pub mod map;
pub mod math;
pub mod misc;
pub mod mixed_numeric;
pub mod multi_expr;
pub mod normalize_float_keys;
pub mod predicate;
pub mod spark_order_key;
pub mod string;
pub mod r#struct;
pub mod table_input;
pub mod url;
mod utils;
pub mod variant;
pub mod vector;
pub mod xml;

use arrow::datatypes::DataType;
use datafusion_expr::ScalarUDFImpl;
use sail_common_datafusion::data_type::data_type_contains_map;
use sail_common_datafusion::fallibility;

use crate::scalar::array::sequence::Sequence;
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::csv::from_csv::FromCSV;
use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::date_format::{DateFormat, FromUnixTime};
use crate::scalar::datetime::date_trunc::DateTrunc;
use crate::scalar::datetime::interval::{CalendarInterval, DayTimeInterval, YearMonthInterval};
use crate::scalar::datetime::make_time::MakeTime;
use crate::scalar::datetime::make_timestamp::{MakeDate, MakeTimestamp};
use crate::scalar::datetime::next_day::NextDay;
use crate::scalar::datetime::time::{Time, TimeAddInterval};
use crate::scalar::datetime::time_diff::TimeDiff;
use crate::scalar::datetime::time_trunc::TimeTrunc;
use crate::scalar::datetime::timestamp::Timestamp;
use crate::scalar::datetime::timestamp::numeric::{EpochConvert, EpochConvertKind};
use crate::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, MonthsBetween, TimestampAddInterval, TimestampDiff,
};
use crate::scalar::datetime::timestamp_cast::SparkCast;
use crate::scalar::datetime::unix_timestamp::UnixTimestamp;
use crate::scalar::json::from_json::FromJson;
use crate::scalar::math::abs::Abs;
use crate::scalar::math::bin::Bin;
use crate::scalar::math::ceil_floor::{Ceil, Floor};
use crate::scalar::math::div::Div;
use crate::scalar::math::negative::Negative;
use crate::scalar::math::pmod::Pmod;
use crate::scalar::misc::raise_error::RaiseError;
use crate::scalar::variant::cast_to_variant::CastToVariant;
use crate::scalar::variant::parse_json::ParseJson;
use crate::scalar::variant::variant_get::VariantGet;
use crate::scalar::xml::from_xml::FromXml;

/// Concrete-UDF fallibility override for [`sail_common_datafusion::fallibility::logical_expr_can_fail_with`]
/// and [`sail_common_datafusion::fallibility::physical_expr_is_volatile_or_can_fail_with`].
///
/// Inspects concrete Sail UDF instances (such as `SparkCast` input-type-aware fallibility and
/// per-instance `ansi_mode`/`is_try`/`safe` flags), returning `None` for unrecognized UDFs so the
/// caller falls back to [`fallibility::scalar_udf_can_fail`].
pub fn scalar_udf_can_fail_override(
    udf: &dyn ScalarUDFImpl,
    first_arg_dt: Option<&DataType>,
) -> Option<bool> {
    let any: &dyn std::any::Any = udf;
    if let Some(spark_cast) = any.downcast_ref::<SparkCast>() {
        if let Some(arg_dt) = first_arg_dt {
            return Some(spark_cast.can_fail(arg_dt));
        }
        return Some(
            data_type_contains_map(spark_cast.target_field().data_type())
                || (!spark_cast.is_try() && !spark_cast.target_field().data_type().is_string()),
        );
    }
    if let Some(u) = any.downcast_ref::<Abs>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<Negative>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<Pmod>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<Ceil>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<Floor>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<Bin>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<MakeDate>() {
        return Some(u.ansi_mode());
    }
    if let Some(u) = any.downcast_ref::<DateAddInterval>() {
        return Some(!u.is_try());
    }
    if let Some(u) = any.downcast_ref::<TimestampAddInterval>() {
        return Some(!u.null_on_error());
    }
    if let Some(u) = any.downcast_ref::<TimeAddInterval>() {
        return Some(!u.is_try());
    }
    if let Some(u) = any.downcast_ref::<EpochConvert>() {
        return Some(matches!(
            u.kind(),
            EpochConvertKind::TimestampSeconds
                | EpochConvertKind::TimestampMillis
                | EpochConvertKind::TimestampMicros
                | EpochConvertKind::TimeFromSeconds
                | EpochConvertKind::TimeFromMillis
                | EpochConvertKind::TimeFromMicros
        ));
    }
    if let Some(u) = any.downcast_ref::<FloatToDecimal>() {
        return Some(!u.null_on_overflow());
    }
    if let Some(u) = any.downcast_ref::<ParseJson>() {
        return Some(!u.safe());
    }
    if let Some(u) = any.downcast_ref::<YearMonthInterval>() {
        return Some(!u.safe());
    }
    if let Some(u) = any.downcast_ref::<DayTimeInterval>() {
        return Some(!u.safe());
    }
    if let Some(u) = any.downcast_ref::<CalendarInterval>() {
        return Some(!u.safe());
    }
    if any.is::<Date>()
        || any.is::<Timestamp>()
        || any.is::<Time>()
        || any.is::<MakeTime>()
        || any.is::<MakeTimestamp>()
        || any.is::<DateFormat>()
        || any.is::<FromUnixTime>()
        || any.is::<UnixTimestamp>()
        || any.is::<DateTrunc>()
        || any.is::<TimeTrunc>()
        || any.is::<TimestampDiff>()
        || any.is::<TimeDiff>()
        || any.is::<MonthsBetween>()
        || any.is::<NextDay>()
        || any.is::<ConvertTz>()
        || any.is::<Sequence>()
        || any.is::<FromCSV>()
        || any.is::<FromJson>()
        || any.is::<FromXml>()
        || any.is::<VariantGet>()
        || any.is::<CastToVariant>()
        || any.is::<CastStringToInt32>()
        || any.is::<RaiseError>()
        || any.is::<Div>()
    {
        return Some(true);
    }
    None
}

/// Single authoritative fallibility oracle for scalar UDFs across `sail-plan`,
/// `sail-logical-optimizer`, and `sail-physical-optimizer`.
pub fn scalar_udf_can_fail(
    udf: &dyn ScalarUDFImpl,
    first_arg_dt: Option<&DataType>,
    ansi_mode: bool,
) -> bool {
    scalar_udf_can_fail_override(udf, first_arg_dt)
        .unwrap_or_else(|| fallibility::scalar_udf_can_fail(udf.name(), ansi_mode))
}
