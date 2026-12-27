// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::async_udf::AsyncScalarUDF;
use datafusion_expr::{HigherOrderUDF, ScalarUDF};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    CastSemantics, is_safe_divisor_scalar, unwrap_dictionary_and_ree,
};
use sail_common_datafusion::fallibility::{
    SailHigherOrderUdfFallibility, SailScalarUdfFallibility, ScalarUdfFallibilityArgs,
};

use crate::scalar::array::array_aggregate::ArrayAggregate;
use crate::scalar::array::array_compact::ArrayCompact;
use crate::scalar::array::array_exists::ArrayExists;
use crate::scalar::array::array_filter::ArrayFilter;
use crate::scalar::array::array_forall::ArrayForall;
use crate::scalar::array::array_from_values::ArrayFromValues;
use crate::scalar::array::array_intersect::ArrayIntersect;
use crate::scalar::array::array_item_with_position::ArrayItemWithPosition;
use crate::scalar::array::array_min_max::{ArrayMax, ArrayMin};
use crate::scalar::array::array_position::ArrayPosition;
use crate::scalar::array::array_sort::ArraySort;
use crate::scalar::array::array_transform::ArrayTransform;
use crate::scalar::array::array_zip_with::ArrayZipWith;
use crate::scalar::array::arrays_zip::ArraysZip;
use crate::scalar::array::sequence::{Sequence, SequenceLazy};
use crate::scalar::array::shuffle::Shuffle;
use crate::scalar::collection::concat::Concat;
use crate::scalar::collection::element::CollectionElement;
use crate::scalar::collection::reverse::Reverse;
use crate::scalar::conditional::coalesce::CoalesceFunc;
use crate::scalar::conditional::coalesce_lazy::CoalesceLazy;
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::conversion::spark_cast::SparkCast;
use crate::scalar::correlation_cast::CorrelationCast;
use crate::scalar::csv::SchemaOfCsv;
use crate::scalar::csv::from_csv::FromCSV;
use crate::scalar::csv::to_csv::ToCsv;
use crate::scalar::datetime::convert_tz::{ConvertTz, ConvertTzLazy};
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::date_format::{DateFormat, FromUnixTime};
use crate::scalar::datetime::date_part::{DatePart, ExtractPart};
use crate::scalar::datetime::date_trunc::{DateTrunc, is_valid_trunc_unit};
use crate::scalar::datetime::last_day::LastDay;
use crate::scalar::datetime::make_time::MakeTime;
use crate::scalar::datetime::make_timestamp::{MakeDate, MakeTimestamp};
use crate::scalar::datetime::make_ym_interval::MakeYmInterval;
use crate::scalar::datetime::negate_duration::NegateDuration;
use crate::scalar::datetime::next_day::NextDay;
use crate::scalar::datetime::time::{Time, TimeAddInterval};
use crate::scalar::datetime::time_diff::TimeDiff;
use crate::scalar::datetime::time_trunc::TimeTrunc;
use crate::scalar::datetime::timestamp::Timestamp;
use crate::scalar::datetime::timestamp::numeric::{EpochConvert, EpochConvertKind};
use crate::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, MonthsBetween, TimestampAddInterval, TimestampDiff,
};
use crate::scalar::datetime::timestamp_now::SparkClock;
use crate::scalar::datetime::unix_timestamp::UnixTimestamp;
use crate::scalar::datetime::utils::common::{parse_time_unit_nanos, scalar_str_ref};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::window_buckets::WindowBuckets;
use crate::scalar::explode::{Explode, MapExplodeEntry};
use crate::scalar::geo::st_asbinary::StAsBinary;
use crate::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use crate::scalar::geo::st_geomfromwkb::StGeomFromWKB;
use crate::scalar::hash::murmur3_hash::Murmur3Hash;
use crate::scalar::json::from_json::FromJson;
use crate::scalar::json::schema_of_json::SchemaOfJson;
use crate::scalar::json::{JsonAsText, JsonLength, JsonObjectKeys, ToJson};
use crate::scalar::map::canonicalize_map::CanonicalizeMap;
use crate::scalar::map::map_entries::MapEntries;
use crate::scalar::map::map_filter::MapFilter;
use crate::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use crate::scalar::map::map_zip_with::MapZipWith;
use crate::scalar::map::str_to_map::StrToMap;
use crate::scalar::map::transform_keys::TransformKeys;
use crate::scalar::map::transform_values::TransformValues;
use crate::scalar::math::abs::Abs;
use crate::scalar::math::bin::Bin;
use crate::scalar::math::bround::BRound;
use crate::scalar::math::ceil_floor::{Ceil, Floor};
use crate::scalar::math::conv::Conv;
use crate::scalar::math::div::Div;
use crate::scalar::math::negative::Negative;
use crate::scalar::math::pmod::Pmod;
use crate::scalar::math::rand_poisson::RandPoisson;
use crate::scalar::math::randn::Randn;
use crate::scalar::math::random::Random;
use crate::scalar::math::signum::Signum;
use crate::scalar::math::sqrt::Sqrt;
use crate::scalar::math::try_add::TryAdd;
use crate::scalar::math::try_div::TryDiv;
use crate::scalar::math::try_mod::TryMod;
use crate::scalar::math::try_mult::TryMult;
use crate::scalar::math::try_subtract::TrySubtract;
use crate::scalar::math::unhex::UnHex;
use crate::scalar::math::uniform::Uniform;
use crate::scalar::misc::aes::{AESDecrypt, AESEncrypt, TryAESDecrypt, TryAESEncrypt};
use crate::scalar::misc::hll_sketch::{HllSketchEstimate, HllUnion};
use crate::scalar::misc::hmac::Hmac;
use crate::scalar::misc::monotonically_increasing_id::MonotonicallyIncreasingId;
use crate::scalar::misc::partition_id::PartitionId;
use crate::scalar::misc::raise_error::RaiseError;
use crate::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use crate::scalar::misc::theta_sketch::{
    ThetaDifference, ThetaIntersection, ThetaSketchEstimate, ThetaUnion,
};
use crate::scalar::misc::uuid::Uuid;
use crate::scalar::misc::version::Version;
use crate::scalar::mixed_numeric::MixedNumeric;
use crate::scalar::multi_expr::MultiExpr;
use crate::scalar::normalize_float_keys::NormalizeFloatKeys;
use crate::scalar::predicate::rewrite_like_pattern::RewriteLikePatternFunc;
use crate::scalar::predicate::rlike::RLike;
use crate::scalar::spark_order_key::SparkOrderKey;
use crate::scalar::string::base32::{FromBase32, ToBase32};
use crate::scalar::string::base64::{Base64, Unbase64};
use crate::scalar::string::btrim::BTrimFunc;
use crate::scalar::string::concat_ws::ConcatWs;
use crate::scalar::string::encode_decode::{Decode, Encode};
use crate::scalar::string::format_number::FormatNumber;
use crate::scalar::string::jaro_winkler::JaroWinklerSimilarity;
use crate::scalar::string::length::{BitLength, OctetLength};
use crate::scalar::string::levenshtein::Levenshtein;
use crate::scalar::string::lower::LowerFunc;
use crate::scalar::string::ltrim::LtrimFunc;
use crate::scalar::string::make_valid_utf8::MakeValidUtf8;
use crate::scalar::string::mask::Mask;
use crate::scalar::string::quote::Quote;
use crate::scalar::string::randstr::Randstr;
use crate::scalar::string::regexp_extract_all::{RegexpExtract, RegexpExtractAll};
use crate::scalar::string::regexp_instr::RegexpInstr;
use crate::scalar::string::replace::ReplaceFunc;
use crate::scalar::string::rtrim::RtrimFunc;
use crate::scalar::string::sentences::Sentences;
use crate::scalar::string::soundex::Soundex;
use crate::scalar::string::split::Split;
use crate::scalar::string::to_binary::{ToBinary, TryToBinary};
use crate::scalar::string::to_char::ToChar;
use crate::scalar::string::to_number::ToNumber;
use crate::scalar::string::upper::UpperFunc;
use crate::scalar::r#struct::array_struct_field::ArrayStructField;
use crate::scalar::r#struct::drop_struct_field::DropStructField;
use crate::scalar::r#struct::struct_from_fields::StructFromFields;
use crate::scalar::r#struct::struct_rename::StructRename;
use crate::scalar::r#struct::update_struct_field::UpdateStructField;
use crate::scalar::table_input::TableInput;
use crate::scalar::url::parse_url::ParseUrl;
use crate::scalar::url::try_parse_url::TryParseUrl;
use crate::scalar::variant::cast_to_variant::CastToVariant;
use crate::scalar::variant::is_variant_null::IsVariantNullUdf;
use crate::scalar::variant::parse_json::ParseJson;
use crate::scalar::variant::schema_of_variant::SchemaOfVariantUdf;
use crate::scalar::variant::to_variant_object::ToVariantObjectUdf;
use crate::scalar::variant::variant_explode::VariantExplodeUdf;
use crate::scalar::variant::variant_get::VariantGet;
use crate::scalar::variant::variant_to_json::VariantToJsonUdf;
use crate::scalar::vector::cosine_similarity::VectorCosineSimilarity;
use crate::scalar::vector::inner_product::VectorInnerProduct;
use crate::scalar::vector::l2_distance::VectorL2Distance;
use crate::scalar::vector::norm::VectorNorm;
use crate::scalar::vector::normalize::VectorNormalize;
use crate::scalar::xml::from_xml::FromXml;
use crate::scalar::xml::schema_of_xml::SchemaOfXml;
use crate::scalar::xml::to_xml::ToXml;
use crate::scalar::xml::xpath::Xpath;
use crate::scalar::xml::xpath_typed::XpathTyped;

fn is_valid_or_null_scalar_str(
    opt_sv: Option<&ScalarValue>,
    is_valid: impl FnOnce(&str) -> bool,
) -> bool {
    let Some(sv) = opt_sv else {
        return false;
    };
    if sv.is_null() {
        return true;
    }
    match scalar_str_ref(sv) {
        Ok(Some(s)) => is_valid(s),
        Ok(None) => true,
        Err(_) => false,
    }
}

fn is_non_negative_or_null_int_scalar(opt_sv: Option<&ScalarValue>) -> bool {
    let Some(sv) = opt_sv else {
        return false;
    };
    if sv.is_null() {
        return true;
    }
    match sv {
        ScalarValue::Int8(Some(v)) => *v >= 0,
        ScalarValue::Int16(Some(v)) => *v >= 0,
        ScalarValue::Int32(Some(v)) => *v >= 0,
        ScalarValue::Int64(Some(v)) => *v >= 0,
        ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_) => true,
        _ => false,
    }
}

macro_rules! impl_const_scalar_fallibility {
    ($val:literal => [$($ty:ty),+ $(,)?]) => {
        $(
            impl SailScalarUdfFallibility for $ty {
                fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
                    $val
                }
            }
        )+
    };
}

impl_const_scalar_fallibility!(false => [
    ArrayCompact,
    ArrayFromValues,
    ArrayIntersect,
    ArrayItemWithPosition,
    ArrayMax,
    ArrayMin,
    ArrayPosition,
    ArraysZip,
    Shuffle,
    Concat,
    CollectionElement,
    Reverse,
    CoalesceFunc,
    CastStringToInt32,
    LastDay,
    SparkClock,
    StAsBinary,
    Murmur3Hash,
    MapEntries,
    Randn,
    Random,
    Signum,
    Sqrt,
    TryAdd,
    TryDiv,
    TryMod,
    TryMult,
    TrySubtract,
    UnHex,
    TryAESEncrypt,
    TryAESDecrypt,
    MonotonicallyIncreasingId,
    PartitionId,
    Uuid,
    Version,
    MixedNumeric,
    NormalizeFloatKeys,
    SparkOrderKey,
    ToBase32,
    Base64,
    BTrimFunc,
    ConcatWs,
    JaroWinklerSimilarity,
    BitLength,
    OctetLength,
    Levenshtein,
    LowerFunc,
    LtrimFunc,
    MakeValidUtf8,
    Mask,
    Quote,
    ReplaceFunc,
    RtrimFunc,
    Sentences,
    Soundex,
    TryToBinary,
    UpperFunc,
    ArrayStructField,
    DropStructField,
    StructFromFields,
    StructRename,
    UpdateStructField,
    TryParseUrl,
    IsVariantNullUdf,
    SchemaOfVariantUdf,
]);

impl_const_scalar_fallibility!(true => [
    RaiseError,
    ScalarSubqueryResult,
    NegateDuration,
    MakeTime,
    MakeYmInterval,
    TimestampDiff,
    ConvertTz,
    WindowBuckets,
    Explode,
    MapExplodeEntry,
    Sequence,
    Bin,
    Conv,
    RandPoisson,
    Uniform,
    HllSketchEstimate,
    HllUnion,
    Hmac,
    ThetaSketchEstimate,
    ThetaUnion,
    ThetaIntersection,
    ThetaDifference,
    MultiExpr,
    RewriteLikePatternFunc,
    FromBase32,
    Unbase64,
    ToBinary,
    FormatNumber,
    Encode,
    Decode,
    Randstr,
    AESEncrypt,
    AESDecrypt,
    ParseUrl,
    StGeogFromWKB,
    StGeomFromWKB,
    CastToVariant,
    ToVariantObjectUdf,
    VariantExplodeUdf,
    VariantToJsonUdf,
    FromJson,
    JsonAsText,
    JsonLength,
    JsonObjectKeys,
    SchemaOfJson,
    ToJson,
    FromCSV,
    SchemaOfCsv,
    ToCsv,
    FromXml,
    SchemaOfXml,
    ToXml,
    Xpath,
    XpathTyped,
    MapFromArrays,
    MapFromEntries,
    CanonicalizeMap,
    StrToMap,
    TableInput,
    VectorCosineSimilarity,
    VectorInnerProduct,
    VectorL2Distance,
    VectorNorm,
    VectorNormalize,
]);

impl SailScalarUdfFallibility for SparkCast {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.arg_types.first().is_some_and(|dt| self.can_fail(dt))
    }
}

impl SailScalarUdfFallibility for CorrelationCast {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let (Some(src_dt), Some(dst_field)) = (args.arg_types.first(), args.return_field) else {
            return true;
        };
        let src_field = Field::new("src", src_dt.clone(), true);
        CastSemantics::classify(&src_field, dst_field, None).can_fail(true, false)
    }
}

impl SailScalarUdfFallibility for FloatToDecimal {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.null_on_overflow()
    }
}

impl SailScalarUdfFallibility for Ceil {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        // 1-arg `ceil(x)` is 100% total even in ANSI mode; only 2-arg `ceil(float, scale)` casts
        // through `Decimal128` with `safe = false` under ANSI mode.
        self.ansi_mode()
            && args.arg_types.len() == 2
            && args
                .arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
                })
    }
}

impl SailScalarUdfFallibility for Floor {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
            && args.arg_types.len() == 2
            && args
                .arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Float16 | DataType::Float32 | DataType::Float64
                    )
                })
    }
}

impl SailScalarUdfFallibility for BRound {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.ansi_mode
    }
}

impl SailScalarUdfFallibility for Abs {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
            && args
                .arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Duration(_)
                            | DataType::Interval(_)
                    )
                })
    }
}

impl SailScalarUdfFallibility for Negative {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
            && args
                .arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Duration(_)
                            | DataType::Interval(_)
                    )
                })
    }
}

impl SailScalarUdfFallibility for Pmod {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
            && !args
                .scalar_args
                .get(1)
                .copied()
                .flatten()
                .is_some_and(is_safe_divisor_scalar)
    }
}

impl SailScalarUdfFallibility for Div {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !args
            .scalar_args
            .get(1)
            .copied()
            .flatten()
            .is_some_and(is_safe_divisor_scalar)
    }
}

impl SailScalarUdfFallibility for EpochConvert {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        match self.kind() {
            EpochConvertKind::TimestampSeconds
            | EpochConvertKind::TimestampMillis
            | EpochConvertKind::TimeFromSeconds
            | EpochConvertKind::TimeFromMillis
            | EpochConvertKind::TimeFromMicros => true,
            EpochConvertKind::UnixMicros => args
                .arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
                    )
                }),
            EpochConvertKind::TimestampMicros
            | EpochConvertKind::UnixSeconds
            | EpochConvertKind::UnixMillis
            | EpochConvertKind::TimeToSeconds
            | EpochConvertKind::TimeToMillis
            | EpochConvertKind::TimeToMicros => false,
        }
    }
}

impl SailScalarUdfFallibility for MakeDate {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
    }
}

impl SailScalarUdfFallibility for MakeTimestamp {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode() && !self.is_try()
    }
}

impl SailScalarUdfFallibility for Date {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode() && !self.is_try()
    }
}

impl SailScalarUdfFallibility for Timestamp {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode() && !self.is_try()
    }
}

impl SailScalarUdfFallibility for Time {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.is_try()
    }
}

impl SailScalarUdfFallibility for TimeAddInterval {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.is_try()
    }
}

impl SailScalarUdfFallibility for TimestampAddInterval {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.null_on_error()
    }
}

impl SailScalarUdfFallibility for DateAddInterval {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.is_try()
    }
}

impl SailScalarUdfFallibility for DateFormat {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let Some(val_dt) = args.arg_types.first().map(unwrap_dictionary_and_ree) else {
            return true;
        };
        if matches!(val_dt, DataType::Timestamp(_, Some(_)))
            && SparkTimeZone::parse(self.session_timezone()).is_err()
        {
            return true;
        }
        let fmt_sv = args.scalar_args.get(1).copied().flatten();
        !is_valid_or_null_scalar_str(fmt_sv, |pattern| {
            DateTimeFormat::for_formatting_cached(pattern)
                .is_ok_and(|compiled| compiled.supports_format_input_type(val_dt))
        })
    }
}

impl SailScalarUdfFallibility for FromUnixTime {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        if SparkTimeZone::parse(self.session_timezone()).is_err() {
            return true;
        }
        if args.arg_types.len() <= 1 {
            return false;
        }
        let fmt_sv = args.scalar_args.get(1).copied().flatten();
        !is_valid_or_null_scalar_str(fmt_sv, |pattern| {
            DateTimeFormat::for_formatting_cached(pattern).is_ok()
        })
    }
}

impl SailScalarUdfFallibility for DatePart {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        if self
            .timezone()
            .is_some_and(|tz| SparkTimeZone::parse(tz).is_err())
        {
            return true;
        }
        let Some(src_dt) = args.arg_types.get(1).map(unwrap_dictionary_and_ree) else {
            return true;
        };
        let part_sv = args.scalar_args.first().copied().flatten();
        !is_valid_or_null_scalar_str(part_sv, |raw_part| {
            let Some(part) = ExtractPart::parse(raw_part) else {
                return false;
            };
            match src_dt {
                DataType::Null
                | DataType::Date32
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
                | DataType::Interval(IntervalUnit::YearMonth) => true,
                DataType::Date64
                | DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _) => {
                    !matches!(part, ExtractPart::Year | ExtractPart::YearOfWeek)
                }
                DataType::Duration(_)
                | DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano) => {
                    !matches!(part, ExtractPart::Day)
                }
                _ => false,
            }
        })
    }
}

impl SailScalarUdfFallibility for DateTrunc {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        if self
            .timezone()
            .is_some_and(|tz| SparkTimeZone::parse(tz).is_err())
        {
            return true;
        }
        let Some(val_dt) = args.arg_types.get(1) else {
            return true;
        };
        let part_sv = args.scalar_args.first().copied().flatten();
        !is_valid_or_null_scalar_str(part_sv, |u| is_valid_trunc_unit(u, val_dt))
    }
}

impl SailScalarUdfFallibility for TimeTrunc {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let unit_sv = args.scalar_args.first().copied().flatten();
        !is_valid_or_null_scalar_str(unit_sv, |u| parse_time_unit_nanos(u).is_some())
    }
}

impl SailScalarUdfFallibility for TimeDiff {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let unit_sv = args.scalar_args.first().copied().flatten();
        !is_valid_or_null_scalar_str(unit_sv, |u| parse_time_unit_nanos(u).is_some())
    }
}

impl SailScalarUdfFallibility for MonthsBetween {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
    }
}

impl SailScalarUdfFallibility for UnixTimestamp {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
    }
}

impl SailScalarUdfFallibility for NextDay {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
    }
}

impl SailScalarUdfFallibility for ToNumber {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.safe()
    }
}

impl SailScalarUdfFallibility for ToChar {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode()
    }
}

impl SailScalarUdfFallibility for RLike {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let pat_sv = args.scalar_args.get(1).copied().flatten();
        !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
    }
}

impl SailScalarUdfFallibility for RegexpExtract {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let pat_sv = args.scalar_args.get(1).copied().flatten();
        let idx_ok = match args.scalar_args.get(2) {
            None => true,
            Some(opt_sv) => is_non_negative_or_null_int_scalar(*opt_sv),
        };
        !idx_ok || !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
    }
}

impl SailScalarUdfFallibility for RegexpExtractAll {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let pat_sv = args.scalar_args.get(1).copied().flatten();
        let idx_ok = match args.scalar_args.get(2) {
            None => true,
            Some(opt_sv) => is_non_negative_or_null_int_scalar(*opt_sv),
        };
        !idx_ok || !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
    }
}

impl SailScalarUdfFallibility for Split {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let pat_sv = args.scalar_args.get(1).copied().flatten();
        !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
    }
}

impl SailScalarUdfFallibility for ParseJson {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.safe()
    }
}

impl SailScalarUdfFallibility for VariantGet {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.safe()
    }
}

// ============================================================================
// Higher-Order UDF Fallibility (`downcast_ref`, zero string matching)
// ============================================================================

macro_rules! impl_const_hof_fallibility {
    ($val:literal => [$($ty:ty),+ $(,)?]) => {
        $(
            impl SailHigherOrderUdfFallibility for $ty {
                fn can_fail(&self, _ansi_mode: bool) -> bool {
                    $val
                }
            }
        )+
    };
}

impl_const_hof_fallibility!(false => [
    ArrayAggregate,
    ArrayExists,
    ArrayFilter,
    ArrayForall,
    ArrayTransform,
    ArrayZipWith,
    CoalesceLazy,
    MapFilter,
    MapZipWith,
    TransformValues,
]);

impl_const_hof_fallibility!(true => [
    ArraySort,
    SequenceLazy,
    ConvertTzLazy,
    TransformKeys,
    RegexpInstr,
]);

macro_rules! dispatch_fallibility {
    ($inner:expr, $args:expr, [$($ty:ty),+ $(,)?]) => {{
        $(
            if let Some(u) = $inner.downcast_ref::<$ty>() {
                return Some(<$ty as SailScalarUdfFallibility>::can_fail(u, $args));
            }
        )+
    }};
}

macro_rules! dispatch_hof_fallibility {
    ($inner:expr, $ansi:expr, [$($ty:ty),+ $(,)?]) => {{
        let any: &dyn std::any::Any = $inner.as_ref();
        $(
            if let Some(u) = any.downcast_ref::<$ty>() {
                return Some(<$ty as SailHigherOrderUdfFallibility>::can_fail(u, $ansi));
            }
        )+
    }};
}

/// Dispatches [`SailScalarUdfFallibility::can_fail`] for Sail's own scalar UDFs via `downcast_ref`.
pub fn udf_can_fail_override(udf: &ScalarUDF, args: &ScalarUdfFallibilityArgs<'_>) -> Option<bool> {
    let inner = udf.inner();
    if inner.downcast_ref::<AsyncScalarUDF>().is_some() {
        return Some(true);
    }
    dispatch_fallibility!(
        inner,
        args,
        [
            // Frequently encountered conversion, math, conditional, and datetime UDFs first
            SparkCast,
            CorrelationCast,
            CoalesceFunc,
            CollectionElement,
            RaiseError,
            ScalarSubqueryResult,
            FloatToDecimal,
            CastStringToInt32,
            Ceil,
            Floor,
            BRound,
            Abs,
            Negative,
            Pmod,
            Div,
            Bin,
            Conv,
            MixedNumeric,
            NegateDuration,
            EpochConvert,
            MakeTime,
            MakeDate,
            MakeTimestamp,
            MakeYmInterval,
            Date,
            Timestamp,
            Time,
            TimeAddInterval,
            TimestampAddInterval,
            TimestampDiff,
            DateAddInterval,
            DateFormat,
            FromUnixTime,
            DatePart,
            DateTrunc,
            TimeTrunc,
            TimeDiff,
            LastDay,
            SparkClock,
            MonthsBetween,
            UnixTimestamp,
            NextDay,
            ConvertTz,
            WindowBuckets,
            // Array, collection, map, struct
            ArrayCompact,
            ArrayFromValues,
            ArrayIntersect,
            ArrayItemWithPosition,
            ArrayMax,
            ArrayMin,
            ArrayPosition,
            ArraysZip,
            Sequence,
            Shuffle,
            Concat,
            Reverse,
            MapEntries,
            MapFromArrays,
            MapFromEntries,
            CanonicalizeMap,
            StrToMap,
            ArrayStructField,
            DropStructField,
            StructFromFields,
            StructRename,
            UpdateStructField,
            // String, regex, predicate, URL
            RLike,
            RegexpExtract,
            RegexpExtractAll,
            Split,
            RewriteLikePatternFunc,
            BTrimFunc,
            LtrimFunc,
            RtrimFunc,
            LowerFunc,
            UpperFunc,
            ConcatWs,
            ReplaceFunc,
            BitLength,
            OctetLength,
            Levenshtein,
            JaroWinklerSimilarity,
            MakeValidUtf8,
            Mask,
            Quote,
            Randstr,
            Sentences,
            Soundex,
            ToBase32,
            FromBase32,
            Base64,
            Unbase64,
            ToNumber,
            ToChar,
            ToBinary,
            TryToBinary,
            FormatNumber,
            Encode,
            Decode,
            ParseUrl,
            TryParseUrl,
            // Math / random / hash / crypto / sketches / misc
            Randn,
            Random,
            RandPoisson,
            Uniform,
            Signum,
            Sqrt,
            TryAdd,
            TryDiv,
            TryMod,
            TryMult,
            TrySubtract,
            UnHex,
            Murmur3Hash,
            AESEncrypt,
            AESDecrypt,
            TryAESEncrypt,
            TryAESDecrypt,
            Hmac,
            HllSketchEstimate,
            HllUnion,
            ThetaSketchEstimate,
            ThetaUnion,
            ThetaIntersection,
            ThetaDifference,
            MonotonicallyIncreasingId,
            PartitionId,
            Uuid,
            Version,
            MultiExpr,
            NormalizeFloatKeys,
            SparkOrderKey,
            Explode,
            MapExplodeEntry,
            TableInput,
            // Geo, Variant, JSON, CSV, XML, Vector
            StAsBinary,
            StGeogFromWKB,
            StGeomFromWKB,
            ParseJson,
            VariantGet,
            CastToVariant,
            IsVariantNullUdf,
            SchemaOfVariantUdf,
            ToVariantObjectUdf,
            VariantExplodeUdf,
            VariantToJsonUdf,
            FromJson,
            JsonAsText,
            JsonLength,
            JsonObjectKeys,
            SchemaOfJson,
            ToJson,
            FromCSV,
            SchemaOfCsv,
            ToCsv,
            FromXml,
            SchemaOfXml,
            ToXml,
            Xpath,
            XpathTyped,
            VectorCosineSimilarity,
            VectorInnerProduct,
            VectorL2Distance,
            VectorNorm,
            VectorNormalize,
        ]
    );
    None
}

/// Dispatches [`SailHigherOrderUdfFallibility::can_fail`] for Sail's higher-order UDFs via `downcast_ref`.
pub fn hof_can_fail_override(udf: &HigherOrderUDF, ansi_mode: bool) -> Option<bool> {
    let inner = udf.inner();
    dispatch_hof_fallibility!(
        inner,
        ansi_mode,
        [
            ArrayAggregate,
            ArrayExists,
            ArrayFilter,
            ArrayForall,
            ArraySort,
            ArrayTransform,
            ArrayZipWith,
            SequenceLazy,
            CoalesceLazy,
            ConvertTzLazy,
            MapFilter,
            MapZipWith,
            TransformKeys,
            TransformValues,
            RegexpInstr,
        ]
    );
    None
}
