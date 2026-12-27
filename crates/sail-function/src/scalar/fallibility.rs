// SPDX-License-Identifier: Apache-2.0

use std::any::TypeId;
use std::collections::HashSet;
use std::sync::LazyLock;

use arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::async_udf::AsyncScalarUDF;
use datafusion_expr::{HigherOrderUDF, ScalarUDF, WindowUDF};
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
use crate::scalar::datetime::date_trunc::DateTrunc;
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
    DateTrunc,
    LastDay,
    NextDay,
    UnixTimestamp,
    TimeDiff,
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
    ToChar,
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

fn ceil_floor_can_fail(ansi_mode: bool, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    // 1-arg `ceil(x)` / `floor(x)` is 100% total even in ANSI mode; only 2-arg
    // `ceil(float, scale)` / `floor(float, scale)` casts through `Decimal128` under ANSI mode.
    ansi_mode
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

fn signed_negation_can_fail(ansi_mode: bool, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    ansi_mode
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

fn regexp_extract_can_fail(args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    let pat_sv = args.scalar_args.get(1).copied().flatten();
    let idx_ok = match args.scalar_args.get(2) {
        None => true,
        Some(opt_sv) => is_non_negative_or_null_int_scalar(*opt_sv),
    };
    !idx_ok || !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
}

impl SailScalarUdfFallibility for Ceil {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        ceil_floor_can_fail(self.ansi_mode(), args)
    }
}

impl SailScalarUdfFallibility for Floor {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        ceil_floor_can_fail(self.ansi_mode(), args)
    }
}

impl SailScalarUdfFallibility for BRound {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.ansi_mode
    }
}

impl SailScalarUdfFallibility for Abs {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        signed_negation_can_fail(self.ansi_mode(), args)
    }
}

impl SailScalarUdfFallibility for Negative {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        signed_negation_can_fail(self.ansi_mode(), args)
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

impl SailScalarUdfFallibility for UnHex {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.arg_types.len() > 1
    }
}

impl SailScalarUdfFallibility for Mask {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.arg_types.len() != 1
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
        if matches!(val_dt, DataType::Time32(_) | DataType::Time64(_)) {
            return true;
        }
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

impl SailScalarUdfFallibility for TimeTrunc {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        let unit_sv = args.scalar_args.first().copied().flatten();
        !is_valid_or_null_scalar_str(unit_sv, |u| parse_time_unit_nanos(u).is_some())
    }
}

impl SailScalarUdfFallibility for MonthsBetween {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        self.ansi_mode() || SparkTimeZone::parse(self.session_timezone()).is_err()
    }
}

impl SailScalarUdfFallibility for ToNumber {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.safe()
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
        regexp_extract_can_fail(args)
    }
}

impl SailScalarUdfFallibility for RegexpExtractAll {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        regexp_extract_can_fail(args)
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

// ============================================================================
// Upstream Concrete `ScalarUDFImpl` Classification (`TypeId` / `is::<T>()`)
// ============================================================================

fn udf_impl_type_id(udf: &ScalarUDF) -> TypeId {
    let any: &dyn std::any::Any = udf.inner().as_ref();
    any.type_id()
}

static INFALLIBLE_UPSTREAM_UDF_TYPES: LazyLock<HashSet<TypeId>> = LazyLock::new(|| {
    use datafusion_functions::{core, crypto, math, string, unicode};
    use datafusion_functions_nested as nested;
    use datafusion_spark::function as spark_fn;

    let mut set = HashSet::new();
    // `datafusion_functions::core` (excluding `OverlayFunc`, `ArrowCastFunc`, `CastToTypeFunc`,
    // and `GetFieldFunc` which is handled conditionally below)
    set.extend([
        TypeId::of::<core::coalesce::CoalesceFunc>(),
        TypeId::of::<core::greatest::GreatestFunc>(),
        TypeId::of::<core::input_file_name::InputFileNameFunc>(),
        TypeId::of::<core::least::LeastFunc>(),
        TypeId::of::<core::named_struct::NamedStructFunc>(),
        TypeId::of::<core::nullif::NullIfFunc>(),
        TypeId::of::<core::nvl::NVLFunc>(),
        TypeId::of::<core::nvl2::NVL2Func>(),
        TypeId::of::<core::r#struct::StructFunc>(),
    ]);
    // `datafusion_functions::crypto` (excluding `DigestFunc`)
    set.extend([
        TypeId::of::<crypto::md5::Md5Func>(),
        TypeId::of::<crypto::sha::SHAFunc>(),
    ]);
    // `datafusion_functions::math` (excluding `PowerFunc`, `SqrtFunc`, `FactorialFunc`,
    // `CeilFunc`, `FloorFunc`, `RoundFunc`, `TruncFunc`, `GcdFunc`, `LcmFunc`, `LogFunc`, `AbsFunc`)
    set.extend([
        TypeId::of::<math::cot::CotFunc>(),
        TypeId::of::<math::iszero::IsZeroFunc>(),
        TypeId::of::<math::nans::IsNanFunc>(),
        TypeId::of::<math::nanvl::NanvlFunc>(),
        TypeId::of::<math::pi::PiFunc>(),
        TypeId::of::<math::random::RandomFunc>(),
        TypeId::of::<math::signum::SignumFunc>(),
        udf_impl_type_id(math::acos().as_ref()),
        udf_impl_type_id(math::acosh().as_ref()),
        udf_impl_type_id(math::asin().as_ref()),
        udf_impl_type_id(math::asinh().as_ref()),
        udf_impl_type_id(math::atan().as_ref()),
        udf_impl_type_id(math::atan2().as_ref()),
        udf_impl_type_id(math::atanh().as_ref()),
        udf_impl_type_id(math::cbrt().as_ref()),
        udf_impl_type_id(math::cos().as_ref()),
        udf_impl_type_id(math::cosh().as_ref()),
        udf_impl_type_id(math::degrees().as_ref()),
        udf_impl_type_id(math::exp().as_ref()),
        udf_impl_type_id(math::ln().as_ref()),
        udf_impl_type_id(math::log2().as_ref()),
        udf_impl_type_id(math::log10().as_ref()),
        udf_impl_type_id(math::radians().as_ref()),
        udf_impl_type_id(math::sin().as_ref()),
        udf_impl_type_id(math::sinh().as_ref()),
        udf_impl_type_id(math::tan().as_ref()),
        udf_impl_type_id(math::tanh().as_ref()),
    ]);
    // `datafusion_functions::string` (excluding `ChrFunc`, `RepeatFunc`, `SplitPartFunc`)
    set.extend([
        TypeId::of::<string::ascii::AsciiFunc>(),
        TypeId::of::<string::bit_length::BitLengthFunc>(),
        TypeId::of::<string::btrim::BTrimFunc>(),
        TypeId::of::<string::concat::ConcatFunc>(),
        TypeId::of::<string::concat_ws::ConcatWsFunc>(),
        TypeId::of::<string::contains::ContainsFunc>(),
        TypeId::of::<string::ends_with::EndsWithFunc>(),
        TypeId::of::<string::levenshtein::LevenshteinFunc>(),
        TypeId::of::<string::lower::LowerFunc>(),
        TypeId::of::<string::ltrim::LtrimFunc>(),
        TypeId::of::<string::octet_length::OctetLengthFunc>(),
        TypeId::of::<string::replace::ReplaceFunc>(),
        TypeId::of::<string::rtrim::RtrimFunc>(),
        TypeId::of::<string::starts_with::StartsWithFunc>(),
        TypeId::of::<string::to_hex::ToHexFunc>(),
        TypeId::of::<string::upper::UpperFunc>(),
        TypeId::of::<string::uuid::UuidFunc>(),
    ]);
    // `datafusion_functions::unicode` (excluding `SubstrFunc`, `LPadFunc`, `RPadFunc`)
    set.extend([
        TypeId::of::<unicode::character_length::CharacterLengthFunc>(),
        TypeId::of::<unicode::find_in_set::FindInSetFunc>(),
        TypeId::of::<unicode::initcap::InitcapFunc>(),
        TypeId::of::<unicode::left::LeftFunc>(),
        TypeId::of::<unicode::reverse::ReverseFunc>(),
        TypeId::of::<unicode::right::RightFunc>(),
        TypeId::of::<unicode::strpos::StrposFunc>(),
        TypeId::of::<unicode::substrindex::SubstrIndexFunc>(),
        TypeId::of::<unicode::translate::TranslateFunc>(),
    ]);
    // `datafusion_functions_nested` (excluding `ArraySlice`, `ArrayElement`, `ArrayPosition`,
    // `ArraySort`, `ArrayRepeat`, `ArrayResize`, `Range`)
    set.extend([
        TypeId::of::<nested::array_compact::ArrayCompact>(),
        TypeId::of::<nested::array_has::ArrayHas>(),
        TypeId::of::<nested::array_has::ArrayHasAll>(),
        TypeId::of::<nested::array_has::ArrayHasAny>(),
        TypeId::of::<nested::cardinality::Cardinality>(),
        TypeId::of::<nested::concat::ArrayAppend>(),
        TypeId::of::<nested::concat::ArrayConcat>(),
        TypeId::of::<nested::concat::ArrayPrepend>(),
        TypeId::of::<nested::dimension::ArrayDims>(),
        TypeId::of::<nested::empty::ArrayEmpty>(),
        TypeId::of::<nested::except::ArrayExcept>(),
        TypeId::of::<nested::flatten::Flatten>(),
        TypeId::of::<nested::length::ArrayLength>(),
        TypeId::of::<nested::make_array::MakeArray>(),
        TypeId::of::<nested::map_entries::MapEntriesFunc>(),
        TypeId::of::<nested::map_keys::MapKeysFunc>(),
        udf_impl_type_id(nested::map_values::map_values_udf().as_ref()),
        TypeId::of::<nested::remove::ArrayRemove>(),
        TypeId::of::<nested::remove::ArrayRemoveAll>(),
        TypeId::of::<nested::remove::ArrayRemoveN>(),
        TypeId::of::<nested::replace::ArrayReplace>(),
        TypeId::of::<nested::reverse::ArrayReverse>(),
        TypeId::of::<nested::set_ops::ArrayDistinct>(),
        TypeId::of::<nested::set_ops::ArrayIntersect>(),
        TypeId::of::<nested::set_ops::ArrayUnion>(),
        TypeId::of::<nested::string::ArrayToString>(),
        TypeId::of::<nested::string::StringToArray>(),
    ]);
    // `datafusion_spark::function` (excluding `SparkBitGet`, `SparkSpace`, `SparkElt`,
    // `FormatStringFunc`, `UrlDecode`, `SparkMakeInterval`, `SparkMakeDtInterval`,
    // `SparkWidthBucket`, `SparkTryToBinary`)
    set.extend([
        TypeId::of::<spark_fn::bitmap::bitmap_count::BitmapCount>(),
        TypeId::of::<spark_fn::bitwise::bit_count::SparkBitCount>(),
        TypeId::of::<spark_fn::bitwise::bit_shift::SparkBitShift>(),
        TypeId::of::<spark_fn::bitwise::bitwise_not::SparkBitwiseNot>(),
        TypeId::of::<spark_fn::hash::crc32::SparkCrc32>(),
        TypeId::of::<spark_fn::hash::sha1::SparkSha1>(),
        TypeId::of::<spark_fn::hash::xxhash64::SparkXxhash64>(),
        TypeId::of::<spark_fn::math::expm1::SparkExpm1>(),
        TypeId::of::<spark_fn::math::hex::SparkHex>(),
        TypeId::of::<spark_fn::math::rint::SparkRint>(),
        TypeId::of::<spark_fn::string::ascii::SparkAscii>(),
        TypeId::of::<spark_fn::string::base64::SparkBase64>(),
        TypeId::of::<spark_fn::string::concat::SparkConcat>(),
        TypeId::of::<spark_fn::string::concat_ws::SparkConcatWs>(),
        TypeId::of::<spark_fn::string::is_valid_utf8::SparkIsValidUtf8>(),
        TypeId::of::<spark_fn::string::length::SparkLengthFunc>(),
        TypeId::of::<spark_fn::string::luhn_check::SparkLuhnCheck>(),
        TypeId::of::<spark_fn::string::make_valid_utf8::SparkMakeValidUtf8>(),
        TypeId::of::<spark_fn::string::quote::SparkQuote>(),
        TypeId::of::<spark_fn::string::soundex::SparkSoundex>(),
        TypeId::of::<spark_fn::url::try_parse_url::TryParseUrl>(),
        TypeId::of::<spark_fn::url::try_url_decode::TryUrlDecode>(),
        TypeId::of::<spark_fn::url::url_encode::UrlEncode>(),
    ]);
    set
});

fn upstream_substr_can_fail(args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    // DataFusion's `SubstrFunc` errors only when `start == i64::MIN` or `count < 0`.
    let start_cannot_be_i64_min = args
        .arg_types
        .get(1)
        .map(unwrap_dictionary_and_ree)
        .is_some_and(|dt| {
            matches!(
                dt,
                DataType::Null
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            )
        })
        || args
            .scalar_args
            .get(1)
            .copied()
            .flatten()
            .is_some_and(|sv| !matches!(sv, ScalarValue::Int64(Some(v)) if *v == i64::MIN));
    if !start_cannot_be_i64_min {
        return true;
    }
    if args.arg_types.len() <= 2 {
        return false;
    }
    let count_non_negative = args
        .arg_types
        .get(2)
        .map(unwrap_dictionary_and_ree)
        .is_some_and(|dt| {
            matches!(
                dt,
                DataType::Null
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            )
        })
        || is_non_negative_or_null_int_scalar(args.scalar_args.get(2).copied().flatten());
    !count_non_negative
}

fn upstream_regexp_replace_can_fail(args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    let pat_sv = args.scalar_args.get(1).copied().flatten();
    let flags_ok = match args.scalar_args.get(3) {
        None => true,
        Some(opt_sv) => is_valid_or_null_scalar_str(*opt_sv, |f| {
            f.chars().all(|c| matches!(c, 'g' | 'i')) && f.matches('g').count() <= 1
        }),
    };
    !flags_ok || !is_valid_or_null_scalar_str(pat_sv, |p| regex::Regex::new(p).is_ok())
}

fn upstream_get_field_can_fail(args: &ScalarUdfFallibilityArgs<'_>) -> bool {
    if args.return_field.is_none() || args.scalar_args.len() < 2 {
        return true;
    }
    let Some(mut cur_dt) = args.arg_types.first() else {
        return true;
    };
    for (key_dt, key_sv) in args.arg_types.iter().zip(args.scalar_args.iter()).skip(1) {
        let Some(sv) = *key_sv else {
            return true;
        };
        match unwrap_dictionary_and_ree(cur_dt) {
            DataType::Null => return false,
            DataType::Struct(fields) => {
                let Some(name) = sv.try_as_str().flatten().filter(|s| !s.is_empty()) else {
                    return true;
                };
                let Some(child) = fields.iter().find(|f| f.name() == name) else {
                    return true;
                };
                cur_dt = child.data_type();
            }
            DataType::Map(entry, _) => {
                let DataType::Struct(kv) = entry.data_type() else {
                    return true;
                };
                let (Some(k_field), Some(v_field), None) = (kv.first(), kv.get(1), kv.get(2))
                else {
                    return true;
                };
                let k_raw = unwrap_dictionary_and_ree(k_field.data_type());
                let q_raw = unwrap_dictionary_and_ree(key_dt);
                if k_raw.is_nested() || !k_raw.equals_datatype(q_raw) {
                    return true;
                }
                cur_dt = v_field.data_type();
            }
            _ => return true,
        }
    }
    false
}

/// Returns `true` when `udwf` is a Sail-owned ranking window UDF (such as `ntile`) whose
/// `UInt64` output fits losslessly in `Int32`.
pub fn is_sail_ranking_window_udf(udwf: &WindowUDF) -> bool {
    udwf.inner().is::<crate::window::Ntile>()
}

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

/// Dispatches [`SailScalarUdfFallibility::can_fail`] for Sail's own scalar UDFs and concrete
/// upstream DataFusion / `datafusion_spark` structs via `downcast_ref` / `TypeId`.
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
    if inner.is::<datafusion_functions::core::getfield::GetFieldFunc>() {
        return Some(upstream_get_field_can_fail(args));
    }
    if inner.is::<datafusion_functions::math::abs::AbsFunc>() {
        return Some(
            args.arg_types
                .first()
                .map(unwrap_dictionary_and_ree)
                .is_some_and(|dt| {
                    matches!(
                        dt,
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                    )
                }),
        );
    }
    if inner.is::<datafusion_functions::unicode::substr::SubstrFunc>() {
        return Some(upstream_substr_can_fail(args));
    }
    if inner.is::<datafusion_functions::regex::regexpreplace::RegexpReplaceFunc>() {
        return Some(upstream_regexp_replace_can_fail(args));
    }
    if INFALLIBLE_UPSTREAM_UDF_TYPES.contains(&udf_impl_type_id(udf)) {
        return Some(false);
    }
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
