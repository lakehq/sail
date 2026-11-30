// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::TimeUnit;
use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::execution::SessionStateDefaults;
use datafusion::functions::core::greatest::GreatestFunc;
use datafusion::functions::core::input_file_name::InputFileNameFunc;
use datafusion::functions::core::least::LeastFunc;
use datafusion::functions::core::overlay::OverlayFunc;
use datafusion::functions::core::with_metadata::WithMetadataFunc;
use datafusion::functions::string::repeat::RepeatFunc;
use datafusion::functions_nested::extract::ArrayElement;
use datafusion::functions_nested::map_extract::MapExtract;
use datafusion::logical_expr::{ScalarUDF, ScalarUDFImpl};
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_spark::function::bitmap::bitmap_count::BitmapCount;
use datafusion_spark::function::bitwise::bit_count::SparkBitCount;
use datafusion_spark::function::bitwise::bit_get::SparkBitGet;
use datafusion_spark::function::bitwise::bitwise_not::SparkBitwiseNot;
use datafusion_spark::function::datetime::make_dt_interval::SparkMakeDtInterval;
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval;
use datafusion_spark::function::hash::crc32::SparkCrc32;
use datafusion_spark::function::hash::sha1::SparkSha1;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use datafusion_spark::function::json::json_tuple::JsonTuple;
use datafusion_spark::function::map::map_from_arrays::MapFromArrays;
use datafusion_spark::function::map::map_from_entries::MapFromEntries;
use datafusion_spark::function::math::expm1::SparkExpm1;
use datafusion_spark::function::math::hex::SparkHex;
use datafusion_spark::function::math::width_bucket::SparkWidthBucket;
use datafusion_spark::function::string::elt::SparkElt;
use datafusion_spark::function::string::format_string::FormatStringFunc;
use datafusion_spark::function::string::length::SparkLengthFunc;
use datafusion_spark::function::string::luhn_check::SparkLuhnCheck;
use datafusion_spark::function::url::try_url_decode::TryUrlDecode;
use datafusion_spark::function::url::url_decode::UrlDecode;
use datafusion_spark::function::url::url_encode::UrlEncode;
use prost::Message;
use sail_common::spec::SparkIntervalMetadata;
use sail_common_datafusion::input_file::{InputFileBlockLengthFunc, InputFileBlockStartFunc};
use sail_data_source::listing::partition_write::HivePartitionFloat;
use sail_delta_lake::physical_plan::{DeltaDecodePath, DeltaPathKey};
use sail_function::scalar::array::array_compact::ArrayCompact;
use sail_function::scalar::array::array_from_values::ArrayFromValues;
use sail_function::scalar::array::array_intersect::ArrayIntersect;
use sail_function::scalar::array::array_item_with_position::ArrayItemWithPosition;
use sail_function::scalar::array::array_min_max::{ArrayMax, ArrayMin};
use sail_function::scalar::array::array_position::ArrayPosition;
use sail_function::scalar::array::arrays_zip::ArraysZip;
use sail_function::scalar::array::sequence::Sequence;
use sail_function::scalar::array::shuffle::Shuffle;
use sail_function::scalar::collection::concat::Concat;
use sail_function::scalar::collection::element::CollectionElement;
use sail_function::scalar::collection::reverse::Reverse;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_function::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use sail_function::scalar::conversion::float_to_decimal::FloatToDecimal;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::correlation_cast::CorrelationCast;
use sail_function::scalar::csv::SchemaOfCsv;
use sail_function::scalar::csv::from_csv::FromCSV;
use sail_function::scalar::csv::to_csv::ToCsv;
use sail_function::scalar::datetime::convert_tz::{ConvertTz, ConvertTzMode};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::date_part::{DatePart, IntegerDatePart};
use sail_function::scalar::datetime::date_trunc::DateTrunc;
use sail_function::scalar::datetime::interval::{
    CalendarInterval, DayTimeInterval, DayTimeIntervalToCalendarInterval, YearMonthInterval,
    YearMonthIntervalMonths,
};
use sail_function::scalar::datetime::last_day::LastDay;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_timestamp_ntz::MakeTimestampNtz;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::datetime::next_day::NextDay;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::time_trunc::TimeTrunc;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::datetime::window_buckets::WindowBuckets;
use sail_function::scalar::datetime::year::Year;
use sail_function::scalar::explode::{Explode, MapExplodeEntry, explode_name_to_kind};
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;
use sail_function::scalar::hash::murmur3_hash::Murmur3Hash;
use sail_function::scalar::json::{
    FromJson, JsonAsText, JsonLength, JsonObjectKeys, SchemaOfJson, ToJson,
};
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::map::map_from;
use sail_function::scalar::map::str_to_map::StrToMap;
use sail_function::scalar::math::abs::Abs;
use sail_function::scalar::math::bin::Bin;
use sail_function::scalar::math::bround::BRound;
use sail_function::scalar::math::ceil_floor::{Ceil, Floor};
use sail_function::scalar::math::conv::Conv;
use sail_function::scalar::math::div::Div;
use sail_function::scalar::math::negative::Negative;
use sail_function::scalar::math::pmod::Pmod;
use sail_function::scalar::math::rand_poisson::RandPoisson;
use sail_function::scalar::math::randn::Randn;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::math::signum::Signum;
use sail_function::scalar::math::sqrt::Sqrt;
use sail_function::scalar::math::try_add::TryAdd;
use sail_function::scalar::math::try_div::TryDiv;
use sail_function::scalar::math::try_mod::TryMod;
use sail_function::scalar::math::try_mult::TryMult;
use sail_function::scalar::math::try_subtract::TrySubtract;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::math::uniform::Uniform;
use sail_function::scalar::math::utils::partition_random::PartitionSeed;
use sail_function::scalar::misc::aes::{AESDecrypt, AESEncrypt, TryAESDecrypt, TryAESEncrypt};
use sail_function::scalar::misc::hll_sketch::{HllSketchEstimate, HllUnion};
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use sail_function::scalar::misc::theta_sketch::{
    ThetaDifference, ThetaIntersection, ThetaSketchEstimate, ThetaUnion,
};
use sail_function::scalar::misc::uuid::Uuid;
use sail_function::scalar::misc::version::Version;
use sail_function::scalar::mixed_numeric::MixedNumeric;
use sail_function::scalar::multi_expr::MultiExpr;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_function::scalar::predicate::rewrite_like_pattern::RewriteLikePatternFunc;
use sail_function::scalar::predicate::rlike::RLike;
use sail_function::scalar::spark_order_key::SparkOrderKey;
use sail_function::scalar::string::base64::{Base64, Unbase64};
use sail_function::scalar::string::btrim::BTrimFunc;
use sail_function::scalar::string::concat_ws::ConcatWs;
use sail_function::scalar::string::encode_decode::{Decode, Encode};
use sail_function::scalar::string::format_number::FormatNumber;
use sail_function::scalar::string::length::{BitLength, OctetLength};
use sail_function::scalar::string::levenshtein::Levenshtein;
use sail_function::scalar::string::lower::LowerFunc;
use sail_function::scalar::string::ltrim::LtrimFunc;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::string::mask::Mask;
use sail_function::scalar::string::quote::Quote;
use sail_function::scalar::string::randstr::Randstr;
use sail_function::scalar::string::regexp_extract_all::{RegexpExtract, RegexpExtractAll};
use sail_function::scalar::string::replace::ReplaceFunc;
use sail_function::scalar::string::rtrim::RtrimFunc;
use sail_function::scalar::string::sentences::Sentences;
use sail_function::scalar::string::soundex::Soundex;
use sail_function::scalar::string::split::Split;
use sail_function::scalar::string::to_binary::{ToBinary, TryToBinary};
use sail_function::scalar::string::to_char::ToChar;
use sail_function::scalar::string::to_number::ToNumber;
use sail_function::scalar::string::upper::UpperFunc;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_function::scalar::r#struct::drop_struct_field::DropStructField;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::StructRename;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;
use sail_function::scalar::url::parse_url::ParseUrl;
use sail_function::scalar::url::try_parse_url::TryParseUrl;
use sail_function::scalar::variant::cast_to_variant::CastToVariant;
use sail_function::scalar::variant::is_variant_null::IsVariantNullUdf;
use sail_function::scalar::variant::parse_json::ParseJson;
use sail_function::scalar::variant::schema_of_variant::SchemaOfVariantUdf;
use sail_function::scalar::variant::to_variant_object::ToVariantObjectUdf;
use sail_function::scalar::variant::variant_explode::VariantExplodeUdf;
use sail_function::scalar::variant::variant_get::VariantGet;
use sail_function::scalar::variant::variant_to_json::VariantToJsonUdf;
use sail_function::scalar::vector::cosine_similarity::VectorCosineSimilarity;
use sail_function::scalar::vector::inner_product::VectorInnerProduct;
use sail_function::scalar::vector::l2_distance::VectorL2Distance;
use sail_function::scalar::vector::norm::VectorNorm;
use sail_function::scalar::vector::normalize::VectorNormalize;
use sail_function::scalar::xml::from_xml::FromXml;
use sail_function::scalar::xml::schema_of_xml::SchemaOfXml;
use sail_function::scalar::xml::to_xml::ToXml;
use sail_function::scalar::xml::xpath::Xpath;
use sail_function::scalar::xml::xpath_typed::{XpathTyped, xpath_typed_name_to_kind};
use sail_python_udf::udf::pyspark_cogroup_map_udf::PySparkCoGroupMapUDF;
use sail_python_udf::udf::pyspark_udf::PySparkUDF;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::ExtendedScalarUdf;
use crate::plan::r#gen::extended_scalar_udf::UdfKind;
use crate::proto::decode::try_decode_field_ref;
use crate::proto::encode::try_encode_field_ref;

impl RemoteExecutionCodec {
    pub(super) fn decode_scalar_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        // Driver-local tasks do not have the worker's default function registry.
        // Empty definitions use the same built-ins as a default DataFusion session.
        if buf.is_empty() {
            static DEFAULT_FUNCTIONS: LazyLock<HashMap<String, Arc<ScalarUDF>>> =
                LazyLock::new(|| {
                    let mut functions = HashMap::new();
                    for udf in SessionStateDefaults::default_scalar_functions() {
                        for name in std::iter::once(udf.name())
                            .chain(udf.aliases().iter().map(String::as_str))
                        {
                            functions.insert(name.to_string(), Arc::clone(&udf));
                        }
                    }
                    functions
                });
            if let Some(udf) = DEFAULT_FUNCTIONS.get(name) {
                return Ok(Arc::clone(udf));
            }
        }
        let udf = ExtendedScalarUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udf: {e}"))?;
        let ExtendedScalarUdf { udf_kind } = udf;
        let udf_kind = match udf_kind {
            Some(x) => x,
            None => return plan_err!("ExtendedScalarUdf: no UDF found for {name}"),
        };
        match udf_kind {
            UdfKind::Standard(r#gen::StandardUdf {}) => {
                if let Some(kind) = sail_function::scalar::jev::JevKind::from_name(name) {
                    return Ok(Arc::new(kind.udf()));
                }
            }
            UdfKind::PySpark(r#gen::PySparkUdf {
                kind,
                name,
                payload,
                deterministic,
                input_types,
                output_type,
                config,
            }) => {
                let kind = self.try_decode_pyspark_udf_kind(kind)?;
                let input_types = input_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkUDF"),
                };
                let udf = PySparkUDF::new(
                    kind,
                    name,
                    payload,
                    deterministic,
                    input_types,
                    output_type,
                    Arc::new(config),
                );
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::PySparkCoGroupMap(r#gen::PySparkCoGroupMapUdf {
                name,
                payload,
                deterministic,
                left_types,
                left_names,
                right_types,
                right_names,
                output_type,
                is_pandas,
                config,
            }) => {
                let left_types = left_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let right_types = right_types
                    .iter()
                    .map(|x| self.try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let output_type = self.try_decode_data_type(&output_type)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(&config)?,
                    None => return plan_err!("missing config for PySparkCoGroupMapUDF"),
                };
                let udf = PySparkCoGroupMapUDF::try_new(
                    name,
                    payload,
                    deterministic,
                    left_types,
                    left_names,
                    right_types,
                    right_names,
                    output_type,
                    is_pandas,
                    Arc::new(config),
                )?;
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names }) => {
                let udf = DropStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::Explode(r#gen::ExplodeUdf { name }) => {
                let kind = explode_name_to_kind(&name)?;
                let udf = Explode::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name }) => {
                let kind = xpath_typed_name_to_kind(&name)?;
                let udf = XpathTyped::new(kind);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::VariantToJson(r#gen::SparkToJsonUdf { session_timezone }) => {
                let udf = VariantToJsonUdf::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf { session_timezone }) => {
                let udf = ToJson::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone }) => {
                let udf = ToXml::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSchemaOfXml(r#gen::SparkSchemaOfXmlUdf {
                case_sensitive,
                timestamp_ntz,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(SchemaOfXml::new(
                    case_sensitive,
                    timestamp_ntz,
                ))));
            }
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf { session_timezone }) => {
                let udf = FromXml::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = UnixTimestamp::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            }) => {
                let udf = Sequence::new(Arc::from(session_timezone), ansi_mode);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkInterval(r#gen::SparkIntervalUdf { qualifier, safe }) => {
                let qualifier = qualifier
                    .as_deref()
                    .map(SparkIntervalMetadata::from_json)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                let udf = match name {
                    "spark_year_month_interval" => {
                        ScalarUDF::from(YearMonthInterval::new(qualifier, safe))
                    }
                    "spark_day_time_interval" => {
                        ScalarUDF::from(DayTimeInterval::new(qualifier, safe))
                    }
                    "spark_calendar_interval" => {
                        ScalarUDF::from(CalendarInterval::new(qualifier, safe))
                    }
                    _ => return plan_err!("unknown interval conversion function: {name}"),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkToString(r#gen::SparkToStringUdf { timezone }) => {
                let timezone = timezone.map(Arc::from);
                let udf = match name {
                    "spark_to_utf8" => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
                    "spark_to_large_utf8" => {
                        ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone))
                    }
                    "spark_to_utf8_view" => {
                        ScalarUDF::from(ToUtf8View::new().with_timezone(timezone))
                    }
                    _ => return plan_err!("unknown string conversion function: {name}"),
                };
                return Ok(Arc::new(udf));
            }
            UdfKind::SparkFloatToDecimal(r#gen::SparkFloatToDecimalUdf {
                precision,
                scale,
                null_on_overflow,
            }) => {
                let precision = u8::try_from(precision)
                    .map_err(|_| plan_datafusion_err!("invalid decimal precision: {precision}"))?;
                let scale = i8::try_from(scale)
                    .map_err(|_| plan_datafusion_err!("invalid decimal scale: {scale}"))?;
                let udf = FloatToDecimal::new(precision, scale, null_on_overflow);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkDateFormat(r#gen::SparkDateFormatUdf { session_timezone }) => {
                let udf = DateFormat::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf { last_value_wins }) => {
                let udf = map_from::MapFromArrays::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf { last_value_wins }) => {
                let udf = map_from::MapFromEntries::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StrToMap(r#gen::StrToMapUdf { last_value_wins }) => {
                let udf = StrToMap::new(last_value_wins);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names }) => {
                let udf = StructFromFields::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names }) => {
                let udf = ArraysZip::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names }) => {
                let udf = UpdateStructField::new(field_names);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::TimestampNow(r#gen::TimestampNowUdf {
                session_timezone,
                time_unit,
            }) => {
                let time_unit = gen_datafusion_common::TimeUnit::from_str_name(time_unit.as_str())
                    .ok_or_else(|| plan_datafusion_err!("invalid time unit: {time_unit}"))?;
                let time_unit: TimeUnit = time_unit.into();
                let udf = TimestampNow::new(Arc::from(session_timezone), time_unit);
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkTimestamp(r#gen::SparkTimestampUdf {
                timezone,
                is_try,
                ansi_mode,
            }) => {
                let udf = Timestamp::try_new(timezone.map(Arc::from), ansi_mode, is_try)?;
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkDate(r#gen::SparkDateUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(Date::new(is_try))));
            }
            UdfKind::SparkTime(r#gen::SparkTimeUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(Time::new(is_try))));
            }
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Ceil::new(ansi_mode))));
            }
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Floor::new(ansi_mode))));
            }
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf { session_timezone }) => {
                let udf = FromCSV::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone }) => {
                let udf = ToCsv::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf { session_timezone }) => {
                let udf = FromJson::new(Arc::from(session_timezone));
                return Ok(Arc::new(ScalarUDF::from(udf)));
            }
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf { safe, timezone }) => {
                let timezone = timezone.as_deref().unwrap_or("UTC").into();
                return Ok(Arc::new(ScalarUDF::from(VariantGet::new(safe, timezone))));
            }
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(NextDay::new(ansi_mode))));
            }
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration,
                slide_duration,
                start_time,
            }) => {
                return Ok(Arc::new(ScalarUDF::from(WindowBuckets::new(
                    window_duration,
                    slide_duration,
                    start_time,
                ))));
            }
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(ToNumber::new(safe))));
            }
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(ToChar::new(ansi_mode))));
            }
            UdfKind::SparkAbs(r#gen::SparkAbsUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Abs::new(ansi_mode))));
            }
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Bin::new(ansi_mode))));
            }
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Pmod::new(ansi_mode))));
            }
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode }) => {
                return Ok(Arc::new(ScalarUDF::from(Negative::new(ansi_mode))));
            }
            UdfKind::SparkMakeTimestampNtz(r#gen::SparkMakeTimestampNtzUdf { is_try }) => {
                return Ok(Arc::new(ScalarUDF::from(MakeTimestampNtz::new(is_try))));
            }
            UdfKind::ConvertTz(r#gen::ConvertTzUdf {
                classic,
                null_short_circuit,
                mode,
                output_timezone,
            }) => {
                let func = match r#gen::ConvertTzMode::try_from(mode)
                    .map_err(|_| plan_datafusion_err!("invalid convert_tz mode: {mode}"))?
                {
                    r#gen::ConvertTzMode::Function => ConvertTz::new(classic),
                    r#gen::ConvertTzMode::Cast => ConvertTz::cast(false),
                    r#gen::ConvertTzMode::TryCast => ConvertTz::cast(true),
                }
                .with_output_timezone(output_timezone.map(Arc::from));
                let func = if null_short_circuit {
                    func.with_null_short_circuit()
                } else {
                    func
                };
                return Ok(Arc::new(ScalarUDF::from(func)));
            }
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe }) => {
                return Ok(Arc::new(ScalarUDF::from(ParseJson::new(safe))));
            }
            UdfKind::UuidCast(r#gen::UuidCastUdf { target, safe }) => {
                return Ok(Arc::new(ScalarUDF::from(
                    sail_common_datafusion::uuid::UuidCast::new(
                        try_decode_field_ref(&target)?,
                        safe,
                    ),
                )));
            }
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type }) => {
                let target_type = self.try_decode_data_type(&target_type)?;
                return Ok(Arc::new(ScalarUDF::from(StructRename::new(target_type))));
            }
        };
        match name {
            "array_element" => Ok(Arc::new(ScalarUDF::from(ArrayElement::new()))),
            "spark_array_element" => Ok(Arc::new(ScalarUDF::from(CollectionElement::array()))),
            "spark_map_element" => Ok(Arc::new(ScalarUDF::from(CollectionElement::map()))),
            "map_explode_entry" => Ok(Arc::new(ScalarUDF::from(MapExplodeEntry::default()))),
            "map_extract" => Ok(Arc::new(ScalarUDF::from(MapExtract::new()))),
            "array_item_with_position" => {
                Ok(Arc::new(ScalarUDF::from(ArrayItemWithPosition::new())))
            }
            "array_struct_field" => Ok(Arc::new(ScalarUDF::from(ArrayStructField::new()))),
            "array_min" => Ok(Arc::new(ScalarUDF::from(ArrayMin::new()))),
            "array_max" => Ok(Arc::new(ScalarUDF::from(ArrayMax::new()))),
            "array_intersect" | "list_intersect" => {
                Ok(Arc::new(ScalarUDF::from(ArrayIntersect::new())))
            }
            "spark_array_position" | "array_position" => {
                Ok(Arc::new(ScalarUDF::from(ArrayPosition::new())))
            }
            "spark_array_compact" => Ok(Arc::new(ScalarUDF::from(ArrayCompact::new()))),
            "spark_cast_string_to_int32" => Ok(Arc::new(ScalarUDF::from(CastStringToInt32::new()))),
            "sail_hive_partition_float" => {
                Ok(Arc::new(ScalarUDF::from(HivePartitionFloat::default())))
            }
            "vector_cosine_similarity" => {
                Ok(Arc::new(ScalarUDF::from(VectorCosineSimilarity::new())))
            }
            "vector_inner_product" => Ok(Arc::new(ScalarUDF::from(VectorInnerProduct::new()))),
            "vector_l2_distance" => Ok(Arc::new(ScalarUDF::from(VectorL2Distance::new()))),
            "vector_norm" => Ok(Arc::new(ScalarUDF::from(VectorNorm::new()))),
            "vector_normalize" => Ok(Arc::new(ScalarUDF::from(VectorNormalize::new()))),
            "bitmap_count" => Ok(Arc::new(ScalarUDF::from(BitmapCount::new()))),
            "coalesce" => Ok(Arc::new(ScalarUDF::from(CoalesceFunc::new()))),
            "upper" => Ok(Arc::new(ScalarUDF::from(UpperFunc::new()))),
            "lower" => Ok(Arc::new(ScalarUDF::from(LowerFunc::new()))),
            "btrim" | "trim" => Ok(Arc::new(ScalarUDF::from(BTrimFunc::new()))),
            "ltrim" => Ok(Arc::new(ScalarUDF::from(LtrimFunc::new()))),
            "rtrim" => Ok(Arc::new(ScalarUDF::from(RtrimFunc::new()))),
            "replace" => Ok(Arc::new(ScalarUDF::from(ReplaceFunc::new()))),
            "format_string" => Ok(Arc::new(ScalarUDF::from(FormatStringFunc::new()))),
            "greatest" => Ok(Arc::new(ScalarUDF::from(GreatestFunc::new()))),
            "least" => Ok(Arc::new(ScalarUDF::from(LeastFunc::new()))),
            "length" => Ok(Arc::new(ScalarUDF::from(SparkLengthFunc::new()))),
            "levenshtein" => Ok(Arc::new(ScalarUDF::from(Levenshtein::new()))),
            "make_valid_utf8" => Ok(Arc::new(ScalarUDF::from(MakeValidUtf8::new()))),
            "make_valid_utf8_preserving_nullability" => Ok(Arc::new(ScalarUDF::from(
                MakeValidUtf8::preserving_nullability(),
            ))),
            "spark_bit_length" => Ok(Arc::new(ScalarUDF::from(BitLength::new()))),
            "spark_octet_length" => Ok(Arc::new(ScalarUDF::from(OctetLength::new()))),
            "map_entries" => Ok(Arc::new(ScalarUDF::from(MapEntries::new()))),
            "map_from_arrays" => Ok(Arc::new(ScalarUDF::from(MapFromArrays::new()))),
            "map_from_entries" => Ok(Arc::new(ScalarUDF::from(MapFromEntries::new()))),
            "multi_expr" => Ok(Arc::new(ScalarUDF::from(MultiExpr::new()))),
            "mixed_numeric_add" | "mixed_numeric_subtract" | "mixed_numeric_multiply" => {
                let function = MixedNumeric::from_name(name).ok_or_else(|| {
                    datafusion::common::internal_datafusion_err!(
                        "invalid mixed numeric function {name}"
                    )
                })?;
                Ok(Arc::new(ScalarUDF::from(function)))
            }
            "correlation_cast" => Ok(Arc::new(ScalarUDF::from(CorrelationCast::new()))),
            "normalize_float_keys" => Ok(Arc::new(ScalarUDF::from(NormalizeFloatKeys::new()))),
            "normalize_nan_and_zero" => Ok(Arc::new(ScalarUDF::from(
                NormalizeFloatKeys::nan_and_zero(),
            ))),
            "spark_order_key" => Ok(Arc::new(ScalarUDF::from(SparkOrderKey::new(false)))),
            "spark_order_key_desc" => Ok(Arc::new(ScalarUDF::from(SparkOrderKey::new(true)))),
            "raise_error" => Ok(Arc::new(ScalarUDF::from(RaiseError::new()))),
            "scalar_subquery_result" => Ok(Arc::new(ScalarUDF::from(ScalarSubqueryResult::new()))),
            "random_poisson" => Ok(Arc::new(ScalarUDF::from(RandPoisson::new()))),
            "randn" => Ok(Arc::new(ScalarUDF::from(Randn::new()))),
            "spark_cast_to_variant" => Ok(Arc::new(ScalarUDF::from(CastToVariant::new()))),
            "is_variant_null" => Ok(Arc::new(ScalarUDF::from(IsVariantNullUdf::new()))),
            "variant_to_json" => Ok(Arc::new(ScalarUDF::from(VariantToJsonUdf::default()))),
            "spark_variant_explode" => Ok(Arc::new(ScalarUDF::from(VariantExplodeUdf::new()))),
            "to_variant_object" => Ok(Arc::new(ScalarUDF::from(ToVariantObjectUdf::new()))),
            "schema_of_variant" => Ok(Arc::new(ScalarUDF::from(SchemaOfVariantUdf::new()))),
            "random" | "rand" => Ok(Arc::new(ScalarUDF::from(Random::new()))),
            "randstr" => Ok(Arc::new(ScalarUDF::from(Randstr::new()))),
            "uuid" => Ok(Arc::new(ScalarUDF::from(Uuid::new()))),
            "format_number" => Ok(Arc::new(ScalarUDF::from(FormatNumber::new()))),
            "soundex" => Ok(Arc::new(ScalarUDF::from(Soundex::new()))),
            "quote" => Ok(Arc::new(ScalarUDF::from(Quote::new()))),
            "st_asbinary" => Ok(Arc::new(ScalarUDF::from(StAsBinary::new()))),
            "st_geomfromwkb" => Ok(Arc::new(ScalarUDF::from(StGeomFromWKB::new()))),
            "st_geogfromwkb" => Ok(Arc::new(ScalarUDF::from(StGeogFromWKB::new()))),
            "spark_array" | "spark_make_array" | "array" => {
                Ok(Arc::new(ScalarUDF::from(ArrayFromValues::new())))
            }
            "spark_concat" | "concat" | "array_concat" => {
                Ok(Arc::new(ScalarUDF::from(Concat::new())))
            }
            "spark_split" | "split" => Ok(Arc::new(ScalarUDF::from(Split::new()))),
            "regexp_extract" => Ok(Arc::new(ScalarUDF::from(RegexpExtract::new()))),
            "regexp_extract_all" => Ok(Arc::new(ScalarUDF::from(RegexpExtractAll::new()))),
            "sentences" => Ok(Arc::new(ScalarUDF::from(Sentences::new()))),
            "spark_hex" | "hex" => Ok(Arc::new(ScalarUDF::from(SparkHex::new()))),
            "spark_unhex" | "unhex" => Ok(Arc::new(ScalarUDF::from(UnHex::new()))),
            "spark_murmur3_hash" | "hash" => Ok(Arc::new(ScalarUDF::from(Murmur3Hash::new()))),
            "spark_reverse" | "reverse" => Ok(Arc::new(ScalarUDF::from(Reverse::new()))),
            "spark_xxhash64" | "xxhash64" => Ok(Arc::new(ScalarUDF::from(SparkXxhash64::new()))),
            "hll_sketch_estimate" => Ok(Arc::new(ScalarUDF::from(HllSketchEstimate::new()))),
            "hll_union" => Ok(Arc::new(ScalarUDF::from(HllUnion::new()))),
            "input_file_block_length" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockLengthFunc::new())))
            }
            "input_file_block_start" => {
                Ok(Arc::new(ScalarUDF::from(InputFileBlockStartFunc::new())))
            }
            "input_file_name" => Ok(Arc::new(ScalarUDF::from(InputFileNameFunc::new()))),
            "theta_difference" => Ok(Arc::new(ScalarUDF::from(ThetaDifference::new()))),
            "theta_intersection" => Ok(Arc::new(ScalarUDF::from(ThetaIntersection::new()))),
            "theta_sketch_estimate" => Ok(Arc::new(ScalarUDF::from(ThetaSketchEstimate::new()))),
            "theta_union" => Ok(Arc::new(ScalarUDF::from(ThetaUnion::new()))),
            "spark_sha1" | "sha" | "sha1" => Ok(Arc::new(ScalarUDF::from(SparkSha1::new()))),
            "crc32" => Ok(Arc::new(ScalarUDF::from(SparkCrc32::new()))),
            "overlay" => Ok(Arc::new(ScalarUDF::from(OverlayFunc::new()))),
            "repeat" => Ok(Arc::new(ScalarUDF::from(RepeatFunc::new()))),
            "spark_rlike" => Ok(Arc::new(ScalarUDF::from(RLike::default()))),
            "rewrite_like_pattern" => Ok(Arc::new(ScalarUDF::from(RewriteLikePatternFunc::new()))),
            "json_tuple" => Ok(Arc::new(ScalarUDF::from(JsonTuple::new()))),
            "json_length" | "json_len" => Ok(sail_function::scalar::json::json_length_udf()),
            "json_as_text" => Ok(sail_function::scalar::json::json_as_text_udf()),
            "json_object_keys" | "json_keys" => {
                Ok(sail_function::scalar::json::json_object_keys_udf())
            }
            "spark_schema_of_json" | "schema_of_json" => {
                Ok(Arc::new(ScalarUDF::from(SchemaOfJson::new())))
            }
            "schema_of_csv" => Ok(Arc::new(ScalarUDF::from(SchemaOfCsv::new()))),
            "xpath" => Ok(Arc::new(ScalarUDF::from(Xpath::new()))),
            "spark_base64" | "base64" => Ok(Arc::new(ScalarUDF::from(Base64::new()))),
            "spark_bround" | "bround" => Ok(Arc::new(ScalarUDF::from(BRound::new()))),
            "spark_div" => Ok(Arc::new(ScalarUDF::from(Div::new()))),
            "spark_unbase64" | "unbase64" => Ok(Arc::new(ScalarUDF::from(Unbase64::new()))),
            "spark_aes_encrypt" | "aes_encrypt" => Ok(Arc::new(ScalarUDF::from(AESEncrypt::new()))),
            "spark_try_aes_encrypt" | "try_aes_encrypt" => {
                Ok(Arc::new(ScalarUDF::from(TryAESEncrypt::new())))
            }
            "spark_aes_decrypt" | "aes_decrypt" => Ok(Arc::new(ScalarUDF::from(AESDecrypt::new()))),
            "spark_try_aes_decrypt" | "try_aes_decrypt" => {
                Ok(Arc::new(ScalarUDF::from(TryAESDecrypt::new())))
            }
            "spark_to_binary" | "to_binary" => Ok(Arc::new(ScalarUDF::from(ToBinary::new()))),
            "spark_try_to_binary" | "try_to_binary" => {
                Ok(Arc::new(ScalarUDF::from(TryToBinary::new())))
            }
            "spark_bit_count" | "bit_count" => Ok(Arc::new(ScalarUDF::from(SparkBitCount::new()))),
            "spark_bit_get" | "bit_get" | "getbit" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitGet::new())))
            }
            "spark_bitwise_not" | "bitwise_not" => {
                Ok(Arc::new(ScalarUDF::from(SparkBitwiseNot::new())))
            }
            "spark_conv" | "conv" => Ok(Arc::new(ScalarUDF::from(Conv::new()))),
            "spark_signum" | "signum" => Ok(Arc::new(ScalarUDF::from(Signum::new()))),
            "spark_last_day" | "last_day" => Ok(Arc::new(ScalarUDF::from(LastDay::new()))),
            "spark_date_part" | "date_part" | "datepart" | "extract" => {
                Ok(Arc::new(ScalarUDF::from(DatePart::new())))
            }
            "spark_integer_date_part" => Ok(Arc::new(ScalarUDF::from(IntegerDatePart::new()))),
            "spark_year" | "year" => Ok(Arc::new(ScalarUDF::from(Year::new()))),
            "spark_luhn_check" | "luhn_check" => {
                Ok(Arc::new(ScalarUDF::from(SparkLuhnCheck::new())))
            }
            "negate_duration" => Ok(Arc::new(ScalarUDF::from(NegateDuration::new()))),
            "spark_try_timestamp_add_interval" => Ok(Arc::new(ScalarUDF::from(
                TimestampAddInterval::try_variant(),
            ))),
            "spark_timestamp_add_interval" => {
                Ok(Arc::new(ScalarUDF::from(TimestampAddInterval::new())))
            }
            "spark_make_dt_interval" | "make_dt_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeDtInterval::new())))
            }
            "spark_make_interval" | "make_interval" | "try_make_interval" => {
                Ok(Arc::new(ScalarUDF::from(SparkMakeInterval::new())))
            }
            "spark_make_ym_interval" | "make_ym_interval" => {
                Ok(Arc::new(ScalarUDF::from(MakeYmInterval::new())))
            }
            "spark_make_time" | "make_time" => Ok(Arc::new(ScalarUDF::from(MakeTime::new()))),
            "date_trunc" | "datetrunc" => Ok(Arc::new(ScalarUDF::from(DateTrunc::new()))),
            "spark_time_diff" | "time_diff" => Ok(Arc::new(ScalarUDF::from(TimeDiff::new()))),
            "spark_time_trunc" | "time_trunc" => Ok(Arc::new(ScalarUDF::from(TimeTrunc::new()))),
            "spark_mask" | "mask" => Ok(Arc::new(ScalarUDF::from(Mask::new()))),
            "spark_concat_ws" | "concat_ws" => Ok(Arc::new(ScalarUDF::from(ConcatWs::new()))),
            "spark_shuffle" | "shuffle" => Ok(Arc::new(ScalarUDF::from(Shuffle::new()))),
            "spark_encode" | "encode" => Ok(Arc::new(ScalarUDF::from(Encode::new()))),
            "spark_elt" | "elt" => Ok(Arc::new(ScalarUDF::from(SparkElt::new()))),
            "spark_decode" | "decode" => Ok(Arc::new(ScalarUDF::from(Decode::new()))),
            "spark_year_month_interval" => {
                Ok(Arc::new(ScalarUDF::from(YearMonthInterval::default())))
            }
            "spark_day_time_interval" => Ok(Arc::new(ScalarUDF::from(DayTimeInterval::default()))),
            "year_month_interval_months" => {
                Ok(Arc::new(ScalarUDF::from(YearMonthIntervalMonths::new())))
            }
            "spark_day_time_interval_to_calendar_interval" => Ok(Arc::new(ScalarUDF::from(
                DayTimeIntervalToCalendarInterval::new(),
            ))),
            "spark_calendar_interval" => Ok(Arc::new(ScalarUDF::from(CalendarInterval::default()))),
            "spark_date_format" | "date_format" => {
                // Use UTC as default timezone when creating from name only
                Ok(Arc::new(ScalarUDF::from(DateFormat::new(Arc::from("UTC")))))
            }
            "spark_expm1" | "expm1" => Ok(Arc::new(ScalarUDF::from(SparkExpm1::new()))),
            "spark_sqrt" | "sqrt" => Ok(Arc::new(ScalarUDF::from(Sqrt::new()))),
            "with_metadata" => Ok(Arc::new(ScalarUDF::from(WithMetadataFunc::new()))),
            "spark_to_utf8" => Ok(Arc::new(ScalarUDF::from(ToUtf8::new()))),
            "spark_to_large_utf8" => Ok(Arc::new(ScalarUDF::from(ToLargeUtf8::new()))),
            "spark_to_utf8_view" => Ok(Arc::new(ScalarUDF::from(ToUtf8View::new()))),
            "spark_try_add" | "try_add" => Ok(Arc::new(ScalarUDF::from(TryAdd::new()))),
            "spark_try_divide" | "try_divide" => Ok(Arc::new(ScalarUDF::from(TryDiv::new()))),
            "spark_try_mod" | "try_mod" => Ok(Arc::new(ScalarUDF::from(TryMod::new()))),
            "spark_try_multiply" | "try_multiply" => Ok(Arc::new(ScalarUDF::from(TryMult::new()))),
            "spark_version" | "version" => Ok(Arc::new(ScalarUDF::from(Version::new()))),
            "spark_to_json" | "to_json" => Ok(Arc::new(ScalarUDF::from(ToJson::new("UTC".into())))),
            "spark_try_subtract" | "try_subtract" => {
                Ok(Arc::new(ScalarUDF::from(TrySubtract::new())))
            }
            "spark_uniform" | "uniform" => Ok(Arc::new(ScalarUDF::from(Uniform::new()))),
            "spark_width_bucket" | "width_bucket" => {
                Ok(Arc::new(ScalarUDF::from(SparkWidthBucket::new())))
            }
            "parse_url" => Ok(Arc::new(ScalarUDF::from(ParseUrl::new()))),
            "try_parse_url" | "spark_try_parse_url" => {
                Ok(Arc::new(ScalarUDF::from(TryParseUrl::new())))
            }
            "try_url_decode" => Ok(Arc::new(ScalarUDF::from(TryUrlDecode::new()))),
            "url_decode" => Ok(Arc::new(ScalarUDF::from(UrlDecode::new()))),
            "url_encode" => Ok(Arc::new(ScalarUDF::from(UrlEncode::new()))),
            "delta_decode_path" => Ok(Arc::new(ScalarUDF::from(DeltaDecodePath::default()))),
            "delta_path_key" => Ok(Arc::new(ScalarUDF::from(DeltaPathKey::default()))),
            _ => plan_err!("could not find scalar function: {name}"),
        }
    }

    pub(super) fn encode_scalar_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        // TODO: Implement custom registry to avoid codec for built-in functions
        let node_inner = node.inner();
        let udf_kind: UdfKind = if (node.as_async().is_some()
            && sail_function::scalar::jev::JevKind::from_name(node.name()).is_some())
            || node_inner.is::<ArrayElement>()
            || node_inner.is::<CollectionElement>()
            || node_inner.is::<MapExplodeEntry>()
            || node_inner.is::<DeltaDecodePath>()
            || node_inner.is::<DeltaPathKey>()
            || node_inner.is::<MapExtract>()
            || node_inner.is::<ArrayItemWithPosition>()
            || node_inner.is::<ArrayStructField>()
            || node_inner.is::<ArrayMax>()
            || node_inner.is::<ArrayMin>()
            || node_inner.is::<ArrayIntersect>()
            || node_inner.is::<ArrayPosition>()
            || node_inner.is::<ArrayCompact>()
            || node_inner.is::<CastStringToInt32>()
            || node_inner.is::<HivePartitionFloat>()
            || node_inner.is::<VectorCosineSimilarity>()
            || node_inner.is::<VectorInnerProduct>()
            || node_inner.is::<VectorL2Distance>()
            || node_inner.is::<VectorNorm>()
            || node_inner.is::<VectorNormalize>()
            || node_inner.is::<BitmapCount>()
            || node_inner.is::<CoalesceFunc>()
            || node_inner.is::<UpperFunc>()
            || node_inner.is::<LowerFunc>()
            || node_inner.is::<BTrimFunc>()
            || node_inner.is::<LtrimFunc>()
            || node_inner.is::<RtrimFunc>()
            || node_inner.is::<ReplaceFunc>()
            || node_inner.is::<NormalizeFloatKeys>()
            || node_inner.is::<SparkOrderKey>()
            || node_inner.is::<MixedNumeric>()
            || node_inner.is::<CorrelationCast>()
            || node_inner.is::<FormatStringFunc>()
            || node_inner.is::<GreatestFunc>()
            || node_inner.is::<LeastFunc>()
            || node_inner.is::<FormatNumber>()
            || node_inner.is::<Levenshtein>()
            || node_inner.is::<Randstr>()
            || node_inner.is::<Uuid>()
            || node_inner.is::<Soundex>()
            || node_inner.is::<Quote>()
            || node_inner.is::<StAsBinary>()
            || node_inner.is::<StGeomFromWKB>()
            || node_inner.is::<StGeogFromWKB>()
            || node_inner.is::<MakeValidUtf8>()
            || node_inner.is::<SparkLengthFunc>()
            || node_inner.is::<BitLength>()
            || node_inner.is::<OctetLength>()
            || node_inner.is::<MapEntries>()
            || node_inner.is::<MapFromArrays>()
            || node_inner.is::<MapFromEntries>()
            || node_inner.is::<MultiExpr>()
            || node_inner.is::<NegateDuration>()
            || node_inner.is::<TimestampAddInterval>()
            || node_inner.is::<OverlayFunc>()
            || node_inner.is::<RepeatFunc>()
            || node_inner.is::<ParseUrl>()
            || node_inner.is::<RaiseError>()
            || node_inner.is::<ScalarSubqueryResult>()
            || node_inner.is::<Randn>()
            || node_inner.is::<Random>()
            || node_inner.is::<RandPoisson>()
            || node_inner.is::<RLike>()
            || node_inner.is::<RewriteLikePatternFunc>()
            || node_inner.is::<AESDecrypt>()
            || node_inner.is::<AESEncrypt>()
            || node_inner.is::<ArrayFromValues>()
            || node_inner.is::<Base64>()
            || node_inner.is::<SparkBitCount>()
            || node_inner.is::<SparkBitGet>()
            || node_inner.is::<SparkBitwiseNot>()
            || node_inner.is::<BRound>()
            || node_inner.is::<Concat>()
            || node_inner.is::<Conv>()
            || node_inner.is::<SparkCrc32>()
            || node_inner.is::<DatePart>()
            || node_inner.is::<IntegerDatePart>()
            || node_inner.is::<DateTrunc>()
            || node_inner.is::<DayTimeIntervalToCalendarInterval>()
            || node_inner.is::<Decode>()
            || node_inner.is::<SparkElt>()
            || node_inner.is::<Encode>()
            || node_inner.is::<SparkExpm1>()
            || node_inner.is::<SparkHex>()
            || node_inner.is::<Div>()
            || node_inner.is::<CastToVariant>()
            || node_inner.is::<IsVariantNullUdf>()
            || node_inner.is::<VariantExplodeUdf>()
            || node_inner.is::<ToVariantObjectUdf>()
            || node_inner.is::<SchemaOfVariantUdf>()
            || node_inner.is::<LastDay>()
            || node_inner.is::<Year>()
            || node_inner.is::<SparkLuhnCheck>()
            || node_inner.is::<SparkMakeDtInterval>()
            || node_inner.is::<SparkMakeInterval>()
            || node_inner.is::<MakeTime>()
            || node_inner.is::<TimeDiff>()
            || node_inner.is::<TimeTrunc>()
            || node_inner.is::<MakeYmInterval>()
            || node_inner.is::<Mask>()
            || node_inner.is::<ConcatWs>()
            || node_inner.is::<Murmur3Hash>()
            || node_inner.is::<RegexpExtract>()
            || node_inner.is::<RegexpExtractAll>()
            || node_inner.is::<Reverse>()
            || node_inner.is::<SchemaOfCsv>()
            || node_inner.is::<SchemaOfJson>()
            || node_inner.is::<Shuffle>()
            || node_inner.is::<SparkSha1>()
            || node_inner.is::<Signum>()
            || node_inner.is::<Sqrt>()
            || node_inner.is::<Sentences>()
            || node_inner.is::<Split>()
            || node_inner.is::<ToBinary>()
            || node_inner.is::<WithMetadataFunc>()
            || node_inner.is::<TryAdd>()
            || node_inner.is::<TryAESDecrypt>()
            || node_inner.is::<TryAESEncrypt>()
            || node_inner.is::<TryDiv>()
            || node_inner.is::<TryMod>()
            || node_inner.is::<TryMult>()
            || node_inner.is::<TryParseUrl>()
            || node_inner.is::<TrySubtract>()
            || node_inner.is::<TryToBinary>()
            || node_inner.is::<HllSketchEstimate>()
            || node_inner.is::<HllUnion>()
            || node_inner.is::<InputFileBlockLengthFunc>()
            || node_inner.is::<InputFileBlockStartFunc>()
            || node_inner.is::<InputFileNameFunc>()
            || node_inner.is::<ThetaDifference>()
            || node_inner.is::<ThetaIntersection>()
            || node_inner.is::<ThetaSketchEstimate>()
            || node_inner.is::<ThetaUnion>()
            || node_inner.is::<Unbase64>()
            || node_inner.is::<Uniform>()
            || node_inner.is::<UnHex>()
            || node_inner.is::<Version>()
            || node_inner.is::<SparkWidthBucket>()
            || node_inner.is::<SparkXxhash64>()
            || node_inner.is::<YearMonthIntervalMonths>()
            || node_inner.is::<TryUrlDecode>()
            || node_inner.is::<UrlDecode>()
            || node_inner.is::<UrlEncode>()
            || node_inner.is::<Xpath>()
            || node_inner.is::<JsonAsText>()
            || node_inner.is::<JsonLength>()
            || node_inner.is::<JsonObjectKeys>()
            || node_inner.is::<JsonTuple>()
        {
            UdfKind::Standard(r#gen::StandardUdf {})
        } else if let Some(func) = node_inner.downcast_ref::<map_from::MapFromArrays>() {
            UdfKind::SparkMapFromArrays(r#gen::SparkMapFromArraysUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<map_from::MapFromEntries>() {
            UdfKind::SparkMapFromEntries(r#gen::SparkMapFromEntriesUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node_inner.downcast_ref::<StrToMap>() {
            UdfKind::StrToMap(r#gen::StrToMapUdf {
                last_value_wins: func.last_value_wins(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkUDF>() {
            let kind = self.try_encode_pyspark_udf_kind(func.kind())?;
            let input_types = func
                .input_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdfKind::PySpark(r#gen::PySparkUdf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                input_types,
                output_type,
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<PySparkCoGroupMapUDF>() {
            let left_types = func
                .left_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let right_types = func
                .right_types()
                .iter()
                .map(|x| self.try_encode_data_type(x))
                .collect::<Result<Vec<_>>>()?;
            let output_type = self.try_encode_data_type(func.output_type())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            UdfKind::PySparkCoGroupMap(r#gen::PySparkCoGroupMapUdf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                deterministic: func.deterministic(),
                left_types,
                left_names: func.left_names().to_vec(),
                right_types,
                right_names: func.right_names().to_vec(),
                output_type,
                is_pandas: func.is_pandas(),
                config: Some(config),
            })
        } else if let Some(func) = node.inner().downcast_ref::<DropStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::DropStructField(r#gen::DropStructFieldUdf { field_names })
        } else if let Some(_func) = node.inner().downcast_ref::<Explode>() {
            let name = node.name().to_string();
            UdfKind::Explode(r#gen::ExplodeUdf { name })
        } else if let Some(_func) = node.inner().downcast_ref::<XpathTyped>() {
            let name = node.name().to_string();
            UdfKind::XpathTyped(r#gen::XpathTypedUdf { name })
        } else if let Some(func) = node.inner().downcast_ref::<VariantToJsonUdf>() {
            let session_timezone = func.timezone().to_string();
            UdfKind::VariantToJson(r#gen::SparkToJsonUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<ToJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToJson(r#gen::SparkToJsonUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<ToXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToXml(r#gen::SparkToXmlUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<SchemaOfXml>() {
            UdfKind::SparkSchemaOfXml(r#gen::SparkSchemaOfXmlUdf {
                case_sensitive: func.case_sensitive(),
                timestamp_ntz: func.timestamp_ntz(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<FromXml>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromXml(r#gen::SparkFromXmlUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<UnixTimestamp>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkUnixTimestamp(r#gen::SparkUnixTimestampUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some((qualifier, safe)) = node_inner
            .downcast_ref::<YearMonthInterval>()
            .map(|func| (func.qualifier(), func.safe()))
            .or_else(|| {
                node_inner
                    .downcast_ref::<DayTimeInterval>()
                    .map(|func| (func.qualifier(), func.safe()))
            })
            .or_else(|| {
                node_inner
                    .downcast_ref::<CalendarInterval>()
                    .map(|func| (func.qualifier(), func.safe()))
            })
        {
            UdfKind::SparkInterval(r#gen::SparkIntervalUdf {
                qualifier: qualifier
                    .map(SparkIntervalMetadata::to_json)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
                safe,
            })
        } else if let Some(timezone) = node_inner
            .downcast_ref::<ToUtf8>()
            .map(ToUtf8::timezone)
            .or_else(|| {
                node_inner
                    .downcast_ref::<ToLargeUtf8>()
                    .map(ToLargeUtf8::timezone)
            })
            .or_else(|| {
                node_inner
                    .downcast_ref::<ToUtf8View>()
                    .map(ToUtf8View::timezone)
            })
        {
            UdfKind::SparkToString(r#gen::SparkToStringUdf {
                timezone: timezone.map(|x| x.to_string()),
            })
        } else if let Some(func) = node.inner().downcast_ref::<Sequence>() {
            let session_timezone = func.session_timezone().to_string();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkSequence(r#gen::SparkSequenceUdf {
                session_timezone,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<FloatToDecimal>() {
            UdfKind::SparkFloatToDecimal(r#gen::SparkFloatToDecimalUdf {
                precision: u32::from(func.precision()),
                scale: i32::from(func.scale()),
                null_on_overflow: func.null_on_overflow(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<DateFormat>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkDateFormat(r#gen::SparkDateFormatUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<StructFromFields>() {
            let field_names = func.field_names().to_vec();
            UdfKind::StructFunction(r#gen::StructFunctionUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<ArraysZip>() {
            let field_names = func.field_names().to_vec();
            UdfKind::ArraysZip(r#gen::ArraysZipUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<UpdateStructField>() {
            let field_names = func.field_names().to_vec();
            UdfKind::UpdateStructField(r#gen::UpdateStructFieldUdf { field_names })
        } else if let Some(func) = node.inner().downcast_ref::<TimestampNow>() {
            let session_timezone = func.session_timezone().to_string();
            let time_unit: gen_datafusion_common::TimeUnit = func.time_unit().into();
            let time_unit = time_unit.as_str_name().to_string();
            UdfKind::TimestampNow(r#gen::TimestampNowUdf {
                session_timezone,
                time_unit,
            })
        } else if let Some(func) = node.inner().downcast_ref::<Timestamp>() {
            let timezone = func.timezone().map(|x| x.to_string());
            let is_try = func.is_try();
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkTimestamp(r#gen::SparkTimestampUdf {
                timezone,
                is_try,
                ansi_mode,
            })
        } else if let Some(func) = node.inner().downcast_ref::<Date>() {
            let is_try = func.is_try();
            UdfKind::SparkDate(r#gen::SparkDateUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<Time>() {
            let is_try = func.is_try();
            UdfKind::SparkTime(r#gen::SparkTimeUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<VariantGet>() {
            let safe = func.safe();
            let timezone = Some(func.timezone().to_owned());
            UdfKind::SparkVariantGet(r#gen::SparkVariantGetUdf { safe, timezone })
        } else if let Some(func) = node.inner().downcast_ref::<ParseJson>() {
            let safe = func.safe();
            UdfKind::SparkParseJson(r#gen::SparkParseJsonUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<FromCSV>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromCsv(r#gen::SparkFromCsvUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<ToCsv>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkToCsv(r#gen::SparkToCsvUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<FromJson>() {
            let session_timezone = func.session_timezone().to_string();
            UdfKind::SparkFromJson(r#gen::SparkFromJsonUdf { session_timezone })
        } else if let Some(func) = node.inner().downcast_ref::<NextDay>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNextDay(r#gen::SparkNextDayUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<WindowBuckets>() {
            UdfKind::SparkWindowBuckets(r#gen::SparkWindowBucketsUdf {
                window_duration: func.window_duration(),
                slide_duration: func.slide_duration(),
                start_time: func.start_time(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<ToNumber>() {
            let safe = func.safe();
            UdfKind::SparkToNumber(r#gen::SparkToNumberUdf { safe })
        } else if let Some(func) = node.inner().downcast_ref::<ToChar>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkToChar(r#gen::SparkToCharUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Abs>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkAbs(r#gen::SparkAbsUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Bin>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkBin(r#gen::SparkBinUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Pmod>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkPmod(r#gen::SparkPmodUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Negative>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkNegative(r#gen::SparkNegativeUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Ceil>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkCeil(r#gen::SparkCeilUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<Floor>() {
            let ansi_mode = func.ansi_mode();
            UdfKind::SparkFloor(r#gen::SparkFloorUdf { ansi_mode })
        } else if let Some(func) = node.inner().downcast_ref::<MakeTimestampNtz>() {
            let is_try = func.is_try();
            UdfKind::SparkMakeTimestampNtz(r#gen::SparkMakeTimestampNtzUdf { is_try })
        } else if let Some(func) = node.inner().downcast_ref::<ConvertTz>() {
            let classic = func.classic();
            let null_short_circuit = func.null_short_circuit();
            let mode = match func.mode() {
                ConvertTzMode::Function => r#gen::ConvertTzMode::Function,
                ConvertTzMode::Cast => r#gen::ConvertTzMode::Cast,
                ConvertTzMode::TryCast => r#gen::ConvertTzMode::TryCast,
            } as i32;
            UdfKind::ConvertTz(r#gen::ConvertTzUdf {
                classic,
                null_short_circuit,
                mode,
                output_timezone: func.output_timezone().map(|timezone| timezone.to_string()),
            })
        } else if let Some(func) = node
            .inner()
            .downcast_ref::<sail_common_datafusion::uuid::UuidCast>()
        {
            UdfKind::UuidCast(r#gen::UuidCastUdf {
                target: try_encode_field_ref(func.target())?,
                safe: func.safe(),
            })
        } else if let Some(func) = node.inner().downcast_ref::<StructRename>() {
            let target_type = self.try_encode_data_type(func.target_type())?;
            UdfKind::SparkStructRename(r#gen::SparkStructRenameUdf { target_type })
        } else {
            return Ok(());
        };
        let node = ExtendedScalarUdf {
            udf_kind: Some(udf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udf: {e}"))
    }

    pub(super) fn try_decode_partition_seed(&self, seed: i32) -> Result<PartitionSeed> {
        let seed = r#gen::PartitionSeed::try_from(seed)
            .map_err(|e| plan_datafusion_err!("failed to decode partition seed: {e}"))?;
        let seed = match seed {
            r#gen::PartitionSeed::Offset => PartitionSeed::Offset,
            r#gen::PartitionSeed::JavaRandom => PartitionSeed::JavaRandom,
        };
        Ok(seed)
    }

    pub(super) fn try_encode_partition_seed(&self, seed: PartitionSeed) -> Result<i32> {
        let seed = match seed {
            PartitionSeed::Offset => r#gen::PartitionSeed::Offset,
            PartitionSeed::JavaRandom => r#gen::PartitionSeed::JavaRandom,
        };
        Ok(seed as i32)
    }
}
