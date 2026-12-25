// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::ScalarUDF;
use sail_common_datafusion::data_type::{is_safe_divisor_scalar, unwrap_dictionary_and_ree};
use sail_common_datafusion::fallibility::{SailScalarUdfFallibility, ScalarUdfFallibilityArgs};

use crate::scalar::array::sequence::Sequence;
use crate::scalar::conversion::cast_string_to_int32::CastStringToInt32;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::conversion::spark_cast::SparkCast;
use crate::scalar::csv::from_csv::FromCSV;
use crate::scalar::datetime::convert_tz::ConvertTz;
use crate::scalar::datetime::date::Date;
use crate::scalar::datetime::make_time::MakeTime;
use crate::scalar::datetime::make_timestamp::{MakeDate, MakeTimestamp};
use crate::scalar::datetime::negate_duration::NegateDuration;
use crate::scalar::datetime::next_day::NextDay;
use crate::scalar::datetime::time::{Time, TimeAddInterval};
use crate::scalar::datetime::timestamp::Timestamp;
use crate::scalar::datetime::timestamp::numeric::{EpochConvert, EpochConvertKind};
use crate::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, MonthsBetween, TimestampAddInterval,
};
use crate::scalar::datetime::unix_timestamp::UnixTimestamp;
use crate::scalar::json::from_json::FromJson;
use crate::scalar::map::canonicalize_map::CanonicalizeMap;
use crate::scalar::map::map_from::{MapFromArrays, MapFromEntries};
use crate::scalar::math::abs::Abs;
use crate::scalar::math::ceil_floor::{Ceil, Floor};
use crate::scalar::math::div::Div;
use crate::scalar::math::negative::Negative;
use crate::scalar::math::pmod::Pmod;
use crate::scalar::misc::aes::{AESDecrypt, AESEncrypt};
use crate::scalar::misc::raise_error::RaiseError;
use crate::scalar::string::encode_decode::{Decode, Encode};
use crate::scalar::string::format_number::FormatNumber;
use crate::scalar::string::to_binary::ToBinary;
use crate::scalar::string::to_char::ToChar;
use crate::scalar::string::to_number::ToNumber;
use crate::scalar::variant::cast_to_variant::CastToVariant;
use crate::scalar::variant::parse_json::ParseJson;
use crate::scalar::variant::variant_get::VariantGet;
use crate::scalar::xml::from_xml::FromXml;

impl SailScalarUdfFallibility for RaiseError {
    fn is_throwable(&self) -> bool {
        true
    }

    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for SparkCast {
    fn can_fail(&self, args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        args.arg_types.first().is_some_and(|dt| self.can_fail(dt))
    }
}

impl SailScalarUdfFallibility for FloatToDecimal {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        !self.null_on_overflow()
    }
}

impl SailScalarUdfFallibility for CastStringToInt32 {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        false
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

impl SailScalarUdfFallibility for NegateDuration {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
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

impl SailScalarUdfFallibility for MakeTime {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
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

impl SailScalarUdfFallibility for ConvertTz {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for Sequence {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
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

impl SailScalarUdfFallibility for ToBinary {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for FormatNumber {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for Encode {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for Decode {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for AESEncrypt {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for AESDecrypt {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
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

impl SailScalarUdfFallibility for CastToVariant {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for FromJson {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for FromCSV {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for FromXml {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for MapFromArrays {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for MapFromEntries {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
}

impl SailScalarUdfFallibility for CanonicalizeMap {
    fn can_fail(&self, _args: &ScalarUdfFallibilityArgs<'_>) -> bool {
        true
    }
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

/// Dispatches [`SailScalarUdfFallibility::can_fail`] for Sail's own scalar UDFs.
pub fn udf_can_fail_override(udf: &ScalarUDF, args: &ScalarUdfFallibilityArgs<'_>) -> Option<bool> {
    let inner = udf.inner();
    dispatch_fallibility!(
        inner,
        args,
        [
            RaiseError,
            SparkCast,
            FloatToDecimal,
            CastStringToInt32,
            Ceil,
            Floor,
            Abs,
            Negative,
            Pmod,
            Div,
            NegateDuration,
            EpochConvert,
            MakeTime,
            MakeDate,
            MakeTimestamp,
            Date,
            Timestamp,
            Time,
            TimeAddInterval,
            TimestampAddInterval,
            DateAddInterval,
            MonthsBetween,
            UnixTimestamp,
            NextDay,
            ConvertTz,
            Sequence,
            ToNumber,
            ToChar,
            ToBinary,
            FormatNumber,
            Encode,
            Decode,
            AESEncrypt,
            AESDecrypt,
            ParseJson,
            VariantGet,
            CastToVariant,
            FromJson,
            FromCSV,
            FromXml,
            MapFromArrays,
            MapFromEntries,
            CanonicalizeMap,
        ]
    );
    None
}
