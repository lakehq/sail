// SPDX-License-Identifier: Apache-2.0

use num_enum::TryFromPrimitive;
use serde::{Deserialize, Serialize};

use crate::error::{CommonError, CommonResult};

/// Spark column metadata key for Arrow field metadata.
///
/// Spark stores the entire column metadata dictionary as a JSON-encoded object
/// under this single key to avoid collisions with other Arrow field metadata
/// (e.g. extension type keys).
pub const SPARK_METADATA_JSON_KEY: &str = "SPARK::metadata::json";

/// Spark fractional-second precision metadata key for `TIME(p)` fields in Arrow schemas.
///
/// Reference: `org.apache.spark.sql.util.ArrowUtils.timePrecisionKey`
pub const SPARK_TIME_PRECISION_METADATA_KEY: &str = "SPARK::time::precision";

/// Sail metadata key for Spark UDT information stored in Arrow field metadata.
///
/// This is internal to Sail and should not be exposed as Spark column metadata.
pub const SAIL_SPARK_UDT_METADATA_KEY: &str = "SAIL::spark::udt";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SparkUdtMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jvm_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serialized_python_class: Option<String>,
}

/// Field name for list element type.
pub const SAIL_LIST_FIELD_NAME: &str = "item";
/// Field name for map entries struct.
pub const SAIL_MAP_FIELD_NAME: &str = "entries";
/// Field name for map key field.
pub const SAIL_MAP_KEY_FIELD_NAME: &str = "key";
/// Field name for map value field.
pub const SAIL_MAP_VALUE_FIELD_NAME: &str = "value";

/// YEAR_MONTH, DAY_TIME, MONTH_DAY_NANO interval in SQL style.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    TryFromPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = IntervalUnit::invalid))]
#[repr(i32)]
pub enum IntervalUnit {
    /// Indicates the number of elapsed whole months, stored as 4-byte integers.
    YearMonth = 0,
    /// Represents Spark `DayTimeIntervalType` with microsecond precision.
    /// Resolved to [`arrow_schema::DataType::Duration`] instead of Arrow
    /// `IntervalUnit::DayTime` (which only has millisecond precision).
    DayTime = 1,
    /// A triple of the number of elapsed months, days, and nanoseconds.
    /// The values are stored contiguously in 16 byte blocks. Months and
    /// days are encoded as 32-bit integers and nanoseconds is encoded as a
    /// 64-bit integer. All integers are signed. Each field is independent.
    MonthDayNano = 2,
}

impl IntervalUnit {
    fn invalid(value: i32) -> CommonError {
        CommonError::invalid(format!("interval unit field: {value}"))
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    TryFromPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = DayTimeIntervalField::invalid))]
#[repr(i32)]
pub enum DayTimeIntervalField {
    Day = 0,
    Hour = 1,
    Minute = 2,
    Second = 3,
}

impl DayTimeIntervalField {
    fn invalid(value: i32) -> CommonError {
        CommonError::invalid(format!("day time interval field: {value}"))
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    TryFromPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = YearMonthIntervalField::invalid))]
#[repr(i32)]
pub enum YearMonthIntervalField {
    Year = 0,
    Month = 1,
}

impl YearMonthIntervalField {
    fn invalid(value: i32) -> CommonError {
        CommonError::invalid(format!("year month interval field: {value}"))
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    TryFromPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = IntervalFieldType::invalid))]
#[repr(i32)]
pub enum IntervalFieldType {
    Year = 0,
    Month = 1,
    Day = 2,
    Hour = 3,
    Minute = 4,
    Second = 5,
}

pub const SAIL_SPARK_INTERVAL_METADATA_KEY: &str = "SAIL::spark::interval";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(
    tag = "unit",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SparkIntervalMetadata {
    YearMonth {
        start_field: YearMonthIntervalField,
        end_field: YearMonthIntervalField,
    },
    DayTime {
        start_field: DayTimeIntervalField,
        end_field: DayTimeIntervalField,
    },
}

impl SparkIntervalMetadata {
    pub fn try_new(
        interval_unit: IntervalUnit,
        start_field: Option<IntervalFieldType>,
        end_field: Option<IntervalFieldType>,
    ) -> CommonResult<Option<Self>> {
        let (default_start, default_end) = match interval_unit {
            IntervalUnit::YearMonth => (IntervalFieldType::Year, IntervalFieldType::Month),
            IntervalUnit::DayTime => (IntervalFieldType::Day, IntervalFieldType::Second),
            IntervalUnit::MonthDayNano => return Ok(None),
        };
        let has_explicit_start = start_field.is_some();
        let start_field = start_field.unwrap_or(default_start);
        let end_field = end_field.unwrap_or(if has_explicit_start {
            start_field
        } else {
            default_end
        });
        if start_field > end_field {
            return Err(CommonError::invalid(format!(
                "interval start field {start_field:?} must not follow end field {end_field:?}"
            )));
        }
        let metadata = match interval_unit {
            IntervalUnit::YearMonth => Self::YearMonth {
                start_field: start_field.try_into()?,
                end_field: end_field.try_into()?,
            },
            IntervalUnit::DayTime => Self::DayTime {
                start_field: start_field.try_into()?,
                end_field: end_field.try_into()?,
            },
            IntervalUnit::MonthDayNano => unreachable!(),
        };
        Ok(Some(metadata.validate()?))
    }

    pub fn from_json(value: &str) -> CommonResult<Self> {
        serde_json::from_str::<Self>(value)
            .map_err(|error| CommonError::invalid(format!("Spark interval metadata: {error}")))?
            .validate()
    }

    pub fn to_json(self) -> CommonResult<String> {
        let metadata = self.validate()?;
        serde_json::to_string(&metadata)
            .map_err(|error| CommonError::internal(format!("Spark interval metadata: {error}")))
    }

    pub fn interval_unit(self) -> IntervalUnit {
        match self {
            Self::YearMonth { .. } => IntervalUnit::YearMonth,
            Self::DayTime { .. } => IntervalUnit::DayTime,
        }
    }

    pub fn start_field(self) -> IntervalFieldType {
        match self {
            Self::YearMonth { start_field, .. } => start_field.into(),
            Self::DayTime { start_field, .. } => start_field.into(),
        }
    }

    pub fn end_field(self) -> IntervalFieldType {
        match self {
            Self::YearMonth { end_field, .. } => end_field.into(),
            Self::DayTime { end_field, .. } => end_field.into(),
        }
    }

    pub fn wider(self, other: Self) -> Option<Self> {
        match (self, other) {
            (
                Self::YearMonth {
                    start_field: left_start,
                    end_field: left_end,
                },
                Self::YearMonth {
                    start_field: right_start,
                    end_field: right_end,
                },
            ) => Some(Self::YearMonth {
                start_field: left_start.min(right_start),
                end_field: left_end.max(right_end),
            }),
            (
                Self::DayTime {
                    start_field: left_start,
                    end_field: left_end,
                },
                Self::DayTime {
                    start_field: right_start,
                    end_field: right_end,
                },
            ) => Some(Self::DayTime {
                start_field: left_start.min(right_start),
                end_field: left_end.max(right_end),
            }),
            _ => None,
        }
    }

    fn validate(self) -> CommonResult<Self> {
        let valid = match self {
            Self::YearMonth {
                start_field,
                end_field,
            } => start_field <= end_field,
            Self::DayTime {
                start_field,
                end_field,
            } => start_field <= end_field,
        };
        if valid {
            Ok(self)
        } else {
            Err(CommonError::invalid(format!(
                "interval start field {:?} must not follow end field {:?}",
                self.start_field(),
                self.end_field()
            )))
        }
    }
}

impl IntervalFieldType {
    fn invalid(value: i32) -> CommonError {
        CommonError::invalid(format!("interval field type: {value}"))
    }
}

impl From<DayTimeIntervalField> for IntervalFieldType {
    fn from(field_type: DayTimeIntervalField) -> IntervalFieldType {
        match field_type {
            DayTimeIntervalField::Day => IntervalFieldType::Day,
            DayTimeIntervalField::Hour => IntervalFieldType::Hour,
            DayTimeIntervalField::Minute => IntervalFieldType::Minute,
            DayTimeIntervalField::Second => IntervalFieldType::Second,
        }
    }
}

impl TryFrom<IntervalFieldType> for DayTimeIntervalField {
    type Error = CommonError;

    fn try_from(field_type: IntervalFieldType) -> CommonResult<DayTimeIntervalField> {
        match field_type {
            IntervalFieldType::Day => Ok(DayTimeIntervalField::Day),
            IntervalFieldType::Hour => Ok(DayTimeIntervalField::Hour),
            IntervalFieldType::Minute => Ok(DayTimeIntervalField::Minute),
            IntervalFieldType::Second => Ok(DayTimeIntervalField::Second),
            field => Err(CommonError::invalid(format!(
                "day-time interval field: {field:?}"
            ))),
        }
    }
}

impl From<YearMonthIntervalField> for IntervalFieldType {
    fn from(field_type: YearMonthIntervalField) -> IntervalFieldType {
        match field_type {
            YearMonthIntervalField::Year => IntervalFieldType::Year,
            YearMonthIntervalField::Month => IntervalFieldType::Month,
        }
    }
}

impl TryFrom<IntervalFieldType> for YearMonthIntervalField {
    type Error = CommonError;

    fn try_from(field_type: IntervalFieldType) -> CommonResult<YearMonthIntervalField> {
        match field_type {
            IntervalFieldType::Year => Ok(YearMonthIntervalField::Year),
            IntervalFieldType::Month => Ok(YearMonthIntervalField::Month),
            field => Err(CommonError::invalid(format!(
                "year-month interval field: {field:?}"
            ))),
        }
    }
}
