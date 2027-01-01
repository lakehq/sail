// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Debug, Display, Formatter};
use std::hash::Hash;

use datafusion::arrow::array::Array;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::{Result, ScalarValue, not_impl_err, plan_err};
use half::f16;
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use sail_common_datafusion::formatter::{
    Date32Formatter, Date64Formatter, DurationMicrosecondFormatter, DurationMillisecondFormatter,
    DurationNanosecondFormatter, DurationSecondFormatter, IntervalDayTimeFormatter,
    IntervalMonthDayNanoFormatter, IntervalYearMonthFormatter, Time32MillisecondFormatter,
    Time32SecondFormatter, Time64MicrosecondFormatter, Time64NanosecondFormatter,
    TimestampMicrosecondFormatter, TimestampMillisecondFormatter, TimestampNanosecondFormatter,
    TimestampSecondFormatter,
};
use sail_common_datafusion::session::plan::PlanFormatter;
use sail_common_datafusion::utils::items::ItemTaker;

#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct SparkPlanFormatter;

impl SparkPlanFormatter {
    fn time_unit_to_simple_string(unit: &TimeUnit) -> &'static str {
        match unit {
            TimeUnit::Second => "second",
            TimeUnit::Millisecond => "millisecond",
            TimeUnit::Microsecond => "microsecond",
            TimeUnit::Nanosecond => "nanosecond",
        }
    }
}

impl PlanFormatter for SparkPlanFormatter {
    fn field_to_simple_string(&self, field: &Field) -> Result<String> {
        if sail_common_datafusion::uuid::is_uuid_field(field) {
            Ok("uuid".to_string())
        } else if sail_common_datafusion::variant::is_variant_storage_field(field) {
            Ok("variant".to_string())
        } else {
            self.data_type_to_simple_string(field.data_type())
        }
    }

    fn data_type_to_simple_string(&self, data_type: &DataType) -> Result<String> {
        match data_type {
            DataType::Null => Ok("void".to_string()),
            DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::LargeBinary
            | DataType::BinaryView => Ok("binary".to_string()),
            DataType::Boolean => Ok("boolean".to_string()),
            DataType::Int8 => Ok("tinyint".to_string()),
            DataType::Int16 => Ok("smallint".to_string()),
            DataType::Int32 => Ok("int".to_string()),
            DataType::Int64 => Ok("bigint".to_string()),
            DataType::UInt8 => Ok("unsigned tinyint".to_string()),
            DataType::UInt16 => Ok("unsigned smallint".to_string()),
            DataType::UInt32 => Ok("unsigned int".to_string()),
            DataType::UInt64 => Ok("unsigned bigint".to_string()),
            DataType::Float16 => Ok("half float".to_string()),
            DataType::Float32 => Ok("float".to_string()),
            DataType::Float64 => Ok("double".to_string()),
            DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                Ok(format!("decimal({precision},{scale})"))
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok("string".to_string()),
            DataType::Date32 => Ok("date".to_string()),
            DataType::Date64 => Ok("date64".to_string()),
            DataType::Time32(TimeUnit::Second) => Ok("time(0)".to_string()),
            DataType::Time32(TimeUnit::Millisecond) => Ok("time(3)".to_string()),
            DataType::Time64(TimeUnit::Microsecond) => Ok("time(6)".to_string()),
            DataType::Time64(TimeUnit::Nanosecond) => Ok("time(9)".to_string()),
            DataType::Time32(time_unit) => Ok(format!(
                "time32({})",
                Self::time_unit_to_simple_string(time_unit)
            )),
            DataType::Time64(time_unit) => Ok(format!(
                "time64({})",
                Self::time_unit_to_simple_string(time_unit)
            )),
            DataType::Duration(TimeUnit::Microsecond) => Ok("interval day to second".to_string()),
            DataType::Duration(time_unit) => Ok(format!(
                "duration({})",
                Self::time_unit_to_simple_string(time_unit)
            )),
            DataType::Timestamp(_time_unit, Some(_)) => Ok("timestamp".to_string()),
            DataType::Timestamp(_time_unit, None) => Ok("timestamp_ntz".to_string()),
            DataType::Interval(IntervalUnit::MonthDayNano) => Ok("interval".to_string()),
            DataType::Interval(IntervalUnit::YearMonth) => Ok("interval year to month".to_string()),
            DataType::Interval(IntervalUnit::DayTime) => Ok("interval day to second".to_string()),
            DataType::List(field)
            | DataType::FixedSizeList(field, _)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => {
                Ok(format!("array<{}>", self.field_to_simple_string(field)?))
            }
            DataType::Struct(fields) => {
                let fields = fields
                    .iter()
                    .map(|field| {
                        Ok(format!(
                            "{}:{}",
                            field.name(),
                            self.field_to_simple_string(field)?
                        ))
                    })
                    .collect::<Result<Vec<String>>>()?;
                Ok(format!("struct<{}>", fields.join(",")))
            }
            DataType::Map(field, _keys_sorted) => {
                let DataType::Struct(fields) = field.data_type() else {
                    return plan_err!("expected a struct field for map data type");
                };
                let [key_field, value_field] = fields.as_ref() else {
                    return plan_err!("expected a struct field with two fields for map data type");
                };
                Ok(format!(
                    "map<{},{}>",
                    self.field_to_simple_string(key_field)?,
                    self.field_to_simple_string(value_field)?
                ))
            }
            DataType::Union(_union_fields, _union_mode) => {
                // TODO: Add union_fields and union_mode
                Ok("union".to_string())
            }
            DataType::Dictionary(key_type, value_type) => Ok(format!(
                "dictionary<{},{}>",
                self.data_type_to_simple_string(key_type)?,
                self.data_type_to_simple_string(value_type)?
            )),
            DataType::RunEndEncoded(_, _)
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _) => {
                not_impl_err!("data type: {data_type:?}")
            }
        }
    }

    fn literal_to_string(&self, literal: &ScalarValue, display_timezone: &str) -> Result<String> {
        let literal_list_to_string = |name: &str, values: Option<&dyn Array>| -> Result<String> {
            let Some(values) = values else {
                return Ok("NULL".to_string());
            };
            let values = (0..values.len())
                .map(|i| {
                    self.literal_to_string(
                        &ScalarValue::try_from_array(values, i)?,
                        display_timezone,
                    )
                })
                .collect::<Result<Vec<String>>>()?;
            Ok(format!("{name}({})", values.join(", ")))
        };

        match literal {
            ScalarValue::Null => Ok("NULL".to_string()),
            ScalarValue::Boolean(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Int8(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Int16(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Int32(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Int64(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::UInt8(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::UInt16(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::UInt32(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::UInt64(value) => match value {
                Some(value) => Ok(format!("{value}")),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Float16(value) => match value {
                Some(value) => Ok(spark_f32_to_string(f16::to_f32(*value))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Float32(value) => match value {
                Some(value) => Ok(spark_f32_to_string(*value)),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Float64(value) => match value {
                Some(value) => Ok(spark_f64_to_string(*value)),
                None => Ok("NULL".to_string()),
            },
            // For timestamp values with no time zone, we use UTC as the time zone for formatting.
            ScalarValue::TimestampSecond(seconds, timezone) => match seconds {
                Some(seconds) => {
                    let (prefix, tz) = if timezone.is_some() {
                        ("TIMESTAMP", Some(display_timezone.parse::<Tz>()?))
                    } else {
                        ("TIMESTAMP_NTZ", None)
                    };
                    let timestamp = TimestampSecondFormatter(*seconds, tz.as_ref());
                    Ok(format!("{prefix} '{timestamp}'"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::TimestampMillisecond(milliseconds, timezone) => match milliseconds {
                Some(milliseconds) => {
                    let (prefix, tz) = if timezone.is_some() {
                        ("TIMESTAMP", Some(display_timezone.parse::<Tz>()?))
                    } else {
                        ("TIMESTAMP_NTZ", None)
                    };
                    let timestamp = TimestampMillisecondFormatter(*milliseconds, tz.as_ref());
                    Ok(format!("{prefix} '{timestamp}'"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::TimestampMicrosecond(microseconds, timezone) => match microseconds {
                Some(microseconds) => {
                    let (prefix, tz) = if timezone.is_some() {
                        ("TIMESTAMP", Some(display_timezone.parse::<Tz>()?))
                    } else {
                        ("TIMESTAMP_NTZ", None)
                    };
                    let timestamp = TimestampMicrosecondFormatter(*microseconds, tz.as_ref());
                    Ok(format!("{prefix} '{timestamp}'"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::TimestampNanosecond(nanoseconds, timezone) => match nanoseconds {
                Some(nanoseconds) => {
                    let (prefix, tz) = if timezone.is_some() {
                        ("TIMESTAMP", Some(display_timezone.parse::<Tz>()?))
                    } else {
                        ("TIMESTAMP_NTZ", None)
                    };
                    let timestamp = TimestampNanosecondFormatter(*nanoseconds, tz.as_ref());
                    Ok(format!("{prefix} '{timestamp}'"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Date32(days) => match days {
                Some(days) => Ok(format!("DATE '{}'", Date32Formatter(*days))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Date64(milliseconds) => match milliseconds {
                Some(milliseconds) => Ok(format!("DATE '{}'", Date64Formatter(*milliseconds))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Time32Second(seconds) => match seconds {
                Some(seconds) => Ok(format!("TIME '{}'", Time32SecondFormatter(*seconds))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Time32Millisecond(milliseconds) => match milliseconds {
                Some(milliseconds) => Ok(format!(
                    "TIME '{}'",
                    Time32MillisecondFormatter(*milliseconds)
                )),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Time64Microsecond(microseconds) => match microseconds {
                Some(microseconds) => Ok(format!(
                    "TIME '{}'",
                    Time64MicrosecondFormatter(*microseconds)
                )),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Time64Nanosecond(nanoseconds) => match nanoseconds {
                Some(nanoseconds) => Ok(format!(
                    "TIME '{}'",
                    Time64NanosecondFormatter(*nanoseconds)
                )),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::DurationSecond(seconds) => match seconds {
                Some(seconds) => Ok(format!("{}", DurationSecondFormatter(*seconds))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::DurationMillisecond(milliseconds) => match milliseconds {
                Some(milliseconds) => {
                    Ok(format!("{}", DurationMillisecondFormatter(*milliseconds)))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::DurationMicrosecond(microseconds) => match microseconds {
                Some(microseconds) => {
                    Ok(format!("{}", DurationMicrosecondFormatter(*microseconds)))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::DurationNanosecond(nanoseconds) => match nanoseconds {
                Some(nanoseconds) => Ok(format!("{}", DurationNanosecondFormatter(*nanoseconds))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::IntervalYearMonth(months) => match months {
                Some(months) => Ok(format!("{}", IntervalYearMonthFormatter(*months))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::IntervalDayTime(value) => match value {
                Some(value) => Ok(format!("{}", IntervalDayTimeFormatter(*value))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::IntervalMonthDayNano(value) => match value {
                Some(value) => Ok(format!("{}", IntervalMonthDayNanoFormatter(*value))),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Binary(value)
            | ScalarValue::FixedSizeBinary(_, value)
            | ScalarValue::LargeBinary(value)
            | ScalarValue::BinaryView(value) => match value {
                Some(value) => Ok(BinaryDisplay(value).to_string()),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Utf8(value)
            | ScalarValue::LargeUtf8(value)
            | ScalarValue::Utf8View(value) => match value {
                Some(value) => Ok(value.clone()),
                None => Ok("NULL".to_string()),
            },
            ScalarValue::List(values) => {
                let values = values.iter().collect::<Vec<_>>().one()?;
                literal_list_to_string("array", values.as_deref())
            }
            ScalarValue::FixedSizeList(values) => {
                let values = values.iter().collect::<Vec<_>>().one()?;
                literal_list_to_string("array", values.as_deref())
            }
            ScalarValue::LargeList(values) => {
                let values = values.iter().collect::<Vec<_>>().one()?;
                literal_list_to_string("array", values.as_deref())
            }
            ScalarValue::ListView(values) => {
                let values = values.iter().collect::<Vec<_>>().one()?;
                literal_list_to_string("array", values.as_deref())
            }
            ScalarValue::LargeListView(values) => {
                let values = values.iter().collect::<Vec<_>>().one()?;
                literal_list_to_string("array", values.as_deref())
            }
            ScalarValue::Struct(values) => {
                let fields = values
                    .fields()
                    .iter()
                    .zip(values.columns())
                    .map(|(field, array)| {
                        if array.len() != 1 {
                            return plan_err!("expected struct literal with one value");
                        }
                        let value = ScalarValue::try_from_array(array, 0)?;
                        Ok(format!(
                            "{} AS {}",
                            self.literal_to_string(&value, display_timezone)?,
                            field.name()
                        ))
                    })
                    .collect::<Result<Vec<String>>>()?;
                Ok(format!("struct({})", fields.join(", ")))
            }
            ScalarValue::Union(value, _union_fields, _union_mode) => match value {
                Some((id, value)) => {
                    let value = self.literal_to_string(value, display_timezone)?;
                    Ok(format!("{id}:{value}"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Dictionary(_, value) => {
                let value = self.literal_to_string(value, display_timezone)?;
                Ok(format!("dictionary({value})"))
            }
            ScalarValue::Decimal32(value, _precision, scale) => match value {
                Some(value) => {
                    let value = format!("{value}");
                    Ok(format_decimal(value.as_str(), *scale))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Decimal64(value, _precision, scale) => match value {
                Some(value) => {
                    let value = format!("{value}");
                    Ok(format_decimal(value.as_str(), *scale))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Decimal128(value, _precision, scale) => match value {
                Some(value) => {
                    let value = format!("{value}");
                    Ok(format_decimal(value.as_str(), *scale))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Decimal256(value, _precision, scale) => match value {
                Some(value) => {
                    let value = format!("{value}");
                    Ok(format_decimal(value.as_str(), *scale))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::Map(array) => match array.iter().collect::<Vec<_>>().one()? {
                Some(value) => {
                    let [keys, values] = value.columns() else {
                        return plan_err!("expected map literal with keys and values");
                    };
                    let k = literal_list_to_string("array", Some(keys))?;
                    let v = literal_list_to_string("array", Some(values))?;
                    Ok(format!("map({k}, {v})"))
                }
                None => Ok("NULL".to_string()),
            },
            ScalarValue::RunEndEncoded(_, _, _) => {
                not_impl_err!("RunEndEncoded scalar value is not supported in SQL")
            }
        }
    }

    fn function_to_string(
        &self,
        name: &str,
        arguments: Vec<&str>,
        is_distinct: bool,
    ) -> Result<String> {
        match name.to_lowercase().as_str() {
            "!" | "not" => Ok(format!("(NOT {})", arguments.one()?)),
            "assert_true" => {
                let (col, rest) = arguments.at_least_one()?;
                if let Some(err_msg) = rest.first() {
                    Ok(format!("assert_true({col}, {err_msg})"))
                } else {
                    Ok(format!("assert_true({col}, '{col}' is not true!)"))
                }
            }
            "~" => Ok(format!("{name}{}", arguments.one()?)),
            "+" | "-" => {
                if arguments.len() < 2 {
                    Ok(format!("({name} {})", arguments.one()?))
                } else {
                    let (left, right) = arguments.two()?;
                    Ok(format!("({left} {name} {right})"))
                }
            }
            "positive" => Ok(format!("(+ {})", arguments.one()?)),
            "==" => {
                let (left, right) = arguments.two()?;
                Ok(format!("({left} = {right})"))
            }
            "&" | "^" | "|" | "*" | "/" | "%" | "!=" | "<" | "<=" | "<=>" | "=" | ">" | ">=" => {
                let (left, right) = arguments.two()?;
                Ok(format!("({left} {name} {right})"))
            }
            "and" | "or" => {
                let (left, right) = arguments.two()?;
                Ok(format!("({left} {} {right})", name.to_uppercase()))
            }
            "isnull" => Ok(format!("({} IS NULL)", arguments.one()?)),
            "isnotnull" => Ok(format!("({} IS NOT NULL)", arguments.one()?)),
            "in" => {
                let (value, list) = arguments.at_least_one()?;
                Ok(format!("({value} IN ({}))", list.join(", ")))
            }
            "case" | "when" => {
                let mut result = String::from("CASE");
                let mut i = 0;
                while i < arguments.len() {
                    if i + 1 < arguments.len() {
                        result.push_str(&format!(
                            " WHEN {} THEN {}",
                            arguments[i],
                            arguments[i + 1]
                        ));
                        i += 2;
                    } else {
                        result.push_str(&format!(" ELSE {}", arguments[i]));
                        break;
                    }
                }
                result.push_str(" END");
                Ok(result)
            }
            // Spark names a function that stands for a cast after its argument, at any depth:
            // `abs(bigint(k))` is `abs(k)`. A written `CAST(k AS BIGINT)` is named differently.
            "bigint" | "binary" | "boolean" | "date" | "decimal" | "double" | "float" | "int"
            | "smallint" | "string" | "timestamp" | "tinyint"
                if arguments.len() == 1 =>
            {
                Ok(arguments.one()?.to_string())
            }
            // Spark names these functions after the function they are an alias of.
            "array_agg" | "collect_list" => {
                let distinct = if is_distinct { "DISTINCT " } else { "" };
                Ok(format!("collect_list({distinct}{})", arguments.join(", ")))
            }
            "curdate" => Ok(format!("current_date({})", arguments.join(", "))),
            "random" => Ok(format!("rand({})", arguments.join(", "))),
            "to_varchar" => Ok(format!("to_char({})", arguments.join(", "))),
            "div" if arguments.len() == 2 => {
                let (left, right) = arguments.two()?;
                Ok(format!("({left} div {right})"))
            }
            "like" if arguments.len() == 2 => {
                let (value, pattern) = arguments.two()?;
                Ok(format!("{value} LIKE {pattern}"))
            }
            // Spark leaves out the default escape character.
            "like" if arguments.len() == 3 => {
                let (value, pattern, escape) = arguments.three()?;
                if escape == "\\" {
                    Ok(format!("{value} LIKE {pattern}"))
                } else {
                    Ok(format!("{value} LIKE {pattern} ESCAPE '{escape}'"))
                }
            }
            // Spark always names the time window column `window`.
            "window" => Ok("window".to_string()),
            // Spark does not show the seed of `uuid` and `shuffle`.
            "uuid" => Ok("uuid()".to_string()),
            "shuffle" => {
                let (array, _) = arguments.at_least_one()?;
                Ok(format!("shuffle({array})"))
            }
            "to_unix_timestamp" => {
                let mut argv = arguments.clone();
                if argv.len() == 1 {
                    argv.push("yyyy-MM-dd HH:mm:ss")
                }
                let args = argv.join(", ");
                Ok(format!("{name}({args})"))
            }
            "hll_sketch_agg" | "theta_sketch_agg" | "theta_union_agg" => Ok(
                format_function_with_default_argument(name, arguments, 1, "12"),
            ),
            "hll_union" => Ok(format_function_with_default_argument(
                name, arguments, 2, "false",
            )),
            "hll_union_agg" => Ok(format_function_with_default_argument(
                name, arguments, 1, "false",
            )),
            "theta_union" => Ok(format_function_with_default_argument(
                name, arguments, 2, "12",
            )),
            "date_add" | "dateadd" => {
                let name = match arguments.len() {
                    2 => "date_add",
                    3 => "timestampadd",
                    _ => name,
                };
                let arguments = arguments.join(", ");
                Ok(format!("{name}({arguments})"))
            }
            "sum" => {
                let mut args = arguments.join(", ");
                if is_distinct {
                    args = format!("DISTINCT {args}");
                }
                Ok(format!("{name}({args})"))
            }
            "first" | "last" => {
                let name = name.to_lowercase();
                let (arg, _) = arguments.at_least_one()?;
                Ok(format!("{name}({arg})"))
            }
            "mode" => {
                let name = name.to_lowercase();
                // Spark hides the optional `deterministic` flag in the column name:
                // `mode(col)` when it is false or absent, and the WITHIN GROUP form
                // when it is true.
                // The "lowest"/"highest" sentinels come from the plan resolver rewrite
                // of `mode() WITHIN GROUP (ORDER BY col)`. Spark displays its internal
                // reverse flag rather than the original sort direction, so an ascending
                // query is named DESC and a descending query is named without a
                // direction.
                let (arg, rest) = arguments.at_least_one()?;
                match rest.first() {
                    Some(&"true") | Some(&"lowest") => {
                        Ok(format!("{name}() WITHIN GROUP (ORDER BY {arg} DESC)"))
                    }
                    Some(&"highest") => Ok(format!("{name}() WITHIN GROUP (ORDER BY {arg})")),
                    _ => Ok(format!("{name}({arg})")),
                }
            }
            "from_json" => {
                let (arg, rest) = arguments.at_least_one()?;
                // In Spark, from_json with a MAP schema uses "entries" as the display name.
                if let Some(schema) = rest.first() {
                    let s = schema.trim();
                    let upper = s.to_uppercase();
                    let is_map = upper.starts_with("MAP<")
                        || upper == "MAP"
                        || (s.starts_with('{')
                            && serde_json::from_str::<serde_json::Value>(s)
                                .ok()
                                .and_then(|v| v.get("type")?.as_str().map(|t| t == "map"))
                                .unwrap_or(false));
                    if is_map {
                        return Ok("entries".to_string());
                    }
                }
                Ok(format!("{name}({arg})"))
            }
            "from_avro" => {
                let args = arguments.join(", ");
                let default_options = if arguments.len() == 2 { ", NULL" } else { "" };
                Ok(format!("{name}({args}{default_options})"))
            }
            "from_csv" | "schema_of_csv" | "schema_of_json" | "schema_of_xml" | "to_csv"
            | "to_json" | "any_value" | "first_value" | "last_value" => {
                let (arg, _) = arguments.at_least_one()?;
                Ok(format!("{name}({arg})"))
            }
            "grouping" => {
                let name = name.to_lowercase();
                let arg = arguments.one()?;
                Ok(format!("{name}({arg})"))
            }
            "substr" | "substring" => {
                let args = if arguments.len() == 2 {
                    let args = arguments.join(", ");
                    format!("{args}, 2147483647")
                } else {
                    arguments.join(", ")
                };
                Ok(format!("{name}({args})"))
            }
            "ceil" | "floor" => {
                let name = if arguments.len() == 1 {
                    name.to_uppercase()
                } else {
                    name.to_string()
                };
                let args = arguments
                    .iter()
                    .map(|arg| {
                        if let Some(inner) = arg.strip_circumfix("(- ", ')') {
                            format!("-{inner}")
                        } else {
                            arg.to_string()
                        }
                    })
                    .collect::<Vec<String>>()
                    .join(", ");
                Ok(format!("{name}({args})"))
            }
            "ceiling" | "typeof" => {
                let args = arguments
                    .iter()
                    .map(|arg| {
                        if let Some(inner) = arg.strip_circumfix("(- ", ')') {
                            format!("-{inner}")
                        } else {
                            arg.to_string()
                        }
                    })
                    .collect::<Vec<String>>()
                    .join(", ");
                Ok(format!("{name}({args})"))
            }
            "cast" => {
                let (left, right) = arguments.two()?;
                Ok(format!(
                    "{}({left} AS {})",
                    name.to_uppercase(),
                    right.to_uppercase()
                ))
            }
            "listagg" | "string_agg" => {
                let (value, list) = arguments.at_least_one()?;
                let mut arg = value.to_string();
                if is_distinct {
                    arg = format!("DISTINCT {arg}");
                }
                let sep = *list.first().unwrap_or(&"NULL");
                Ok(format!("{name}({arg}, {sep})"))
            }
            "ltrim" | "rtrim" | "trim" => {
                let (value, list) = arguments.at_least_one()?;
                let what = if name == "ltrim" {
                    "LEADING"
                } else if name == "rtrim" {
                    "TRAILING"
                } else {
                    "BOTH"
                };
                let res_format = list
                    .first()
                    .map(|s| format!("TRIM({what} {value} FROM {s})"))
                    .unwrap_or(format!("{name}({value})"));

                Ok(res_format)
            }
            "round" | "bround" => {
                let (value, list) = arguments.at_least_one()?;
                let sep = *list.first().unwrap_or(&"0");
                Ok(format!("{name}({value}, {sep})"))
            }
            "startswith" | "endswith" => {
                let arguments = arguments.join(", ");
                Ok(format!("{}({arguments})", name.to_lowercase()))
            }
            "position" | "locate" => Ok(append_start_pos_if_arglen_eq(2, 1, name, arguments)),
            "regexp_extract_all" => Ok(append_start_pos_if_arglen_eq(2, 1, name, arguments)),
            "regexp_instr" => Ok(append_start_pos_if_arglen_eq(2, 0, name, arguments)),
            "regexp_replace" => Ok(append_start_pos_if_arglen_eq(3, 1, name, arguments)),
            // When the data type being exploded is `ExplodeDataType::List`, use "col" as the column name.
            "explode" | "explode_outer" => Ok("col".to_string()),
            "stack" => Ok("col0".to_string()),
            "current_database" => Ok("current_schema()".to_string()),
            "spark_partition_id" => {
                let arguments = arguments.join(", ");
                Ok(format!("{}({arguments})", name.to_uppercase()))
            }
            "acos" | "acosh" | "asin" | "asinh" | "atan" | "atan2" | "atanh" | "cbrt" | "exp"
            | "log" | "log10" | "log1p" | "log2" | "regexp" | "regexp_like" | "rlike"
            | "signum" | "sqrt" | "cos" | "cosh" | "cot" | "degrees" | "power" | "radians"
            | "sin" | "sinh" | "tan" | "tanh" | "pi" | "expm1" | "hypot" | "e" | "sec" | "csc"
            | "rank" | "dense_rank" | "percent_rank" => {
                let name = name.to_uppercase();
                let arguments = arguments.join(", ");
                Ok(format!("{name}({arguments})"))
            }
            // FIXME: This is incorrect if the column name is `*`:
            //   ```
            //   SELECT count(`*`) FROM VALUES 1 AS t(`*`)
            //   ```
            "count" => {
                let name = name.to_lowercase();
                let arguments = arguments.join(", ");
                if is_distinct {
                    Ok(format!("{name}(DISTINCT {arguments})"))
                } else if arguments.as_str() == "*" {
                    Ok("count(1)".to_string())
                } else {
                    Ok(format!("{name}({arguments})"))
                }
            }
            _ => {
                let arguments = arguments.join(", ");
                Ok(format!("{name}({arguments})"))
            }
        }
    }
}

struct BinaryDisplay<'a>(pub &'a Vec<u8>);

impl Display for BinaryDisplay<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "X'")?;
        for b in self.0 {
            write!(f, "{b:02X}")?;
        }
        write!(f, "'")
    }
}

fn append_start_pos_if_arglen_eq(
    arglen: usize,
    start_pos: i8,
    name: &str,
    args: Vec<&str>,
) -> String {
    let start_pos_str = if args.len() == arglen {
        format!(", {start_pos}")
    } else {
        "".to_string()
    };
    let args = args.join(", ");
    format!("{name}({args}{start_pos_str})")
}

fn format_function_with_default_argument(
    name: &str,
    mut arguments: Vec<&str>,
    default_argument_count: usize,
    default_argument: &'static str,
) -> String {
    if arguments.len() == default_argument_count {
        arguments.push(default_argument);
    }
    let arguments = arguments.join(", ");
    format!("{name}({arguments})")
}

fn format_decimal(value: &str, scale: i8) -> String {
    let mut result = String::new();
    let start = if value.starts_with('-') {
        result.push('-');
        1
    } else {
        0
    };
    let scale = if scale > 0 { scale as usize } else { 0 };
    if scale == 0 {
        result.push_str(&value[start..]);
    } else if start + scale < value.len() {
        let d = value.len() - scale;
        result.push_str(&format!("{}.{}", &value[start..d], &value[d..]));
    } else {
        result.push_str(&format!("0.{:0>width$}", &value[start..], width = scale));
    }
    result
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        FixedSizeListArray, Float64Array, LargeListArray, ListArray, MapArray, StringArray,
        StructArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{
        DataType, Field, Int32Type, IntervalDayTime, IntervalMonthDayNano, i256,
    };
    use datafusion_common::arrow::array::ArrayRef;
    use sail_common::spec::SAIL_MAP_FIELD_NAME;

    use super::*;
    use crate::error::PlanResult;

    #[test]
    fn uuid_target_type_names_include_nested_fields() -> PlanResult<()> {
        let formatter = SparkPlanFormatter;
        let uuid = Field::new("u", DataType::FixedSizeBinary(16), true)
            .with_extension_type(arrow_schema::extension::Uuid);
        assert_eq!(formatter.field_to_simple_string(&uuid)?, "uuid");
        assert_eq!(
            formatter.data_type_to_simple_string(uuid.data_type())?,
            "binary"
        );
        let nested = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        uuid.clone().with_name("key").with_nullable(false),
                        Field::new(
                            "value",
                            DataType::List(Arc::new(Field::new_list_field(
                                DataType::Struct(vec![uuid].into()),
                                true,
                            ))),
                            true,
                        ),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        assert_eq!(
            formatter.data_type_to_simple_string(&nested)?,
            "map<uuid,array<struct<u:uuid>>>"
        );
        Ok(())
    }

    #[test]
    fn test_literal_to_string() -> PlanResult<()> {
        let formatter = SparkPlanFormatter;
        let to_string = |literal| formatter.literal_to_string(&literal, "UTC");

        assert_eq!(to_string(ScalarValue::Null)?, "NULL");
        assert_eq!(
            to_string(ScalarValue::Binary(Some(vec![16, 0x20, 0xff])))?,
            "X'1020FF'",
        );
        assert_eq!(to_string(ScalarValue::Boolean(Some(true)))?, "true");
        assert_eq!(to_string(ScalarValue::Int8(Some(10)))?, "10");
        assert_eq!(to_string(ScalarValue::Int16(Some(-20)))?, "-20");
        assert_eq!(to_string(ScalarValue::Int32(Some(30)))?, "30");
        assert_eq!(to_string(ScalarValue::Int64(Some(-40)))?, "-40");
        assert_eq!(to_string(ScalarValue::Float32(Some(1.0)))?, "1.0");
        assert_eq!(to_string(ScalarValue::Float64(Some(-0.1)))?, "-0.1");
        assert_eq!(to_string(ScalarValue::Float64(Some(1e18)))?, "1.0E18");
        assert_eq!(to_string(ScalarValue::Float64(Some(1e-7)))?, "1.0E-7");
        assert_eq!(to_string(ScalarValue::Decimal128(Some(123), 3, 0))?, "123",);
        assert_eq!(
            to_string(ScalarValue::Decimal128(Some(-123), 3, 0))?,
            "-123",
        );
        assert_eq!(to_string(ScalarValue::Decimal128(Some(123), 3, 2))?, "1.23",);
        assert_eq!(
            to_string(ScalarValue::Decimal128(Some(123), 3, 5))?,
            "0.00123",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal128(Some(12300), 3, -2))?,
            "12300",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(Some(i256::from(123)), 3, 0))?,
            "123",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(Some(i256::from(-123)), 3, 0))?,
            "-123",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(Some(i256::from(123)), 3, 2))?,
            "1.23",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(Some(i256::from(123)), 3, 5))?,
            "0.00123",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(Some(i256::from(12300)), 3, -2))?,
            "12300",
        );
        assert_eq!(
            to_string(ScalarValue::Decimal256(
                i256::from_string("120000000000000000000000000000000000000000"),
                42,
                5,
            ))?,
            "1200000000000000000000000000000000000.00000",
        );
        assert_eq!(
            to_string(ScalarValue::Utf8(Some("abc".to_string())))?,
            "abc",
        );
        assert_eq!(
            to_string(ScalarValue::LargeUtf8(Some("abc".to_string())))?,
            "abc",
        );
        assert_eq!(
            to_string(ScalarValue::Utf8View(Some("abc".to_string())))?,
            "abc",
        );
        assert_eq!(
            to_string(ScalarValue::Date32(Some(10)))?,
            "DATE '1970-01-11'",
        );
        assert_eq!(
            to_string(ScalarValue::Date32(Some(-5)))?,
            "DATE '1969-12-27'",
        );
        assert_eq!(
            to_string(ScalarValue::TimestampMicrosecond(
                Some(123_000_000),
                Some(Arc::from("UTC")),
            ))?,
            "TIMESTAMP '1970-01-01 00:02:03'",
        );
        assert_eq!(
            to_string(ScalarValue::TimestampMicrosecond(Some(-1), None))?,
            "TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'",
        );
        // Time32 Second
        assert_eq!(
            to_string(ScalarValue::Time32Second(Some(3661)))?,
            "TIME '01:01:01'",
        );
        assert_eq!(
            to_string(ScalarValue::Time32Second(Some(0)))?,
            "TIME '00:00:00'",
        );
        assert_eq!(
            to_string(ScalarValue::Time32Second(Some(86399)))?,
            "TIME '23:59:59'",
        );
        // Time32 Millisecond
        assert_eq!(
            to_string(ScalarValue::Time32Millisecond(Some(3661500)))?,
            "TIME '01:01:01.5'",
        );
        assert_eq!(
            to_string(ScalarValue::Time32Millisecond(Some(86399999)))?,
            "TIME '23:59:59.999'",
        );
        // Time64 Microsecond
        assert_eq!(
            to_string(ScalarValue::Time64Microsecond(Some(3661500000)))?,
            "TIME '01:01:01.5'",
        );
        assert_eq!(
            to_string(ScalarValue::Time64Microsecond(Some(86399999999)))?,
            "TIME '23:59:59.999999'",
        );
        // Time64 Nanosecond
        assert_eq!(
            to_string(ScalarValue::Time64Nanosecond(Some(3661500000000)))?,
            "TIME '01:01:01.5'",
        );
        assert_eq!(
            to_string(ScalarValue::Time64Nanosecond(Some(86399999999999)))?,
            "TIME '23:59:59.999999999'",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano {
                    months: 15,
                    days: -20,
                    nanoseconds: 123_456_789_000,
                }
            )))?,
            "1 years 3 months -20 days 2 minutes 3.456789 seconds",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano {
                    months: -15,
                    days: 10,
                    nanoseconds: -1_001_000,
                }
            )))?,
            "-1 years -3 months 10 days -0.001001 seconds",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalYearMonth(Some(15)))?,
            "INTERVAL '1-3' YEAR TO MONTH",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalYearMonth(Some(-15)))?,
            "INTERVAL '-1-3' YEAR TO MONTH",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                days: 0,
                milliseconds: 123_456_000,
            })))?,
            "INTERVAL '1 10:17:36' DAY TO SECOND",
        );
        assert_eq!(
            to_string(ScalarValue::IntervalDayTime(Some(IntervalDayTime {
                days: 0,
                milliseconds: -123_456_000,
            })))?,
            "INTERVAL '-1 10:17:36' DAY TO SECOND",
        );
        assert_eq!(
            to_string(ScalarValue::DurationMicrosecond(Some(123_456_789)))?,
            "INTERVAL '0 00:02:03.456789' DAY TO SECOND",
        );
        assert_eq!(
            to_string(ScalarValue::DurationMicrosecond(Some(-123_456_789)))?,
            "INTERVAL '-0 00:02:03.456789' DAY TO SECOND",
        );
        assert_eq!(
            to_string(ScalarValue::List(Arc::new(
                ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
                    Some(1),
                    Some(-2)
                ])])
            )))?,
            "array(1, -2)",
        );
        assert_eq!(
            to_string(ScalarValue::LargeList(Arc::new(
                LargeListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
                    Some(1),
                    Some(-2),
                ])])
            )))?,
            "array(1, -2)",
        );
        assert_eq!(
            to_string(ScalarValue::FixedSizeList(Arc::new(
                FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
                    vec![Some(vec![Some(1), Some(-2),])],
                    2
                )
            )))?,
            "array(1, -2)",
        );
        assert_eq!(
            to_string(ScalarValue::Map(Arc::new(MapArray::new(
                Arc::new(Field::new(
                    SAIL_MAP_FIELD_NAME,
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("keys", DataType::Utf8, false)),
                            Arc::new(Field::new("values", DataType::Float64, true)),
                        ]
                        .into()
                    ),
                    false
                )),
                OffsetBuffer::new(vec![0, 2].into()),
                StructArray::try_from(vec![
                    (
                        "keys",
                        Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef
                    ),
                    (
                        "values",
                        Arc::new(Float64Array::from(vec![Some(1.0), None])) as ArrayRef
                    )
                ])?,
                None,
                false
            ))))?,
            "map(array(a, b), array(1.0, NULL))",
        );
        assert_eq!(
            to_string(ScalarValue::Struct(Arc::new(StructArray::try_from(vec![
                (
                    "foo",
                    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                        Some(vec![Some(1), None])
                    ])) as ArrayRef
                ),
                (
                    "bar",
                    Arc::new(StructArray::try_from(vec![(
                        "baz",
                        Arc::new(StringArray::from(vec![Some("hello")])) as ArrayRef
                    )])?) as ArrayRef
                )
            ])?)))?,
            "struct(array(1, NULL) AS foo, struct(hello AS baz) AS bar)",
        );
        Ok(())
    }

    #[test]
    fn test_time_data_type_to_string() -> PlanResult<()> {
        let formatter = SparkPlanFormatter;

        assert_eq!(
            formatter.data_type_to_simple_string(&DataType::Time32(TimeUnit::Second))?,
            "time(0)"
        );
        assert_eq!(
            formatter.data_type_to_simple_string(&DataType::Time32(TimeUnit::Millisecond))?,
            "time(3)"
        );
        assert_eq!(
            formatter.data_type_to_simple_string(&DataType::Time64(TimeUnit::Microsecond))?,
            "time(6)"
        );
        assert_eq!(
            formatter.data_type_to_simple_string(&DataType::Time64(TimeUnit::Nanosecond))?,
            "time(9)"
        );

        Ok(())
    }

    #[test]
    fn test_csv_function_to_string_omits_options() -> PlanResult<()> {
        let formatter = SparkPlanFormatter;

        assert_eq!(
            formatter.function_to_string(
                "to_csv",
                vec!["named_struct(a, 1, b, 2)", "map(sep, |)"],
                false,
            )?,
            "to_csv(named_struct(a, 1, b, 2))"
        );

        Ok(())
    }
}
