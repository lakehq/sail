// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use chumsky::prelude::*;
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use sail_common_datafusion::catalog::resolve_storage_column_index;

use crate::error::{CatalogError, CatalogResult};

pub const CHAR_VARCHAR_TYPE_STRING: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// Preserve the declared width of Hive partition keys using Spark's field metadata.
pub fn partition_column_metadata(raw: &str) -> BTreeMap<String, String> {
    if let Some((name, _)) = raw.split_once('(')
        && (name.trim().eq_ignore_ascii_case("char") || name.trim().eq_ignore_ascii_case("varchar"))
    {
        return BTreeMap::from([(CHAR_VARCHAR_TYPE_STRING.to_string(), raw.to_string())]);
    }
    BTreeMap::new()
}

/// Catalog-specific defaults for the shared Hive type syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HiveTypeDialect {
    Hive,
    Glue,
}

struct HiveType<'a> {
    span: SimpleSpan,
    kind: HiveTypeKind<'a>,
}

enum HiveTypeKind<'a> {
    Primitive(DataType),
    Array(Box<HiveType<'a>>),
    Map(Box<(HiveType<'a>, HiveType<'a>)>),
    Struct(Vec<(&'a str, HiveType<'a>)>),
}

impl HiveType<'_> {
    fn into_arrow(self, dialect: HiveTypeDialect) -> DataType {
        match self.kind {
            HiveTypeKind::Primitive(data_type) => data_type,
            HiveTypeKind::Array(element) => DataType::List(Arc::new(Field::new_list_field(
                element.into_arrow(dialect),
                true,
            ))),
            HiveTypeKind::Map(entries) => {
                let (key, value) = *entries;
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            Field::new(dialect.map_key_name(), key.into_arrow(dialect), false),
                            Field::new(dialect.map_value_name(), value.into_arrow(dialect), true),
                        ])),
                        false,
                    )),
                    false,
                )
            }
            HiveTypeKind::Struct(fields) => DataType::Struct(
                fields
                    .into_iter()
                    .map(|(name, data_type)| Field::new(name, data_type.into_arrow(dialect), true))
                    .collect(),
            ),
        }
    }

    fn child(&self, name: &str, case_sensitive: bool) -> Option<&Self> {
        match &self.kind {
            HiveTypeKind::Struct(fields) => resolve_storage_column_index(
                fields.iter().map(|(name, _)| *name),
                name,
                case_sensitive,
            )
            .map(|i| &fields[i].1),
            HiveTypeKind::Array(element) if name == "element" => Some(element),
            HiveTypeKind::Map(entries) if name == "key" => Some(&entries.0),
            HiveTypeKind::Map(entries) if name == "value" => Some(&entries.1),
            _ => None,
        }
    }
}

impl HiveTypeDialect {
    fn timestamp_timezone(self) -> Option<Arc<str>> {
        match self {
            Self::Hive => Some(Arc::from("UTC")),
            Self::Glue => None,
        }
    }

    fn map_key_name(self) -> &'static str {
        match self {
            Self::Hive => "keys",
            Self::Glue => "key",
        }
    }

    fn map_value_name(self) -> &'static str {
        match self {
            Self::Hive => "values",
            Self::Glue => "value",
        }
    }

    pub fn format_arrow_type(self, data_type: &DataType) -> CatalogResult<String> {
        match data_type {
            DataType::Null => Ok("void".to_string()),
            DataType::Boolean => Ok("boolean".to_string()),
            DataType::Int8 => Ok("tinyint".to_string()),
            DataType::Int16 => Ok("smallint".to_string()),
            DataType::Int32 => Ok("int".to_string()),
            DataType::Int64 => Ok("bigint".to_string()),
            // Note: Hive has no unsigned integer types. Unsigned Arrow types map to
            // the equivalent signed Hive type. Values exceeding the signed range will
            // be misinterpreted (lossy but intentional mapping).
            DataType::UInt8 => Ok("tinyint".to_string()),
            DataType::UInt16 => Ok("smallint".to_string()),
            DataType::UInt32 => Ok("int".to_string()),
            DataType::UInt64 => Ok("bigint".to_string()),
            DataType::Float16 | DataType::Float32 => Ok("float".to_string()),
            DataType::Float64 => Ok("double".to_string()),
            DataType::Decimal32(precision, scale)
            | DataType::Decimal64(precision, scale)
            | DataType::Decimal128(precision, scale)
            | DataType::Decimal256(precision, scale) => {
                if self == Self::Glue
                    && matches!(
                        data_type,
                        DataType::Decimal32(_, _) | DataType::Decimal64(_, _)
                    )
                {
                    return Err(CatalogError::NotSupported(format!(
                        "Data type {data_type:?} is not supported by Glue"
                    )));
                }
                let precision = *precision;
                let scale = *scale;
                if self == Self::Hive && precision > 38 {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Hive Metastore supports decimal precision up to 38, got {precision}"
                    )));
                }
                if self == Self::Hive && (scale < 0 || scale as u8 > precision) {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Invalid decimal scale {scale} for precision {precision}"
                    )));
                }
                Ok(format!("decimal({precision},{scale})"))
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok("string".to_string()),
            DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::LargeBinary
            | DataType::BinaryView => Ok("binary".to_string()),
            // HMS DATE is days since epoch. Arrow Date32 is days, Date64 is milliseconds.
            // Both map to the same HMS type since HMS has no sub-day date precision.
            DataType::Date32 | DataType::Date64 => Ok("date".to_string()),
            DataType::Timestamp(_, _) => Ok("timestamp".to_string()),
            DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Duration(_)
            | DataType::Interval(_) => Ok("string".to_string()),
            DataType::List(field)
            | DataType::FixedSizeList(field, _)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => Ok(format!(
                "array<{}>",
                self.format_arrow_type(field.data_type())?
            )),
            DataType::Struct(fields) => {
                let fields: CatalogResult<Vec<String>> = fields
                    .iter()
                    .map(|field| {
                        Ok(format!(
                            "{}:{}",
                            field.name(),
                            self.format_arrow_type(field.data_type())?
                        ))
                    })
                    .collect();
                Ok(format!("struct<{}>", fields?.join(",")))
            }
            DataType::Map(field, _) => {
                if let DataType::Struct(fields) = field.data_type()
                    && fields.len() == 2
                {
                    return Ok(format!(
                        "map<{},{}>",
                        self.format_arrow_type(fields[0].data_type())?,
                        self.format_arrow_type(fields[1].data_type())?
                    ));
                }
                Err(CatalogError::InvalidArgument(
                    "Map type must have key and value fields".to_string(),
                ))
            }
            DataType::Dictionary(_, value_type) => self.format_arrow_type(value_type),
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => {
                Err(CatalogError::NotSupported(format!(
                    "Data type {data_type:?} is not supported by Hive Metastore catalog"
                )))
            }
        }
    }

    pub fn parse_arrow_type(self, raw: &str) -> CatalogResult<DataType> {
        Ok(self.parse_type(raw)?.into_arrow(self))
    }

    /// Preserve other fields verbatim, including CHAR lengths and timestamp
    /// variants that cannot be recovered from their Arrow representations.
    pub fn replace_nested_type(
        self,
        raw: &str,
        path: &[String],
        replacement: &str,
        case_sensitive: bool,
    ) -> CatalogResult<String> {
        let root = self.parse_type(raw)?;
        let mut current = &root;
        for segment in path {
            current = current.child(segment, case_sensitive).ok_or_else(|| {
                CatalogError::InvalidArgument(format!(
                    "Column path segment '{segment}' does not exist"
                ))
            })?;
        }
        let mut updated = raw.to_string();
        updated.replace_range(current.span.into_range(), replacement);
        Ok(updated)
    }

    fn parse_type(self, raw: &str) -> CatalogResult<HiveType<'_>> {
        self.create_data_type_parser()
            .then_ignore(end())
            .parse(raw)
            .into_result()
            .map_err(|errors| {
                CatalogError::InvalidArgument(format!(
                    "Invalid Hive type: {}",
                    errors
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            })
    }

    fn create_data_type_parser<'a>(
        self,
    ) -> impl Parser<'a, &'a str, HiveType<'a>, extra::Err<Rich<'a, char>>> {
        recursive(move |data_type| {
            let symbol = |c| just(c).padded();
            let keyword = |name: &'static str| {
                text::ascii::ident()
                    .filter(move |s: &&str| s.eq_ignore_ascii_case(name))
                    .ignored()
                    .padded()
            };

            let unsigned = text::digits(10).to_slice();
            let precision = unsigned
                .try_map(|s: &str, span| {
                    s.parse::<u8>()
                        .map_err(|_| Rich::custom(span, "invalid decimal precision"))
                })
                .padded();
            let scale = one_of("+-")
                .or_not()
                .then(unsigned)
                .to_slice()
                .try_map(|s: &str, span| {
                    s.parse::<i8>()
                        .map_err(|_| Rich::custom(span, "invalid decimal scale"))
                })
                .padded();
            let decimal = keyword("decimal")
                .ignore_then(
                    precision
                        .then(symbol(',').ignore_then(scale).or_not())
                        .delimited_by(symbol('('), symbol(')'))
                        .or_not(),
                )
                .map(move |parameters| {
                    let (precision, scale) = match parameters {
                        Some((precision, scale)) => (precision, scale.unwrap_or(0)),
                        None => match self {
                            Self::Hive => (10, 0),
                            Self::Glue => (38, 18),
                        },
                    };
                    DataType::Decimal128(precision, scale)
                });

            let character = keyword("char")
                .or(keyword("varchar"))
                .then(
                    unsigned
                        .padded()
                        .delimited_by(symbol('('), symbol(')'))
                        .or_not(),
                )
                .to(DataType::Utf8);
            let timestamp_with_local_tz = keyword("timestamp")
                .then(keyword("with"))
                .then(keyword("local"))
                .then(keyword("time"))
                .then(keyword("zone"))
                .to(DataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some(Arc::from("UTC")),
                ));
            let primitive = text::ascii::ident().try_map(move |s: &str, span| {
                match s.to_ascii_lowercase().as_str() {
                    "void" | "null" | "unknown" => Ok(DataType::Null),
                    "boolean" | "bool" => Ok(DataType::Boolean),
                    "tinyint" | "byte" => Ok(DataType::Int8),
                    "smallint" | "short" => Ok(DataType::Int16),
                    "int" | "integer" => Ok(DataType::Int32),
                    "bigint" | "long" => Ok(DataType::Int64),
                    "float" | "real" => Ok(DataType::Float32),
                    "double" => Ok(DataType::Float64),
                    "string" => Ok(DataType::Utf8),
                    "binary" => Ok(DataType::Binary),
                    "date" => Ok(DataType::Date32),
                    "timestamp" => Ok(DataType::Timestamp(
                        TimeUnit::Microsecond,
                        self.timestamp_timezone(),
                    )),
                    "timestamp_ntz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
                    "timestamp_nano" => Ok(DataType::Timestamp(
                        TimeUnit::Nanosecond,
                        self.timestamp_timezone(),
                    )),
                    _ => Err(Rich::custom(span, format!("unknown Hive type: {s}"))),
                }
            });

            let array = keyword("array")
                .ignore_then(data_type.clone().delimited_by(symbol('<'), symbol('>')))
                .map(|element| HiveTypeKind::Array(Box::new(element)));
            let map = keyword("map")
                .ignore_then(
                    data_type
                        .clone()
                        .then_ignore(symbol(','))
                        .then(data_type.clone())
                        .delimited_by(symbol('<'), symbol('>')),
                )
                .map(|entries| HiveTypeKind::Map(Box::new(entries)));

            let name = any()
                .filter(|c: &char| !":,<>".contains(*c))
                .repeated()
                .at_least(1)
                .to_slice()
                .map(str::trim)
                .filter(|s: &&str| !s.is_empty());
            let field = name.then_ignore(symbol(':')).then(data_type);
            let structure = keyword("struct")
                .ignore_then(
                    field
                        .separated_by(symbol(','))
                        .collect::<Vec<_>>()
                        .delimited_by(symbol('<'), symbol('>')),
                )
                .map(HiveTypeKind::Struct);
            let primitive = choice((decimal, character, timestamp_with_local_tz, primitive))
                .map(HiveTypeKind::Primitive);
            choice((array, map, structure, primitive))
                .map_with(|kind, extra| HiveType {
                    span: extra.span(),
                    kind,
                })
                .padded()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_type_syntax() {
        for dialect in [HiveTypeDialect::Hive, HiveTypeDialect::Glue] {
            for input in [
                "struct<a:int>>",
                "struct<a:int,<<b:int>>",
                "map<string,int",
                "map<int,int,int>",
                "struct<a:int,>",
                "array<int> garbage",
                "char(abc)",
                "varchar(10",
                "decimal(10,2,3)",
                "decimal(256,2)",
                "struct<:int>",
            ] {
                assert!(
                    dialect.parse_arrow_type(input).is_err(),
                    "{dialect:?}: {input}"
                );
            }
        }
    }

    #[test]
    fn parses_nested_types_with_whitespace() -> CatalogResult<()> {
        for dialect in [HiveTypeDialect::Hive, HiveTypeDialect::Glue] {
            let data_type = dialect.parse_arrow_type(
                " STRUCT <Amount: DECIMAL (10, -2), Tags: ARRAY < VARCHAR (20) >> ",
            )?;
            let expected = DataType::Struct(Fields::from(vec![
                Field::new("Amount", DataType::Decimal128(10, -2), true),
                Field::new(
                    "Tags",
                    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
                    true,
                ),
            ]));
            assert_eq!(data_type, expected);
        }
        Ok(())
    }

    #[test]
    fn round_trips_struct_field_names_with_parentheses() -> CatalogResult<()> {
        let schema = "struct<a(b):int,c(d):decimal(10,2)>";
        let expected = DataType::Struct(Fields::from(vec![
            Field::new("a(b)", DataType::Int32, true),
            Field::new("c(d)", DataType::Decimal128(10, 2), true),
        ]));

        for dialect in [HiveTypeDialect::Hive, HiveTypeDialect::Glue] {
            assert_eq!(dialect.format_arrow_type(&expected)?, schema);
            assert_eq!(dialect.parse_arrow_type(schema)?, expected);
        }

        Ok(())
    }

    #[test]
    fn parses_iceberg_hive_and_glue_extended_primitives() -> CatalogResult<()> {
        for dialect in [HiveTypeDialect::Hive, HiveTypeDialect::Glue] {
            assert_eq!(
                dialect.parse_arrow_type("struct<ts:timestamp with local time zone,u:unknown>")?,
                DataType::Struct(Fields::from(vec![
                    Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                        true
                    ),
                    Field::new("u", DataType::Null, true),
                ]))
            );
            assert_eq!(
                dialect.parse_arrow_type("timestamp_nano")?,
                DataType::Timestamp(TimeUnit::Nanosecond, dialect.timestamp_timezone())
            );
        }
        Ok(())
    }
}
