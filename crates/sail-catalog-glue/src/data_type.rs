// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::DataType;
use sail_catalog::error::CatalogResult;

/// Converts an Arrow DataType to a Glue/Hive type string.
/// See: https://docs.aws.amazon.com/glue/latest/dg/glue-types.html
pub fn arrow_to_glue_type(data_type: &DataType) -> CatalogResult<String> {
    sail_catalog::data_type::hive::HiveTypeDialect::Glue.format_arrow_type(data_type)
}

/// Converts a Glue/Hive type string to an Arrow DataType.
pub fn glue_type_to_arrow(raw: &str) -> CatalogResult<DataType> {
    sail_catalog::data_type::hive::HiveTypeDialect::Glue.parse_arrow_type(raw)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{Field, Fields, TimeUnit};
    use sail_catalog::error::CatalogError;

    use super::*;

    /// Tests round-trip conversion for all simple Arrow types.
    ///
    /// - Boolean, Int8, Int16, Int32, Int64, Float32, Float64
    /// - Utf8, Binary, Date32, Timestamp, Decimal128, Null
    /// - Verifies arrow → glue → arrow produces identical types
    #[test]
    fn test_roundtrip_simple_types() {
        let types = vec![
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Utf8,
            DataType::Binary,
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Decimal128(18, 5),
            DataType::Null,
        ];

        for original in types {
            let glue_str = arrow_to_glue_type(&original).unwrap();
            let roundtrip = glue_type_to_arrow(&glue_str).unwrap();
            assert_eq!(
                original, roundtrip,
                "Round-trip failed for {original:?} -> {glue_str} -> {roundtrip:?}"
            );
        }
    }

    /// Tests round-trip conversion for complex Arrow types.
    ///
    /// - List type with Int64 elements
    /// - Struct type with id and name fields
    /// - Map type with string keys and int values
    /// - Deeply nested: List<Struct<id, List<tags>>>
    #[test]
    fn test_roundtrip_complex_types() {
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let glue_str = arrow_to_glue_type(&list_type).unwrap();
        let roundtrip = glue_type_to_arrow(&glue_str).unwrap();
        if let (DataType::List(orig), DataType::List(rt)) = (&list_type, &roundtrip) {
            assert_eq!(orig.data_type(), rt.data_type());
        }

        let struct_type = DataType::Struct(Fields::from(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let glue_str = arrow_to_glue_type(&struct_type).unwrap();
        let roundtrip = glue_type_to_arrow(&glue_str).unwrap();
        assert_eq!(struct_type, roundtrip);

        let map_field = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ])),
            false,
        );
        let map_type = DataType::Map(Arc::new(map_field), false);
        let glue_str = arrow_to_glue_type(&map_type).unwrap();
        let roundtrip = glue_type_to_arrow(&glue_str).unwrap();
        if let (DataType::Map(orig, _), DataType::Map(rt, _)) = (&map_type, &roundtrip)
            && let (DataType::Struct(of), DataType::Struct(rf)) = (orig.data_type(), rt.data_type())
        {
            assert_eq!(of[0].data_type(), rf[0].data_type());
            assert_eq!(of[1].data_type(), rf[1].data_type());
        }

        let nested = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Field::new("id", DataType::Int64, true),
                Field::new(
                    "tags",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
            ])),
            true,
        )));
        let glue_str = arrow_to_glue_type(&nested).unwrap();
        assert_eq!(glue_str, "array<struct<id:bigint,tags:array<string>>>");
        let roundtrip = glue_type_to_arrow(&glue_str).unwrap();
        if let (DataType::List(orig), DataType::List(rt)) = (&nested, &roundtrip) {
            assert_eq!(orig.data_type(), rt.data_type());
        }
    }

    /// Tests parsing complex Glue type strings to Arrow types.
    ///
    /// - `array<int>` and nested `array<array<string>>`
    /// - `map<string,int>`
    /// - `struct<name:string,age:int>` with field name verification
    /// - Deeply nested: `array<struct<field:map<string,array<int>>>>`
    #[test]
    fn test_glue_to_arrow_complex_types() {
        let result = glue_type_to_arrow("array<int>").unwrap();
        assert!(matches!(result, DataType::List(_)));

        let result = glue_type_to_arrow("array<array<string>>").unwrap();
        if let DataType::List(outer) = result {
            assert!(matches!(outer.data_type(), DataType::List(_)));
        }

        let result = glue_type_to_arrow("map<string,int>").unwrap();
        assert!(matches!(result, DataType::Map(_, _)));

        let result = glue_type_to_arrow("struct<name:string,age:int>").unwrap();
        if let DataType::Struct(fields) = result {
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].name(), "name");
            assert_eq!(fields[1].name(), "age");
        }

        let result = glue_type_to_arrow("array<struct<field:map<string,array<int>>>>").unwrap();
        assert!(matches!(result, DataType::List(_)));
    }

    #[test]
    fn test_nested_decimal_and_field_case() -> CatalogResult<()> {
        let result = glue_type_to_arrow(
            "STRUCT<Amount:DECIMAL(10,2),Items:ARRAY<MAP<DECIMAL(8,2),STRING>>>",
        )?;
        let DataType::Struct(fields) = result else {
            return Err(CatalogError::InvalidArgument("expected struct".to_string()));
        };
        assert_eq!(fields[0].name(), "Amount");
        assert_eq!(fields[0].data_type(), &DataType::Decimal128(10, 2));
        assert_eq!(fields[1].name(), "Items");
        assert_eq!(glue_type_to_arrow("decimal")?, DataType::Decimal128(38, 18));
        assert_eq!(
            glue_type_to_arrow("timestamp")?,
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        Ok(())
    }

    /// Tests edge cases in Glue type string parsing.
    ///
    /// - Case insensitivity: INT, Int
    /// - Whitespace handling: "  int  "
    /// - Type aliases: integer/int, bool/boolean, long/bigint, short/smallint, byte/tinyint, real/float, varchar/char/string, void/null
    /// - Parameterized char/varchar: char(10), varchar(255)
    /// - Decimal with single param: decimal(10) defaults scale to 0
    #[test]
    fn test_glue_to_arrow_edge_cases() {
        assert_eq!(glue_type_to_arrow("INT").unwrap(), DataType::Int32);
        assert_eq!(glue_type_to_arrow("  int  ").unwrap(), DataType::Int32);
        assert_eq!(glue_type_to_arrow("integer").unwrap(), DataType::Int32);
        assert_eq!(glue_type_to_arrow("bool").unwrap(), DataType::Boolean);
        assert_eq!(glue_type_to_arrow("long").unwrap(), DataType::Int64);
        assert_eq!(glue_type_to_arrow("short").unwrap(), DataType::Int16);
        assert_eq!(glue_type_to_arrow("byte").unwrap(), DataType::Int8);
        assert_eq!(glue_type_to_arrow("real").unwrap(), DataType::Float32);
        assert_eq!(glue_type_to_arrow("varchar").unwrap(), DataType::Utf8);
        assert_eq!(glue_type_to_arrow("char(10)").unwrap(), DataType::Utf8);
        assert_eq!(glue_type_to_arrow("varchar(255)").unwrap(), DataType::Utf8);
        assert_eq!(glue_type_to_arrow("void").unwrap(), DataType::Null);
        assert_eq!(
            glue_type_to_arrow("decimal(10)").unwrap(),
            DataType::Decimal128(10, 0)
        );
    }

    /// Tests error handling for malformed Glue type strings.
    ///
    /// - Unknown type: "foobar"
    /// - Malformed array: "array<int", "array<>"
    /// - Malformed struct: "struct<name>", "struct<name:string"
    /// - Malformed decimal: "decimal()", "decimal(abc,def)", "decimal(10,2"
    /// - Malformed map: "map<int>", "map<string,int"
    #[test]
    fn test_glue_to_arrow_errors() {
        assert!(glue_type_to_arrow("foobar").is_err());
        assert!(glue_type_to_arrow("array<int").is_err());
        assert!(glue_type_to_arrow("array<>").is_err());
        assert!(glue_type_to_arrow("struct<name>").is_err());
        assert!(glue_type_to_arrow("struct<name:string").is_err());
        assert!(glue_type_to_arrow("decimal()").is_err());
        assert!(glue_type_to_arrow("decimal(abc,def)").is_err());
        assert!(glue_type_to_arrow("decimal(10,2").is_err());
        assert!(glue_type_to_arrow("map<int>").is_err());
        assert!(glue_type_to_arrow("map<string,int").is_err());
    }

    /// Tests error handling for unsupported Arrow types.
    ///
    /// - Union type is not supported by Glue and returns an error
    #[test]
    fn test_arrow_to_glue_errors() {
        let union_type = DataType::Union(
            arrow::datatypes::UnionFields::empty(),
            arrow::datatypes::UnionMode::Sparse,
        );
        assert!(arrow_to_glue_type(&union_type).is_err());
    }
}
