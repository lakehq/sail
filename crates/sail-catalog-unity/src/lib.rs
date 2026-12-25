// SPDX-License-Identifier: Apache-2.0

mod config;
mod credential;
mod data_type;
mod delta_wire;
mod legacy_commit;
mod provider;
mod token;

#[expect(unused_imports)]
#[expect(clippy::doc_lazy_continuation, clippy::enum_variant_names)]
pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/unity_catalog_gen.rs"));

    // The column type name is defined manually to allow for custom aliases
    // and OneLake's lowercase / parameterized type names (e.g. `integer`, `decimal(10,2)`).
    /// Name of type (INT, STRUCT, MAP, etc.).
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum ColumnTypeName {
        Boolean,
        Byte,
        Short,
        Int,
        Long,
        Float,
        Double,
        Date,
        Timestamp,
        TimestampNtz,
        String,
        Binary,
        Decimal,
        DecimalWithParams(u8, i8),
        Interval,
        Array,
        Struct,
        Map,
        Variant,
        Char,
        Null,
        UserDefinedType,
        TableType,
        /// A type name that is not known to the client (e.g. `GEOGRAPHY`), as it is on the wire.
        Unknown(String),
    }

    impl serde::Serialize for ColumnTypeName {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            serializer.serialize_str(&self.to_string())
        }
    }

    impl<'de> serde::Deserialize<'de> for ColumnTypeName {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let raw = String::deserialize(deserializer)?;
            let normalized = raw.trim().to_ascii_lowercase();
            match normalized.as_str() {
                "boolean" | "bool" => Ok(Self::Boolean),
                "byte" | "tinyint" => Ok(Self::Byte),
                "short" | "smallint" => Ok(Self::Short),
                "int" | "integer" => Ok(Self::Int),
                "long" | "bigint" => Ok(Self::Long),
                "float" => Ok(Self::Float),
                "double" => Ok(Self::Double),
                "date" => Ok(Self::Date),
                "timestamp" => Ok(Self::Timestamp),
                "timestamp_ntz" => Ok(Self::TimestampNtz),
                "string" | "varchar" => Ok(Self::String),
                "binary" => Ok(Self::Binary),
                "decimal" => Ok(Self::Decimal),
                "interval" => Ok(Self::Interval),
                "array" => Ok(Self::Array),
                "struct" => Ok(Self::Struct),
                "map" => Ok(Self::Map),
                "variant" => Ok(Self::Variant),
                "char" | "character" => Ok(Self::Char),
                "null" | "void" => Ok(Self::Null),
                "user_defined_type" => Ok(Self::UserDefinedType),
                "table_type" => Ok(Self::TableType),
                _ => {
                    if let Some(inner) = normalized
                        .strip_prefix("decimal(")
                        .and_then(|s| s.strip_suffix(')'))
                    {
                        let mut parts = inner.split(',').map(str::trim);
                        if let (Some(p), Some(s), None) = (parts.next(), parts.next(), parts.next())
                            && let (Ok(precision), Ok(scale)) = (p.parse::<u8>(), s.parse::<i8>())
                        {
                            return Ok(Self::DecimalWithParams(precision, scale));
                        }
                    }
                    if (normalized.starts_with("char(") || normalized.starts_with("character("))
                        && normalized.ends_with(')')
                    {
                        return Ok(Self::Char);
                    }
                    if normalized.starts_with("varchar(") && normalized.ends_with(')') {
                        return Ok(Self::String);
                    }
                    Ok(Self::Unknown(raw))
                }
            }
        }
    }

    impl std::fmt::Display for ColumnTypeName {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let value = match self {
                Self::Boolean => "BOOLEAN",
                Self::Byte => "BYTE",
                Self::Short => "SHORT",
                Self::Int => "INT",
                Self::Long => "LONG",
                Self::Float => "FLOAT",
                Self::Double => "DOUBLE",
                Self::Date => "DATE",
                Self::Timestamp => "TIMESTAMP",
                Self::TimestampNtz => "TIMESTAMP_NTZ",
                Self::String => "STRING",
                Self::Binary => "BINARY",
                Self::Decimal | Self::DecimalWithParams(_, _) => "DECIMAL",
                Self::Interval => "INTERVAL",
                Self::Array => "ARRAY",
                Self::Struct => "STRUCT",
                Self::Map => "MAP",
                Self::Variant => "VARIANT",
                Self::Char => "CHAR",
                Self::Null => "NULL",
                Self::UserDefinedType => "USER_DEFINED_TYPE",
                Self::TableType => "TABLE_TYPE",
                Self::Unknown(name) => name,
            };
            f.write_str(value)
        }
    }
}

/// The client for the Unity Catalog Delta REST API (`delta/v1`).
#[expect(unused_imports)]
pub mod delta_gen {
    include!(concat!(env!("OUT_DIR"), "/unity_catalog_delta_gen.rs"));

    pub use crate::delta_wire::*;
}

pub use config::UnityCatalogConfig;
pub use provider::{UnityCatalogOptions, UnityCatalogProvider};
