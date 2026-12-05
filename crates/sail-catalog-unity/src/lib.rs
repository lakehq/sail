// SPDX-License-Identifier: Apache-2.0

mod config;
mod credential;
mod data_type;
mod delta_wire;
mod legacy_commit;
mod provider;
mod token;

#[expect(unused_imports)]
#[expect(clippy::enum_variant_names)]
pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/unity_catalog_gen.rs"));

    // The column type name is defined manually to allow for custom aliases.
    /// Name of type (INT, STRUCT, MAP, etc.).
    #[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
    pub enum ColumnTypeName {
        #[serde(rename = "BOOLEAN", alias = "boolean")]
        Boolean,
        #[serde(rename = "BYTE", alias = "byte")]
        Byte,
        #[serde(rename = "SHORT", alias = "short")]
        Short,
        #[serde(rename = "INT", alias = "int")]
        Int,
        #[serde(rename = "LONG", alias = "long")]
        Long,
        #[serde(rename = "FLOAT", alias = "float")]
        Float,
        #[serde(rename = "DOUBLE", alias = "double")]
        Double,
        #[serde(rename = "DATE", alias = "date")]
        Date,
        #[serde(rename = "TIMESTAMP", alias = "timestamp")]
        Timestamp,
        #[serde(rename = "TIMESTAMP_NTZ", alias = "timestamp_ntz")]
        TimestampNtz,
        #[serde(rename = "STRING", alias = "string")]
        String,
        #[serde(rename = "BINARY", alias = "binary")]
        Binary,
        #[serde(rename = "DECIMAL", alias = "decimal")]
        Decimal,
        #[serde(rename = "INTERVAL", alias = "interval")]
        Interval,
        #[serde(rename = "ARRAY", alias = "array")]
        Array,
        #[serde(rename = "STRUCT", alias = "struct")]
        Struct,
        #[serde(rename = "MAP", alias = "map")]
        Map,
        #[serde(rename = "VARIANT", alias = "variant")]
        Variant,
        #[serde(rename = "CHAR", alias = "char")]
        Char,
        #[serde(rename = "NULL", alias = "null")]
        Null,
        #[serde(rename = "USER_DEFINED_TYPE", alias = "user_defined_type")]
        UserDefinedType,
        #[serde(rename = "TABLE_TYPE", alias = "table_type")]
        TableType,
        /// A type name that is not known to the client (e.g. `GEOGRAPHY`), as it is on the wire.
        #[serde(untagged)]
        Unknown(String),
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
                Self::Decimal => "DECIMAL",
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
#[expect(clippy::enum_variant_names)]
#[expect(clippy::vec_init_then_push)]
pub mod delta_gen {
    include!(concat!(env!("OUT_DIR"), "/unity_catalog_delta_gen.rs"));

    pub use crate::delta_wire::*;
}

pub use config::UnityCatalogConfig;
pub use provider::{UnityCatalogOptions, UnityCatalogProvider};
