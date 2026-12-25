// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use percent_encoding::percent_decode_str;
use sail_common_datafusion::catalog::ViewResolutionContext;

use crate::error::{CatalogError, CatalogResult};

/// Hive and Glue preserve view context in table parameters alongside the SQL.
pub const VIEW_CONTEXT_KEY: &str = "sail.view-resolution-context.v1";

pub fn encode_view_context(
    catalog: &str,
    context: Option<ViewResolutionContext>,
) -> CatalogResult<Option<String>> {
    let Some(mut context) = context.filter(|context| !context.dependencies.is_empty()) else {
        return Ok(None);
    };
    context.rebind_implicit_catalog(catalog, "");
    serde_json::to_string(&context)
        .map(Some)
        .map_err(|e| CatalogError::External(e.to_string()))
}

pub fn decode_view_context(
    catalog: &str,
    value: Option<&str>,
) -> CatalogResult<Option<ViewResolutionContext>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let mut context: ViewResolutionContext = serde_json::from_str(value)
        .map_err(|e| CatalogError::External(format!("Invalid view resolution context: {e}")))?;
    context.rebind_implicit_catalog("", catalog);
    Ok(Some(context))
}

/// The partition SerDe time zone used by Spark when casting catalog partition values.
pub fn partition_time_zone(properties: Option<&HashMap<String, String>>) -> Option<String> {
    properties?
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("timeZone"))
        .map(|(_, value)| value.clone())
}

fn split_uri_path(location: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = location.split_once(':')?;
    if scheme.len() <= 1 || scheme.contains(['/', '\\']) || !rest.starts_with('/') {
        return None;
    }
    let path = match rest.strip_prefix("//") {
        Some(authority_path) => authority_path
            .find('/')
            .map(|i| &authority_path[i..])
            .unwrap_or(""),
        None => rest,
    };
    let prefix = &location[..location.len() - path.len()];
    Some((prefix, path))
}

/// Hive storage descriptors use Hadoop Path strings, whose percent signs and URI delimiters are
/// literal in the path component. File catalog consumers take ordinary URLs.
pub fn file_source_location(location: String) -> String {
    let Some((prefix, path)) = split_uri_path(&location) else {
        return location;
    };
    format!(
        "{prefix}{}",
        path.replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23")
    )
}

/// Converts an ordinary file-source URL to a Hadoop Path string for Hive or Glue storage
/// descriptors, where percent signs and URI delimiters are literal in the path component.
pub fn hadoop_storage_location(location: String) -> String {
    let Some((prefix, path)) = split_uri_path(&location) else {
        return location;
    };
    match percent_decode_str(path).decode_utf8() {
        Ok(decoded) => format!("{prefix}{decoded}"),
        Err(_) => location,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HiveStorageFormat {
    pub input_format: &'static str,
    pub output_format: &'static str,
    pub serde_library: &'static str,
}

impl HiveStorageFormat {
    pub fn from_format(format: &str) -> CatalogResult<Self> {
        match format.trim().to_ascii_lowercase().as_str() {
            "parquet" => Ok(Self::parquet()),
            "csv" => Ok(Self::csv()),
            "text" | "textfile" => Ok(Self::textfile()),
            "json" => Ok(Self::json()),
            "orc" => Ok(Self::orc()),
            "avro" => Ok(Self::avro()),
            other => Err(CatalogError::NotSupported(format!(
                "Storage format '{other}' is not supported by Hive-style catalogs"
            ))),
        }
    }

    pub fn parquet() -> Self {
        Self {
            input_format: "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            serde_library: "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
        }
    }

    pub fn csv() -> Self {
        Self {
            input_format: "org.apache.hadoop.mapred.TextInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            serde_library: "org.apache.hadoop.hive.serde2.OpenCSVSerde",
        }
    }

    pub fn textfile() -> Self {
        Self {
            input_format: "org.apache.hadoop.mapred.TextInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            serde_library: "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        }
    }

    pub fn json() -> Self {
        Self {
            input_format: "org.apache.hadoop.mapred.TextInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            serde_library: "org.openx.data.jsonserde.JsonSerDe",
        }
    }

    pub fn orc() -> Self {
        Self {
            input_format: "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
            serde_library: "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
        }
    }

    pub fn avro() -> Self {
        Self {
            input_format: "org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat",
            output_format: "org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat",
            serde_library: "org.apache.hadoop.hive.serde2.avro.AvroSerDe",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HiveCatalogFormat {
    pub logical_format: &'static str,
    pub storage_format: HiveStorageFormat,
}

impl HiveCatalogFormat {
    pub fn from_format(format: &str) -> CatalogResult<Self> {
        match format.trim().to_ascii_lowercase().as_str() {
            "delta" => Ok(Self {
                logical_format: "delta",
                storage_format: HiveStorageFormat::parquet(),
            }),
            "iceberg" => Ok(Self {
                logical_format: "iceberg",
                storage_format: HiveStorageFormat::parquet(),
            }),
            "parquet"
            | "org.apache.spark.sql.parquet"
            | "org.apache.spark.sql.parquet.defaultsource"
            | "org.apache.spark.sql.execution.datasources.parquet"
            | "org.apache.spark.sql.execution.datasources.parquet.defaultsource"
            | "org.apache.spark.sql.execution.datasources.parquet.parquetfileformat" => Ok(Self {
                logical_format: "parquet",
                storage_format: HiveStorageFormat::parquet(),
            }),
            "csv"
            | "org.apache.spark.sql.csv"
            | "org.apache.spark.sql.csv.defaultsource"
            | "org.apache.spark.sql.execution.datasources.csv"
            | "org.apache.spark.sql.execution.datasources.csv.defaultsource"
            | "org.apache.spark.sql.execution.datasources.csv.csvfileformat" => Ok(Self {
                logical_format: "csv",
                storage_format: HiveStorageFormat::csv(),
            }),
            "text"
            | "org.apache.spark.sql.text"
            | "org.apache.spark.sql.text.defaultsource"
            | "org.apache.spark.sql.execution.datasources.text"
            | "org.apache.spark.sql.execution.datasources.text.defaultsource"
            | "org.apache.spark.sql.execution.datasources.text.textfileformat" => Ok(Self {
                logical_format: "text",
                storage_format: HiveStorageFormat::textfile(),
            }),
            "textfile" => Ok(Self {
                logical_format: "textfile",
                storage_format: HiveStorageFormat::textfile(),
            }),
            "json"
            | "org.apache.spark.sql.json"
            | "org.apache.spark.sql.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json"
            | "org.apache.spark.sql.execution.datasources.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json.jsonfileformat" => Ok(Self {
                logical_format: "json",
                storage_format: HiveStorageFormat::json(),
            }),
            "orc" => Ok(Self {
                logical_format: "orc",
                storage_format: HiveStorageFormat::orc(),
            }),
            "avro"
            | "org.apache.spark.sql.avro"
            | "org.apache.spark.sql.avro.defaultsource"
            | "org.apache.spark.sql.avro.avrofileformat" => Ok(Self {
                logical_format: "avro",
                storage_format: HiveStorageFormat::avro(),
            }),
            other => Err(CatalogError::NotSupported(format!(
                "Storage format '{other}' is not supported by Hive-style catalogs"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HiveDetectedFormat {
    Parquet,
    Csv,
    TextFile,
    Json,
    Orc,
    Avro,
    Unknown,
}

impl HiveDetectedFormat {
    pub fn detect(
        serde_library: Option<&str>,
        input_format: Option<&str>,
        output_format: Option<&str>,
    ) -> Self {
        let serde_library = serde_library.unwrap_or_default();
        let input_format = input_format.unwrap_or_default();
        let output_format = output_format.unwrap_or_default();
        let haystack = format!("{serde_library} {input_format} {output_format}");

        if haystack.contains("Parquet") || haystack.contains("parquet") {
            Self::Parquet
        } else if haystack.contains("JsonSerDe") || haystack.contains("json") {
            Self::Json
        } else if haystack.contains("Orc") || haystack.contains("orc") {
            Self::Orc
        } else if haystack.contains("Avro") || haystack.contains("avro") {
            Self::Avro
        } else if haystack.contains("OpenCSVSerde") {
            Self::Csv
        } else if haystack.contains("LazySimpleSerDe")
            || haystack.contains("LazySimpleSerde")
            || haystack.contains("TextInputFormat")
        {
            Self::TextFile
        } else {
            Self::Unknown
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::TextFile => "textfile",
            Self::Json => "json",
            Self::Orc => "orc",
            Self::Avro => "avro",
            Self::Unknown => "unknown",
        }
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use super::{HiveCatalogFormat, HiveDetectedFormat, HiveStorageFormat};
    #[test]
    fn hadoop_file_locations_escape_only_the_uri_path() {
        for (raw, expected) in [
            ("s3://bucket/p=a%2Fb", "s3://bucket/p=a%252Fb"),
            ("file:/tmp/x%20y", "file:/tmp/x%2520y"),
            ("abfss://a%25b@account/x?#", "abfss://a%25b@account/x%3F%23"),
            ("/tmp/a:/x%20y", "/tmp/a:/x%20y"),
        ] {
            let escaped = super::file_source_location(raw.into());
            assert_eq!(escaped, expected);
            assert_eq!(super::hadoop_storage_location(escaped), raw);
        }
    }

    #[test]
    fn hadoop_storage_locations_decode_only_the_uri_path() {
        for (url, expected) in [
            ("file:///tmp/space%20here", "file:///tmp/space here"),
            ("file:/tmp/space%20here", "file:/tmp/space here"),
            ("s3://bucket/space%20here", "s3://bucket/space here"),
            ("file:///tmp/literal%2520root", "file:///tmp/literal%20root"),
            ("s3://bucket/a%23b%3Fc", "s3://bucket/a#b?c"),
            (
                "abfss://a%25b@account/space%20here",
                "abfss://a%25b@account/space here",
            ),
            ("file:///tmp/caf%C3%A9", "file:///tmp/café"),
            ("file:///tmp/100%real", "file:///tmp/100%real"),
            ("/tmp/space%20here", "/tmp/space%20here"),
        ] {
            assert_eq!(super::hadoop_storage_location(url.into()), expected);
        }
    }

    #[test]
    fn test_textfile_storage_format_uses_lazy_simple_serde() {
        let format = HiveStorageFormat::textfile();
        assert_eq!(
            format.input_format,
            "org.apache.hadoop.mapred.TextInputFormat"
        );
        assert_eq!(
            format.output_format,
            "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
        );
        assert_eq!(
            format.serde_library,
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
        );
    }

    #[test]
    fn test_detect_textfile_from_lazy_simple_serde() {
        let detected = HiveDetectedFormat::detect(
            Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"),
            Some("org.apache.hadoop.mapred.TextInputFormat"),
            Some("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"),
        );
        assert_eq!(detected, HiveDetectedFormat::TextFile);
    }

    #[test]
    fn test_detect_csv_from_open_csv_serde() {
        let detected = HiveDetectedFormat::detect(
            Some("org.apache.hadoop.hive.serde2.OpenCSVSerde"),
            Some("org.apache.hadoop.mapred.TextInputFormat"),
            Some("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"),
        );
        assert_eq!(detected, HiveDetectedFormat::Csv);
    }

    #[test]
    fn test_detect_json_before_text_fallback() {
        let detected = HiveDetectedFormat::detect(
            Some("org.openx.data.jsonserde.JsonSerDe"),
            Some("org.apache.hadoop.mapred.TextInputFormat"),
            Some("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"),
        );
        assert_eq!(detected, HiveDetectedFormat::Json);
    }

    #[test]
    fn test_catalog_format_maps_delta_to_parquet_storage() {
        let format = HiveCatalogFormat::from_format("delta").unwrap();
        assert_eq!(format.logical_format, "delta");
        assert_eq!(format.storage_format, HiveStorageFormat::parquet());
    }

    #[test]
    fn test_catalog_format_maps_textfile_to_textfile_storage() {
        let format = HiveCatalogFormat::from_format("textfile").unwrap();
        assert_eq!(format.logical_format, "textfile");
        assert_eq!(format.storage_format, HiveStorageFormat::textfile());
    }
}
