// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{
    FormatFactory, ListingDataSource, TextTemporalWriteOptions, WriteFormat,
    validate_text_format_timezone_option, validate_text_temporal_write_options,
};
use crate::options::ResolveOptions;
use crate::options::r#gen::{CsvReadOptions, CsvWriteOptions};

// Some of the CSV implementation is adapted from DataFusion's `CsvFormat` and `CsvSource`.

mod decoder;
mod options;
mod projected;
mod read;
mod source;
mod write;

pub use read::CsvReadFormat;
pub use source::CsvSource;
pub use write::CsvWriteFormat;

pub type CsvDataSource = ListingDataSource<CsvFormatFactory>;

fn convert_string_columns(schema: Schema) -> Schema {
    let string_fields = schema
        .fields()
        .iter()
        .map(|field| Field::new(field.name(), DataType::Utf8, field.is_nullable()))
        .collect::<Vec<_>>();

    Schema::new_with_metadata(string_fields, schema.metadata().clone())
}

fn rename_default_csv_columns(schema: Schema) -> Schema {
    use std::collections::HashSet;

    let mut failed_parsing = false;
    let mut seen_names = HashSet::new();
    let mut new_fields = schema
        .fields()
        .iter()
        .map(|field| {
            // Order may not be guaranteed, so we try to parse the index from the column name
            let new_name = if field.name().starts_with("column_") {
                if let Some(index_str) = field.name().strip_prefix("column_") {
                    if let Ok(index) = index_str.trim().parse::<usize>() {
                        format!("_c{}", index.saturating_sub(1))
                    } else {
                        failed_parsing = true;
                        field.name().to_string()
                    }
                } else {
                    field.name().to_string()
                }
            } else {
                field.name().to_string()
            };
            if !seen_names.insert(new_name.clone()) {
                failed_parsing = true;
            }
            Field::new(new_name, field.data_type().clone(), field.is_nullable())
        })
        .collect::<Vec<_>>();

    if failed_parsing {
        new_fields = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, field)| {
                Field::new(
                    format!("_c{i}"),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect::<Vec<_>>();
    }

    Schema::new_with_metadata(new_fields, schema.metadata().clone())
}

#[derive(Debug, Default)]
pub struct CsvFormatFactory;

impl FormatFactory for CsvFormatFactory {
    type Read = CsvReadFormat;
    type Write = CsvWriteFormat;

    fn name() -> &'static str {
        "csv"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = CsvReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        validate_text_format_timezone_option(options.time_zone.as_deref())?;
        Ok(CsvReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = CsvWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        validate_text_temporal_write_options(TextTemporalWriteOptions {
            time_zone: options.time_zone.as_deref(),
            date_format: options.date_format.as_deref(),
            timestamp_format: options.timestamp_format.as_deref(),
            timestamp_ntz_format: options.timestamp_ntz_format.as_deref(),
            time_format: options.time_format.as_deref(),
        })?;
        Ok(CsvWriteFormat { options })
    }

    fn catalog_table_options(
        ctx: &dyn Session,
        options: Vec<OptionLayer>,
    ) -> Result<Vec<(String, String)>> {
        let mut table_options = Self::write(ctx, options.clone())?.catalog_write_options();
        let read_format = Self::read(ctx, options)?;
        if !read_format.options.null_value.is_empty() && !read_format.options.null_regex.is_empty()
        {
            return Err(DataFusionError::from(
                crate::error::DataSourceError::InvalidOption {
                    key: "null_value/null_regex".to_string(),
                    value: "CSV `null_value` and `null_regex` cannot be both set".to_string(),
                    cause: None,
                },
            ));
        }
        if let Some(line_sep) = read_format.options.line_sep {
            upsert_catalog_option(&mut table_options, "lineSep", line_sep.to_string());
        }
        if let Some(comment) = read_format.options.comment {
            upsert_catalog_option(&mut table_options, "comment", comment.to_string());
        }
        if !read_format.options.null_regex.is_empty() {
            upsert_catalog_option(
                &mut table_options,
                "nullRegex",
                read_format.options.null_regex,
            );
        }
        Ok(table_options)
    }
}

fn upsert_catalog_option(options: &mut Vec<(String, String)>, key: &str, value: String) {
    if let Some((_, existing)) = options
        .iter_mut()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
    {
        *existing = value;
    } else {
        options.push((key.to_string(), value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_convert_string_columns() {
        // Create schema with mixed types
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("birthday", DataType::Date32, true),
        ]);
        let converted = convert_string_columns(schema);
        // Verify all fields are now strings
        assert_eq!(converted.fields()[0].data_type(), &DataType::Utf8);
        assert_eq!(converted.fields()[1].data_type(), &DataType::Utf8);
        assert_eq!(converted.fields()[2].data_type(), &DataType::Utf8);
    }

    #[test]
    fn test_rename_default_csv_columns() {
        // Create schema with default column names
        let schema = Schema::new(vec![
            Field::new("column_1", DataType::Utf8, true),
            Field::new("column_2", DataType::Int64, true),
            Field::new("column_3", DataType::Utf8, true),
        ]);
        let renamed = rename_default_csv_columns(schema);
        // Check renamed columns
        assert_eq!(renamed.fields()[0].name(), "_c0");
        assert_eq!(renamed.fields()[1].name(), "_c1");
        assert_eq!(renamed.fields()[2].name(), "_c2");
    }
}
