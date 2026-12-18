// SPDX-License-Identifier: Apache-2.0

pub mod parsers;

use datafusion::catalog::Session;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::session::config::SessionConfigService;

use crate::error::DataSourceResult;

pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/options/socket.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/rate.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/console.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/parquet.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/csv.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/json.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/text.rs"));
    include!(concat!(env!("OUT_DIR"), "/options/binary.rs"));
}

/// File-format options that can be reused independently of a table's location.
/// Use the same keys and aliases as the readers and writers, excluding unrelated
/// storage options such as source paths and credentials.
pub fn is_file_table_option(format: &str, key: &str) -> bool {
    if !key.starts_with("option.") {
        return false;
    }
    let format_option = match format.to_ascii_lowercase().as_str() {
        "csv" => r#gen::is_csv_table_option(key),
        "json" => r#gen::is_json_table_option(key),
        "parquet" => r#gen::is_parquet_table_option(key),
        "text" => r#gen::is_text_table_option(key),
        "binaryfile" => r#gen::is_binary_table_option(key),
        "arrow" | "avro" => false,
        _ => return false,
    };
    // The listing source handles these across all file formats. Its basePath
    // option belongs to the source location and must stay with that table.
    format_option
        || key.eq_ignore_ascii_case("option.timeZone")
        || key.eq_ignore_ascii_case("option.recursiveFileLookup")
        || key.eq_ignore_ascii_case("option.ignoreInvalidPartitionPaths")
}

/// The mode for dealing with corrupt records during parsing, as Spark's `ParseMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParseMode {
    #[default]
    Permissive,
    DropMalformed,
    FailFast,
}

pub(crate) fn session_corrupt_record_column(ctx: &dyn Session) -> DataSourceResult<Option<String>> {
    let Some(service) = ctx.config().get_extension::<SessionConfigService>() else {
        return Ok(None);
    };
    Ok(service.get_option("spark.sql.columnNameOfCorruptRecord")?)
}

/// A trait for resolving concrete options.
pub trait ResolveOptions: Sized {
    /// Resolves the options from option layers and session configuration.
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self>;
}

/// A trait for partially loaded options.
pub trait PartialOptions {
    /// The complete options type.
    type Options;

    /// Initializes the partial options with configured default values.
    fn initialize() -> Self;

    /// Merges another set of partial options into this one,
    /// overriding any values that are set in the other.
    fn merge(&mut self, other: Self);

    /// Finalizes the partial options into a complete set of options,
    /// validating that all required values are set and returning an error if not.
    fn finalize(self) -> DataSourceResult<Self::Options>;
}

/// A trait for building partial options.
pub trait BuildPartialOptions<T> {
    /// Builds the partial options from data.
    fn build_partial_options(self) -> DataSourceResult<T>;
}

#[cfg(test)]
pub(crate) fn option_list(items: &[(&str, &str)]) -> OptionLayer {
    OptionLayer::OptionList {
        items: items
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    }
}
