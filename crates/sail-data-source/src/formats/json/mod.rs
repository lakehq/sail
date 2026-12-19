// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{
    FormatFactory, ListingDataSource, TextTemporalWriteOptions,
    validate_text_format_timezone_option, validate_text_temporal_write_options,
};
use crate::options::ResolveOptions;
use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `JsonFormat` implementation.

mod options;
mod read;
pub(crate) mod source;
mod write;

pub use read::JsonReadFormat;
pub use source::{JsonOpener, JsonSource};
pub use write::JsonWriteFormat;

pub type JsonDataSource = ListingDataSource<JsonFormatFactory>;

#[derive(Debug, Default)]
pub struct JsonFormatFactory;

impl FormatFactory for JsonFormatFactory {
    type Read = JsonReadFormat;
    type Write = JsonWriteFormat;

    fn name() -> &'static str {
        "json"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = JsonReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        validate_text_format_timezone_option(options.time_zone.as_deref())?;
        Ok(JsonReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = JsonWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        validate_text_temporal_write_options(TextTemporalWriteOptions {
            time_zone: options.time_zone.as_deref(),
            date_format: options.date_format.as_deref(),
            timestamp_format: options.timestamp_format.as_deref(),
            timestamp_ntz_format: options.timestamp_ntz_format.as_deref(),
            time_format: options.time_format.as_deref(),
        })?;
        Ok(JsonWriteFormat { options })
    }
}
