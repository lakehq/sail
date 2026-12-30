// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `JsonFormat` implementation.

mod decode;
mod encode;
mod infer;
mod options;
mod read;
mod source;
mod write;

pub use decode::ReadOptions;
pub use encode::WriteOptions;
pub use read::JsonReadFormat;
pub use source::SparkJsonSource;
pub use write::{JsonWriteFormat, SparkJsonSink};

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
        let mut options = JsonReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        if options.time_zone.is_empty() {
            options.time_zone =
                sail_common_datafusion::session::time_zone::session_time_zone(ctx.config_options())
                    .unwrap_or("UTC")
                    .to_string();
        }
        Ok(JsonReadFormat { options })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let mut options = JsonWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        if options.time_zone.is_empty() {
            options.time_zone =
                sail_common_datafusion::session::time_zone::session_time_zone(ctx.config_options())
                    .unwrap_or("UTC")
                    .to_string();
        }
        Ok(JsonWriteFormat { options })
    }
}
