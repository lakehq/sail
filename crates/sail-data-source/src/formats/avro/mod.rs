// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::listing::writer::CommonWriteSettings;

// Some of the Avro implementation is adapted from DataFusion's `AvroFormat` and `AvroSource`.

mod read;
mod source;
mod write;
pub(crate) mod writer;

pub use read::AvroReadFormat;
pub use source::AvroSource;
pub use write::AvroWriteFormat;

pub type AvroDataSource = ListingDataSource<AvroFormatFactory>;

#[derive(Debug, Default)]
pub struct AvroFormatFactory;

impl FormatFactory for AvroFormatFactory {
    type Read = AvroReadFormat;
    type Write = AvroWriteFormat;

    fn name() -> &'static str {
        "avro"
    }

    fn read(_ctx: &dyn Session, _options: Vec<OptionLayer>) -> Result<Self::Read> {
        Ok(AvroReadFormat::default())
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let settings =
            CommonWriteSettings::resolve_layers(ctx, options).map_err(DataFusionError::from)?;
        Ok(AvroWriteFormat { settings })
    }
}
