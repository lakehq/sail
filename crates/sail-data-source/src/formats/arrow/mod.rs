// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::listing::writer::CommonWriteSettings;

// Some of the Arrow implementation is adapted from DataFusion's `ArrowFormat` and `ArrowSource`.

mod read;
mod source;
mod write;
pub(crate) mod writer;

pub use read::ArrowReadFormat;
pub use source::ArrowSource;
pub use write::ArrowWriteFormat;

pub type ArrowDataSource = ListingDataSource<ArrowFormatFactory>;

#[derive(Debug, Default)]
pub struct ArrowFormatFactory;

impl FormatFactory for ArrowFormatFactory {
    type Read = ArrowReadFormat;
    type Write = ArrowWriteFormat;

    fn name() -> &'static str {
        "arrow"
    }

    fn read(_ctx: &dyn Session, _options: Vec<OptionLayer>) -> Result<Self::Read> {
        Ok(ArrowReadFormat::default())
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let settings =
            CommonWriteSettings::resolve_layers(ctx, options).map_err(DataFusionError::from)?;
        Ok(ArrowWriteFormat { settings })
    }
}
