// SPDX-License-Identifier: Apache-2.0

use datafusion::catalog::Session;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::schema_evolution::StructFieldMatching;

use crate::listing::source::{FormatFactory, ListingDataSource};
use crate::options::ResolveOptions;
use crate::options::r#gen::{ParquetReadOptions, ParquetWriteOptions};

// Some of the code in the `read` and `write` modules is adapted from the DataFusion `ParquetFormat` implementation.

const SPARK_SCHEMA_KEY: &str = "org.apache.spark.sql.parquet.row.metadata";

mod options;
mod read;
mod reader;
mod write;
pub mod writer;

pub use options::parse_parquet_compression;
pub use read::{ParquetPayloadSizes, ParquetReadFormat, infer_parquet_file_schema};
pub use reader::{
    FloatSafeParquetReaderFactory, ListingParquetReaderFactory, schema_contains_float_or_variant,
};
pub use write::ParquetWriteFormat;

pub type ParquetDataSource = ListingDataSource<ParquetFormatFactory>;

#[derive(Debug, Default)]
pub struct ParquetFormatFactory;

impl FormatFactory for ParquetFormatFactory {
    type Read = ParquetReadFormat;
    type Write = ParquetWriteFormat;

    fn name() -> &'static str {
        "parquet"
    }

    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read> {
        let options = ParquetReadOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(ParquetReadFormat {
            options,
            matching: StructFieldMatching::Name,
            duration_hints: read::DurationHints::All,
        })
    }

    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write> {
        let options = ParquetWriteOptions::resolve(ctx, options).map_err(DataFusionError::from)?;
        Ok(ParquetWriteFormat { options })
    }
}
