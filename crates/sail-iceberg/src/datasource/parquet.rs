// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::config::{ParquetOptions, TableParquetOptions};
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use sail_data_source::formats::parquet::{
    FloatSafeParquetReaderFactory, schema_contains_float_or_variant,
};

/// Float Bloom filters distinguish signed zeros. Mask unsafe metadata per leaf,
/// keeping the session's Bloom filter setting for other columns in the same file.
pub(crate) fn iceberg_reader(
    schema: &Schema,
    reader: Arc<dyn ParquetFileReaderFactory>,
) -> Arc<dyn ParquetFileReaderFactory> {
    if schema_contains_float_or_variant(schema) {
        Arc::new(FloatSafeParquetReaderFactory(reader))
    } else {
        reader
    }
}

pub(crate) fn parquet_options(
    schema: &Schema,
    nan_free: bool,
    mut options: ParquetOptions,
) -> TableParquetOptions {
    if !nan_free
        && schema
            .flattened_fields()
            .iter()
            .any(|field| field.data_type().is_floating())
    {
        // Parquet bounds omit NaNs and do not prove their absence. Comparisons
        // must still reach row evaluation, including negative/payload NaNs.
        options.pruning = false;
        options.enable_page_index = false;
    }
    TableParquetOptions {
        global: options,
        ..Default::default()
    }
}
