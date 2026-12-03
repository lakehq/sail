// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::config::TableParquetOptions;
use datafusion_common::parquet_config::DFParquetCompression;
use datafusion_common::{DataFusionError, Result};

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::listing::writer::exec::FileWriteSink;
use crate::listing::writer::{CommonWriteSettings, plan_listing_write};
use crate::options::r#gen::ParquetWriteOptions;

#[derive(Debug, Clone)]
pub struct ParquetWriteFormat {
    pub(super) options: ParquetWriteOptions,
}

#[async_trait]
impl WriteFormat for ParquetWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let settings = CommonWriteSettings {
            max_open_files_per_task: self.options.max_open_files_per_task,
            max_records_per_file: self.options.max_records_per_file,
            write_success_file: self.options.write_success_file,
        };
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let default_parquet = ctx.default_table_options().parquet;
        options.global.encoding = default_parquet.global.encoding;
        if options.column_specific_options.is_empty() {
            options.column_specific_options = default_parquet.column_specific_options;
        }
        let file_suffix = file_suffix(&options).to_string();
        let write_sorting_columns = input.sort_order.is_some();
        plan_listing_write(
            ctx,
            input,
            FileWriteSink::Parquet {
                options: Box::new(options),
                write_sorting_columns,
            },
            file_suffix,
            settings,
        )
    }
}

/// Returns the suffix of the file names, which has the compression codec
/// of the files when the files are compressed.
///
/// The codecs have the file extensions that Spark writes, which are the extensions of
/// `org.apache.parquet.hadoop.metadata.CompressionCodecName` in parquet-java.
fn file_suffix(options: &TableParquetOptions) -> &'static str {
    match options.global.compression {
        None | Some(DFParquetCompression::Uncompressed) => ".parquet",
        Some(DFParquetCompression::Snappy) => ".snappy.parquet",
        Some(DFParquetCompression::Gzip(_)) => ".gz.parquet",
        Some(DFParquetCompression::Brotli(_)) => ".br.parquet",
        Some(DFParquetCompression::Lz4) => ".lz4hadoop.parquet",
        Some(DFParquetCompression::Zstd(_)) => ".zstd.parquet",
        Some(DFParquetCompression::Lz4Raw) => ".lz4raw.parquet",
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::{ExecutionPlanProperties, Partitioning};
    use datafusion_common::internal_datafusion_err;
    use sail_physical_plan::key_distribution::KeyDistributionExec;
    use sail_physical_plan::repartition::ExplicitRepartitionExec;
    use sail_physical_plan::writer_input::{WriterInputExec, WriterInputMode};

    use super::*;
    use crate::formats::parquet::options::parse_parquet_compression;
    use crate::listing::writer::plan_writer_input;

    #[test]
    fn test_file_suffix() -> Result<()> {
        let mut options = TableParquetOptions::default();
        for (compression, suffix) in [
            (None, ".parquet"),
            (Some("uncompressed"), ".parquet"),
            (Some("UNCOMPRESSED"), ".parquet"),
            (Some("zstd(3)"), ".zstd.parquet"),
            (Some("ZSTD(19)"), ".zstd.parquet"),
            (Some("gzip(6)"), ".gz.parquet"),
            (Some("snappy"), ".snappy.parquet"),
            (Some("lz4_raw"), ".lz4raw.parquet"),
            (Some("lz4"), ".lz4hadoop.parquet"),
            (Some("LZ4"), ".lz4hadoop.parquet"),
            (Some("brotli(3)"), ".br.parquet"),
            (Some("zstd"), ".zstd.parquet"),
            (Some("gzip"), ".gz.parquet"),
        ] {
            options.global.compression = compression.map(parse_parquet_compression).transpose()?;
            assert_eq!(file_suffix(&options), suffix, "{compression:?}");
        }
        Ok(())
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]))
    }

    /// A projection that keeps the order of the rows and swaps the columns.
    fn swap_columns(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr {
                    expr: Arc::new(Column::new("b", 1)),
                    alias: "y".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("a", 0)),
                    alias: "x".to_string(),
                },
            ],
            input,
        )?))
    }

    #[test]
    fn test_writer_input() -> Result<()> {
        let schema = schema();
        let source = MemorySourceConfig::try_new_exec(&[vec![], vec![]], schema.clone(), None)?;
        let columns = ["b".to_string(), "a".to_string()];

        // The query does not define the partitions.
        let plan = plan_writer_input(source.clone(), &[], 8, false, None)?.resolve()?;
        let Some(passthrough) = plan.downcast_ref::<WriterInputExec>() else {
            return Err(internal_datafusion_err!("missing passthrough marker"));
        };
        assert!(matches!(passthrough.mode(), WriterInputMode::Passthrough));
        assert!(passthrough.input().is::<DataSourceExec>());

        let plan = plan_writer_input(source.clone(), &[], 8, true, None)?.resolve()?;
        let Some(single) = plan.downcast_ref::<WriterInputExec>() else {
            return Err(internal_datafusion_err!("missing single-partition marker"));
        };
        assert!(matches!(single.mode(), WriterInputMode::SinglePartition));
        assert!(single.input().is::<DataSourceExec>());

        for single_writer_task in [false, true] {
            let plan = plan_writer_input(source.clone(), &columns, 8, single_writer_task, None)?
                .resolve()?;
            let Some(passthrough) = plan.downcast_ref::<WriterInputExec>() else {
                return Err(internal_datafusion_err!("missing passthrough marker"));
            };
            assert!(matches!(passthrough.mode(), WriterInputMode::Passthrough));
            let Some(distribution) = passthrough.input().downcast_ref::<KeyDistributionExec>()
            else {
                return Err(internal_datafusion_err!("missing key distribution"));
            };
            assert_eq!(plan.output_partitioning().partition_count(), 8);
            let keys: Vec<_> = distribution.keys().iter().map(|x| x.to_string()).collect();
            assert_eq!(keys, ["b@1", "a@0"]);
        }

        // The query defines the partitions, also below the plans
        // that keep each row in its partition.
        let repartition: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            source.clone(),
            Partitioning::RoundRobinBatch(3),
        ));
        for input in [repartition.clone(), swap_columns(repartition.clone())?] {
            let schema = input.schema();
            let names: Vec<_> = schema.fields().iter().map(|x| x.name().clone()).collect();
            for columns in [&[][..], &names[..]] {
                let plan = plan_writer_input(input.clone(), columns, 8, true, None)?.resolve()?;
                let Some(mark) = plan.downcast_ref::<WriterInputExec>() else {
                    return Err(internal_datafusion_err!("missing query-partitions marker"));
                };
                assert!(matches!(mark.mode(), WriterInputMode::QueryPartitions));
                assert!(Arc::ptr_eq(mark.input(), &input));
            }
        }
        // The partitions of the query are lost above a plan that merges them.
        let coalesce: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(repartition));
        let plan = plan_writer_input(coalesce, &[], 8, true, None)?.resolve()?;
        let Some(single) = plan.downcast_ref::<WriterInputExec>() else {
            return Err(internal_datafusion_err!("missing single-partition marker"));
        };
        assert!(matches!(single.mode(), WriterInputMode::SinglePartition));
        assert!(single.input().is::<CoalescePartitionsExec>());

        let columns = ["c".to_string()];
        assert!(plan_writer_input(source, &columns, 8, false, None).is_err());
        Ok(())
    }
}
