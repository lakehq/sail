// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
};
use datafusion_common::config::CsvOptions;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::write::BatchSerializer;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use object_store::ObjectStore;
use sail_function::scalar::csv::to_csv::ToCsvOptions;

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::options::r#gen::CsvWriteOptions;

#[derive(Debug, Clone)]
pub struct CsvWriteFormat {
    pub(super) options: CsvWriteOptions,
}

#[async_trait]
impl WriteFormat for CsvWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let format = CsvFormat::default().with_options(options.clone());
        input.sink.file_extension = if let Some(file_compression_type) = format.compression_type() {
            format.get_ext_with_compression(&file_compression_type)?
        } else {
            format.get_ext()
        };
        let sink = SparkCsvSink::try_new(
            input.sink,
            options,
            self.options.time_zone.clone(),
            self.options.escape_quotes,
            self.options.quote_all,
        )?;
        Ok(Arc::new(DataSinkExec::new(
            input.input,
            Arc::new(sink),
            input.sort_order,
        )))
    }

    fn catalog_write_options(&self) -> Vec<(String, String)> {
        let quote = self
            .options
            .quote
            .map(|c| c.to_string())
            .unwrap_or_default();
        let escape = self
            .options
            .escape
            .map(|c| c.to_string())
            .unwrap_or_default();
        let compression = crate::listing::catalog_commit::resolve_write_compression(
            self.options
                .clone()
                .into_table_options()
                .map(|o| o.compression),
            &self.options.compression,
        );
        let mut options = vec![
            ("delimiter".to_string(), self.options.delimiter.to_string()),
            ("quote".to_string(), quote),
            ("escape".to_string(), escape),
            ("header".to_string(), self.options.header.to_string()),
            ("nullValue".to_string(), self.options.null_value.clone()),
            ("lineSep".to_string(), "\n".to_string()),
            ("comment".to_string(), String::new()),
            ("compression".to_string(), compression),
        ];
        for (name, value) in [
            ("dateFormat", &self.options.date_format),
            ("timestampFormat", &self.options.timestamp_format),
            ("timestampNTZFormat", &self.options.timestamp_ntz_format),
        ] {
            if let Some(value) = value {
                options.push((name.to_string(), value.clone()));
            }
        }
        options
    }
}

/// Keep DataFusion's file orchestration while sharing Spark's field formatting with `to_csv`.
#[derive(Debug)]
pub struct SparkCsvSink {
    config: FileSinkConfig,
    pub options: CsvOptions,
    pub time_zone: String,
    pub escape_quotes: bool,
    pub quote_all: bool,
}

impl SparkCsvSink {
    pub fn try_new(
        config: FileSinkConfig,
        options: CsvOptions,
        time_zone: String,
        escape_quotes: bool,
        quote_all: bool,
    ) -> Result<Self> {
        if config.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for CSV");
        }
        super::validate_schema(config.output_schema())?;
        Ok(Self {
            config,
            options,
            time_zone,
            escape_quotes,
            quote_all,
        })
    }

    pub fn config(&self) -> &FileSinkConfig {
        &self.config
    }
}

impl DisplayAs for SparkCsvSink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SparkCsvSink")
    }
}

#[derive(Debug)]
struct SparkCsvSerializer {
    header: bool,
    format: ToCsvOptions,
    time_zone: String,
}

impl BatchSerializer for SparkCsvSerializer {
    fn serialize(&self, batch: RecordBatch, initial: bool) -> Result<Bytes> {
        let mut output = String::new();
        if initial && self.header {
            self.format.append_header(&mut output, batch.schema_ref());
            output.push('\n');
        }
        for row in 0..batch.num_rows() {
            self.format
                .append_row(&mut output, batch.columns(), row, &self.time_zone)?;
            output.push('\n');
        }
        Ok(Bytes::from(output))
    }
}

#[async_trait]
impl FileSink for SparkCsvSink {
    fn config(&self) -> &FileSinkConfig {
        &self.config
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        context: &Arc<TaskContext>,
        demux_task: SpawnedTask<Result<()>>,
        file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<u64> {
        let serializer = SparkCsvSerializer {
            header: self.options.has_header.unwrap_or(false),
            format: ToCsvOptions::for_files(&self.options, self.escape_quotes, self.quote_all)?,
            time_zone: sail_common_datafusion::utils::datetime::arrow_timezone_label(
                &self.time_zone,
            )
            .into_owned(),
        };
        spawn_writer_tasks_and_join(
            context,
            Arc::new(serializer),
            self.options.compression.into(),
            self.options.compression_level,
            object_store,
            demux_task,
            file_stream_rx,
        )
        .await
    }
}

#[async_trait]
impl DataSink for SparkCsvSink {
    fn schema(&self) -> &SchemaRef {
        self.config.output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        FileSink::write_all(self, data, context).await
    }
}
