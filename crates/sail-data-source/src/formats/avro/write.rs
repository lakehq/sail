// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::{RecordBatch, make_array};
use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::avro::AvroFormat;
use datafusion::datasource::physical_plan::FileSinkConfig;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, SendableRecordBatchStream,
};
use datafusion_common::{Result, internal_datafusion_err, not_impl_err};
use datafusion_datasource::display::FileGroupDisplay;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_sink_config::FileSink;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::get_writer_schema;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use futures::StreamExt;
use object_store::ObjectStore;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;

use crate::listing::source::{ListingSinkInput, WriteFormat};

#[derive(Debug, Default, Clone)]
pub struct AvroWriteFormat;

#[async_trait]
impl WriteFormat for AvroWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        input.sink.file_extension = AvroFormat.get_ext();
        let sink = AvroSink::try_new(input.sink)?;
        Ok(Arc::new(DataSinkExec::new(
            input.input,
            Arc::new(sink),
            input.sort_order,
        )))
    }
}

// In Avro a nullable field is a union with null. A VOID field already has
// type null, so marking it nullable as well creates an invalid [null, null]
// union. Only the writer sees the adjusted schema.
pub(super) fn writer_field(field: &FieldRef) -> FieldRef {
    let ty = match field.data_type() {
        DataType::Null => return Arc::new(field.as_ref().clone().with_nullable(false)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(writer_field).collect()),
        DataType::List(item) => DataType::List(writer_field(item)),
        DataType::LargeList(item) => DataType::LargeList(writer_field(item)),
        DataType::FixedSizeList(item, len) => DataType::FixedSizeList(writer_field(item), *len),
        DataType::Map(entries, sorted) => DataType::Map(writer_field(entries), *sorted),
        ty => match super::interval::storage_type(ty) {
            Some(ty) => ty,
            None => return field.clone(),
        },
    };
    let mut physical = field.as_ref().clone().with_data_type(ty);
    // The serializer puts the qualifier on the Avro primitive type itself.
    physical
        .metadata_mut()
        .remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
    Arc::new(physical)
}

pub(super) fn writer_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| {
            if array.data_type() == field.data_type() {
                return Ok(array.clone());
            }
            Ok(make_array(super::schema::retype_data(
                array.to_data(),
                field.data_type(),
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

fn prepare_writer_input(
    config: &mut FileSinkConfig,
    data: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let input = config.output_schema();
    if !input
        .flattened_fields()
        .iter()
        .any(|f| f.data_type().is_null() && f.is_nullable())
    {
        return data;
    }
    let fields = input.fields().iter().map(writer_field).collect::<Vec<_>>();
    let schema = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
    config.output_schema = schema.clone();
    Box::pin(RecordBatchStreamAdapter::new(
        schema.clone(),
        data.map(move |batch| writer_batch(&batch?, &schema)),
    ))
}

/// DataFusion manages file demultiplexing, writes and task cleanup. Spark
/// interval schemas additionally require a custom OCF header serializer.
#[derive(Debug)]
pub struct AvroSink {
    config: FileSinkConfig,
}

impl AvroSink {
    pub fn try_new(config: FileSinkConfig) -> Result<Self> {
        if config.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for Avro format");
        }
        Ok(Self { config })
    }

    pub fn config(&self) -> &FileSinkConfig {
        &self.config
    }
}

impl DisplayAs for AvroSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "AvroFileSink(file_groups=")?;
                FileGroupDisplay(&self.config.file_group).fmt_as(t, f)?;
                write!(f, ")")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: avro")?;
                write!(f, "file={}", self.config.original_url)
            }
        }
    }
}

#[async_trait]
impl DataSink for AvroSink {
    fn schema(&self) -> &SchemaRef {
        self.config.output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        if self
            .schema()
            .flattened_fields()
            .iter()
            .any(|f| super::interval::storage_type(f.data_type()).is_some())
        {
            return FileSink::write_all(self, data, context).await;
        }
        // The public factory is async and requires a Session, although Avro does
        // not use it. The placeholder input is never executed. Only its sink is used.
        let state = SessionStateBuilder::new()
            .with_config(context.session_config().clone())
            .with_runtime_env(context.runtime_env())
            .build();
        let mut config = self.config.clone();
        let data = prepare_writer_input(&mut config, data);
        let plan = AvroFormat
            .create_writer_physical_plan(
                Arc::new(EmptyExec::new(Arc::clone(self.schema()))),
                &state,
                config,
                None,
            )
            .await?;
        let exec = plan.downcast_ref::<DataSinkExec>().ok_or_else(|| {
            internal_datafusion_err!("Avro writer factory did not return a DataSinkExec")
        })?;
        exec.sink().write_all(data, context).await
    }
}

#[async_trait]
impl FileSink for AvroSink {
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
        let schema = get_writer_schema(&self.config);
        let serializer = super::interval::IntervalSerializer::new(&schema)?;
        spawn_writer_tasks_and_join(
            context,
            Arc::new(serializer),
            FileCompressionType::UNCOMPRESSED,
            None,
            object_store,
            demux_task,
            file_stream_rx,
        )
        .await
    }
}
