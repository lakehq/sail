// SPDX-License-Identifier: Apache-2.0

use std::fmt::Formatter;
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, OrderingRequirements, PhysicalExpr};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties,
};
use datafusion_common::config::{CsvOptions, TableParquetOptions};
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, internal_err, not_impl_err, plan_err};
use object_store::path::Path;
use sail_physical_plan::writer_input::WriterInputExec;
use uuid::Uuid;

use crate::formats::arrow::writer::{ArrowTaskBuilder, check_arrow_columns};
use crate::formats::avro::writer::{AvroTaskBuilder, check_avro_columns};
use crate::formats::csv::writer::{CsvTaskBuilder, check_csv_columns};
use crate::formats::json::writer::{JsonTaskBuilder, check_json_columns};
use crate::formats::parquet::writer::file::{ParquetTaskBuilder, check_parquet_columns};
use crate::formats::text::writer::{TextTaskBuilder, check_text_columns};
use crate::listing::commit::writer_output_schema;
use crate::listing::staging::Publisher;
use crate::listing::writer::task::{
    FileWriteMetrics, FileWriteTask, TaskFactoryBuilder, write_partition,
};

/// The size in bytes of the parts in which a file is uploaded.
pub(crate) const UPLOAD_PART_SIZE: usize = 10 * 1024 * 1024;

/// The largest number of parts of a multipart upload that object stores accept.
/// This is the limit of Amazon S3 and Google Cloud Storage.
const MAX_UPLOAD_PARTS: u64 = 10_000;

/// Returns the byte threshold (90% of `MAX_UPLOAD_PARTS * UPLOAD_PART_SIZE`, leaving
/// headroom for in-flight buffers) at which a task rolls to a new file on stores
/// with a multipart part limit, or `0` (unlimited) on stores without one.
pub(crate) fn file_size_limit(limits_parts: bool) -> u64 {
    if limits_parts {
        UPLOAD_PART_SIZE as u64 * (MAX_UPLOAD_PARTS / 10 * 9)
    } else {
        0
    }
}

/// Format-specific configuration carried by [`FileWriteExec`].
#[derive(Debug, Clone)]
pub enum FileWriteSink {
    Parquet {
        options: Box<TableParquetOptions>,
        write_sorting_columns: bool,
    },
    Csv {
        options: Box<CsvOptions>,
    },
    Json {
        compression: CompressionTypeVariant,
    },
    Text {
        line_sep: u8,
        compression: CompressionTypeVariant,
    },
    Arrow,
    Avro,
}

impl FileWriteSink {
    pub fn exec_name(&self) -> &'static str {
        match self {
            Self::Parquet { .. } => "ParquetWriteExec",
            Self::Csv { .. } => "CsvWriteExec",
            Self::Json { .. } => "JsonWriteExec",
            Self::Text { .. } => "TextWriteExec",
            Self::Arrow => "ArrowWriteExec",
            Self::Avro => "AvroWriteExec",
        }
    }

    pub fn format_name(&self) -> &'static str {
        match self {
            Self::Parquet { .. } => "Parquet",
            Self::Csv { .. } => "CSV",
            Self::Json { .. } => "JSON",
            Self::Text { .. } => "Text",
            Self::Arrow => "Arrow",
            Self::Avro => "Avro",
        }
    }

    fn check_columns(&self, schema: &SchemaRef, partition_columns: &[String]) -> Result<()> {
        match self {
            Self::Parquet { options, .. } => {
                check_parquet_columns(schema, partition_columns, options)
            }
            Self::Csv { options } => check_csv_columns(schema, partition_columns, options),
            Self::Json { .. } => check_json_columns(schema, partition_columns),
            Self::Text { .. } => check_text_columns(schema, partition_columns),
            Self::Arrow => check_arrow_columns(schema, partition_columns).map(|_| ()),
            Self::Avro => check_avro_columns(schema, partition_columns).map(|_| ()),
        }
    }
}

/// Writes each input partition to staged listing files in a table directory.
///
/// The input partitioning is kept. Each output partition yields batches of its
/// staged files (or a single empty-partition row) for `FileWriteCommitExec`.
#[derive(Debug)]
pub struct FileWriteExec {
    input: Arc<dyn ExecutionPlan>,
    /// The schema of the data to write, as it was planned.
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    table_path: Path,
    write_id: Uuid,
    partition_columns: Vec<String>,
    sink: FileWriteSink,
    file_suffix: String,
    ordering: Option<LexOrdering>,
    require_ordering: bool,
    explicit_ordering: bool,
    max_open_files_per_task: NonZeroUsize,
    /// The maximum number of rows in each file, or zero when there is no limit.
    max_records_per_file: u64,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl FileWriteExec {
    /// Creates a Parquet [`FileWriteExec`].
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
        partition_columns: Vec<String>,
        options: TableParquetOptions,
        file_suffix: String,
        ordering: Option<LexOrdering>,
        write_sorting_columns: bool,
        max_open_files_per_task: NonZeroUsize,
    ) -> Result<Self> {
        Self::try_new_sink(
            input,
            object_store_url,
            table_path,
            write_id,
            partition_columns,
            FileWriteSink::Parquet {
                options: Box::new(options),
                write_sorting_columns,
            },
            file_suffix,
            ordering,
            write_sorting_columns,
            max_open_files_per_task,
        )
    }

    /// Creates a [`FileWriteExec`] for any [`FileWriteSink`] format.
    #[expect(clippy::too_many_arguments)]
    pub fn try_new_sink(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
        partition_columns: Vec<String>,
        sink: FileWriteSink,
        file_suffix: String,
        ordering: Option<LexOrdering>,
        explicit_ordering: bool,
        max_open_files_per_task: NonZeroUsize,
    ) -> Result<Self> {
        if matches!(input.boundedness(), Boundedness::Unbounded { .. }) {
            return not_impl_err!(
                "{} write does not support unbounded input",
                sink.format_name()
            );
        }
        let schema = input.schema();
        for column in &partition_columns {
            if schema.index_of(column).is_err() {
                return plan_err!("partition column {column} does not exist in schema {schema}");
            }
        }
        sink.check_columns(&schema, &partition_columns)?;
        let require_ordering = ordering.is_some();
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(writer_output_schema()),
                Partitioning::UnknownPartitioning(
                    input.output_partitioning().partition_count().max(1),
                ),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Self {
            input,
            schema,
            object_store_url,
            table_path,
            write_id,
            partition_columns,
            sink,
            file_suffix,
            ordering,
            require_ordering,
            explicit_ordering,
            max_open_files_per_task,
            max_records_per_file: 0,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Returns the plan with the given schema of the data to write, whose
    /// columns must match the columns of the input in the same order.
    pub fn try_with_schema(mut self, schema: SchemaRef) -> Result<Self> {
        self.sink.check_columns(&schema, &self.partition_columns)?;
        self.schema = schema;
        Ok(self)
    }

    /// Returns the plan with the given limit on the rows of each file.
    /// A limit of zero means that there is no limit.
    pub fn with_max_records_per_file(mut self, max_records_per_file: u64) -> Self {
        self.max_records_per_file = max_records_per_file;
        self
    }

    pub fn max_records_per_file(&self) -> u64 {
        self.max_records_per_file
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The schema of the data to write.
    pub fn data_schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn table_path(&self) -> &Path {
        &self.table_path
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    pub fn sink(&self) -> &FileWriteSink {
        &self.sink
    }

    pub fn file_suffix(&self) -> &str {
        &self.file_suffix
    }

    pub fn ordering(&self) -> Option<&LexOrdering> {
        self.ordering.as_ref()
    }

    pub fn explicit_ordering(&self) -> bool {
        self.explicit_ordering
    }

    pub fn write_sorting_columns(&self) -> bool {
        match &self.sink {
            FileWriteSink::Parquet {
                write_sorting_columns,
                ..
            } => *write_sorting_columns,
            _ => false,
        }
    }

    pub fn max_open_files_per_task(&self) -> NonZeroUsize {
        self.max_open_files_per_task
    }

    fn execute_with_builder<B: TaskFactoryBuilder>(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        input: SendableRecordBatchStream,
        publisher: Publisher,
        max_file_size: u64,
        builder: B,
    ) -> SendableRecordBatchStream {
        let task = FileWriteTask {
            publisher,
            table_path: self.table_path.clone(),
            write_id: self.write_id,
            partition,
            partitions: self.properties.partitioning.partition_count(),
            file_suffix: self.file_suffix.clone(),
            partition_columns: self.partition_columns.clone(),
            ordering: self.ordering.clone(),
            part_size: UPLOAD_PART_SIZE,
            max_records_per_file: self.max_records_per_file,
            max_file_size,
            max_open_files: self.max_open_files_per_task.get(),
            context: Arc::clone(&context),
            builder,
        };
        let reservation = MemoryConsumer::new(format!("{}[{partition}]", self.name()))
            .register(context.memory_pool());
        let metrics = FileWriteMetrics::new(&self.metrics, partition);
        let output = write_partition(task, input, reservation, metrics);
        Box::pin(RecordBatchStreamAdapter::new(self.schema(), output))
    }
}

impl DisplayAs for FileWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.table_path)?;
        if !self.partition_columns.is_empty() {
            write!(f, ", partition_by=[{}]", self.partition_columns.join(", "))?;
        }
        Ok(())
    }
}

impl ExecutionPlan for FileWriteExec {
    fn name(&self) -> &str {
        self.sink.exec_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        if !self.require_ordering || self.input.is::<WriterInputExec>() {
            return vec![None];
        }
        vec![self.ordering.clone().map(Into::into)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        let (ordering, require_ordering) = match input.downcast_ref::<WriterInputExec>() {
            Some(writer_input) if !self.explicit_ordering => (
                writer_input.file_ordering().cloned(),
                writer_input.ordering().is_some(),
            ),
            _ => (self.ordering.clone(), self.require_ordering),
        };
        let mut plan = Self::try_new_sink(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.table_path.clone(),
            self.write_id,
            self.partition_columns.clone(),
            self.sink.clone(),
            self.file_suffix.clone(),
            ordering,
            self.explicit_ordering,
            self.max_open_files_per_task,
        )?;
        plan.require_ordering = require_ordering;
        Ok(Arc::new(
            plan.try_with_schema(Arc::clone(&self.schema))?
                .with_max_records_per_file(self.max_records_per_file),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input: SendableRecordBatchStream =
            if partition < self.input.output_partitioning().partition_count() {
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    self.input.execute(partition, Arc::clone(&context))?,
                ))
            } else {
                Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)))
            };
        let publisher = Publisher::try_new(&context, &self.object_store_url)?;
        let max_file_size = file_size_limit(publisher.limits_parts());
        macro_rules! run {
            ($builder:expr) => {{
                let builder = $builder;
                self.execute_with_builder(
                    partition,
                    context,
                    input,
                    publisher,
                    max_file_size,
                    builder,
                )
            }};
        }
        Ok(match &self.sink {
            FileWriteSink::Parquet {
                options,
                write_sorting_columns,
            } => run!(ParquetTaskBuilder::new(
                options.as_ref().clone(),
                self.ordering.clone(),
                *write_sorting_columns,
                UPLOAD_PART_SIZE,
                Arc::clone(context.memory_pool()),
            )),
            FileWriteSink::Csv { options } => run!(CsvTaskBuilder::new(options.as_ref().clone())),
            FileWriteSink::Json { compression } => run!(JsonTaskBuilder::new(*compression)),
            FileWriteSink::Text {
                line_sep,
                compression,
            } => run!(TextTaskBuilder::new(*line_sep, *compression)),
            FileWriteSink::Arrow => run!(ArrowTaskBuilder),
            FileWriteSink::Avro => run!(AvroTaskBuilder),
        })
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
