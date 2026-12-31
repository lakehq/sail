// SPDX-License-Identifier: Apache-2.0

use std::fmt::Formatter;
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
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
use datafusion_common::config::TableParquetOptions;
use datafusion_common::{Result, internal_err, not_impl_err, plan_err};
use object_store::path::Path;
use sail_physical_plan::writer_input::WriterInputExec;
use uuid::Uuid;

use crate::formats::parquet::writer::file::{
    build_writer_properties_builder, check_encoding_compatibility,
};
use crate::formats::parquet::writer::partition::check_partition_column;
use crate::formats::parquet::writer::resources::EncodeLimits;
use crate::formats::parquet::writer::schema::{check_file_columns, file_schema};
use crate::formats::parquet::writer::task::{
    ParquetWriteMetrics, ParquetWriteTask, write_partition,
};
use crate::listing::commit::writer_output_schema;
use crate::listing::staging::Publisher;

/// The size in bytes of the parts in which a file is uploaded.
const UPLOAD_PART_SIZE: usize = 10 * 1024 * 1024;

/// The largest number of parts of a multipart upload that object stores accept.
/// This is the limit of Amazon S3 and Google Cloud Storage.
const MAX_UPLOAD_PARTS: u64 = 10_000;

/// Returns the byte threshold (90% of `MAX_UPLOAD_PARTS * UPLOAD_PART_SIZE`, leaving
/// headroom for in-flight row groups) at which a task rolls to a new file on stores
/// with a multipart part limit, or `0` (unlimited) on stores without one.
pub(super) fn file_size_limit(limits_parts: bool) -> u64 {
    if limits_parts {
        UPLOAD_PART_SIZE as u64 * (MAX_UPLOAD_PARTS / 10 * 9)
    } else {
        0
    }
}

/// Checks that the columns of the schema can be written to Parquet files,
/// and the partition columns among them in the names of directories.
fn check_columns(
    schema: &SchemaRef,
    partition_columns: &[String],
    options: &TableParquetOptions,
) -> Result<()> {
    let (partition, file): (Vec<_>, Vec<_>) = schema
        .fields()
        .iter()
        .map(|field| field.as_ref())
        .partition(|field| partition_columns.contains(field.name()));
    partition.into_iter().try_for_each(check_partition_column)?;
    check_file_columns(file.iter().copied())?;
    let props = build_writer_properties_builder(options, None)?.build();
    if !file.is_empty()
        && (options.global.encoding.is_some()
            || options
                .column_specific_options
                .values()
                .any(|col| col.encoding.is_some()))
    {
        let file_only = Arc::new(Schema::new(file.into_iter().cloned().collect::<Vec<_>>()));
        let storage = super::spark::spark_footer(&file_only).and_then(|(_, storage)| storage);
        check_encoding_compatibility(&props, &file_schema(storage.as_ref().unwrap_or(&file_only)))?;
    }
    Ok(())
}

/// Writes each input partition to Parquet files in a table directory.
///
/// The input partitioning is kept. Each output partition yields batches of its
/// staged files (or a single empty-partition row) for `FileWriteCommitExec`.
#[derive(Debug)]
pub struct ParquetWriteExec {
    input: Arc<dyn ExecutionPlan>,
    /// The schema of the data to write, as it was planned.
    /// The schema of the input can differ from it in the metadata of fields
    /// when the plan has been decoded on a worker, and the input can have
    /// the values of dictionaries in place of the dictionaries.
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    table_path: Path,
    write_id: Uuid,
    partition_columns: Vec<String>,
    partition_time_zone: Option<String>,
    partition_ansi_mode: bool,
    options: TableParquetOptions,
    file_suffix: String,
    ordering: Option<LexOrdering>,
    require_ordering: bool,
    write_sorting_columns: bool,
    max_open_files_per_task: NonZeroUsize,
    /// The maximum number of rows in each file, or zero when there is no limit.
    max_records_per_file: u64,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ParquetWriteExec {
    /// Creates the plan.
    ///
    /// `ordering` is the ordering that each input partition must have.
    /// It is recorded in the file metadata when `write_sorting_columns` is set.
    /// `max_open_files_per_task` is the number of files that each task keeps open
    /// at the same time when the data has partition columns.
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
        if matches!(input.boundedness(), Boundedness::Unbounded { .. }) {
            return not_impl_err!("Parquet write does not support unbounded input");
        }
        let schema = input.schema();
        for column in &partition_columns {
            if schema.index_of(column).is_err() {
                return plan_err!("partition column {column} does not exist in schema {schema}");
            }
        }
        check_columns(&schema, &partition_columns, &options)?;
        let require_ordering = ordering.is_some();
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(writer_output_schema()),
                // The plan has at least one partition, so that a table is written
                // for an input without partitions in the same way as for an empty input.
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
            partition_time_zone: None,
            partition_ansi_mode: true,
            options,
            file_suffix,
            ordering,
            require_ordering,
            write_sorting_columns,
            max_open_files_per_task,
            max_records_per_file: 0,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Returns the plan with the given schema of the data to write, whose
    /// columns must match the columns of the input in the same order.
    pub fn try_with_schema(mut self, schema: SchemaRef) -> Result<Self> {
        check_columns(&schema, &self.partition_columns, &self.options)?;
        self.schema = schema;
        Ok(self)
    }

    pub fn with_partition_format(mut self, zone: Option<String>, ansi_mode: bool) -> Self {
        self.partition_time_zone = zone;
        self.partition_ansi_mode = ansi_mode;
        self
    }

    pub fn partition_ansi_mode(&self) -> bool {
        self.partition_ansi_mode
    }

    pub fn partition_time_zone(&self) -> Option<&str> {
        self.partition_time_zone.as_deref()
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

    pub fn options(&self) -> &TableParquetOptions {
        &self.options
    }

    pub fn file_suffix(&self) -> &str {
        &self.file_suffix
    }

    pub fn ordering(&self) -> Option<&LexOrdering> {
        self.ordering.as_ref()
    }

    pub fn write_sorting_columns(&self) -> bool {
        self.write_sorting_columns
    }

    pub fn max_open_files_per_task(&self) -> NonZeroUsize {
        self.max_open_files_per_task
    }
}

impl DisplayAs for ParquetWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.table_path)?;
        if !self.partition_columns.is_empty() {
            write!(f, ", partition_by=[{}]", self.partition_columns.join(", "))?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ParquetWriteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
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
            Some(writer_input) if !self.write_sorting_columns => (
                writer_input.file_ordering().cloned(),
                writer_input.ordering().is_some(),
            ),
            _ => (self.ordering.clone(), self.require_ordering),
        };
        let mut plan = Self::try_new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.table_path.clone(),
            self.write_id,
            self.partition_columns.clone(),
            self.options.clone(),
            self.file_suffix.clone(),
            ordering,
            self.write_sorting_columns,
            self.max_open_files_per_task,
        )?;
        plan.require_ordering = require_ordering;
        Ok(Arc::new(
            plan.try_with_schema(Arc::clone(&self.schema))?
                .with_partition_format(self.partition_time_zone.clone(), self.partition_ansi_mode)
                .with_max_records_per_file(self.max_records_per_file),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // The task writes the data with the schema of its input stream,
        // which is the planned schema.
        let input: SendableRecordBatchStream =
            if partition < self.input.output_partitioning().partition_count() {
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    self.input.execute(partition, Arc::clone(&context))?,
                ))
            } else {
                Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)))
            };
        let publisher =
            Publisher::try_new_for_path(&context, &self.object_store_url, &self.table_path)?;
        let max_file_size = file_size_limit(publisher.limits_parts());
        let task = ParquetWriteTask {
            publisher,
            table_path: self.table_path.clone(),
            write_id: self.write_id,
            partition,
            partitions: self.properties.partitioning.partition_count(),
            file_suffix: self.file_suffix.clone(),
            partition_columns: self.partition_columns.clone(),
            partition_time_zone: self.partition_time_zone.clone(),
            partition_ansi_mode: self.partition_ansi_mode,
            options: self.options.clone(),
            ordering: self.ordering.clone(),
            write_sorting_columns: self.write_sorting_columns,
            part_size: UPLOAD_PART_SIZE,
            max_records_per_file: self.max_records_per_file,
            max_file_size,
            max_open_files: self.max_open_files_per_task.get(),
            context: Arc::clone(&context),
            limits: EncodeLimits::of_process(),
        };
        let reservation = MemoryConsumer::new(format!("{}[{partition}]", self.name()))
            .register(context.memory_pool());
        let metrics = ParquetWriteMetrics::new(&self.metrics, partition);
        let output = write_partition(task, input, reservation, metrics);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            output,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
