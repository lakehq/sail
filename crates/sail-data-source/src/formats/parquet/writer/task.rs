// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion_common::Result;
use datafusion_common::config::TableParquetOptions;
use futures::Stream;
use object_store::path::Path;
use uuid::Uuid;

use crate::formats::parquet::writer::file::ParquetTaskBuilder;
use crate::formats::parquet::writer::resources::EncodeLimits;
use crate::listing::staging::Publisher;
use crate::listing::writer::task::{
    FileWriteMetrics, FileWriteTask, write_partition as write_listing_partition,
};

pub(super) type ParquetWriteMetrics = FileWriteMetrics;

pub(super) struct ParquetWriteTask {
    pub(super) publisher: Publisher,
    pub(super) table_path: Path,
    pub(super) write_id: Uuid,
    pub(super) partition: usize,
    pub(super) partitions: usize,
    pub(super) file_suffix: String,
    pub(super) partition_columns: Vec<String>,
    pub(super) options: TableParquetOptions,
    pub(super) ordering: Option<LexOrdering>,
    pub(super) write_sorting_columns: bool,
    pub(super) part_size: usize,
    pub(super) max_records_per_file: u64,
    pub(super) max_file_size: u64,
    pub(super) max_open_files: usize,
    pub(super) context: Arc<TaskContext>,
    pub(super) limits: Arc<EncodeLimits>,
}

pub(super) fn write_partition(
    task: ParquetWriteTask,
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: ParquetWriteMetrics,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    let builder = ParquetTaskBuilder::with_limits(
        task.options,
        task.ordering.clone(),
        task.write_sorting_columns,
        task.part_size,
        Arc::clone(task.context.memory_pool()),
        task.limits,
    );
    let listing_task = FileWriteTask {
        publisher: task.publisher,
        table_path: task.table_path,
        write_id: task.write_id,
        partition: task.partition,
        partitions: task.partitions,
        file_suffix: task.file_suffix,
        partition_columns: task.partition_columns,
        ordering: task.ordering,
        part_size: task.part_size,
        max_records_per_file: task.max_records_per_file,
        max_file_size: task.max_file_size,
        max_open_files: task.max_open_files,
        context: task.context,
        builder,
    };
    write_listing_partition(listing_task, input, reservation, metrics)
}
