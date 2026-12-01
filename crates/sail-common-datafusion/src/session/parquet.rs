// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use crate::extension::SessionExtension;

/// The values of the Parquet write options that a write uses
/// when the write does not set the options.
#[derive(Debug)]
pub struct ParquetWriteConfig {
    max_open_files_per_task: NonZeroUsize,
    max_records_per_file: i64,
    write_success_file: bool,
    single_writer_task: bool,
}

impl ParquetWriteConfig {
    pub fn new(max_open_files_per_task: NonZeroUsize) -> Self {
        Self {
            max_open_files_per_task,
            max_records_per_file: 0,
            write_success_file: true,
            single_writer_task: false,
        }
    }

    /// Sets whether a write completes with a `_SUCCESS` file.
    pub fn with_write_success_file(mut self, write_success_file: bool) -> Self {
        self.write_success_file = write_success_file;
        self
    }

    /// Whether a write completes with a `_SUCCESS` file.
    pub fn write_success_file(&self) -> bool {
        self.write_success_file
    }

    /// Sets whether one task writes the data of a write when neither the query
    /// nor partition columns define how the data is divided among tasks.
    pub fn with_single_writer_task(mut self, single_writer_task: bool) -> Self {
        self.single_writer_task = single_writer_task;
        self
    }

    /// Whether one task writes the data of a write when neither the query
    /// nor partition columns define how the data is divided among tasks.
    pub fn single_writer_task(&self) -> bool {
        self.single_writer_task
    }

    /// Sets the limit on the rows of each file.
    pub fn with_max_records_per_file(mut self, max_records_per_file: i64) -> Self {
        self.max_records_per_file = max_records_per_file;
        self
    }

    /// The maximum number of rows in each file.
    /// There is no limit when the value is zero or negative.
    pub fn max_records_per_file(&self) -> i64 {
        self.max_records_per_file
    }

    /// The maximum number of files that one write task keeps open
    /// when the data is written with partition columns.
    pub fn max_open_files_per_task(&self) -> NonZeroUsize {
        self.max_open_files_per_task
    }
}

impl SessionExtension for ParquetWriteConfig {
    fn name() -> &'static str {
        "ParquetWriteConfig"
    }
}
