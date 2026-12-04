// SPDX-License-Identifier: Apache-2.0

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::{DFSchema, DFSchemaRef};
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::utils::items::ItemTaker;

/// How a write commits partition metadata to an external file catalog such as AWS Glue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CatalogPartitionWriteMode {
    /// Register newly written partitions while preserving existing ones.
    Append,
    /// Register newly written partitions and drop existing partitions within the static scope
    /// that were not rewritten.
    OverwriteStatic,
    /// Register newly written partitions and overwrite only partitions touched by the write.
    OverwriteDynamic,
}

/// A logical plan node that synchronizes catalog file partitions after a listing file write.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct CatalogPartitionCommitNode {
    input: Arc<LogicalPlan>,
    catalog_table: Vec<String>,
    table_url: String,
    partition_columns: Vec<String>,
    static_partition: Vec<Option<String>>,
    mode: CatalogPartitionWriteMode,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl CatalogPartitionCommitNode {
    pub fn new(
        input: Arc<LogicalPlan>,
        catalog_table: Vec<String>,
        table_url: String,
        partition_columns: Vec<String>,
        static_partition: Vec<Option<String>>,
        mode: CatalogPartitionWriteMode,
    ) -> Self {
        Self {
            input,
            catalog_table,
            table_url,
            partition_columns,
            static_partition,
            mode,
            schema: Arc::new(DFSchema::empty()),
        }
    }

    pub fn catalog_table(&self) -> &[String] {
        &self.catalog_table
    }

    pub fn table_url(&self) -> &str {
        &self.table_url
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    pub fn static_partition(&self) -> &[Option<String>] {
        &self.static_partition
    }

    pub fn mode(&self) -> CatalogPartitionWriteMode {
        self.mode
    }
}

impl UserDefinedLogicalNodeCore for CatalogPartitionCommitNode {
    fn name(&self) -> &str {
        "CatalogPartitionCommit"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "{}: table={}, mode={:?}",
            self.name(),
            self.catalog_table.join("."),
            self.mode
        )
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> datafusion_common::Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            catalog_table: self.catalog_table.clone(),
            table_url: self.table_url.clone(),
            partition_columns: self.partition_columns.clone(),
            static_partition: self.static_partition.clone(),
            mode: self.mode,
            schema: Arc::clone(&self.schema),
        })
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        None
    }
}
