// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use sail_system_store::catalog::SystemTable;

use crate::physical_plan::SystemTableExec;
use crate::predicate::{is_column_logical_predicate, is_map_value_logical_predicate};

pub struct SystemTableSource {
    schema: SchemaRef,
    table: SystemTable,
}

#[derive(Debug)]
pub struct SystemTableProvider {
    schema: SchemaRef,
    table: SystemTable,
}

impl SystemTableProvider {
    pub fn new(table: SystemTable) -> Self {
        let schema = table.schema();
        Self { schema, table }
    }
}

#[async_trait::async_trait]
impl TableProvider for SystemTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        SystemTableSource::new(self.table).supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let df_schema = DFSchema::try_from(self.schema.clone())?;
        let physical_filters = filters
            .iter()
            .map(|e| state.create_physical_expr(e.clone(), &df_schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(SystemTableExec::try_new(
            self.table,
            projection.map(|p| p.to_vec()),
            physical_filters,
            limit,
        )?))
    }
}

impl SystemTableSource {
    pub fn new(table: SystemTable) -> Self {
        let schema = table.schema();
        Self { schema, table }
    }

    pub fn table(&self) -> SystemTable {
        self.table
    }
}

impl TableSource for SystemTableSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let columns: &[&str] = match self.table {
            SystemTable::Jobs => &["session_id", "job_id"],
            SystemTable::Metrics => &["timestamp", "name"],
            SystemTable::Stages => &["session_id", "job_id", "stage"],
            SystemTable::Tasks => &["session_id", "job_id", "stage", "partition", "attempt"],
            SystemTable::Options => &["key"],
            SystemTable::Sessions => &["session_id"],
            SystemTable::Workers => &["session_id", "worker_id"],
        };
        filters
            .iter()
            .map(|filter| {
                if self.table == SystemTable::Metrics
                    && is_map_value_logical_predicate(filter, "attributes")?
                {
                    return Ok(TableProviderFilterPushDown::Exact);
                }
                for col in columns {
                    if is_column_logical_predicate(filter, col)? {
                        return Ok(TableProviderFilterPushDown::Exact);
                    }
                }
                Ok(TableProviderFilterPushDown::Unsupported)
            })
            .collect()
    }
}
