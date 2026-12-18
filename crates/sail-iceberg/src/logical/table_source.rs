// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Constraints, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableSource};
use sail_common_datafusion::datasource::MergeCapableSource;

use crate::datasource::changelog::IcebergChangelogScan;
use crate::datasource::scan::{IcebergScan, IcebergScanPlan};

#[derive(Clone)]
pub struct IcebergTableSource {
    scan: Arc<IcebergScan>,
    prepared: Option<Arc<IcebergScanPlan>>,
}

impl std::fmt::Debug for IcebergTableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergTableSource")
            .field("table_uri", &self.scan.table_uri())
            .field(
                "schema_fields",
                &self
                    .scan
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl IcebergTableSource {
    pub fn new(scan: Arc<IcebergScan>) -> Self {
        Self {
            scan,
            prepared: None,
        }
    }

    /// Preserve file provenance without invalidating the prepared file selection.
    pub fn with_input_file_metadata_required(&self) -> Self {
        if self.scan.input_file_metadata_required() {
            return self.clone();
        }
        Self {
            scan: Arc::new(
                self.scan
                    .as_ref()
                    .clone()
                    .with_input_file_metadata_required(),
            ),
            prepared: self.prepared.clone(),
        }
    }

    pub fn scan(&self) -> &Arc<IcebergScan> {
        &self.scan
    }
    pub(crate) fn prepare(&self, planned: Arc<IcebergScanPlan>) -> Self {
        Self {
            scan: Arc::clone(&self.scan),
            prepared: Some(planned),
        }
    }

    pub(crate) fn prepared(
        &self,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Option<Arc<IcebergScanPlan>> {
        self.prepared
            .as_ref()
            .filter(|planned| planned.matches(filters, limit))
            .cloned()
    }
}

impl MergeCapableSource for IcebergTableSource {
    fn file_column_name(&self) -> Option<&str> {
        self.scan.file_column_name()
    }

    fn row_index_column_name(&self) -> Option<&str> {
        self.scan.row_index_column_name()
    }

    fn with_file_column(&self, name: &str) -> Result<Arc<dyn TableSource>> {
        Ok(Arc::new(Self::new(Arc::new(
            self.scan.as_ref().clone().with_file_column(name)?,
        ))))
    }

    fn with_row_index_column(&self, name: &str) -> Result<Arc<dyn TableSource>> {
        Ok(Arc::new(Self::new(Arc::new(
            self.scan.as_ref().clone().with_row_index_column(name)?,
        ))))
    }
}

impl TableSource for IcebergTableSource {
    fn schema(&self) -> SchemaRef {
        self.scan.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.scan.constraints()
    }

    fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.scan.supports_filters_pushdown(filter)
    }
}

#[derive(Clone)]
pub struct IcebergChangelogTableSource {
    scan: Arc<IcebergChangelogScan>,
}

impl std::fmt::Debug for IcebergChangelogTableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergChangelogTableSource")
            .field("table_uri", &self.scan.table_uri())
            .field(
                "schema_fields",
                &self
                    .scan
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl IcebergChangelogTableSource {
    pub fn new(scan: Arc<IcebergChangelogScan>) -> Self {
        Self { scan }
    }

    pub fn scan(&self) -> &Arc<IcebergChangelogScan> {
        &self.scan
    }
}

impl TableSource for IcebergChangelogTableSource {
    fn schema(&self) -> SchemaRef {
        self.scan.schema()
    }

    fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Unsupported; filter.len()])
    }
}
