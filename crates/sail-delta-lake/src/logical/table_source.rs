// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableSource};
use sail_common_datafusion::datasource::MergeCapableSource;

use crate::DeltaResult;
use crate::datasource::file_metadata::{FileMetadataField, METADATA, metadata_field};
use crate::datasource::{DeltaScanConfig, df_logical_schema, get_pushdown_filters};
use crate::delta_log::LogStoreRef;
use crate::schema::attach_column_mapping_metadata;
use crate::spec::ColumnMappingMode;
use crate::table::DeltaSnapshot;

#[derive(Clone, Default)]
pub(crate) enum DeltaFileSelection {
    #[default]
    Snapshot,
    Selected(Arc<[usize]>),
}

impl std::fmt::Debug for DeltaFileSelection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Snapshot => f.write_str("Snapshot"),
            Self::Selected(indices) => f
                .debug_struct("Selected")
                .field("file_count", &indices.len())
                .finish(),
        }
    }
}

/// Logical-only Delta table source used in DataFusion logical plans.
///
/// This avoids coupling logical planning / optimization with `TableProvider::scan`
/// behavior. Physical planning is handled by rewriting scans to an extension node.
#[derive(Clone)]
pub struct DeltaTableSource {
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    config: DeltaScanConfig,
    schema: SchemaRef,
    file_selection: DeltaFileSelection,
    /// Index snapshots materialized during scan planning for catalog DDL invalidation.
    pub(crate) catalog_table: Option<(String, Vec<String>)>,
    /// Only live reads reload and validate their snapshot across statements.
    pub(crate) reuse_replay_batches: bool,
    /// Necessary conditions for candidate files, never pushed into Parquet.
    pub(crate) file_predicates: Vec<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct DeltaMetadataAggregateSource {
    pub table: DeltaTableSource,
    pub filters: Vec<Expr>,
    pub group_columns: Vec<String>,
    pub schema: SchemaRef,
}

impl TableSource for DeltaMetadataAggregateSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl std::fmt::Debug for DeltaTableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaTableSource")
            .field("snapshot_version", &self.snapshot.version())
            .field("config", &self.config)
            .field("file_selection", &self.file_selection)
            .field(
                "schema_fields",
                &self
                    .schema
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl DeltaTableSource {
    pub fn try_new(
        snapshot: Arc<DeltaSnapshot>,
        log_store: LogStoreRef,
        mut config: DeltaScanConfig,
    ) -> DeltaResult<Self> {
        snapshot.ensure_data_read_supported()?;
        // Logical and physical scans must expose the same column mapping metadata.
        if let Some(requested) = config.schema.as_ref()
            && snapshot.effective_column_mapping_mode() != ColumnMappingMode::None
        {
            config.schema = Some(Arc::new(attach_column_mapping_metadata(
                requested.as_ref(),
                snapshot.schema(),
            )));
        }
        let schema = df_logical_schema(
            snapshot.as_ref(),
            &config.file_column_name,
            &config.row_index_column_name,
            &config.commit_version_column_name,
            &config.commit_timestamp_column_name,
            config.schema.clone(),
        )?;
        Ok(Self {
            snapshot,
            log_store,
            config,
            schema,
            file_selection: DeltaFileSelection::Snapshot,
            catalog_table: None,
            reuse_replay_batches: false,
            file_predicates: vec![],
        })
    }

    pub(super) fn with_row_tracking(&self, columns: &Option<(String, String)>) -> Self {
        let mut table = self.clone();
        table.schema = table
            .config
            .enable_row_tracking(&self.snapshot, &self.schema, columns);
        table
    }

    pub(crate) fn with_file_metadata(&self, metadata: Vec<FileMetadataField>) -> Self {
        let mut table = self.clone();
        let mut schema = table.schema.as_ref().clone();
        let mut fields = schema.fields.to_vec();
        if !table.config.file_metadata.is_empty() {
            fields.pop();
        }
        fields.push(metadata_field(METADATA, &metadata));
        schema.fields = fields.into();
        table.schema = Arc::new(schema);
        table.config.file_metadata = metadata;
        table
    }

    /// Narrow the hidden struct on this query's scan after its expressions
    /// have been bound. A declared user column is never eligible for pruning.
    pub fn project_file_metadata(
        &self,
        children: &std::collections::HashSet<String>,
    ) -> Option<Self> {
        let selected = self
            .config
            .file_metadata
            .iter()
            .copied()
            .filter(|field| children.contains(field.name()))
            .collect::<Vec<_>>();
        (!selected.is_empty() && selected.len() < self.config.file_metadata.len())
            .then(|| self.with_file_metadata(selected))
    }

    pub fn has_file_metadata(&self) -> bool {
        !self.config.file_metadata.is_empty()
    }

    pub fn snapshot(&self) -> &Arc<DeltaSnapshot> {
        &self.snapshot
    }

    pub fn log_store(&self) -> &LogStoreRef {
        &self.log_store
    }

    pub fn config(&self) -> &DeltaScanConfig {
        &self.config
    }

    pub(crate) fn file_selection(&self) -> &DeltaFileSelection {
        &self.file_selection
    }

    pub(crate) fn try_select_files(&self, indices: Vec<usize>) -> DeltaResult<Self> {
        if !self.snapshot.load_config().require_files {
            return Err(crate::spec::DeltaError::generic(
                "Delta file selection requires an eagerly loaded snapshot",
            ));
        }
        let mut previous = None;
        for &index in &indices {
            if index >= self.snapshot.adds().len() {
                return Err(crate::spec::DeltaError::generic(format!(
                    "Delta file selection index {index} is out of range"
                )));
            }
            if previous.is_some_and(|previous| previous >= index) {
                return Err(crate::spec::DeltaError::generic(
                    "Delta file selection indices must be sorted and unique",
                ));
            }
            previous = Some(index);
        }
        let mut source = self.clone();
        source.file_selection = DeltaFileSelection::Selected(indices.into());
        Ok(source)
    }
}

impl TableSource for DeltaTableSource {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn supports_filters_pushdown(
        &self,
        filter: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let partition_cols = self.snapshot.metadata().partition_columns().as_slice();
        let mut pushdown = get_pushdown_filters(filter, partition_cols);
        if !self.config.file_metadata.is_empty() {
            for (expr, mode) in filter.iter().zip(&mut pushdown) {
                if expr.column_refs().iter().any(|col| col.name == METADATA) {
                    *mode = TableProviderFilterPushDown::Unsupported;
                }
            }
        }
        Ok(pushdown)
    }
}

impl MergeCapableSource for DeltaTableSource {
    fn file_column_name(&self) -> Option<&str> {
        self.config.file_column_name.as_deref()
    }

    fn with_file_column(&self, name: &str) -> Result<Arc<dyn TableSource>> {
        let mut new_config = self.config.clone();
        new_config.file_column_name = Some(name.to_string());
        let mut new_source = DeltaTableSource::try_new(
            Arc::clone(&self.snapshot),
            self.log_store.clone(),
            new_config,
        )
        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        new_source.catalog_table = self.catalog_table.clone();
        new_source.file_selection = self.file_selection.clone();
        new_source.file_predicates = self.file_predicates.clone();
        Ok(Arc::new(new_source))
    }

    fn row_index_column_name(&self) -> Option<&str> {
        self.config.row_index_column_name.as_deref()
    }

    fn with_row_index_column(&self, name: &str) -> Result<Arc<dyn TableSource>> {
        let mut new_config = self.config.clone();
        new_config.row_index_column_name = Some(name.to_string());
        let mut new_source = DeltaTableSource::try_new(
            Arc::clone(&self.snapshot),
            self.log_store.clone(),
            new_config,
        )
        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        new_source.catalog_table = self.catalog_table.clone();
        new_source.file_selection = self.file_selection.clone();
        new_source.file_predicates = self.file_predicates.clone();
        Ok(Arc::new(new_source))
    }
}
