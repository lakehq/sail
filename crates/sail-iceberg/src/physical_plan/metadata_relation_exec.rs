// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, exec_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::io::{ManifestReadBudget, load_snapshot_manifest_list_with_budget};
use crate::metadata_relation::{
    IcebergMetadataRelationType, entries, files, manifests, position_deletes,
};
use crate::spec::ManifestFile;
use crate::table::Table;
use crate::table::files::{EntrySelection, manifest_entries};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum MetadataScanSource {
    TableMetadata,
    ManifestEntries {
        groups: Vec<Vec<ManifestFile>>,
        selection: EntrySelection,
    },
}

impl MetadataScanSource {
    fn partition_count(&self) -> usize {
        match self {
            Self::TableMetadata => 1,
            Self::ManifestEntries { groups, .. } => groups.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MetadataRelationScan {
    pub table_url: String,
    pub metadata_location: String,
    pub relation: IcebergMetadataRelationType,
    pub source: MetadataScanSource,
    pub projection: Vec<usize>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub snapshot_id: Option<i64>,
}

/// Reads immutable metadata on the executing worker; the plan contains no result rows.
#[derive(Debug, Clone)]
pub struct IcebergMetadataRelationExec {
    scan: Arc<MetadataRelationScan>,
    table_url: Url,
    original_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl IcebergMetadataRelationExec {
    pub(crate) fn try_new(original_schema: SchemaRef, scan: MetadataRelationScan) -> Result<Self> {
        if !scan.relation.is_supported()
            || scan.metadata_location.is_empty()
            || scan.source.partition_count() == 0
        {
            return plan_err!("Invalid Iceberg metadata relation scan");
        }
        if matches!(scan.source, MetadataScanSource::ManifestEntries { .. })
            != scan.relation.uses_manifest_entry_scan()
        {
            return plan_err!("Iceberg metadata relation does not match its scan source");
        }
        let table_url = Url::parse(&scan.table_url)
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
        let schema = Arc::new(original_schema.project(&scan.projection)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(scan.source.partition_count()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            scan: Arc::new(scan),
            table_url,
            original_schema,
            properties,
        })
    }

    pub fn original_schema(&self) -> &SchemaRef {
        &self.original_schema
    }

    pub fn serialized_scan(&self) -> Result<String> {
        serde_json::to_string(self.scan.as_ref())
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))
    }

    pub fn try_from_serialized(schema: SchemaRef, scan: &str) -> Result<Self> {
        let scan = serde_json::from_str(scan)
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
        Self::try_new(schema, scan)
    }
}

impl DisplayAs for IcebergMetadataRelationExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergMetadataRelationExec: relation={}, partitions={}, projection={:?}",
            self.scan.relation.name(),
            self.scan.source.partition_count(),
            self.scan.projection
        )
    }
}

impl ExecutionPlan for IcebergMetadataRelationExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return plan_err!("Iceberg metadata scan cannot have children");
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.scan.source.partition_count() {
            return exec_err!("Invalid Iceberg metadata scan partition {partition}");
        }
        let scan = Arc::clone(&self.scan);
        let table_url = self.table_url.clone();
        let schema = self.schema();
        let batch_size = context.session_config().batch_size().max(1);
        let stream = async_stream::try_stream! {
            if scan.limit != Some(0) {
                let table = Table::load_with_task_context(
                    &context,
                    table_url,
                    Some(scan.metadata_location.clone()),
                )
                .await?;
                let mut remaining = scan.limit.unwrap_or(usize::MAX);
                if let MetadataScanSource::ManifestEntries { groups, selection } = &scan.source {
                    match scan.relation {
                        IcebergMetadataRelationType::Entries
                        | IcebergMetadataRelationType::AllEntries => {
                            let projection =
                                entries::EntriesProjection::try_new(table.metadata(), &scan.projection)?;
                            'manifests: for manifest in &groups[partition] {
                                let matched = manifest_entries(table.store_context(), manifest)
                                    .await?
                                    .into_iter()
                                    .filter(|entry| selection.matches(entry))
                                    .collect::<Vec<_>>();
                                for chunk in matched.chunks(batch_size) {
                                    let count = chunk.len().min(remaining);
                                    let batch = projection.batch(&chunk[..count])?;
                                    yield batch;
                                    remaining -= count;
                                    if remaining == 0 {
                                        break 'manifests;
                                    }
                                }
                            }
                        }
                        IcebergMetadataRelationType::PositionDeletes => {
                            let projection = position_deletes::PositionDeletesProjection::try_new(
                                table.metadata(),
                                &scan.projection,
                            )?;
                            'manifests: for manifest in &groups[partition] {
                                let matched = manifest_entries(table.store_context(), manifest)
                                    .await?
                                    .into_iter()
                                    .filter(|entry| selection.matches(entry))
                                    .collect::<Vec<_>>();
                                for entry in matched {
                                    let mut batches = projection
                                        .read_file(
                                            table.store_context(),
                                            &entry.data_file,
                                            batch_size,
                                            remaining,
                                        )
                                        .await?;
                                    while let Some(batch) = batches.try_next().await? {
                                        let count = batch.num_rows();
                                        yield batch;
                                        remaining = remaining.saturating_sub(count);
                                        if remaining == 0 {
                                            break 'manifests;
                                        }
                                    }
                                }
                            }
                        }
                        _ => {
                            let projection =
                                files::FilesProjection::try_new(table.metadata(), &scan.projection)?;
                            'manifests: for manifest in &groups[partition] {
                                let matched = manifest_entries(table.store_context(), manifest)
                                    .await?
                                    .into_iter()
                                    .filter(|entry| selection.matches(entry))
                                    .collect::<Vec<_>>();
                                for chunk in matched.chunks(batch_size) {
                                    let count = chunk.len().min(remaining);
                                    let batch = projection.batch(&chunk[..count])?;
                                    yield batch;
                                    remaining -= count;
                                    if remaining == 0 {
                                        break 'manifests;
                                    }
                                }
                            }
                        }
                    }
                } else if scan.relation == IcebergMetadataRelationType::AllManifests {
                    let projection = manifests::AllManifestsProjection::try_new(
                        table.metadata(),
                        &scan.projection,
                    )?;
                    let mut input = ManifestReadBudget::new(u64::MAX, usize::MAX);
                    let mut buffered = Vec::with_capacity(batch_size.min(remaining));
                    'snapshots: for snapshot in &table.metadata().snapshots {
                        let snapshot_id = snapshot.snapshot_id();
                        let list = load_snapshot_manifest_list_with_budget(
                            table.store_context(),
                            snapshot,
                            &mut input,
                        )
                        .await?;
                        for manifest in list.into_entries() {
                            buffered.push((snapshot_id, manifest));
                            remaining -= 1;
                            if buffered.len() >= batch_size || remaining == 0 {
                                yield projection.batch(&buffered)?;
                                buffered.clear();
                                if remaining == 0 {
                                    break 'snapshots;
                                }
                            }
                        }
                    }
                    if !buffered.is_empty() {
                        yield projection.batch(&buffered)?;
                    }
                } else {
                    let batch = scan
                        .relation
                        .record_batch(&table, scan.snapshot_id)
                        .await?
                        .project(&scan.projection)?;
                    let count = batch.num_rows().min(remaining);
                    for offset in (0..count).step_by(batch_size) {
                        yield batch.slice(offset, batch_size.min(count - offset));
                    }
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
