// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{
    DFSchema, DFSchemaRef, Result, TableReference, plan_datafusion_err, plan_err,
};
use datafusion::execution::TaskContext;
use datafusion_expr::{Expr, Extension, LogicalPlan, TableScanBuilder, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::datasource::SourceInfo;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureCall, LakeProcedureInvocation, LakeProcedureValue,
};
use url::Url;

use super::arguments::optional_i64;
use super::descriptor::IcebergProcedureType;
use super::rewrite_data_files::RewriteStatisticsMode;
use super::snapshot::operation::PreparedSnapshotOperation;
use crate::datasource::IcebergScan;
use crate::io::StoreContext;
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::logical::IcebergTableSource;
use crate::physical_plan::write_location::resolve_metadata_directory;
use crate::spec::{
    SnapshotReference, SnapshotRetention, TableMetadata, TableRequirement, TableUpdate,
};

#[cfg(test)]
pub(crate) mod alpha;
#[cfg(not(test))]
mod alpha;
pub(crate) mod avro;
pub(crate) mod partition;
pub(crate) mod table;

use table::{PrecomputedTableStats, table_stats_sketch_schema};
pub use table::{TableStatsColumnSpec, TableStatsPlan};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub(crate) struct IcebergTableStatsNode {
    input: LogicalPlan,
    #[educe(PartialOrd(ignore))]
    columns: Vec<TableStatsColumnSpec>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl IcebergTableStatsNode {
    pub(crate) fn try_new(input: LogicalPlan, columns: Vec<TableStatsColumnSpec>) -> Result<Self> {
        if columns.is_empty() {
            return plan_err!("IcebergTableStats requires at least one column");
        }
        let schema = DFSchemaRef::new(DFSchema::try_from(table_stats_sketch_schema())?);
        Ok(Self {
            input,
            columns,
            schema,
        })
    }

    pub(crate) fn columns(&self) -> &[TableStatsColumnSpec] {
        &self.columns
    }
}

impl UserDefinedLogicalNodeCore for IcebergTableStatsNode {
    fn name(&self) -> &str {
        "IcebergTableStats"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "IcebergTableStats: columns={}", self.columns.len())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() {
            return plan_err!("IcebergTableStats does not accept expressions");
        }
        let [input]: [LogicalPlan; 1] = inputs
            .try_into()
            .map_err(|_| plan_datafusion_err!("IcebergTableStats requires exactly one input"))?;
        Ok(Self {
            input,
            columns: self.columns.clone(),
            schema: Arc::clone(&self.schema),
        })
    }
}

pub(super) async fn plan_table_stats(
    session: &dyn Session,
    info: SourceInfo,
    call: &LakeProcedureCall,
) -> Result<Option<(LogicalPlan, TableStatsPlan)>> {
    let ComputeStats::Table {
        snapshot_id,
        columns,
    } = ComputeStats::new(IcebergProcedureType::ComputeTableStats, &call.invocation)?
    else {
        return plan_err!("Expected compute_table_stats invocation");
    };
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let Some(id) = snapshot_id.or_else(|| metadata.current_snapshot().map(|s| s.snapshot_id()))
    else {
        return Ok(None);
    };
    let snapshot = metadata
        .snapshots
        .iter()
        .find(|s| s.snapshot_id() == id)
        .ok_or_else(|| plan_datafusion_err!("Snapshot not found: {id}"))?;
    let schema = match snapshot.schema_id() {
        Some(schema_id) => metadata
            .schemas
            .iter()
            .find(|schema| schema.schema_id() == schema_id),
        None => metadata.current_schema(),
    }
    .ok_or_else(|| plan_datafusion_err!("Missing schema for snapshot {id}"))?;
    let selected = table::select_columns(schema, columns.as_deref())?;
    let mut scan = IcebergScan::new(
        table.table_url(),
        schema.clone(),
        snapshot.clone(),
        metadata.partition_specs.clone(),
        metadata.default_spec_id,
    )?;
    scan.set_table_metadata(metadata)?;
    let projection: Vec<usize> = selected
        .iter()
        .map(|col| scan.schema().index_of(&col.root_column))
        .collect::<std::result::Result<BTreeSet<_>, _>>()?
        .into_iter()
        .collect();
    let field_ids: Vec<i32> = selected.iter().map(|col| col.field_id).collect();
    let scan_plan = LogicalPlan::TableScan(
        TableScanBuilder::new(
            TableReference::bare("iceberg_table_stats_scan"),
            Arc::new(IcebergTableSource::new(Arc::new(scan))),
        )
        .with_projection(Some(projection))
        .build()?,
    );
    let worker_plan = LogicalPlan::Extension(Extension {
        node: Arc::new(IcebergTableStatsNode::try_new(scan_plan, selected)?),
    });
    Ok(Some((
        worker_plan,
        TableStatsPlan {
            snapshot_id: id,
            sequence_number: snapshot.sequence_number(),
            field_ids,
        },
    )))
}

pub(crate) enum ComputeStats {
    Table {
        snapshot_id: Option<i64>,
        columns: Option<Vec<String>>,
    },
    PrecomputedTable(PrecomputedTableStats),
    RewriteRefresh {
        snapshot_id: i64,
        mode: RewriteStatisticsMode,
        cached: Option<PrecomputedTableStats>,
    },
    Partition {
        snapshot_id: Option<i64>,
    },
}

impl ComputeStats {
    pub(super) fn new(
        kind: IcebergProcedureType,
        invocation: &LakeProcedureInvocation,
    ) -> Result<Self> {
        let snapshot_id = optional_i64(invocation, "snapshot_id")?;
        if kind == IcebergProcedureType::ComputePartitionStats {
            return Ok(Self::Partition { snapshot_id });
        }
        let columns = match invocation.argument("columns") {
            None | Some(LakeProcedureValue::Null) => None,
            Some(LakeProcedureValue::StringArray(names)) => {
                if names.is_empty() {
                    return plan_err!("Columns cannot be null/empty");
                }
                Some(
                    names
                        .iter()
                        .cloned()
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| plan_datafusion_err!("Column names cannot be null"))?,
                )
            }
            _ => return plan_err!("Expected an array of column names"),
        };
        Ok(Self::Table {
            snapshot_id,
            columns,
        })
    }

    pub(crate) fn guard_catalog_commit(
        &self,
        metadata: &TableMetadata,
        requirements: &mut Vec<TableRequirement>,
        updates: &mut Vec<TableUpdate>,
    ) {
        let id = match self {
            Self::Table {
                snapshot_id: Some(id),
                ..
            }
            | Self::Partition {
                snapshot_id: Some(id),
            }
            | Self::RewriteRefresh {
                snapshot_id: id, ..
            } => *id,
            Self::PrecomputedTable(stats) => stats.snapshot_id,
            _ => return,
        };
        if let Some((name, _)) = metadata.refs.iter().find(|(_, r)| r.snapshot_id == id) {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: Some(id),
            });
        } else {
            // REST has no snapshot-exists requirement. Setting a temporary tag validates the
            // historical snapshot inside the same atomic commit, including for v1 tables.
            let name = format!("sail-stats-{}", uuid::Uuid::new_v4());
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: None,
            });
            updates.push(TableUpdate::SetSnapshotRef {
                ref_name: name.clone(),
                reference: SnapshotReference {
                    snapshot_id: id,
                    retention: SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                },
            });
            updates.push(TableUpdate::RemoveSnapshotRef { ref_name: name });
        }
    }

    pub(crate) async fn prepare(
        &mut self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &Url,
        metadata: &TableMetadata,
        schema: SchemaRef,
    ) -> Result<PreparedSnapshotOperation> {
        let mut prepared = PreparedSnapshotOperation {
            changed: false,
            requirements: vec![],
            updates: vec![],
            staged_files: vec![],
            output: RecordBatch::new_empty(schema.clone()),
        };
        let id = match self {
            Self::PrecomputedTable(stats) => stats.snapshot_id,
            Self::RewriteRefresh { snapshot_id, .. } => *snapshot_id,
            Self::Table { snapshot_id, .. } | Self::Partition { snapshot_id } => {
                let Some(id) =
                    snapshot_id.or_else(|| metadata.current_snapshot().map(|s| s.snapshot_id()))
                else {
                    return Ok(prepared);
                };
                // Keep the selected snapshot across optimistic commit retries.
                *snapshot_id = Some(id);
                id
            }
        };
        let snapshot = metadata
            .snapshots
            .iter()
            .find(|s| s.snapshot_id() == id)
            .ok_or_else(|| plan_datafusion_err!("Snapshot not found: {id}"))?;
        let directory = resolve_metadata_directory(&metadata.properties, table_url)?;
        let metadata_path = |filename: &str| -> Result<String> {
            match &directory {
                // Statistics are stored as URIs. Keep their local path escapes.
                Some(url) => url
                    .join(filename)
                    .map(|url| url.to_string())
                    .map_err(|error| plan_datafusion_err!("Invalid metadata path: {error}")),
                None => crate::table::metadata_loader::relative_metadata_location(
                    table_url,
                    &format!("metadata/{filename}"),
                ),
            }
        };
        let (update, bytes, path) = match self {
            Self::PrecomputedTable(stats) => {
                let filename = format!("{id}-{}.stats", uuid::Uuid::new_v4());
                let path = metadata_path(&filename)?;
                let (file, bytes) = stats
                    .to_statistics_file(ctx, store, metadata, path.clone())
                    .await?;
                (TableUpdate::SetStatistics { statistics: file }, bytes, path)
            }
            Self::Table { columns, .. } => {
                let filename = format!("{id}-{}.stats", uuid::Uuid::new_v4());
                let path = metadata_path(&filename)?;
                let (file, bytes) = table::compute(
                    ctx,
                    store,
                    table_url,
                    metadata,
                    snapshot,
                    columns.as_deref(),
                    path.clone(),
                )
                .await?;
                (TableUpdate::SetStatistics { statistics: file }, bytes, path)
            }
            Self::RewriteRefresh { mode, cached, .. } => {
                let Some((file, bytes)) = table::prepare_rewrite_refresh(
                    ctx, store, table_url, metadata, snapshot, *mode, cached,
                )
                .await?
                else {
                    return Ok(prepared);
                };
                let path = file.statistics_path.clone();
                (TableUpdate::SetStatistics { statistics: file }, bytes, path)
            }
            Self::Partition { .. } => {
                if let Some(file) = metadata
                    .partition_statistics
                    .iter()
                    .find(|file| file.snapshot_id == id)
                {
                    prepared.output = output(schema, &file.statistics_path)?;
                    return Ok(prepared);
                }
                let Some((bytes, format)) =
                    partition::compute(store, metadata, snapshot, ctx).await?
                else {
                    return Ok(prepared);
                };
                let filename = format!("partition-stats-{id}-{}.{format}", uuid::Uuid::new_v4());
                let path = metadata_path(&filename)?;
                let file = crate::spec::PartitionStatisticsFile {
                    snapshot_id: id,
                    statistics_path: path.clone(),
                    file_size_in_bytes: bytes.len() as i64,
                };
                (
                    TableUpdate::SetPartitionStatistics {
                        partition_statistics: file,
                    },
                    bytes,
                    path,
                )
            }
        };
        super::expire_snapshots::checked_metadata_path(store, table_url, &path)?;
        prepared.changed = true;
        prepared.updates.push(update);
        prepared.staged_files.push((path.clone(), bytes));
        prepared.output = output(schema, &path)?;
        Ok(prepared)
    }
}

fn output(schema: SchemaRef, path: &str) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![path]))],
    )?)
}
