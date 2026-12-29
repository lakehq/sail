// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray, new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};

use super::files::{projected_partition, u64_to_i64, unified_partition_type};
use super::time::timestamp_micros;
use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::spec::{DataContentType, TableMetadata, Type};
use crate::table::Table;
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, manifest_entries, scan_manifests,
};

pub(crate) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let partition_type = unified_partition_type(metadata, false)?;
    let mut fields = Vec::with_capacity(11);
    if !partition_type.fields().is_empty() {
        fields.push(Field::new(
            "partition",
            iceberg_type_to_arrow(&Type::Struct(partition_type))?,
            false,
        ));
        fields.push(Field::new("spec_id", DataType::Int32, false));
    }
    fields.extend([
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_count", DataType::Int32, false),
        Field::new("total_data_file_size_in_bytes", DataType::Int64, false),
        Field::new("position_delete_record_count", DataType::Int64, false),
        Field::new("position_delete_file_count", DataType::Int32, false),
        Field::new("equality_delete_record_count", DataType::Int64, false),
        Field::new("equality_delete_file_count", DataType::Int32, false),
        Field::new(
            "last_updated_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("last_updated_snapshot_id", DataType::Int64, true),
    ]);
    Ok(Arc::new(ArrowSchema::new(fields)))
}

#[derive(Default)]
struct PartitionMetrics {
    spec_id: i32,
    record_count: i64,
    file_count: i32,
    total_data_file_size_in_bytes: i64,
    position_delete_record_count: i64,
    position_delete_file_count: i32,
    equality_delete_record_count: i64,
    equality_delete_file_count: i32,
    last_updated_at_ms: Option<i64>,
    last_updated_snapshot_id: Option<i64>,
}

impl PartitionMetrics {
    fn update_timestamp(
        &mut self,
        file_spec_id: i32,
        snapshot_id: Option<i64>,
        snapshot_times: &HashMap<i64, i64>,
    ) {
        let Some(sid) = snapshot_id else {
            return;
        };
        let Some(&ts_ms) = snapshot_times.get(&sid) else {
            return;
        };
        if self
            .last_updated_at_ms
            .is_none_or(|current| ts_ms > current)
        {
            self.spec_id = file_spec_id;
            self.last_updated_at_ms = Some(ts_ms);
            self.last_updated_snapshot_id = Some(sid);
        }
    }
}

pub(super) async fn batch(table: &Table, snapshots: SnapshotScope) -> Result<RecordBatch> {
    let metadata = table.metadata();
    let arrow_schema = schema(metadata)?;
    let partition_type = unified_partition_type(metadata, false)?;
    let is_partitioned = !partition_type.fields().is_empty();

    let snapshot_times: HashMap<i64, i64> = metadata
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id(), s.timestamp_ms()))
        .collect();

    let manifests = scan_manifests(
        table.store_context(),
        metadata,
        &ManifestScope {
            snapshots,
            content: None,
        },
    )
    .await?;

    let selection = EntrySelection::live();
    let mut groups: Vec<(Option<ScalarValue>, PartitionMetrics)> = Vec::new();
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/core/src/main/java/org/apache/iceberg/PartitionsTable.java#L279-L298
    // Missing fields project to null. Iceberg compares the projected field count before values.
    let mut index_by_key: HashMap<Option<(usize, ScalarValue)>, usize> = HashMap::new();

    for manifest in &manifests {
        let entries = manifest_entries(table.store_context(), manifest).await?;
        for entry in entries {
            if !selection.matches(&entry) {
                continue;
            }
            let file = &entry.data_file;
            let key = if is_partitioned {
                Some(projected_partition(metadata, file, &partition_type)?)
            } else {
                None
            };
            let metrics = match index_by_key.get(&key).copied() {
                Some(idx) => &mut groups[idx].1,
                None => {
                    let idx = groups.len();
                    index_by_key.insert(key.clone(), idx);
                    groups.push((
                        key.map(|(_, value)| value),
                        PartitionMetrics {
                            spec_id: file.partition_spec_id,
                            ..Default::default()
                        },
                    ));
                    &mut groups[idx].1
                }
            };
            let record_count = u64_to_i64(file.record_count, "record_count")?;
            match file.content {
                DataContentType::Data => {
                    metrics.record_count = metrics
                        .record_count
                        .checked_add(record_count)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition record_count overflow".into(),
                            )
                        })?;
                    metrics.file_count = metrics.file_count.checked_add(1).ok_or_else(|| {
                        DataFusionError::Execution("Iceberg partition file_count overflow".into())
                    })?;
                    let file_size = u64_to_i64(file.file_size_in_bytes, "file_size_in_bytes")?;
                    metrics.total_data_file_size_in_bytes = metrics
                        .total_data_file_size_in_bytes
                        .checked_add(file_size)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition total_data_file_size_in_bytes overflow".into(),
                            )
                        })?;
                }
                DataContentType::PositionDeletes => {
                    metrics.position_delete_record_count = metrics
                        .position_delete_record_count
                        .checked_add(record_count)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition position_delete_record_count overflow".into(),
                            )
                        })?;
                    metrics.position_delete_file_count = metrics
                        .position_delete_file_count
                        .checked_add(1)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition position_delete_file_count overflow".into(),
                            )
                        })?;
                }
                DataContentType::EqualityDeletes => {
                    metrics.equality_delete_record_count = metrics
                        .equality_delete_record_count
                        .checked_add(record_count)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition equality_delete_record_count overflow".into(),
                            )
                        })?;
                    metrics.equality_delete_file_count = metrics
                        .equality_delete_file_count
                        .checked_add(1)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Iceberg partition equality_delete_file_count overflow".into(),
                            )
                        })?;
                }
            }
            metrics.update_timestamp(file.partition_spec_id, entry.snapshot_id, &snapshot_times);
        }
    }
    // SPDX-SnippetEnd

    if groups.is_empty() {
        let columns = arrow_schema
            .fields()
            .iter()
            .map(|field| new_empty_array(field.data_type()))
            .collect();
        return RecordBatch::try_new(arrow_schema, columns).map_err(Into::into);
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());
    if is_partitioned {
        let partitions = groups
            .iter()
            .map(|(part, _)| {
                part.clone().ok_or_else(|| {
                    DataFusionError::Internal(
                        "Missing partition value for partitioned table".into(),
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        columns.push(ScalarValue::iter_to_array(partitions)?);
        columns.push(Arc::new(Int32Array::from_iter_values(
            groups.iter().map(|(_, m)| m.spec_id),
        )));
    }

    let last_updated_at = groups
        .iter()
        .map(|(_, m)| m.last_updated_at_ms.map(timestamp_micros).transpose())
        .collect::<Result<Vec<Option<i64>>>>()?;

    columns.extend([
        Arc::new(Int64Array::from_iter_values(
            groups.iter().map(|(_, m)| m.record_count),
        )) as ArrayRef,
        Arc::new(Int32Array::from_iter_values(
            groups.iter().map(|(_, m)| m.file_count),
        )),
        Arc::new(Int64Array::from_iter_values(
            groups.iter().map(|(_, m)| m.total_data_file_size_in_bytes),
        )),
        Arc::new(Int64Array::from_iter_values(
            groups.iter().map(|(_, m)| m.position_delete_record_count),
        )),
        Arc::new(Int32Array::from_iter_values(
            groups.iter().map(|(_, m)| m.position_delete_file_count),
        )),
        Arc::new(Int64Array::from_iter_values(
            groups.iter().map(|(_, m)| m.equality_delete_record_count),
        )),
        Arc::new(Int32Array::from_iter_values(
            groups.iter().map(|(_, m)| m.equality_delete_file_count),
        )),
        Arc::new(TimestampMicrosecondArray::from(last_updated_at).with_timezone("UTC")),
        Arc::new(Int64Array::from_iter(
            groups.iter().map(|(_, m)| m.last_updated_snapshot_id),
        )),
    ]);

    RecordBatch::try_new(arrow_schema, columns).map_err(Into::into)
}
