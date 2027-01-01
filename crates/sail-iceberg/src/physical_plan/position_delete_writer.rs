// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch as ArrowRecordBatch;
use datafusion_common::{DataFusionError, Result};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
#[cfg(test)]
use url::Url;

use crate::io::StoreContext;
use crate::operations::write::arrow_parquet::ArrowParquetWriter;
use crate::operations::write::file_writer::location_generator::DataLocation;
use crate::physical_plan::delete_writer_common;
use crate::physical_plan::write_context::IcebergBaseWriteContext;
use crate::physical_plan::writer_options::PositionDeleteGranularity;
use crate::row_level_metadata::{
    DeletionVectorTarget, MERGE_FILE_METADATA_COLUMN, MERGE_PARTITION_SPEC_ID_COLUMN,
    RowLevelFileMetadata,
};
use crate::spec::manifest::{DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID};
use crate::spec::types::PrimitiveType;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::{DataContentType, DataFile, Datum, FormatVersion};

#[derive(Debug, Clone, PartialEq)]
struct PositionDeleteTarget {
    partition_spec_id: i32,
    metadata_json: String,
    partition: Vec<Option<Literal>>,
    deletion_vector: Option<DeletionVectorTarget>,
}

#[derive(Debug)]
struct PositionDeleteRows {
    target: PositionDeleteTarget,
    positions_by_file: BTreeMap<String, RoaringTreemap>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PositionDeleteGroupKey {
    File(String),
    Partition {
        partition_spec_id: i32,
        metadata_json: String,
    },
}

#[derive(Debug)]
pub(crate) struct PositionDeleteAccumulator {
    // FIXME: Stream sorted positions into rolling delete files and aggregate all
    // emitted files before commit instead of buffering every position in memory.
    granularity: PositionDeleteGranularity,
    target_delete_file_size_bytes: u64,
    rows_by_group: BTreeMap<PositionDeleteGroupKey, PositionDeleteRows>,
}

impl PositionDeleteAccumulator {
    pub(crate) fn try_new(
        base_table_context: &IcebergBaseWriteContext,
        granularity: PositionDeleteGranularity,
        target_delete_file_size_bytes: u64,
    ) -> Result<Self> {
        if target_delete_file_size_bytes == 0 {
            return datafusion_common::plan_err!(
                "Iceberg target delete file size must be positive"
            );
        }
        // Iceberg v3 deletion vectors are always scoped to a single data file.
        let effective_granularity = if base_table_context.format_version == FormatVersion::V3 {
            PositionDeleteGranularity::File
        } else {
            granularity
        };
        Ok(Self {
            granularity: effective_granularity,
            target_delete_file_size_bytes,
            rows_by_group: BTreeMap::new(),
        })
    }

    pub(crate) fn add_batch(
        &mut self,
        base_table_context: &IcebergBaseWriteContext,
        batch: &ArrowRecordBatch,
        file_column_name: &str,
        row_index_column_name: &str,
    ) -> Result<()> {
        let file_paths = batch
            .column_by_name(file_column_name)
            .ok_or_else(|| DataFusionError::Internal(format!("missing column {file_column_name}")))?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!("{file_column_name} must be a Utf8 column"))
            })?;
        let row_indices = batch
            .column_by_name(row_index_column_name)
            .ok_or_else(|| {
                DataFusionError::Internal(format!("missing column {row_index_column_name}"))
            })?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "{row_index_column_name} must be an Int64 column"
                ))
            })?;
        let partition_spec_ids = batch
            .column_by_name(MERGE_PARTITION_SPEC_ID_COLUMN)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "missing column {MERGE_PARTITION_SPEC_ID_COLUMN}"
                ))
            })?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "{MERGE_PARTITION_SPEC_ID_COLUMN} must be an Int32 column"
                ))
            })?;
        let partitions = batch
            .column_by_name(MERGE_FILE_METADATA_COLUMN)
            .ok_or_else(|| {
                DataFusionError::Internal(format!("missing column {MERGE_FILE_METADATA_COLUMN}"))
            })?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "{MERGE_FILE_METADATA_COLUMN} must be a Utf8 column"
                ))
            })?;

        for row in 0..batch.num_rows() {
            if file_paths.is_null(row) || row_indices.is_null(row) {
                continue;
            }
            if partition_spec_ids.is_null(row) || partitions.is_null(row) {
                return Err(DataFusionError::Plan(
                    "MERGE position delete rows require Iceberg partition metadata".to_string(),
                ));
            }

            let file_path = file_paths.value(row);
            let partition_spec_id = partition_spec_ids.value(row);
            let metadata_json = partitions.value(row);
            let group_key = match self.granularity {
                PositionDeleteGranularity::File => {
                    PositionDeleteGroupKey::File(file_path.to_string())
                }
                PositionDeleteGranularity::Partition => PositionDeleteGroupKey::Partition {
                    partition_spec_id,
                    metadata_json: metadata_json.to_string(),
                },
            };
            let rows = match self.rows_by_group.entry(group_key) {
                Entry::Occupied(entry) => {
                    let rows = entry.into_mut();
                    if rows.target.partition_spec_id != partition_spec_id
                        || rows.target.metadata_json != metadata_json
                    {
                        return Err(DataFusionError::Plan(format!(
                            "inconsistent Iceberg partition metadata for MERGE target file {file_path}"
                        )));
                    }
                    rows
                }
                Entry::Vacant(entry) => entry.insert(PositionDeleteRows {
                    target: position_delete_target(
                        base_table_context,
                        file_path,
                        partition_spec_id,
                        metadata_json,
                    )?,
                    positions_by_file: BTreeMap::new(),
                }),
            };

            let row_index = row_indices.value(row);
            if row_index < 0 {
                return Err(DataFusionError::Plan(format!(
                    "MERGE position delete row index must be non-negative, got {row_index}"
                )));
            }
            rows.positions_by_file
                .entry(file_path.to_string())
                .or_default()
                .insert(row_index as u64);
        }
        Ok(())
    }

    pub(crate) async fn finish_deletion_vectors(
        self,
        table_store: &StoreContext,
        data_store: &StoreContext,
        data_url: &DataLocation,
        metadata_size_hint: Option<usize>,
    ) -> Result<Vec<DataFile>> {
        if self.rows_by_group.is_empty() {
            return Ok(vec![]);
        }
        let mut vectors = Vec::new();
        for rows in self.rows_by_group.into_values() {
            for (path, positions) in rows.positions_by_file {
                let target = rows.target.deletion_vector.as_ref().ok_or_else(|| {
                    datafusion_common::exec_datafusion_err!(
                        "Iceberg deletion vector requires pinned target metadata: {path}"
                    )
                })?;
                let mut combined = positions;
                combined |= super::delete_apply_exec::load_deleted_positions(
                    table_store,
                    &target.positional_deletes,
                    &path,
                    metadata_size_hint,
                )
                .await?;
                if combined
                    .max()
                    .is_some_and(|position| position >= target.record_count)
                {
                    return datafusion_common::exec_err!(
                        "Iceberg deletion vector position exceeds the data file row count: {path}"
                    );
                }
                vectors.push(crate::io::deletion_vector::DeletionVector {
                    referenced_data_file: path,
                    partition_spec_id: rows.target.partition_spec_id,
                    partition: rows.target.partition.clone(),
                    positions: combined,
                });
            }
        }
        let puffin_target_size =
            usize::try_from(self.target_delete_file_size_bytes).unwrap_or(usize::MAX);
        crate::io::deletion_vector::write_deletion_vectors(
            data_store,
            data_url,
            vectors,
            puffin_target_size,
        )
        .await
    }

    pub(crate) fn referenced_data_file_paths(&self) -> Vec<String> {
        let mut paths = std::collections::BTreeSet::new();
        for rows in self.rows_by_group.values() {
            paths.extend(rows.positions_by_file.keys().cloned());
        }
        paths.into_iter().collect()
    }

    pub(crate) async fn finish(
        self,
        data_store_ctx: &StoreContext,
        data_url: &DataLocation,
        specs: &[crate::spec::PartitionSpec],
        schema: &crate::spec::Schema,
    ) -> Result<Vec<DataFile>> {
        let mut delete_files = Vec::with_capacity(self.rows_by_group.len());
        for rows in self.rows_by_group.into_values() {
            let spec = specs
                .iter()
                .find(|spec| spec.spec_id() == rows.target.partition_spec_id)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Unknown delete partition spec {}",
                        rows.target.partition_spec_id
                    ))
                })?;
            let partition_dir =
                data_url
                    .layout
                    .delete_partition_dir(spec, schema, &rows.target.partition)?;
            let written = write_rolling_position_delete_files(
                data_store_ctx,
                data_url,
                &partition_dir,
                &rows.target,
                rows.positions_by_file,
                self.granularity,
                self.target_delete_file_size_bytes,
            )
            .await?;
            delete_files.extend(written);
        }
        Ok(delete_files)
    }
}

fn position_delete_target(
    base_table_context: &IcebergBaseWriteContext,
    file_path: &str,
    partition_spec_id: i32,
    metadata_json: &str,
) -> Result<PositionDeleteTarget> {
    if !base_table_context
        .partition_specs
        .iter()
        .any(|spec| spec.spec_id() == partition_spec_id)
    {
        return Err(DataFusionError::Plan(format!(
            "MERGE target file uses unknown Iceberg partition spec {partition_spec_id}: {file_path}"
        )));
    }
    let metadata: RowLevelFileMetadata = serde_json::from_str(metadata_json).map_err(|error| {
        DataFusionError::Plan(format!(
            "failed to decode Iceberg file metadata for {file_path}: {error}"
        ))
    })?;
    if base_table_context.format_version == FormatVersion::V3
        && metadata
            .deletion_vector
            .as_ref()
            .map(|target| target.snapshot_id)
            != base_table_context.current_snapshot_id
    {
        return datafusion_common::exec_err!(
            "Iceberg deletion vector target snapshot does not match the write snapshot: {file_path}"
        );
    }

    Ok(PositionDeleteTarget {
        partition_spec_id,
        metadata_json: metadata_json.to_string(),
        partition: metadata.partition,
        deletion_vector: metadata.deletion_vector,
    })
}

const POSITION_DELETE_FILE_PATH_COL: &str = "file_path";
const POSITION_DELETE_POS_COL: &str = "pos";
const POSITION_DELETE_FILE_PATH_ID: &str = "2147483546";
const POSITION_DELETE_POS_ID: &str = "2147483545";

async fn write_rolling_position_delete_files(
    data_store_ctx: &StoreContext,
    data_url: &DataLocation,
    partition_dir: &str,
    target: &PositionDeleteTarget,
    positions_by_file: BTreeMap<String, RoaringTreemap>,
    granularity: PositionDeleteGranularity,
    target_delete_file_size_bytes: u64,
) -> Result<Vec<DataFile>> {
    let delete_schema = Arc::new(position_delete_arrow_schema());
    let properties = WriterProperties::builder()
        .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
        .build();
    let chunk_rows = (target_delete_file_size_bytes / 32).clamp(64, 8192) as usize;
    let mut delete_files = Vec::new();

    match granularity {
        PositionDeleteGranularity::File => {
            for (file_path, positions) in positions_by_file {
                let mut iter = positions.into_iter().peekable();
                while iter.peek().is_some() {
                    let mut writer = ArrowParquetWriter::try_new(
                        delete_schema.as_ref(),
                        properties.clone(),
                        Vec::new(),
                    )
                    .map_err(DataFusionError::Execution)?;
                    let mut min_pos: Option<i64> = None;
                    let mut max_pos: Option<i64> = None;

                    while iter.peek().is_some() {
                        let mut file_paths = Vec::with_capacity(chunk_rows);
                        let mut pos_values = Vec::with_capacity(chunk_rows);
                        for _ in 0..chunk_rows {
                            let Some(position) = iter.next() else {
                                break;
                            };
                            let pos_i64 = i64::try_from(position).map_err(|_| {
                                DataFusionError::Execution(
                                    "Position delete offset exceeds i64::MAX".to_string(),
                                )
                            })?;
                            min_pos = Some(min_pos.map_or(pos_i64, |m| m.min(pos_i64)));
                            max_pos = Some(max_pos.map_or(pos_i64, |m| m.max(pos_i64)));
                            file_paths.push(Some(file_path.as_str()));
                            pos_values.push(pos_i64);
                        }
                        let batch = ArrowRecordBatch::try_new(
                            Arc::clone(&delete_schema),
                            vec![
                                Arc::new(StringArray::from(file_paths)),
                                Arc::new(Int64Array::from(pos_values)),
                            ],
                        )?;
                        writer
                            .write_batch(&batch)
                            .await
                            .map_err(DataFusionError::Execution)?;
                        if writer.estimated_size() >= target_delete_file_size_bytes
                            && iter.peek().is_some()
                        {
                            break;
                        }
                    }

                    let single_file_bounds = min_pos
                        .zip(max_pos)
                        .map(|(min, max)| (file_path.as_str(), min, max));
                    delete_files.push(
                        finish_position_delete_file(
                            data_store_ctx,
                            data_url,
                            partition_dir,
                            target,
                            writer,
                            Some(file_path.as_str()),
                            single_file_bounds,
                        )
                        .await?,
                    );
                }
            }
        }
        PositionDeleteGranularity::Partition => {
            struct ActiveFileCursor {
                path: String,
                iter: std::iter::Peekable<roaring::treemap::IntoIter>,
            }

            fn next_non_empty_cursor(
                iter: &mut std::collections::btree_map::IntoIter<String, RoaringTreemap>,
            ) -> Option<ActiveFileCursor> {
                for (path, positions) in iter {
                    let mut pos_iter = positions.into_iter().peekable();
                    if pos_iter.peek().is_some() {
                        return Some(ActiveFileCursor {
                            path,
                            iter: pos_iter,
                        });
                    }
                }
                None
            }

            let mut map_iter = positions_by_file.into_iter();
            let mut cursor = next_non_empty_cursor(&mut map_iter);
            while cursor.is_some() {
                let mut writer = ArrowParquetWriter::try_new(
                    delete_schema.as_ref(),
                    properties.clone(),
                    Vec::new(),
                )
                .map_err(DataFusionError::Execution)?;
                let mut single_file: Option<String> = None;
                let mut multiple_files = false;
                let mut min_pos: Option<i64> = None;
                let mut max_pos: Option<i64> = None;

                while cursor.is_some() {
                    let mut paths: Vec<String> = Vec::with_capacity(chunk_rows);
                    let mut pos_values: Vec<i64> = Vec::with_capacity(chunk_rows);

                    while paths.len() < chunk_rows {
                        let Some(active) = cursor.as_mut() else {
                            break;
                        };
                        if let Some(position) = active.iter.next() {
                            let pos_i64 = i64::try_from(position).map_err(|_| {
                                DataFusionError::Execution(
                                    "Position delete offset exceeds i64::MAX".to_string(),
                                )
                            })?;
                            match &single_file {
                                None => single_file = Some(active.path.clone()),
                                Some(prev) if prev != &active.path => multiple_files = true,
                                Some(_) => {}
                            }
                            min_pos = Some(min_pos.map_or(pos_i64, |m| m.min(pos_i64)));
                            max_pos = Some(max_pos.map_or(pos_i64, |m| m.max(pos_i64)));
                            paths.push(active.path.clone());
                            pos_values.push(pos_i64);
                            if active.iter.peek().is_none() {
                                cursor = next_non_empty_cursor(&mut map_iter);
                            }
                        } else {
                            cursor = next_non_empty_cursor(&mut map_iter);
                        }
                    }

                    if paths.is_empty() {
                        break;
                    }
                    let path_refs: Vec<Option<&str>> =
                        paths.iter().map(|s| Some(s.as_str())).collect();
                    let batch = ArrowRecordBatch::try_new(
                        Arc::clone(&delete_schema),
                        vec![
                            Arc::new(StringArray::from(path_refs)),
                            Arc::new(Int64Array::from(pos_values)),
                        ],
                    )?;
                    writer
                        .write_batch(&batch)
                        .await
                        .map_err(DataFusionError::Execution)?;
                    if writer.estimated_size() >= target_delete_file_size_bytes && cursor.is_some()
                    {
                        break;
                    }
                }

                let single_file_bounds = if !multiple_files {
                    single_file
                        .as_deref()
                        .zip(min_pos.zip(max_pos))
                        .map(|(path, (min, max))| (path, min, max))
                } else {
                    None
                };
                delete_files.push(
                    finish_position_delete_file(
                        data_store_ctx,
                        data_url,
                        partition_dir,
                        target,
                        writer,
                        None,
                        single_file_bounds,
                    )
                    .await?,
                );
            }
        }
    }

    Ok(delete_files)
}

async fn finish_position_delete_file(
    data_store_ctx: &StoreContext,
    data_url: &DataLocation,
    partition_dir: &str,
    target: &PositionDeleteTarget,
    writer: ArrowParquetWriter,
    referenced_data_file: Option<&str>,
    single_file_bounds: Option<(&str, i64, i64)>,
) -> Result<DataFile> {
    let mut delete_file = delete_writer_common::write_delete_parquet_file(
        data_store_ctx,
        data_url,
        data_url.layout.relative_path(
            partition_dir,
            crate::physical_plan::write_location::parquet_file_name("delete"),
        ),
        writer,
        target.partition_spec_id,
        target.partition.clone(),
    )
    .await?;
    delete_file.content = DataContentType::PositionDeletes;
    delete_file.referenced_data_file = referenced_data_file.map(str::to_string);
    delete_file.sort_order_id = None;
    delete_file.equality_ids.clear();
    delete_file.value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.value_counts.remove(&DELETE_FILE_POS_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_POS_ID);
    // Match Apache Iceberg's PositionDeleteWriter: retain file_path/pos bounds only
    // when a position delete file references a single data file.
    if let Some((only_path, min_pos, max_pos)) = single_file_bounds {
        let path_datum = Datum::new(
            PrimitiveType::String,
            PrimitiveLiteral::String(only_path.to_string()),
        );
        delete_file
            .lower_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum.clone());
        delete_file
            .upper_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum);
        delete_file.lower_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_pos)),
        );
        delete_file.upper_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_pos)),
        );
    }
    Ok(delete_file)
}

fn position_delete_arrow_schema() -> Schema {
    Schema::new(vec![
        Arc::new(
            Field::new(POSITION_DELETE_FILE_PATH_COL, DataType::Utf8, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POSITION_DELETE_FILE_PATH_ID.to_string(),
            )]),
        ),
        Arc::new(
            Field::new(POSITION_DELETE_POS_COL, DataType::Int64, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POSITION_DELETE_POS_ID.to_string(),
            )]),
        ),
    ])
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::atomic::Ordering;

    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use parquet::arrow::ArrowWriter;

    use super::*;
    use crate::io::test_store::TestStore;
    use crate::physical_plan::delete_apply_exec::load_deleted_positions;
    use crate::physical_plan::writer_options::DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES;
    use crate::spec::delete_index::PositionDeleteFile;
    use crate::spec::{DataFileFormat, PartitionSpec, PrimitiveLiteral, Transform};

    #[test]
    fn dv_writer_needs_only_pinned_file_metadata_and_existing_delete_blobs() {
        futures::executor::block_on(async {
            let url = Url::parse("file:///table/data/").expect("URL");
            let store = StoreContext::new(Arc::new(InMemory::new()), &url).expect("store");
            let partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Double(
                0.1.into(),
            )))];
            let path = "file:///table/data/source.parquet";
            let previous = crate::io::deletion_vector::write_deletion_vectors(
                &store,
                &url.clone().into(),
                vec![crate::io::deletion_vector::DeletionVector {
                    referenced_data_file: path.to_string(),
                    partition_spec_id: 0,
                    partition: partition.clone(),
                    positions: RoaringTreemap::from_iter([0]),
                }],
                crate::io::deletion_vector::TARGET_PUFFIN_SIZE,
            )
            .await
            .expect("previous DV")
            .remove(0);
            let base = IcebergBaseWriteContext {
                format_version: FormatVersion::V3,
                partition_specs: vec![
                    PartitionSpec::builder()
                        .add_field(1, "p", Transform::Identity)
                        .build(),
                ],
                default_spec_id: 0,
                properties: Default::default(),
                last_column_id: 1,
                current_schema_id: 0,
                last_partition_id: 1000,
                current_snapshot_id: Some(42),
            };
            let metadata = RowLevelFileMetadata {
                partition: partition.clone(),
                deletion_vector: Some(DeletionVectorTarget {
                    snapshot_id: 42,
                    record_count: 4,
                    positional_deletes: vec![
                        PositionDeleteFile::try_from(&previous).expect("delete descriptor"),
                    ],
                }),
            };
            let encoded = serde_json::to_string(&metadata).expect("metadata");
            let schema = Arc::new(Schema::new(vec![
                Field::new("file", DataType::Utf8, false),
                Field::new("pos", DataType::Int64, false),
                Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
                Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
            ]));
            let batch = ArrowRecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![path, path])),
                    Arc::new(Int64Array::from(vec![1, 2])),
                    Arc::new(Int32Array::from(vec![0, 0])),
                    Arc::new(StringArray::from(vec![encoded.as_str(), encoded.as_str()])),
                ],
            )
            .expect("batch");
            let mut accumulator = PositionDeleteAccumulator::try_new(
                &base,
                PositionDeleteGranularity::Partition,
                DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES,
            )
            .expect("accumulator");
            accumulator
                .add_batch(&base, &batch, "file", "pos")
                .expect("positions");
            let files = accumulator
                .finish_deletion_vectors(&store, &store, &url.clone().into(), None)
                .await
                .expect("DV without manifests");
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].partition, partition);
            let positions = load_deleted_positions(
                &store,
                &[PositionDeleteFile::try_from(&files[0]).expect("descriptor")],
                path,
                None,
            )
            .await
            .expect("read DV");
            assert_eq!(positions, RoaringTreemap::from_iter([0, 1, 2]));

            let mut changed_base = base;
            changed_base.current_snapshot_id = Some(43);
            let mut accumulator = PositionDeleteAccumulator::try_new(
                &changed_base,
                PositionDeleteGranularity::Partition,
                DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES,
            )
            .expect("accumulator");
            assert!(
                accumulator
                    .add_batch(&changed_base, &batch, "file", "pos")
                    .is_err()
            );
        });
    }

    #[tokio::test]
    async fn finish_deletion_vectors_uses_metadata_size_hint()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse("memory://iceberg/table/")?;
        let path = "memory://iceberg/table/source.parquet";
        let delete_schema = Arc::new(position_delete_arrow_schema());
        let existing_deletes = ArrowRecordBatch::try_new(
            Arc::clone(&delete_schema),
            vec![
                Arc::new(StringArray::from(vec![path])),
                Arc::new(Int64Array::from(vec![0])),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), delete_schema, None)?;
        writer.write(&existing_deletes)?;
        let bytes = writer.into_inner()?;
        let size = bytes.len() as u64;

        let base = IcebergBaseWriteContext {
            format_version: FormatVersion::V3,
            partition_specs: vec![
                PartitionSpec::builder()
                    .add_field(1, "p", Transform::Identity)
                    .build(),
            ],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 1,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(99),
        };
        let metadata = RowLevelFileMetadata {
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(7)))],
            deletion_vector: Some(DeletionVectorTarget {
                snapshot_id: 99,
                record_count: 5,
                positional_deletes: vec![PositionDeleteFile::File {
                    path: "memory://iceberg/table/existing-deletes.parquet".to_string(),
                    size,
                    file_format: DataFileFormat::Parquet,
                }],
            }),
        };
        let encoded = serde_json::to_string(&metadata)?;
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
        ]));
        let batch = ArrowRecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(StringArray::from(vec![path, path])),
                Arc::new(Int64Array::from(vec![1, 3])),
                Arc::new(Int32Array::from(vec![0, 0])),
                Arc::new(StringArray::from(vec![encoded.as_str(), encoded.as_str()])),
            ],
        )?;

        for hint in [size as usize, 16] {
            let test_store = Arc::new(TestStore::new(Arc::new(InMemory::new())));
            test_store
                .put(
                    &ObjectPath::from("table/existing-deletes.parquet"),
                    bytes.clone().into(),
                )
                .await?;
            let table_store = StoreContext::new(test_store.clone(), &url)?;
            let data_store = StoreContext::new(Arc::new(InMemory::new()), &url)?;

            let mut accumulator = PositionDeleteAccumulator::try_new(
                &base,
                PositionDeleteGranularity::Partition,
                DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES,
            )?;
            accumulator.add_batch(&base, &batch, "file", "pos")?;
            let files = accumulator
                .finish_deletion_vectors(&table_store, &data_store, &url.clone().into(), Some(hint))
                .await?;
            assert_eq!(files.len(), 1);
            let positions = load_deleted_positions(
                &data_store,
                &[PositionDeleteFile::try_from(&files[0])?],
                path,
                None,
            )
            .await?;
            assert_eq!(positions, RoaringTreemap::from_iter([0, 1, 3]));
            let largest_read = test_store.largest_read.load(Ordering::Relaxed);
            if hint == size as usize {
                assert_eq!(largest_read, hint);
            } else {
                assert!(largest_read < size as usize, "largest read {largest_read}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn v2_position_delete_writer_sets_bounds_and_granularity()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse("memory://iceberg/table/data/")?;
        let part_a = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "A".to_string(),
        )))];
        let part_b = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "B".to_string(),
        )))];
        let meta_a = serde_json::to_string(&RowLevelFileMetadata {
            partition: part_a.clone(),
            deletion_vector: None,
        })?;
        let meta_b = serde_json::to_string(&RowLevelFileMetadata {
            partition: part_b.clone(),
            deletion_vector: None,
        })?;

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
        ]));
        let f1 = "memory://iceberg/table/data/a-1.parquet";
        let f2 = "memory://iceberg/table/data/a-2.parquet";
        let f3 = "memory://iceberg/table/data/b-1.parquet";
        let batch = ArrowRecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(StringArray::from(vec![f2, f1, f1, f3])),
                Arc::new(Int64Array::from(vec![9, 4, 1, 2])),
                Arc::new(Int32Array::from(vec![0, 0, 0, 0])),
                Arc::new(StringArray::from(vec![
                    meta_a.as_str(),
                    meta_a.as_str(),
                    meta_a.as_str(),
                    meta_b.as_str(),
                ])),
            ],
        )?;

        // Partition granularity: 2 delete files (one for partition A covering f1+f2, one for B covering f3)
        let base_partition = IcebergBaseWriteContext {
            format_version: FormatVersion::V2,
            partition_specs: vec![
                PartitionSpec::builder()
                    .add_field(1, "part", Transform::Identity)
                    .build(),
            ],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 1,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(1),
        };
        let store = StoreContext::new(Arc::new(InMemory::new()), &url)?;
        let mut acc = PositionDeleteAccumulator::try_new(
            &base_partition,
            PositionDeleteGranularity::Partition,
            DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES,
        )?;
        acc.add_batch(&base_partition, &batch, "file", "pos")?;
        let files = acc
            .finish(
                &store,
                &url.clone().into(),
                &base_partition.partition_specs,
                &crate::spec::Schema::builder().build()?,
            )
            .await?;
        assert_eq!(files.len(), 2);

        let file_a = files
            .iter()
            .find(|f| f.partition == part_a)
            .expect("delete file for partition A");
        assert_eq!(file_a.content, DataContentType::PositionDeletes);
        assert_eq!(file_a.referenced_data_file, None);
        assert_eq!(file_a.record_count, 3);
        assert!(file_a.equality_ids.is_empty());
        // Multi-file partition-scoped delete file omits file_path/pos counts and bounds.
        assert!(!file_a.value_counts.contains_key(&DELETE_FILE_PATH_ID));
        assert!(!file_a.value_counts.contains_key(&DELETE_FILE_POS_ID));
        assert!(!file_a.null_value_counts.contains_key(&DELETE_FILE_PATH_ID));
        assert!(!file_a.null_value_counts.contains_key(&DELETE_FILE_POS_ID));
        assert!(!file_a.lower_bounds.contains_key(&DELETE_FILE_PATH_ID));
        assert!(!file_a.upper_bounds.contains_key(&DELETE_FILE_PATH_ID));
        assert!(!file_a.lower_bounds.contains_key(&DELETE_FILE_POS_ID));
        assert!(!file_a.upper_bounds.contains_key(&DELETE_FILE_POS_ID));

        let file_b = files
            .iter()
            .find(|f| f.partition == part_b)
            .expect("delete file for partition B");
        assert_eq!(file_b.referenced_data_file, None);
        assert_eq!(file_b.record_count, 1);
        // Single-file delete file omits counts but retains exact file_path/pos bounds.
        assert!(!file_b.value_counts.contains_key(&DELETE_FILE_PATH_ID));
        assert!(!file_b.value_counts.contains_key(&DELETE_FILE_POS_ID));
        assert_eq!(
            file_b.lower_bounds.get(&DELETE_FILE_PATH_ID),
            Some(&Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String(f3.to_string()),
            ))
        );
        assert_eq!(
            file_b.upper_bounds.get(&DELETE_FILE_PATH_ID),
            Some(&Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String(f3.to_string()),
            ))
        );
        assert_eq!(
            file_b.lower_bounds.get(&DELETE_FILE_POS_ID),
            Some(&Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(2)))
        );
        assert_eq!(
            file_b.upper_bounds.get(&DELETE_FILE_POS_ID),
            Some(&Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(2)))
        );

        // Verify positions load back correctly for each data file
        assert_eq!(
            load_deleted_positions(&store, &[PositionDeleteFile::try_from(file_a)?], f1, None)
                .await?,
            RoaringTreemap::from_iter([1, 4])
        );
        assert_eq!(
            load_deleted_positions(&store, &[PositionDeleteFile::try_from(file_a)?], f2, None)
                .await?,
            RoaringTreemap::from_iter([9])
        );
        assert_eq!(
            load_deleted_positions(&store, &[PositionDeleteFile::try_from(file_b)?], f3, None)
                .await?,
            RoaringTreemap::from_iter([2])
        );

        // File granularity: 3 delete files, each with referenced_data_file set
        let mut acc_file = PositionDeleteAccumulator::try_new(
            &base_partition,
            PositionDeleteGranularity::File,
            DEFAULT_TARGET_DELETE_FILE_SIZE_BYTES,
        )?;
        acc_file.add_batch(&base_partition, &batch, "file", "pos")?;
        let per_file = acc_file
            .finish(
                &store,
                &url.clone().into(),
                &base_partition.partition_specs,
                &crate::spec::Schema::builder().build()?,
            )
            .await?;
        assert_eq!(per_file.len(), 3);
        let referenced: Vec<_> = per_file
            .iter()
            .map(|f| f.referenced_data_file.as_deref().expect("referenced path"))
            .collect();
        assert_eq!(referenced, vec![f1, f2, f3]);
        for df in &per_file {
            let expected_path = df.referenced_data_file.as_ref().expect("referenced path");
            let expected_datum = Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String(expected_path.clone()),
            );
            assert_eq!(
                df.lower_bounds.get(&DELETE_FILE_PATH_ID),
                Some(&expected_datum)
            );
            assert_eq!(
                df.upper_bounds.get(&DELETE_FILE_PATH_ID),
                Some(&expected_datum)
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn v2_position_delete_writer_rolls_over_at_target_size()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse("memory://iceberg/table/data/")?;
        let part = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "A".to_string(),
        )))];
        let meta = serde_json::to_string(&RowLevelFileMetadata {
            partition: part.clone(),
            deletion_vector: None,
        })?;
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
        ]));
        let f1 = "memory://iceberg/table/data/part-a-0001.parquet";
        let f2 = "memory://iceberg/table/data/part-a-0002.parquet";
        let mut files_col = Vec::new();
        let mut pos_col = Vec::new();
        let mut spec_col = Vec::new();
        let mut meta_col = Vec::new();
        for pos in 0..260_i64 {
            files_col.push(f1);
            pos_col.push(pos * 2);
            spec_col.push(0);
            meta_col.push(meta.as_str());
        }
        for pos in 0..260_i64 {
            files_col.push(f2);
            pos_col.push(pos * 3);
            spec_col.push(0);
            meta_col.push(meta.as_str());
        }
        let batch = ArrowRecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(StringArray::from(files_col)),
                Arc::new(Int64Array::from(pos_col)),
                Arc::new(Int32Array::from(spec_col)),
                Arc::new(StringArray::from(meta_col)),
            ],
        )?;

        let base = IcebergBaseWriteContext {
            format_version: FormatVersion::V2,
            partition_specs: vec![
                PartitionSpec::builder()
                    .add_field(1, "part", Transform::Identity)
                    .build(),
            ],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 1,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(1),
        };
        let store = StoreContext::new(Arc::new(InMemory::new()), &url)?;

        // Reject zero target delete file size.
        assert!(
            PositionDeleteAccumulator::try_new(&base, PositionDeleteGranularity::Partition, 0)
                .is_err()
        );

        let expected_f1: RoaringTreemap = (0..260_u64).map(|p| p * 2).collect();
        let expected_f2: RoaringTreemap = (0..260_u64).map(|p| p * 3).collect();

        // Partition granularity rollover: target=512 produces multiple partition-scoped files.
        let mut acc_partition =
            PositionDeleteAccumulator::try_new(&base, PositionDeleteGranularity::Partition, 512)?;
        acc_partition.add_batch(&base, &batch, "file", "pos")?;
        let part_files = acc_partition
            .finish(
                &store,
                &url.clone().into(),
                &base.partition_specs,
                &crate::spec::Schema::builder().build()?,
            )
            .await?;
        assert!(
            part_files.len() > 2,
            "expected multiple rolled partition delete files, got {}",
            part_files.len()
        );
        assert_eq!(part_files.iter().map(|f| f.record_count).sum::<u64>(), 520);
        for df in &part_files {
            assert_eq!(df.referenced_data_file, None);
            assert!(df.record_count > 0);
        }
        let descriptors: Vec<_> = part_files
            .iter()
            .map(PositionDeleteFile::try_from)
            .collect::<std::result::Result<_, _>>()?;
        assert_eq!(
            load_deleted_positions(&store, &descriptors, f1, None).await?,
            expected_f1
        );
        assert_eq!(
            load_deleted_positions(&store, &descriptors, f2, None).await?,
            expected_f2
        );

        // File granularity rollover: target=512 produces multiple file-scoped delete files per data file.
        let mut acc_file =
            PositionDeleteAccumulator::try_new(&base, PositionDeleteGranularity::File, 512)?;
        acc_file.add_batch(&base, &batch, "file", "pos")?;
        let file_scoped = acc_file
            .finish(
                &store,
                &url.clone().into(),
                &base.partition_specs,
                &crate::spec::Schema::builder().build()?,
            )
            .await?;
        let f1_files: Vec<_> = file_scoped
            .iter()
            .filter(|f| f.referenced_data_file.as_deref() == Some(f1))
            .collect();
        let f2_files: Vec<_> = file_scoped
            .iter()
            .filter(|f| f.referenced_data_file.as_deref() == Some(f2))
            .collect();
        assert!(f1_files.len() > 1, "expected rollover for f1");
        assert!(f2_files.len() > 1, "expected rollover for f2");
        assert_eq!(f1_files.len() + f2_files.len(), file_scoped.len());
        assert_eq!(file_scoped.iter().map(|f| f.record_count).sum::<u64>(), 520);
        for df in &file_scoped {
            let expected_path = df.referenced_data_file.as_ref().expect("referenced path");
            let expected_datum = Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String(expected_path.clone()),
            );
            assert_eq!(
                df.lower_bounds.get(&DELETE_FILE_PATH_ID),
                Some(&expected_datum)
            );
            assert_eq!(
                df.upper_bounds.get(&DELETE_FILE_PATH_ID),
                Some(&expected_datum)
            );
            assert!(df.lower_bounds.contains_key(&DELETE_FILE_POS_ID));
            assert!(df.upper_bounds.contains_key(&DELETE_FILE_POS_ID));
        }
        let file_descriptors: Vec<_> = file_scoped
            .iter()
            .map(PositionDeleteFile::try_from)
            .collect::<std::result::Result<_, _>>()?;
        assert_eq!(
            load_deleted_positions(&store, &file_descriptors, f1, None).await?,
            expected_f1
        );
        assert_eq!(
            load_deleted_positions(&store, &file_descriptors, f2, None).await?,
            expected_f2
        );
        Ok(())
    }

    #[tokio::test]
    async fn v3_dv_preserves_single_file_scoping_even_with_partition_granularity_and_rolls_puffin()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse("memory://iceberg/table/data/")?;
        let part = vec![Some(Literal::Primitive(PrimitiveLiteral::String(
            "same".to_string(),
        )))];
        let base = IcebergBaseWriteContext {
            format_version: FormatVersion::V3,
            partition_specs: vec![
                PartitionSpec::builder()
                    .add_field(1, "part", Transform::Identity)
                    .build(),
            ],
            default_spec_id: 0,
            properties: Default::default(),
            last_column_id: 1,
            current_schema_id: 0,
            last_partition_id: 1000,
            current_snapshot_id: Some(7),
        };
        let meta = serde_json::to_string(&RowLevelFileMetadata {
            partition: part.clone(),
            deletion_vector: Some(DeletionVectorTarget {
                snapshot_id: 7,
                record_count: 100,
                positional_deletes: vec![],
            }),
        })?;
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
            Field::new(MERGE_PARTITION_SPEC_ID_COLUMN, DataType::Int32, false),
            Field::new(MERGE_FILE_METADATA_COLUMN, DataType::Utf8, false),
        ]));
        let f1 = "memory://iceberg/table/data/same-1.parquet";
        let f2 = "memory://iceberg/table/data/same-2.parquet";
        let batch = ArrowRecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(StringArray::from(vec![f1, f1, f2])),
                Arc::new(Int64Array::from(vec![1, 5, 2])),
                Arc::new(Int32Array::from(vec![0, 0, 0])),
                Arc::new(StringArray::from(vec![
                    meta.as_str(),
                    meta.as_str(),
                    meta.as_str(),
                ])),
            ],
        )?;
        let store = StoreContext::new(Arc::new(InMemory::new()), &url)?;

        // Even when Partition granularity is requested, v3 must emit 1 single-file-scoped DV per data file.
        // With a tiny target size (1 byte), Puffin files roll between DVs so each DV lands in its own Puffin file.
        let mut acc =
            PositionDeleteAccumulator::try_new(&base, PositionDeleteGranularity::Partition, 1)?;
        acc.add_batch(&base, &batch, "file", "pos")?;
        let files = acc
            .finish_deletion_vectors(&store, &store, &url.clone().into(), None)
            .await?;
        assert_eq!(files.len(), 2);
        assert_ne!(files[0].file_path, files[1].file_path);
        let referenced: Vec<_> = files
            .iter()
            .map(|f| {
                assert!(f.is_deletion_vector());
                f.validate_deletion_vector().expect("valid DV");
                f.referenced_data_file
                    .as_deref()
                    .expect("single referenced file")
            })
            .collect();
        assert_eq!(referenced, vec![f1, f2]);
        assert_eq!(
            load_deleted_positions(
                &store,
                &[PositionDeleteFile::try_from(&files[0])?],
                f1,
                None
            )
            .await?,
            RoaringTreemap::from_iter([1, 5])
        );
        assert_eq!(
            load_deleted_positions(
                &store,
                &[PositionDeleteFile::try_from(&files[1])?],
                f2,
                None
            )
            .await?,
            RoaringTreemap::from_iter([2])
        );
        Ok(())
    }
}
