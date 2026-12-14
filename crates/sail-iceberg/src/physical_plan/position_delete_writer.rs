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
use url::Url;

use crate::io::StoreContext;
use crate::operations::write::arrow_parquet::ArrowParquetWriter;
use crate::physical_plan::delete_writer_common;
use crate::physical_plan::write_context::IcebergBaseWriteContext;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PositionDeleteGranularity {
    File,
    Partition,
}

impl PositionDeleteGranularity {
    fn from_base_context(base_table_context: &IcebergBaseWriteContext) -> Result<Self> {
        const PROPERTY: &str = "write.delete.granularity";
        match base_table_context
            .properties
            .get(PROPERTY)
            .map(String::as_str)
        {
            None => Ok(Self::Partition),
            Some(value) if value.eq_ignore_ascii_case("file") => Ok(Self::File),
            Some(value) if value.eq_ignore_ascii_case("partition") => Ok(Self::Partition),
            Some(value) => Err(DataFusionError::Plan(format!(
                "Unknown delete granularity: {value}"
            ))),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PositionDeleteAccumulator {
    // FIXME: Stream sorted positions into rolling delete files and aggregate all
    // emitted files before commit instead of buffering every position in memory.
    granularity: PositionDeleteGranularity,
    rows_by_group: BTreeMap<PositionDeleteGroupKey, PositionDeleteRows>,
}

impl PositionDeleteAccumulator {
    pub(crate) fn try_new(base_table_context: &IcebergBaseWriteContext) -> Result<Self> {
        Ok(Self {
            granularity: if base_table_context.format_version == FormatVersion::V3 {
                PositionDeleteGranularity::File
            } else {
                PositionDeleteGranularity::from_base_context(base_table_context)?
            },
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
        data_url: &Url,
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
        crate::io::deletion_vector::write_deletion_vectors(
            data_store,
            data_url,
            vectors,
            crate::io::deletion_vector::TARGET_PUFFIN_SIZE,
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
        data_url: &Url,
    ) -> Result<Vec<DataFile>> {
        let mut delete_files = Vec::with_capacity(self.rows_by_group.len());
        for rows in self.rows_by_group.into_values() {
            let referenced_data_file = match self.granularity {
                PositionDeleteGranularity::File => rows.positions_by_file.keys().next(),
                PositionDeleteGranularity::Partition => None,
            };
            delete_files.push(
                write_position_delete_file(
                    data_store_ctx,
                    data_url,
                    &rows.target,
                    &rows.positions_by_file,
                    referenced_data_file.map(String::as_str),
                )
                .await?,
            );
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

async fn write_position_delete_file(
    data_store_ctx: &StoreContext,
    data_url: &Url,
    target: &PositionDeleteTarget,
    positions_by_file: &BTreeMap<String, RoaringTreemap>,
    referenced_data_file: Option<&str>,
) -> Result<DataFile> {
    let delete_schema = position_delete_arrow_schema();
    let row_count = usize::try_from(
        positions_by_file
            .values()
            .map(RoaringTreemap::len)
            .sum::<u64>(),
    )
    .map_err(|_| {
        datafusion_common::exec_datafusion_err!("Iceberg position delete count exceeds usize")
    })?;
    let mut file_paths = Vec::with_capacity(row_count);
    let mut pos_values = Vec::with_capacity(row_count);
    for (file_path, positions) in positions_by_file {
        for position in positions {
            file_paths.push(Some(file_path.as_str()));
            pos_values.push(position as i64);
        }
    }
    let batch = ArrowRecordBatch::try_new(
        Arc::new(delete_schema.clone()),
        vec![
            Arc::new(StringArray::from(file_paths)),
            Arc::new(Int64Array::from(pos_values)),
        ],
    )?;

    let properties = WriterProperties::builder()
        .set_created_by(SAIL_PARQUET_CREATED_BY.to_string())
        .build();
    let mut writer = ArrowParquetWriter::try_new(&delete_schema, properties, Vec::new())
        .map_err(DataFusionError::Execution)?;
    writer
        .write_batch(&batch)
        .await
        .map_err(DataFusionError::Execution)?;
    let mut delete_file = delete_writer_common::write_delete_parquet_file(
        data_store_ctx,
        data_url,
        "delete",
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
    if positions_by_file.len() == 1
        && let Some((only_path, positions)) = positions_by_file.iter().next()
    {
        let path_datum = Datum::new(
            PrimitiveType::String,
            PrimitiveLiteral::String(only_path.clone()),
        );
        delete_file
            .lower_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum.clone());
        delete_file
            .upper_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum);
        if let (Some(min_pos), Some(max_pos)) = (positions.min(), positions.max())
            && let (Ok(min_pos), Ok(max_pos)) = (i64::try_from(min_pos), i64::try_from(max_pos))
        {
            delete_file.lower_bounds.insert(
                DELETE_FILE_POS_ID,
                Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_pos)),
            );
            delete_file.upper_bounds.insert(
                DELETE_FILE_POS_ID,
                Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_pos)),
            );
        }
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
                &url,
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
            let mut accumulator = PositionDeleteAccumulator::try_new(&base).expect("accumulator");
            accumulator
                .add_batch(&base, &batch, "file", "pos")
                .expect("positions");
            let files = accumulator
                .finish_deletion_vectors(&store, &store, &url, None)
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
            let mut accumulator =
                PositionDeleteAccumulator::try_new(&changed_base).expect("accumulator");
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

            let mut accumulator = PositionDeleteAccumulator::try_new(&base)?;
            accumulator.add_batch(&base, &batch, "file", "pos")?;
            let files = accumulator
                .finish_deletion_vectors(&table_store, &data_store, &url, Some(hint))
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
        let mut acc = PositionDeleteAccumulator::try_new(&base_partition)?;
        acc.add_batch(&base_partition, &batch, "file", "pos")?;
        let files = acc.finish(&store, &url).await?;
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
        let mut base_file = base_partition;
        base_file
            .properties
            .insert("write.delete.granularity".to_string(), "file".to_string());
        let mut acc_file = PositionDeleteAccumulator::try_new(&base_file)?;
        acc_file.add_batch(&base_file, &batch, "file", "pos")?;
        let per_file = acc_file.finish(&store, &url).await?;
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
}
