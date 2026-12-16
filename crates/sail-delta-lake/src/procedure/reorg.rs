// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use sail_common_datafusion::variant::is_marked_variant_storage_type;

use crate::datasource::scan::rewrite_data_file_location;
use crate::delta_log::LogStoreRef;
use crate::schema::paths::{parquet_path_key, physical_paths_with_leaves};
use crate::snapshot::DeltaSnapshot;
use crate::spec::{Add, ColumnMappingMode, TableFeature};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/b4199811353b4205e5ab1c6b095d086601bd74e8/spark/src/main/scala/org/apache/spark/sql/delta/commands/DeltaReorgTableCommand.scala#L114-L139
/// Select files containing deleted rows or physical fields absent from the current schema.
/// The caller has already restricted the candidates to the requested partitions.
pub(super) async fn files_to_purge(
    session: &dyn Session,
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    candidates: Vec<Add>,
) -> Result<Vec<Add>> {
    // Shredding adds file-specific fields below a Variant. Use the table schema
    // to distinguish these from dropped fields even if the footer lacks Arrow metadata.
    let mut variants = HashSet::new();
    let mut current = physical_paths_with_leaves(
        snapshot.schema(),
        snapshot.effective_column_mapping_mode(),
        |path, data_type| {
            if !is_marked_variant_storage_type(data_type) {
                return false;
            }
            variants.insert(parquet_path_key(path));
            true
        },
    );
    let variants = &variants;
    if snapshot
        .protocol()
        .supports_writer_feature(&TableFeature::RowTracking)
    {
        let props = snapshot.table_properties();
        for name in [
            props.materialized_row_id_column_name(),
            props.materialized_row_commit_version_column_name(),
        ]
        .into_iter()
        .flatten()
        {
            current.insert(vec![name.to_owned()]);
        }
    }
    let current = current
        .iter()
        .map(|path| parquet_path_key(path))
        .collect::<HashSet<_>>();
    let current = &current;
    let store = &log_store.root_object_store(None);
    let options = &session.config_options().execution;
    futures::stream::iter(candidates)
        .map(|file| async move {
            if file
                .deletion_vector
                .as_ref()
                .is_some_and(|dv| dv.cardinality > 0 || file.get_stats().ok().flatten().is_none())
            {
                return Ok(Some(file));
            }
            let location = rewrite_data_file_location(snapshot.table_url(), &file.path)?;
            let reader = ObjectStoreParquetReader::new(
                store.clone(),
                location,
                u64::try_from(file.size).map_err(|e| DataFusionError::External(Box::new(e)))?,
                options.parquet.metadata_size_hint,
            );
            let footer = ParquetRecordBatchStreamBuilder::new(reader).await?;
            let dropped =
                physical_paths_with_leaves(footer.schema(), ColumnMappingMode::None, |path, _| {
                    !variants.is_empty() && variants.contains(&parquet_path_key(path))
                })
                .iter()
                .any(|path| !current.contains(&parquet_path_key(path)));
            Ok::<_, DataFusionError>(dropped.then_some(file))
        })
        .buffer_unordered(options.meta_fetch_concurrency.get())
        .try_filter_map(|file| async { Ok(file) })
        .try_collect()
        .await
}
// SPDX-SnippetEnd
