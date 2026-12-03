// SPDX-License-Identifier: Apache-2.0

use std::ops::Range;
use std::sync::{Arc, OnceLock, RwLock, Weak};

use bytes::Bytes;
use datafusion::config::TableParquetOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::{
    CachedParquetMetaData, DFParquetMetadata,
};
use datafusion::datasource::physical_plan::parquet::{
    CachedParquetFileReaderFactory, ParquetFileReaderFactory,
};
use datafusion::datasource::physical_plan::{FileGroup, ParquetSource};
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::object_store::path::Path as ObjectPath;
use datafusion::object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::arrow::{
    ARROW_SCHEMA_META_KEY, encode_arrow_schema, parquet_to_arrow_schema,
};
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{
    FileMetaData, ParquetMetaData, ParquetMetaDataBuilder, ParquetMetaDataReader,
};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_common::{DataFusionError, Result};
use futures::future::BoxFuture;
use futures::{FutureExt, TryFutureExt, TryStreamExt};

use crate::parquet_schema::{arrow_schema_ipc_needs_sanitization, sanitize_parquet_arrow_schema};

fn parquet_object_store_error(error: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

#[derive(Debug, Clone)]
pub struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    file_size: u64,
    metadata_size_hint: Option<usize>,
    skip_arrow_metadata: bool,
}

impl ObjectStoreParquetReader {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        file_size: u64,
        metadata_size_hint: Option<usize>,
    ) -> Self {
        Self {
            store,
            path,
            file_size,
            metadata_size_hint,
            skip_arrow_metadata: false,
        }
    }

    pub fn with_skip_arrow_metadata(mut self, skip_arrow_metadata: bool) -> Self {
        self.skip_arrow_metadata = skip_arrow_metadata;
        self
    }
}

impl AsyncFileReader for ObjectStoreParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.store
            .get_range(&self.path, range)
            .map_err(parquet_object_store_error)
            .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(parquet_object_store_error)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let file_size = self.file_size;
        let metadata_size_hint = self.metadata_size_hint;
        let skip_arrow_metadata = self.skip_arrow_metadata;
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_prefetch_hint(metadata_size_hint)
                .with_arrow_reader_options(options)
                .load_and_finish(self, file_size)
                .await?;
            let metadata = Arc::new(metadata);
            if skip_arrow_metadata {
                Ok(metadata)
            } else {
                Ok(sanitize_parquet_metadata(metadata).0)
            }
        }
        .boxed()
    }
}

const VERIFIED_SHARDS: usize = 64;
const VERIFIED_BUCKETS_PER_SHARD: usize = 128;
const VERIFIED_WAYS: usize = 4;
const VERIFIED_SLOTS_PER_SHARD: usize = VERIFIED_BUCKETS_PER_SHARD * VERIFIED_WAYS;

struct VerifiedShard {
    slots: Box<[Weak<ParquetMetaData>; VERIFIED_SLOTS_PER_SHARD]>,
    clock: [u8; VERIFIED_BUCKETS_PER_SHARD],
}

struct VerifiedMetadataCache {
    shards: [RwLock<VerifiedShard>; VERIFIED_SHARDS],
}

impl VerifiedMetadataCache {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                RwLock::new(VerifiedShard {
                    slots: Box::new(std::array::from_fn(|_| Weak::new())),
                    clock: [0; VERIFIED_BUCKETS_PER_SHARD],
                })
            }),
        }
    }

    #[inline]
    fn locate(ptr: *const ParquetMetaData) -> (usize, usize) {
        let hash = (ptr as usize as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let shard = ((hash >> 58) as usize) & (VERIFIED_SHARDS - 1);
        let bucket = ((hash >> 51) as usize) & (VERIFIED_BUCKETS_PER_SHARD - 1);
        (shard, bucket)
    }

    fn contains(&self, metadata: &Arc<ParquetMetaData>) -> bool {
        let ptr = Arc::as_ptr(metadata);
        let (shard_idx, bucket) = Self::locate(ptr);
        let Ok(shard) = self.shards[shard_idx].read() else {
            return false;
        };
        let base = bucket * VERIFIED_WAYS;
        shard.slots[base..base + VERIFIED_WAYS]
            .iter()
            .any(|slot| slot.strong_count() > 0 && std::ptr::eq(slot.as_ptr(), ptr))
    }

    fn insert(&self, metadata: &Arc<ParquetMetaData>) {
        let ptr = Arc::as_ptr(metadata);
        let (shard_idx, bucket) = Self::locate(ptr);
        let Ok(mut shard) = self.shards[shard_idx].write() else {
            return;
        };
        let shard = &mut *shard;
        let base = bucket * VERIFIED_WAYS;
        let way_slice = &mut shard.slots[base..base + VERIFIED_WAYS];
        let mut empty_way = None;
        for (i, slot) in way_slice.iter().enumerate() {
            let live = slot.strong_count() > 0;
            if live && std::ptr::eq(slot.as_ptr(), ptr) {
                return;
            }
            if !live && empty_way.is_none() {
                empty_way = Some(i);
            }
        }
        let target = match empty_way {
            Some(i) => i,
            None => {
                let hand = shard.clock[bucket] as usize;
                shard.clock[bucket] = ((hand + 1) & (VERIFIED_WAYS - 1)) as u8;
                hand
            }
        };
        way_slice[target] = Arc::downgrade(metadata);
    }
}

fn verified_metadata_cache() -> &'static VerifiedMetadataCache {
    static CACHE: OnceLock<VerifiedMetadataCache> = OnceLock::new();
    CACHE.get_or_init(VerifiedMetadataCache::new)
}

/// Reader factory that sanitizes narrow or non-byte-array dictionary hints in
/// `ARROW:schema` at execution time when `file.arrow_schema` is unset, updating
/// `FileMetadataCache` in place so warm hits do O(1) work.
#[derive(Debug)]
pub struct SanitizingParquetFileReaderFactory {
    inner: CachedParquetFileReaderFactory,
    metadata_cache: Arc<FileMetadataCache>,
}

impl SanitizingParquetFileReaderFactory {
    pub fn new(store: Arc<dyn ObjectStore>, metadata_cache: Arc<FileMetadataCache>) -> Self {
        Self {
            inner: CachedParquetFileReaderFactory::new(store, Arc::clone(&metadata_cache)),
            metadata_cache,
        }
    }
}

impl ParquetFileReaderFactory for SanitizingParquetFileReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let already_sanitized = file.arrow_schema.is_some();
        let object_meta = (!already_sanitized).then(|| file.object_meta.clone());
        let inner = self
            .inner
            .create_reader(partition_index, file, metadata_size_hint, metrics)?;
        let Some(object_meta) = object_meta else {
            return Ok(inner);
        };
        Ok(Box::new(SanitizingParquetReader {
            inner,
            object_meta,
            metadata_cache: Arc::clone(&self.metadata_cache),
        }))
    }
}

struct SanitizingParquetReader {
    inner: Box<dyn AsyncFileReader + Send>,
    object_meta: ObjectMeta,
    metadata_cache: Arc<FileMetadataCache>,
}

impl AsyncFileReader for SanitizingParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            let metadata = self.inner.get_metadata(options).await?;
            if active_arrow_schema_value(metadata.file_metadata()).is_none() {
                return Ok(metadata);
            }
            let verified = verified_metadata_cache();
            if verified.contains(&metadata) {
                return Ok(metadata);
            }
            // Hold a Weak (not strong Arc) so Arc::unwrap_or_clone still avoids cloning
            // when unshared (e.g. CacheType::None), while preventing ABA pointer reuse
            // during the in-place FileMetadataCache comparison below.
            let original = Arc::downgrade(&metadata);
            let (metadata, changed) = sanitize_parquet_metadata(metadata);
            if changed
                && let Some(existing) = self.metadata_cache.get(&self.object_meta.location)
                && existing.is_valid_for(&self.object_meta)
                && existing
                    .file_metadata
                    .as_any()
                    .downcast_ref::<CachedParquetMetaData>()
                    .is_some_and(|cached| {
                        std::ptr::eq(Arc::as_ptr(cached.parquet_metadata()), original.as_ptr())
                    })
            {
                self.metadata_cache.put(
                    &self.object_meta.location,
                    CachedFileMetadataEntry::new(
                        self.object_meta.clone(),
                        Arc::new(CachedParquetMetaData::new(Arc::clone(&metadata))),
                    ),
                );
            }
            verified.insert(&metadata);
            Ok(metadata)
        })
    }
}

fn active_arrow_schema_value(file_meta: &FileMetaData) -> Option<&str> {
    file_meta
        .key_value_metadata()?
        .iter()
        .rev()
        .find_map(|entry| {
            (entry.key == ARROW_SCHEMA_META_KEY)
                .then_some(entry.value.as_deref())
                .flatten()
        })
}

/// Sanitizes narrow or non-byte-array dictionary hints in `ARROW:schema` if present.
///
/// Returns `(metadata, changed)`. If `ARROW:schema` cannot be parsed or reconciled
/// against the Parquet schema, returns the original metadata untouched so the caller's
/// `ArrowReaderMetadata::try_new` either reports the original `arrow-rs` error or
/// ignores `ARROW:schema` when `skip_arrow_metadata` / `with_schema` is set.
fn sanitize_parquet_metadata(metadata: Arc<ParquetMetaData>) -> (Arc<ParquetMetaData>, bool) {
    let file_meta = metadata.file_metadata();
    let Some(encoded) = active_arrow_schema_value(file_meta) else {
        return (metadata, false);
    };
    if !arrow_schema_ipc_needs_sanitization(encoded) {
        return (metadata, false);
    }
    let Ok(schema) =
        parquet_to_arrow_schema(file_meta.schema_descr(), file_meta.key_value_metadata())
    else {
        return (metadata, false);
    };
    let Some(sanitized) = sanitize_parquet_arrow_schema(&schema) else {
        return (metadata, false);
    };
    let encoded = encode_arrow_schema(&sanitized);
    let mut kv = file_meta.key_value_metadata().cloned().unwrap_or_default();
    for entry in &mut kv {
        if entry.key == ARROW_SCHEMA_META_KEY {
            entry.value = Some(encoded.clone());
        }
    }
    let rebuilt = Arc::new(
        ParquetMetaDataBuilder::new_from_metadata(Arc::unwrap_or_clone(metadata))
            .set_key_value_metadata(Some(kv))
            .build(),
    );
    (rebuilt, true)
}

/// Sets the Parquet options and applies their metadata size hint to the source.
///
/// The file opener reads the hint from the source, not from the options.
pub fn with_parquet_options(source: ParquetSource, options: TableParquetOptions) -> ParquetSource {
    let metadata_size_hint = options.global.metadata_size_hint;
    let source = source.with_table_parquet_options(options);
    match metadata_size_hint {
        Some(metadata_size_hint) => source.with_metadata_size_hint(metadata_size_hint),
        None => source,
    }
}

/// Planning-only Parquet metadata attached to a `PartitionedFile`.
///
/// File repartitioning clones these extensions. The optimizer uses the offsets
/// to replace byte splits with whole row groups, then emits ordinary file ranges.
/// Workers do not need this metadata or a custom scan codec.
#[derive(Debug)]
pub struct ParquetScanMetadata {
    pub row_groups: Vec<ParquetRowGroup>,
}

#[derive(Debug)]
pub struct ParquetRowGroup {
    /// The first column's dictionary/data page offset, as used by Parquet range pruning.
    pub offset: i64,
    pub compressed_size: u64,
    pub num_rows: u64,
}

/// Retain the footer metadata needed for partition planning, using the same cache as scan readers.
pub async fn load_parquet_scan_metadata(
    file_groups: Vec<FileGroup>,
    store: &Arc<dyn ObjectStore>,
    metadata_cache: &Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    concurrency: usize,
) -> Result<Vec<FileGroup>> {
    load_parquet_scan_metadata_with_validation(
        file_groups,
        store,
        metadata_cache,
        metadata_size_hint,
        concurrency,
        |_, _| Ok(()),
    )
    .await
}

/// Validate scan columns while the footer is available for partition planning.
pub async fn load_parquet_scan_metadata_with_validation(
    file_groups: Vec<FileGroup>,
    store: &Arc<dyn ObjectStore>,
    metadata_cache: &Arc<FileMetadataCache>,
    metadata_size_hint: Option<usize>,
    concurrency: usize,
    validate: impl Fn(&mut PartitionedFile, &FileMetaData) -> Result<()> + Sync,
) -> Result<Vec<FileGroup>> {
    let validate = &validate;
    let (mut files, statistics): (Vec<_>, Vec<_>) = file_groups
        .into_iter()
        .map(|group| {
            let statistics = group.file_statistics(None).cloned().map(Arc::new);
            (group.into_inner(), statistics)
        })
        .unzip();

    futures::stream::iter(files.iter_mut().flatten().map(Ok))
        .try_for_each_concurrent(concurrency, |file: &mut PartitionedFile| async move {
            let metadata = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                .with_metadata_size_hint(file.metadata_size_hint.or(metadata_size_hint))
                .with_file_metadata_cache(Some(Arc::clone(metadata_cache)))
                .fetch_metadata()
                .await?;
            validate(file, metadata.file_metadata())?;
            let row_groups = metadata
                .row_groups()
                .iter()
                .map(|group| {
                    let column = group.columns().first()?;
                    Some(ParquetRowGroup {
                        offset: column
                            .dictionary_page_offset()
                            .unwrap_or_else(|| column.data_page_offset()),
                        compressed_size: u64::try_from(group.compressed_size()).ok()?,
                        num_rows: u64::try_from(group.num_rows()).ok()?,
                    })
                })
                .collect::<Option<Vec<_>>>();
            if let Some(row_groups) = row_groups {
                file.extensions.insert(ParquetScanMetadata { row_groups });
            }
            Ok::<_, DataFusionError>(())
        })
        .await?;

    Ok(files
        .into_iter()
        .zip(statistics)
        .map(|(files, statistics)| {
            let mut group = FileGroup::new(files);
            if let Some(statistics) = statistics {
                group = group.with_statistics(statistics);
            }
            group
        })
        .collect())
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    use datafusion::execution::cache::cache_manager::{CacheManager, CacheManagerConfig};
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{
        self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use datafusion::parquet::data_type::Int64Type;
    use datafusion::parquet::file::writer::SerializedFileWriter;
    use datafusion::parquet::schema::parser::parse_message_type;
    use datafusion_common::stats::Precision;
    use datafusion_common::{ColumnStatistics, Statistics};
    use futures::stream::BoxStream;
    use tokio::sync::Notify;

    use super::*;

    #[derive(Debug)]
    struct ControlledStore {
        inner: InMemory,
        gates: HashMap<Path, Notify>,
        requests: AtomicUsize,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    impl std::fmt::Display for ControlledStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ControlledStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ControlledStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(active, Ordering::SeqCst);
            self.gates[location].notified().await;
            let result = self.inner.get_opts(location, options).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            result
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn write_raw_id_parquet(values: &[i64]) -> Result<Vec<u8>> {
        let schema = Arc::new(parse_message_type("message test { REQUIRED INT64 id; }")?);
        let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default())?;
        let mut row_group = writer.next_row_group()?;
        let mut column = row_group.next_column()?.expect("id column");
        column
            .typed::<Int64Type>()
            .write_batch(values, None, None)?;
        column.close()?;
        row_group.close()?;
        Ok(writer.into_inner()?)
    }

    #[tokio::test]
    async fn metadata_loads_are_concurrent_and_preserve_groups() -> Result<()> {
        let data = write_raw_id_parquet(&[1, 2, 3])?;
        let metadata_size_hint = data.len();
        let payload = PutPayload::from(data);

        let inner = InMemory::new();
        let paths = [
            "a.parquet",
            "b.parquet",
            "c.parquet",
            "d.parquet",
            "e.parquet",
        ]
        .map(Path::from);
        let mut files = Vec::new();
        for (index, path) in paths.iter().enumerate() {
            inner.put(path, payload.clone()).await?;
            let mut file = PartitionedFile::from(inner.head(path).await?);
            file.metadata_size_hint = Some(metadata_size_hint);
            file.extensions.insert(index);
            files.push(file);
        }
        let statistics = [9, 0, 6].map(|num_rows| {
            Arc::new(Statistics {
                num_rows: Precision::Exact(num_rows),
                total_byte_size: Precision::Exact(num_rows * 8),
                column_statistics: vec![ColumnStatistics::new_unknown()],
            })
        });
        let remaining = files.split_off(3);
        let groups = vec![
            FileGroup::new(files).with_statistics(Arc::clone(&statistics[0])),
            FileGroup::default().with_statistics(Arc::clone(&statistics[1])),
            FileGroup::new(remaining).with_statistics(Arc::clone(&statistics[2])),
        ];
        let controlled = Arc::new(ControlledStore {
            inner,
            gates: paths
                .iter()
                .map(|path| (path.clone(), Notify::new()))
                .collect(),
            requests: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        });
        let store = Arc::clone(&controlled) as Arc<dyn ObjectStore>;
        let cache =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        assert!(paths.iter().all(|path| cache.get(path).is_none()));

        let load = load_parquet_scan_metadata(groups, &store, &cache, Some(8), 2);
        futures::pin_mut!(load);
        assert!(futures::poll!(&mut load).is_pending());
        assert_eq!(controlled.active.load(Ordering::SeqCst), 2);
        assert_eq!(controlled.requests.load(Ordering::SeqCst), 2);

        // Hold the first file until last so completion order differs from file order.
        for (index, path) in paths.iter().enumerate().skip(1) {
            controlled.gates[path].notify_one();
            assert!(futures::poll!(&mut load).is_pending());
            assert_eq!(controlled.peak.load(Ordering::SeqCst), 2);
            assert_eq!(
                controlled.requests.load(Ordering::SeqCst),
                (index + 2).min(paths.len()),
            );
        }
        controlled.gates[&paths[0]].notify_one();
        let Poll::Ready(result) = futures::poll!(&mut load) else {
            return datafusion_common::internal_err!("all released footer loads must complete");
        };
        let groups = result?;
        assert_eq!(controlled.active.load(Ordering::SeqCst), 0);
        assert_eq!(controlled.peak.load(Ordering::SeqCst), 2);
        assert_eq!(controlled.requests.load(Ordering::SeqCst), paths.len());
        assert_eq!(
            groups.iter().map(FileGroup::len).collect::<Vec<_>>(),
            [3, 0, 2]
        );
        for (group, statistics) in groups.iter().zip(&statistics) {
            assert_eq!(group.file_statistics(None), Some(statistics.as_ref()));
        }
        for (index, file) in groups.iter().flat_map(FileGroup::iter).enumerate() {
            assert_eq!(file.path(), &paths[index]);
            assert_eq!(file.metadata_size_hint, Some(metadata_size_hint));
            assert_eq!(file.extensions.get::<usize>(), Some(&index));
            let metadata = file
                .extensions
                .get::<ParquetScanMetadata>()
                .expect("row groups");
            assert_eq!(metadata.row_groups.len(), 1);
            assert_eq!(metadata.row_groups[0].num_rows, 3);
            assert!(cache.get(file.path()).is_some());
        }
        Ok(())
    }

    #[tokio::test]
    async fn sanitizing_parquet_reader_caches_and_sanitizes_dictionary_arrow_schema() -> Result<()>
    {
        use datafusion::arrow::array::{
            ArrayRef, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, Float16Array,
            Int8Array, Int32Array, Int64Array, IntervalYearMonthArray, RecordBatch, StringArray,
            StructArray, UInt8Array, UInt32Array,
        };
        use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit, Schema};
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::arrow::arrow_reader::ArrowReaderMetadata;
        use datafusion::parquet::file::metadata::KeyValue;
        use datafusion::parquet::file::properties::WriterProperties;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use datafusion_datasource::TableSchema;
        use half::f16;

        use crate::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cache =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();

        // 1. Plain Parquet file without ARROW:schema.
        let raw_bytes = write_raw_id_parquet(&[1, 2])?;
        let no_arrow_path = Path::from("no_arrow.parquet");
        store
            .put(&no_arrow_path, PutPayload::from(raw_bytes))
            .await?;

        // 2. String/binary dictionary file with >= 32-bit keys.
        let valid_schema = Arc::new(Schema::new(vec![
            Field::new(
                "s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
                true,
            ),
        ]));
        let valid_batch = RecordBatch::try_new(
            Arc::clone(&valid_schema),
            vec![
                Arc::new(DictionaryArray::try_new(
                    Int32Array::from(vec![0, 1]),
                    Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                )?),
                Arc::new(DictionaryArray::try_new(
                    UInt32Array::from(vec![0, 1]),
                    Arc::new(BinaryArray::from(vec![b"x".as_slice(), b"y".as_slice()])) as ArrayRef,
                )?),
            ],
        )?;
        let mut valid_buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut valid_buf, Arc::clone(&valid_schema), None)?;
            w.write(&valid_batch)?;
            w.close()?;
        }
        let valid_path = Path::from("valid_wide_dict.parquet");
        store.put(&valid_path, PutPayload::from(valid_buf)).await?;

        // 3. Narrow & non-byte-array dictionary file with 300 distinct values (> UInt8 max 256).
        let dict_i8_utf8 = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let narrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", dict_i8_utf8.clone(), true),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Binary)),
                true,
            ),
            Field::new(
                "flag",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean)),
                true,
            ),
            Field::new(
                "num",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
                true,
            ),
            Field::new(
                "f16",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Float16)),
                true,
            ),
            Field::new(
                "dec",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Decimal128(10, 2)),
                ),
                true,
            ),
            Field::new(
                "iv",
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Interval(IntervalUnit::YearMonth)),
                ),
                true,
            ),
            Field::new(
                "nested",
                DataType::Struct(vec![Field::new("x", dict_i8_utf8, true)].into()),
                true,
            ),
        ]));

        let make_batch = |batch_idx: i64| -> Result<RecordBatch> {
            let n = 100usize;
            let base = batch_idx * (n as i64);
            let ids = Int64Array::from_iter_values(base..base + n as i64);
            let i8_keys = Int8Array::from_iter_values((0..n).map(|i| i as i8));
            let u8_keys = UInt8Array::from_iter_values((0..n).map(|i| i as u8));
            let str_vals: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..n).map(|i| format!("val_{}", base + i as i64)),
            ));
            let bin_vals: ArrayRef = Arc::new(BinaryArray::from_iter_values(
                (0..n).map(|i| format!("bin_{}", base + i as i64).into_bytes()),
            ));
            let bool_keys = Int8Array::from_iter_values((0..n).map(|i| (i % 2) as i8));
            let bool_vals: ArrayRef = Arc::new(BooleanArray::from(vec![false, true]));
            let int_vals: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (0..n).map(|i| (base + i as i64) * 10),
            ));
            let f16_vals: ArrayRef = Arc::new(Float16Array::from_iter_values(
                (0..n).map(|i| f16::from_f32(i as f32 * 0.5)),
            ));
            let dec_vals: ArrayRef = Arc::new(
                Decimal128Array::from_iter_values((0..n).map(|i| (base + i as i64) as i128 * 100))
                    .with_precision_and_scale(10, 2)?,
            );
            let iv_vals: ArrayRef = Arc::new(IntervalYearMonthArray::from_iter_values(
                (0..n).map(|i| (base + i as i64) as i32),
            ));
            let s_dict: ArrayRef = Arc::new(DictionaryArray::try_new(
                i8_keys.clone(),
                Arc::clone(&str_vals),
            )?);
            let struct_col: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new(
                    "x",
                    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                    true,
                )]
                .into(),
                vec![Arc::clone(&s_dict)],
                None,
            )?);
            Ok(RecordBatch::try_new(
                Arc::clone(&narrow_schema),
                vec![
                    Arc::new(ids),
                    s_dict,
                    Arc::new(DictionaryArray::try_new(u8_keys, bin_vals)?),
                    Arc::new(DictionaryArray::try_new(bool_keys, bool_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), int_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), f16_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys.clone(), dec_vals)?),
                    Arc::new(DictionaryArray::try_new(i8_keys, iv_vals)?),
                    struct_col,
                ],
            )?)
        };

        let mut narrow_buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut narrow_buf, Arc::clone(&narrow_schema), None)?;
            w.write(&make_batch(0)?)?;
            w.write(&make_batch(1)?)?;
            w.write(&make_batch(2)?)?;
            w.close()?;
        }
        let narrow_path = Path::from("narrow_dicts.parquet");
        store
            .put(&narrow_path, PutPayload::from(narrow_buf))
            .await?;

        // 4. Parquet file with corrupted ARROW:schema must preserve arrow-rs error.
        let corrupt_schema = Arc::new(parse_message_type("message test { REQUIRED INT64 id; }")?);
        let corrupt_props = Arc::new(
            WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    ARROW_SCHEMA_META_KEY.to_string(),
                    "not-valid-base64!!!".to_string(),
                )]))
                .build(),
        );
        let mut corrupt_writer =
            SerializedFileWriter::new(Vec::new(), corrupt_schema, corrupt_props)?;
        {
            let mut rg = corrupt_writer.next_row_group()?;
            let mut col = rg.next_column()?.expect("id column");
            col.typed::<Int64Type>().write_batch(&[1, 2], None, None)?;
            col.close()?;
            rg.close()?;
        }
        let corrupt_path = Path::from("corrupt_arrow_schema.parquet");
        store
            .put(
                &corrupt_path,
                PutPayload::from(corrupt_writer.into_inner()?),
            )
            .await?;

        let prepopulated_schema = Arc::new(Schema::empty());
        let mut prepopulated_file = PartitionedFile::from(store.head(&narrow_path).await?);
        prepopulated_file.arrow_schema = Some(Arc::clone(&prepopulated_schema));

        // Plan-time load_parquet_scan_metadata does zero ARROW:schema decoding and leaves
        // `file.arrow_schema == None` while preserving pre-populated schemas.
        let groups = vec![FileGroup::new(vec![
            PartitionedFile::from(store.head(&no_arrow_path).await?),
            PartitionedFile::from(store.head(&valid_path).await?),
            PartitionedFile::from(store.head(&narrow_path).await?),
            prepopulated_file,
        ])];
        let loaded = load_parquet_scan_metadata(groups, &store, &cache, None, 4).await?;
        let files = loaded[0].files();
        assert!(files[0].arrow_schema.is_none());
        assert!(files[1].arrow_schema.is_none());
        assert!(files[2].arrow_schema.is_none());
        let preserved = files[3].arrow_schema.as_ref().expect("prepopulated schema");
        assert!(Arc::ptr_eq(preserved, &prepopulated_schema));

        // SanitizingParquetFileReaderFactory sanitizes narrow_dicts at execution time, updates
        // FileMetadataCache in place, and returns the exact same Arc on subsequent warm hits.
        let factory =
            SanitizingParquetFileReaderFactory::new(Arc::clone(&store), Arc::clone(&cache));
        let metrics = ExecutionPlanMetricsSet::new();

        // Plain and valid-wide-dict files pass through untouched and cache cleanly.
        let mut r_no_arrow = factory.create_reader(0, files[0].clone(), None, &metrics)?;
        let m_no_arrow_1 = r_no_arrow.get_metadata(None).await?;
        let mut r_no_arrow_2 = factory.create_reader(0, files[0].clone(), None, &metrics)?;
        let m_no_arrow_2 = r_no_arrow_2.get_metadata(None).await?;
        assert!(Arc::ptr_eq(&m_no_arrow_1, &m_no_arrow_2));

        let mut r_valid = factory.create_reader(0, files[1].clone(), None, &metrics)?;
        let m_valid_1 = r_valid.get_metadata(None).await?;
        assert!(verified_metadata_cache().contains(&m_valid_1));
        let mut r_valid_2 = factory.create_reader(0, files[1].clone(), None, &metrics)?;
        let m_valid_2 = r_valid_2.get_metadata(None).await?;
        assert!(Arc::ptr_eq(&m_valid_1, &m_valid_2));

        // Narrow-dict file is sanitized on first execution read and stored back in FileMetadataCache.
        let mut r_narrow_1 = factory.create_reader(0, files[2].clone(), None, &metrics)?;
        let m_narrow_1 = r_narrow_1.get_metadata(None).await?;
        let sanitized = parquet_to_arrow_schema(
            m_narrow_1.file_metadata().schema_descr(),
            m_narrow_1.file_metadata().key_value_metadata(),
        )?;
        assert_eq!(
            sanitized.field(1).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(
            sanitized.field(2).data_type(),
            &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary))
        );
        assert_eq!(sanitized.field(3).data_type(), &DataType::Boolean);
        assert_eq!(sanitized.field(4).data_type(), &DataType::Int64);
        assert_eq!(sanitized.field(5).data_type(), &DataType::Float16);
        assert_eq!(sanitized.field(6).data_type(), &DataType::Decimal128(10, 2));
        assert_eq!(
            sanitized.field(7).data_type(),
            &DataType::Interval(IntervalUnit::YearMonth)
        );
        assert_eq!(
            sanitized.field(8).data_type(),
            &DataType::Struct(
                vec![Field::new(
                    "x",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                )]
                .into()
            )
        );
        // Verify FileMetadataCache now holds the sanitized ParquetMetaData in place.
        let cached_entry = cache.get(&narrow_path).expect("cached narrow metadata");
        let cached_meta = cached_entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
            .expect("CachedParquetMetaData")
            .parquet_metadata();
        assert!(Arc::ptr_eq(cached_meta, &m_narrow_1));
        assert!(verified_metadata_cache().contains(&m_narrow_1));

        // Warm-cache second read returns the exact same sanitized Arc without re-sanitizing.
        let mut r_narrow_2 = factory.create_reader(0, files[2].clone(), None, &metrics)?;
        let m_narrow_2 = r_narrow_2.get_metadata(None).await?;
        assert!(Arc::ptr_eq(&m_narrow_1, &m_narrow_2));

        // Corrupted ARROW:schema still surfaces arrow-rs's decode error via ArrowReaderMetadata.
        let corrupt_file = PartitionedFile::from(store.head(&corrupt_path).await?);
        let mut r_corrupt = factory.create_reader(0, corrupt_file, None, &metrics)?;
        let corrupt_meta = r_corrupt.get_metadata(None).await?;
        let corrupt_res = ArrowReaderMetadata::try_new(corrupt_meta, ArrowReaderOptions::new());
        let Err(corrupt_err) = corrupt_res else {
            return datafusion_common::internal_err!("corrupted ARROW:schema should fail");
        };
        assert!(
            corrupt_err.to_string().contains("ARROW:schema"),
            "unexpected error: {corrupt_err}"
        );

        // Execute end-to-end DataSourceExec scan over the 300-row narrow-dict file.
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new("num", DataType::Int64, true),
            Field::new("f16", DataType::Float16, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("iv", DataType::Interval(IntervalUnit::YearMonth), true),
            Field::new(
                "nested",
                DataType::Struct(vec![Field::new("x", DataType::Utf8, true)].into()),
                true,
            ),
        ]));
        let ctx = SessionContext::new();
        let url = ObjectStoreUrl::parse("memory://scan_dict_test/")?;
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store));
        let source = ParquetSource::new(TableSchema::from(Arc::clone(&logical_schema)))
            .with_parquet_file_reader_factory(Arc::new(SanitizingParquetFileReaderFactory::new(
                Arc::clone(&store),
                Arc::clone(&cache),
            )));
        let scan_cfg = FileScanConfigBuilder::new(url.clone(), Arc::new(source))
            .with_file_groups(vec![FileGroup::new(vec![files[2].clone()])])
            .with_expr_adapter(Some(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {})))
            .build();
        let batches = collect(DataSourceExec::from_data_source(scan_cfg), ctx.task_ctx()).await?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 300);

        // Verify execution-time sanitization still works when FileMetadataCache is disabled (0-limit).
        let zero_cache =
            CacheManager::try_new(&CacheManagerConfig::default().with_metadata_cache_limit(0))?
                .get_file_metadata_cache();
        let uncached_file = PartitionedFile::from(store.head(&narrow_path).await?);
        let uncached_source = ParquetSource::new(TableSchema::from(logical_schema))
            .with_parquet_file_reader_factory(Arc::new(SanitizingParquetFileReaderFactory::new(
                Arc::clone(&store),
                zero_cache,
            )));
        let uncached_cfg = FileScanConfigBuilder::new(url, Arc::new(uncached_source))
            .with_file_groups(vec![FileGroup::new(vec![uncached_file])])
            .with_expr_adapter(Some(Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {})))
            .build();
        let uncached_batches = collect(
            DataSourceExec::from_data_source(uncached_cfg),
            ctx.task_ctx(),
        )
        .await?;
        let uncached_rows: usize = uncached_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(uncached_rows, 300);
        Ok(())
    }

    #[test]
    fn verified_metadata_cache_reclaims_dead_weak_and_evicts_clock() -> Result<()> {
        let raw_bytes = Bytes::from(write_raw_id_parquet(&[1, 2, 3])?);
        let make_meta = || -> Result<Arc<ParquetMetaData>> {
            Ok(Arc::new(
                ParquetMetaDataReader::new().parse_and_finish(&raw_bytes)?,
            ))
        };

        let cache = VerifiedMetadataCache::new();
        let m0 = make_meta()?;
        assert!(!cache.contains(&m0));
        cache.insert(&m0);
        assert!(cache.contains(&m0));
        // Duplicate insert is idempotent.
        cache.insert(&m0);
        assert!(cache.contains(&m0));

        // Find VERIFIED_WAYS + 2 allocations that land in the same (shard, bucket) as m0.
        let target_loc = VerifiedMetadataCache::locate(Arc::as_ptr(&m0));
        let mut same_bucket = vec![m0];
        let mut hold = Vec::new();
        while same_bucket.len() < VERIFIED_WAYS + 2 {
            let candidate = make_meta()?;
            if VerifiedMetadataCache::locate(Arc::as_ptr(&candidate)) == target_loc {
                same_bucket.push(candidate);
            } else {
                hold.push(candidate);
            }
        }
        drop(hold);

        // Fill all 4 ways of the bucket.
        for item in &same_bucket[1..VERIFIED_WAYS] {
            cache.insert(item);
        }
        for item in &same_bucket[..VERIFIED_WAYS] {
            assert!(cache.contains(item));
        }

        // Drop way 1; inserting a new entry must reclaim the dead Weak slot without evicting live entries.
        let mut live = same_bucket;
        let dropped = live.remove(1);
        drop(dropped);
        let replacement = live.pop().expect("replacement");
        cache.insert(&replacement);
        assert!(cache.contains(&replacement));
        for item in &live[..VERIFIED_WAYS - 1] {
            assert!(cache.contains(item));
        }

        // Now all 4 ways are live; inserting one more triggers clock eviction of way 0.
        let overflow = live.pop().expect("overflow");
        cache.insert(&overflow);
        assert!(cache.contains(&overflow));
        assert!(!cache.contains(&live[0]));
        Ok(())
    }

    #[tokio::test]
    async fn object_store_parquet_reader_respects_skip_arrow_metadata() -> Result<()> {
        use datafusion::arrow::array::{
            ArrayRef, DictionaryArray, Int8Array, Int64Array, RecordBatch, StringArray,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
        use datafusion::parquet::file::metadata::KeyValue;
        use datafusion::parquet::file::properties::WriterProperties;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // 1. Narrow Int8 dictionary file with 300 distinct strings in 1 row group.
        let narrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "s",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ]));
        let mut narrow_buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut narrow_buf, Arc::clone(&narrow_schema), None)?;
            for batch_idx in 0..3i64 {
                let n = 100usize;
                let base = batch_idx * n as i64;
                let ids = Int64Array::from_iter_values(base..base + n as i64);
                let keys = Int8Array::from_iter_values((0..n).map(|i| i as i8));
                let vals: ArrayRef = Arc::new(StringArray::from_iter_values(
                    (0..n).map(|i| format!("k_{}", base + i as i64)),
                ));
                let batch = RecordBatch::try_new(
                    Arc::clone(&narrow_schema),
                    vec![
                        Arc::new(ids),
                        Arc::new(DictionaryArray::try_new(keys, vals)?),
                    ],
                )?;
                w.write(&batch)?;
            }
            w.close()?;
        }
        let narrow_path = Path::from("os_narrow.parquet");
        let narrow_len = narrow_buf.len() as u64;
        store
            .put(&narrow_path, PutPayload::from(narrow_buf))
            .await?;

        // Default ObjectStoreParquetReader sanitizes narrow ARROW:schema and reads all 300 rows.
        let default_reader =
            ObjectStoreParquetReader::new(Arc::clone(&store), narrow_path, narrow_len, None);
        let default_batches: Vec<RecordBatch> =
            ParquetRecordBatchStreamBuilder::new(default_reader)
                .await?
                .build()?
                .try_collect()
                .await?;
        let default_rows: usize = default_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(default_rows, 300);

        // 2. Parquet file with corrupted base64 ARROW:schema.
        let write_with_arrow_schema = |arrow_schema_val: String| -> Result<Vec<u8>> {
            let schema = Arc::new(parse_message_type("message test { REQUIRED INT64 id; }")?);
            let props = Arc::new(
                WriterProperties::builder()
                    .set_key_value_metadata(Some(vec![KeyValue::new(
                        ARROW_SCHEMA_META_KEY.to_string(),
                        arrow_schema_val,
                    )]))
                    .build(),
            );
            let mut writer = SerializedFileWriter::new(Vec::new(), schema, props)?;
            let mut rg = writer.next_row_group()?;
            let mut col = rg.next_column()?.expect("id column");
            col.typed::<Int64Type>()
                .write_batch(&[10, 20, 30], None, None)?;
            col.close()?;
            rg.close()?;
            Ok(writer.into_inner()?)
        };

        let corrupt_bytes = write_with_arrow_schema("not-valid-base64!!!".to_string())?;
        let corrupt_path = Path::from("os_corrupt.parquet");
        let corrupt_len = corrupt_bytes.len() as u64;
        store
            .put(&corrupt_path, PutPayload::from(corrupt_bytes))
            .await?;

        // Default mode preserves arrow-rs decode error.
        let corrupt_default = ObjectStoreParquetReader::new(
            Arc::clone(&store),
            corrupt_path.clone(),
            corrupt_len,
            None,
        );
        let Err(err) = ParquetRecordBatchStreamBuilder::new(corrupt_default).await else {
            return datafusion_common::internal_err!(
                "default reader should fail on corrupted ARROW:schema"
            );
        };
        assert!(err.to_string().contains("ARROW:schema"));

        // skip_arrow_metadata=true succeeds cleanly on corrupted base64 ARROW:schema.
        let corrupt_skip =
            ObjectStoreParquetReader::new(Arc::clone(&store), corrupt_path, corrupt_len, None)
                .with_skip_arrow_metadata(true);
        let corrupt_batches: Vec<RecordBatch> = ParquetRecordBatchStreamBuilder::new_with_options(
            corrupt_skip,
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )
        .await?
        .build()?
        .try_collect()
        .await?;
        let corrupt_rows: usize = corrupt_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(corrupt_rows, 3);

        // 3. Valid FlatBuffer ARROW:schema with narrow dict + extra phantom column not in Parquet schema.
        let mismatched_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "phantom",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        let mismatched_bytes = write_with_arrow_schema(encode_arrow_schema(&mismatched_schema))?;
        let mismatched_path = Path::from("os_mismatched.parquet");
        let mismatched_len = mismatched_bytes.len() as u64;
        store
            .put(&mismatched_path, PutPayload::from(mismatched_bytes))
            .await?;

        let mismatched_skip = ObjectStoreParquetReader::new(
            Arc::clone(&store),
            mismatched_path,
            mismatched_len,
            None,
        )
        .with_skip_arrow_metadata(true);
        let mismatched_batches: Vec<RecordBatch> =
            ParquetRecordBatchStreamBuilder::new_with_options(
                mismatched_skip,
                ArrowReaderOptions::new().with_skip_arrow_metadata(true),
            )
            .await?
            .build()?
            .try_collect()
            .await?;
        let mismatched_rows: usize = mismatched_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(mismatched_rows, 3);
        Ok(())
    }
}
