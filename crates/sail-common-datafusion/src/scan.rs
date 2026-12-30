// SPDX-License-Identifier: Apache-2.0

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::config::TableParquetOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::{FileGroup, ParquetSource};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::object_store::path::Path as ObjectPath;
use datafusion::object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{
    FileMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion_common::{DataFusionError, Result};
use futures::future::BoxFuture;
use futures::{FutureExt, TryFutureExt, TryStreamExt};

fn parquet_object_store_error(error: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

#[derive(Debug, Clone)]
pub struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    file_size: u64,
    metadata_size_hint: Option<usize>,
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
        }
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
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_prefetch_hint(metadata_size_hint)
                .with_arrow_reader_options(options)
                .load_and_finish(self, file_size)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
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
#[derive(Debug, PartialEq, Eq)]
pub struct ParquetScanMetadata {
    pub row_groups: Vec<ParquetRowGroup>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ParquetRowGroup {
    /// The first column's dictionary/data page offset, as used by Parquet range pruning.
    pub offset: i64,
    pub compressed_size: u64,
    pub num_rows: u64,
}

/// Marks a [`PartitionedFile`] as protocol-immutable (e.g. Delta Lake or Iceberg data files)
/// so distributed workers and Parquet caches know remote caching is safe without `e_tag`/`version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImmutableParquetFile;

/// Fetches Parquet footer metadata for scan planning, allowing cache-scoping
/// implementations (such as `sail-cache`) to wrap metadata reads without
/// introducing a crate dependency cycle.
pub trait ParquetMetadataFetcher: Send + Sync {
    fn fetch_metadata<'a>(
        &'a self,
        store: &'a Arc<dyn ObjectStore>,
        object_meta: &'a ObjectMeta,
        metadata_size_hint: Option<usize>,
        page_index_policy: Option<PageIndexPolicy>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>>;
}

impl ParquetMetadataFetcher for Arc<FileMetadataCache> {
    fn fetch_metadata<'a>(
        &'a self,
        store: &'a Arc<dyn ObjectStore>,
        object_meta: &'a ObjectMeta,
        metadata_size_hint: Option<usize>,
        page_index_policy: Option<PageIndexPolicy>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            DFParquetMetadata::new(store.as_ref(), object_meta)
                .with_metadata_size_hint(metadata_size_hint)
                .with_page_index_policy(page_index_policy)
                .with_file_metadata_cache(Some(Arc::clone(self)))
                .fetch_metadata()
                .await
        }
        .boxed()
    }
}

/// Retain the footer metadata needed for partition planning, using the same cache as scan readers.
pub async fn load_parquet_scan_metadata(
    file_groups: Vec<FileGroup>,
    store: &Arc<dyn ObjectStore>,
    metadata_fetcher: &(impl ParquetMetadataFetcher + ?Sized),
    metadata_size_hint: Option<usize>,
    concurrency: usize,
) -> Result<Vec<FileGroup>> {
    load_parquet_scan_metadata_with_validation(
        file_groups,
        store,
        metadata_fetcher,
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
    metadata_fetcher: &(impl ParquetMetadataFetcher + ?Sized),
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
            let metadata = metadata_fetcher
                .fetch_metadata(
                    store,
                    &file.object_meta,
                    file.metadata_size_hint.or(metadata_size_hint),
                    // Row group offsets come from the footer. The scan loads indexes on demand.
                    Some(PageIndexPolicy::Skip),
                )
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

    #[tokio::test]
    async fn metadata_loads_are_concurrent_and_preserve_groups() -> Result<()> {
        let schema = Arc::new(parse_message_type("message test { REQUIRED INT64 id; }")?);
        let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default())?;
        let mut row_group = writer.next_row_group()?;
        let mut column = row_group.next_column()?.expect("id column");
        column
            .typed::<Int64Type>()
            .write_batch(&[1, 2, 3], None, None)?;
        column.close()?;
        row_group.close()?;
        let data = writer.into_inner()?;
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
}
