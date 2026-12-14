// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::logical_expr::{Expr, Volatility};
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DataFusionError, GetExt, Result, exec_err, plan_err};
use datafusion_datasource::ListingTableUrl;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_session::Session;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use sail_common_datafusion::schema_evolution::{StructFieldIndex, StructFieldMatching};
use sail_common_datafusion::session::config::SessionConfigService;

use crate::listing::partition::{BasePathOptions, PartitionDiscovery};
use crate::listing::pruned_partition_list::{head_with_cache, list_with_cache};
use crate::listing::source::ListingFileSample;
use crate::url::{ListingReadPath, PathGlobFilter};

/// What normalization does with an inferred nanosecond timestamp.
///
/// Spark has no nanosecond timestamp type, so a nanosecond column has to be either rejected or
/// truncated. Which one matches Spark depends on the format, so the format's reader chooses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NanosecondTimestamps {
    /// Leave nanoseconds alone, so that the Arrow-to-Spark conversion reports them rather than
    /// losing precision silently. This is what Spark's Parquet reader does: it accepts `MILLIS`
    /// and `MICROS` but rejects `NANOS` (SPARK-40819).
    Report,
    /// Widen nanoseconds to microseconds, discarding the last three digits. This is what Spark's
    /// text-format readers do: given `2018-05-01 00:00:05.123456789`, Spark's CSV reader with
    /// `inferSchema` infers a timestamp and stores `.123456` (verified on Spark 4.0.1; its JSON
    /// reader with `inferTimestamp` does the same).
    WidenToMicrosecond,
}

/// Rewrites inferred field types that have no Spark counterpart.
///
/// Spark's type system is narrower than Arrow's, and the Arrow-to-Spark conversion rejects
/// what it cannot represent. Coercing the inferred schema here, rather than letting the
/// conversion fail later, keeps files readable that DataFusion can already read: the listing
/// table casts each file to this schema as it scans.
///
/// This runs on a schema a format has already inferred and normalized, so it applies the
/// conservative [`NanosecondTimestamps::Report`] policy; widening, where the format wants it, has
/// happened in [`try_merge_normalized`] already.
pub fn rewrite_unsupported_fields(schema: Arc<Schema>) -> Arc<Schema> {
    Arc::new(normalize_unsupported_fields(
        &schema,
        NanosecondTimestamps::Report,
    ))
}

/// Merges per-file inferred schemas, normalizing each one before the merge.
///
/// [`Schema::try_merge`] rejects fields whose data types differ, so the normalization has to
/// happen before the merge rather than after it. A directory holding the same column as
/// `timestamp[ms]` in one file and `timestamp[us]` in another would otherwise fail to merge,
/// even though Spark represents both as a single timestamp type, and that failure would occur
/// before [`rewrite_unsupported_fields`] ever ran.
pub fn try_merge_normalized(
    schemas: impl IntoIterator<Item = Schema>,
    nanoseconds: NanosecondTimestamps,
) -> Result<Schema> {
    try_merge_normalized_with_matching(schemas, nanoseconds, StructFieldMatching::Name)
}

/// Merges per-file inferred schemas with field-name matching controlled by `matching`,
/// normalizing each schema before merging.
///
/// When `matching` is [`StructFieldMatching::CaseInsensitiveName`], corresponding top-level
/// and nested struct fields across files that differ only in casing are aligned to the
/// first-seen casing before [`Schema::try_merge`], preventing duplicate columns or struct
/// fields in inferred multi-file schemas.
pub fn try_merge_normalized_with_matching(
    schemas: impl IntoIterator<Item = Schema>,
    nanoseconds: NanosecondTimestamps,
    matching: StructFieldMatching,
) -> Result<Schema> {
    let mut normalized = schemas
        .into_iter()
        .map(|schema| normalize_unsupported_fields(&schema, nanoseconds));
    if matching == StructFieldMatching::Name {
        return Ok(Schema::try_merge(normalized)?);
    }
    let Some(first) = normalized.next() else {
        return Ok(Schema::empty());
    };
    let mut merged = Schema::try_merge([first])?;
    for schema in normalized {
        let schema = Schema::try_merge([schema])?;
        let aligned = align_schema_for_merge(&merged, &schema, matching)?;
        merged = Schema::try_merge([merged, aligned])?;
    }
    Ok(merged)
}

fn align_schema_for_merge(
    base: &Schema,
    incoming: &Schema,
    matching: StructFieldMatching,
) -> Result<Schema> {
    let fields = align_struct_fields_for_merge(base.fields(), incoming.fields(), matching)?;
    Ok(Schema::new_with_metadata(
        fields,
        incoming.metadata().clone(),
    ))
}

fn align_struct_fields_for_merge(
    base_fields: &Fields,
    incoming_fields: &Fields,
    matching: StructFieldMatching,
) -> Result<Fields> {
    if incoming_fields.is_empty() {
        return Ok(Fields::empty());
    }
    let index = StructFieldIndex::new(base_fields, matching);
    let mut matched_base = vec![false; base_fields.len()];
    let mut aligned = Vec::with_capacity(incoming_fields.len());
    for field in incoming_fields {
        if let Some((base_idx, base_field)) = index.find_matching_field(field)? {
            if matched_base[base_idx] {
                return exec_err!("Multiple physical fields match '{}'", base_field.name());
            }
            matched_base[base_idx] = true;
            let aligned_type =
                align_data_type_for_merge(base_field.data_type(), field.data_type(), matching)?;
            aligned.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_name(base_field.name().clone())
                    .with_data_type(aligned_type),
            ));
        } else {
            aligned.push(Arc::clone(field));
        }
    }
    Ok(aligned.into())
}

fn align_child_field_for_merge(
    base_field: &Arc<Field>,
    incoming_field: &Arc<Field>,
    matching: StructFieldMatching,
) -> Result<Arc<Field>> {
    let aligned_type =
        align_data_type_for_merge(base_field.data_type(), incoming_field.data_type(), matching)?;
    if &aligned_type == incoming_field.data_type() {
        Ok(Arc::clone(incoming_field))
    } else {
        Ok(Arc::new(
            incoming_field.as_ref().clone().with_data_type(aligned_type),
        ))
    }
}

fn align_data_type_for_merge(
    base: &DataType,
    incoming: &DataType,
    matching: StructFieldMatching,
) -> Result<DataType> {
    Ok(match (base, incoming) {
        (DataType::Struct(base_fields), DataType::Struct(incoming_fields)) => DataType::Struct(
            align_struct_fields_for_merge(base_fields, incoming_fields, matching)?,
        ),
        (DataType::List(base_elem), DataType::List(incoming_elem)) => DataType::List(
            align_child_field_for_merge(base_elem, incoming_elem, matching)?,
        ),
        (DataType::LargeList(base_elem), DataType::LargeList(incoming_elem)) => {
            DataType::LargeList(align_child_field_for_merge(
                base_elem,
                incoming_elem,
                matching,
            )?)
        }
        (
            DataType::FixedSizeList(base_elem, base_len),
            DataType::FixedSizeList(incoming_elem, incoming_len),
        ) if base_len == incoming_len => DataType::FixedSizeList(
            align_child_field_for_merge(base_elem, incoming_elem, matching)?,
            *incoming_len,
        ),
        (DataType::ListView(base_elem), DataType::ListView(incoming_elem)) => DataType::ListView(
            align_child_field_for_merge(base_elem, incoming_elem, matching)?,
        ),
        (DataType::LargeListView(base_elem), DataType::LargeListView(incoming_elem)) => {
            DataType::LargeListView(align_child_field_for_merge(
                base_elem,
                incoming_elem,
                matching,
            )?)
        }
        (DataType::Map(base_entries, _), DataType::Map(incoming_entries, sorted)) => {
            let aligned_entries = match (base_entries.data_type(), incoming_entries.data_type()) {
                (DataType::Struct(base_kv), DataType::Struct(incoming_kv))
                    if base_kv.len() == incoming_kv.len() =>
                {
                    let kv = base_kv
                        .iter()
                        .zip(incoming_kv.iter())
                        .map(|(b, i)| align_child_field_for_merge(b, i, matching))
                        .collect::<Result<Fields>>()?;
                    Arc::new(
                        incoming_entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(kv)),
                    )
                }
                _ => Arc::clone(incoming_entries),
            };
            DataType::Map(aligned_entries, *sorted)
        }
        (DataType::Dictionary(_, base_val), DataType::Dictionary(incoming_key, incoming_val)) => {
            DataType::Dictionary(
                incoming_key.clone(),
                Box::new(align_data_type_for_merge(base_val, incoming_val, matching)?),
            )
        }
        (
            DataType::RunEndEncoded(_, base_val),
            DataType::RunEndEncoded(incoming_ends, incoming_val),
        ) => DataType::RunEndEncoded(
            Arc::clone(incoming_ends),
            align_child_field_for_merge(base_val, incoming_val, matching)?,
        ),
        (
            DataType::Union(base_fields, base_mode),
            DataType::Union(incoming_fields, incoming_mode),
        ) if base_mode == incoming_mode => {
            let mut aligned = Vec::with_capacity(incoming_fields.len());
            for (tid, incoming_field) in incoming_fields.iter() {
                if let Some((_, base_field)) = base_fields.iter().find(|(id, _)| *id == tid) {
                    aligned.push((
                        tid,
                        align_child_field_for_merge(base_field, incoming_field, matching)?,
                    ));
                } else {
                    aligned.push((tid, Arc::clone(incoming_field)));
                }
            }
            DataType::Union(aligned.into_iter().collect(), *incoming_mode)
        }
        _ => incoming.clone(),
    })
}

fn normalize_unsupported_fields(schema: &Schema, nanoseconds: NanosecondTimestamps) -> Schema {
    // TODO: Apply Spark-compatible type normalization recursively inside structs, lists, and
    // maps. Only top-level fields are normalized today, so nested millisecond timestamps remain
    // unsupported even though Spark accepts them (SPARK recurses through nested timestamp leaves).
    let new_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            // Spark has neither Utf8View nor BinaryView, so coerce view types to their plain
            // counterparts. This also lets a directory that mixes a view file with a plain one
            // (e.g. a raw write followed by an INSERT) merge, since `Schema::try_merge` rejects
            // Utf8View-vs-Utf8 and BinaryView-vs-Binary.
            DataType::Utf8View => field.as_ref().clone().with_data_type(DataType::Utf8),
            DataType::BinaryView => field.as_ref().clone().with_data_type(DataType::Binary),
            // Spark timestamps are microseconds, so second and millisecond timestamps are
            // widened here; the conversion would otherwise reject them even though the
            // widening is lossless.
            DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, tz) => field
                .as_ref()
                .clone()
                .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, tz.clone())),
            // Nanoseconds are lossy to widen, so what matches Spark depends on the format; see
            // [`NanosecondTimestamps`]. For Parquet they are left alone and therefore reported
            // rather than silently truncated; for a text format Spark itself truncates, so
            // rejecting the column would be the larger deviation.
            DataType::Timestamp(TimeUnit::Nanosecond, tz)
                if nanoseconds == NanosecondTimestamps::WidenToMicrosecond =>
            {
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, tz.clone()))
            }
            _ => field.as_ref().clone(),
        })
        .collect();

    Schema::new_with_metadata(new_fields, schema.metadata().clone())
}

fn ends_with_ignore_ascii_case(s: &str, suffix: &str) -> bool {
    s.len() >= suffix.len()
        && s.as_bytes()[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes())
}

/// Infer file-level compression from file names.
///
/// This function returns a concrete compression (including "uncompressed") when *all* sampled files
/// end with the same compression suffix, or [`None`] if the file sample is empty.
/// This function returns an error when sampled files contain a mix of compressed and uncompressed
/// files or multiple compression types.
pub fn infer_listing_compression(
    files: &[ListingFileSample<'_>],
) -> Result<Option<CompressionTypeVariant>> {
    let mut inferred: Option<CompressionTypeVariant> = None;
    for group in files {
        for object in &group.objects {
            let path = object.location.as_ref();
            let compression = [
                CompressionTypeVariant::GZIP,
                CompressionTypeVariant::BZIP2,
                CompressionTypeVariant::XZ,
                CompressionTypeVariant::ZSTD,
            ]
            .into_iter()
            .find(|variant| {
                let ext = FileCompressionType::from(*variant).get_ext();
                ends_with_ignore_ascii_case(path, &ext)
            })
            .unwrap_or(CompressionTypeVariant::UNCOMPRESSED);

            match inferred {
                None => inferred = Some(compression),
                Some(x) if x == compression => {}
                Some(_) => return plan_err!("found mixed compression types"),
            }
        }
    }

    Ok(inferred)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaSampling {
    Sample,
    /// Multiline CSV infers types from whole files, including loose files in a partitioned table.
    MultilineCsv,
    /// Ordinary Parquet reads use the existing bounded sample when mergeSchema is unset.
    SampleParquet,
    /// Prefer a summary footer, falling back to the lexicographically first data file.
    SingleParquet,
    MergeParquet {
        summaries_only: bool,
    },
}

/// Collect the files needed for schema and compression inference. Bounded samples are per
/// original input, and partition discovery examines every leaf directory below basePath.
#[expect(clippy::too_many_arguments)]
pub(super) async fn sample_listing_files<'a>(
    ctx: &dyn Session,
    inputs: &'a [Vec<ListingReadPath>],
    path_glob_filter: Option<&PathGlobFilter>,
    partition_directories_only: bool,
    base_path: Option<&BasePathOptions>,
    recursive: bool,
    registered: bool,
    sampling: SchemaSampling,
    resolved_metas: &crate::url::ResolvedFileMetas,
) -> Result<(Vec<ListingFileSample<'a>>, PartitionDiscovery)> {
    const SAMPLE_SIZE: usize = 10;
    let merge = matches!(sampling, SchemaSampling::MergeParquet { .. });
    let all_files = merge || sampling == SchemaSampling::MultilineCsv;
    let ignore_subdirectory = ctx
        .config_options()
        .execution
        .listing_table_ignore_subdirectory;
    let directory_order =
        sampling == SchemaSampling::MultilineCsv && uses_directory_listing(ctx, inputs)?;
    let mut discovery = PartitionDiscovery::default();
    let mut samples = Vec::new();
    let mut direct_samples = Vec::new();
    let mut footer = None;
    let mut direct_footer = None;

    let meta_fetch_concurrency: usize =
        ctx.config_options().execution.meta_fetch_concurrency.into();
    let listed_inputs: Vec<_> = futures::stream::iter(0..inputs.len())
        .map(|idx| async move {
            let roots = &inputs[idx];
            let Some(first) = roots.first() else {
                return Ok::<_, DataFusionError>(None);
            };
            // Glob alternatives from one input use the same object store.
            let first = &first.url;
            let store = ctx.runtime_env().object_store(first)?;
            let mut per_root = Vec::with_capacity(roots.len());
            let mut counted = 0usize;
            'roots: for root in roots {
                let url = &root.url;
                let mut collected = Vec::new();
                if !registered
                    && !root.has_alternatives()
                    && !url.is_collection()
                    && let Some(meta) = resolved_metas
                        .get(&(url.object_store().as_str().to_string(), url.prefix().clone()))
                {
                    if root.selects(&meta.location, ignore_subdirectory)
                        && (!partition_directories_only
                            || in_partition_directories(url, &meta.location))
                        && !has_hidden_path_component(url, &meta.location)
                    {
                        collected.push(meta.clone());
                    }
                    per_root.push((root, collected));
                    continue;
                }
                let mut alt_counts =
                    (base_path.is_none() && !all_files && root.alternative_count() > 1)
                        .then(|| vec![0usize; root.alternative_count()]);
                let mut files = if registered {
                    list_partition_files(url, store.as_ref(), None).await?
                } else {
                    list_all_files(root, ctx, store.as_ref(), None, partition_directories_only)
                        .await?
                };
                while let Some(file) = files.try_next().await? {
                    let selected = matches_path_glob_filter(path_glob_filter, &file.location);
                    let name = file.location.filename().unwrap_or_default();
                    let metadata_file = is_metadata_file(name);
                    let parquet_summary = matches!(name, "_common_metadata" | "_metadata");
                    let counts_toward_sample = selected
                        && !((metadata_file
                            && matches!(
                                sampling,
                                SchemaSampling::Sample | SchemaSampling::MultilineCsv
                            ))
                            || (!parquet_summary && file.size == 0))
                        && !(sampling == SchemaSampling::SingleParquet
                            || (sampling == SchemaSampling::SampleParquet && parquet_summary))
                        && !(!parquet_summary
                            && matches!(
                                sampling,
                                SchemaSampling::MergeParquet {
                                    summaries_only: true
                                }
                            ));
                    let done = if counts_toward_sample && base_path.is_none() && !all_files {
                        if let Some(counts) = alt_counts.as_mut() {
                            for (index, count) in counts.iter_mut().enumerate() {
                                if *count < SAMPLE_SIZE
                                    && root.alternative_matches(
                                        index,
                                        &file.location,
                                        ignore_subdirectory,
                                    )
                                {
                                    *count += 1;
                                }
                            }
                            counts.iter().all(|&count| count >= SAMPLE_SIZE)
                        } else {
                            counted += 1;
                            counted == SAMPLE_SIZE
                        }
                    } else {
                        false
                    };
                    collected.push(file);
                    if done {
                        per_root.push((root, collected));
                        break 'roots;
                    }
                }
                per_root.push((root, collected));
            }
            Ok(Some((first, store, per_root)))
        })
        .buffered(meta_fetch_concurrency)
        .try_collect()
        .await?;

    for item in listed_inputs {
        let Some((first, store, per_root)) = item else {
            continue;
        };
        let mut objects = Vec::new();
        let mut direct = Vec::new();
        let mut has_listed_file = false;
        let mut has_direct_file = false;
        'roots: for (root, files) in per_root {
            let url = &root.url;
            let start = objects.len();
            let mut alt_counts =
                (base_path.is_none() && !all_files && root.alternative_count() > 1)
                    .then(|| vec![0usize; root.alternative_count()]);
            for file in files {
                let selected = matches_path_glob_filter(path_glob_filter, &file.location);
                let name = file.location.filename().unwrap_or_default();
                let metadata_file = is_metadata_file(name);
                let partitioned = if metadata_file {
                    true
                } else if let Some(base) = base_path {
                    // Even empty and filtered files participate in partition discovery.
                    discovery.observe(url, &file.location, Some(base))?
                } else {
                    if !recursive && !registered && selected && file.size > 0 {
                        discovery.observe(url, &file.location, None)?;
                    }
                    true
                };
                if !selected {
                    continue;
                }
                let direct_input = base_path.is_some() && is_direct_input(url, &file.location);
                has_listed_file |= partitioned;
                has_direct_file |= direct_input;
                // Spark excludes metadata prefixes from row scans and partition discovery.
                // Only the two exact filenames receive special treatment when choosing footers.
                let parquet_summary = matches!(name, "_common_metadata" | "_metadata");
                if (metadata_file
                    && matches!(
                        sampling,
                        SchemaSampling::Sample | SchemaSampling::MultilineCsv
                    ))
                    || (!parquet_summary && file.size == 0)
                {
                    continue;
                }
                if sampling == SchemaSampling::SingleParquet
                    || (sampling == SchemaSampling::SampleParquet && parquet_summary)
                {
                    if direct_input {
                        keep_parquet_footer(&mut direct_footer, url, &store, &file);
                    }
                    keep_parquet_footer(&mut footer, url, &store, &file);
                    continue;
                }
                if !parquet_summary
                    && matches!(
                        sampling,
                        SchemaSampling::MergeParquet {
                            summaries_only: true
                        }
                    )
                {
                    continue;
                }
                if direct_input && (all_files || direct.len() < SAMPLE_SIZE) {
                    direct.push(file.clone());
                }
                let sample_file = if all_files {
                    true
                } else if let Some(counts) = alt_counts.as_mut() {
                    let mut needed = false;
                    for (index, count) in counts.iter_mut().enumerate() {
                        if *count < SAMPLE_SIZE
                            && root.alternative_matches(index, &file.location, ignore_subdirectory)
                        {
                            *count += 1;
                            needed = true;
                        }
                    }
                    needed
                } else {
                    objects.len() < SAMPLE_SIZE
                };
                if (partitioned || all_files) && sample_file {
                    objects.push(file);
                }
                if base_path.is_none()
                    && !all_files
                    && alt_counts
                        .as_ref()
                        .map_or(objects.len() == SAMPLE_SIZE, |counts| {
                            counts.iter().all(|&count| count >= SAMPLE_SIZE)
                        })
                {
                    break 'roots;
                }
            }
            if directory_order && url.is_collection() {
                order_csv_directory_files(&mut objects, start, url.prefix());
            }
        }
        samples.push(ListingFileSample {
            url: first,
            store,
            objects,
            has_listed_file,
        });
        direct_samples.push((direct, has_direct_file));
    }
    if base_path.is_some() && !discovery.has_partitions() {
        for (sample, (direct, listed)) in samples.iter_mut().zip(direct_samples) {
            sample.objects = direct;
            sample.has_listed_file = listed;
        }
        footer = direct_footer;
    }
    if let Some((url, store, object)) = footer {
        samples = vec![ListingFileSample {
            url,
            store,
            objects: vec![object],
            has_listed_file: true,
        }];
    }
    Ok((samples, discovery))
}

/// Spark can use a flat recursive listing for a single root on configured filesystems.
fn uses_directory_listing(ctx: &dyn Session, inputs: &[Vec<ListingReadPath>]) -> Result<bool> {
    let [roots] = inputs else { return Ok(true) };
    let [url] = roots.as_slice() else {
        return Ok(true);
    };
    let schemes = ctx
        .config()
        .get_extension::<SessionConfigService>()
        .map(|service| service.get_option("spark.sql.sources.useListFilesFileSystemList"))
        .transpose()?
        .flatten();
    Ok(!schemes
        .as_deref()
        .unwrap_or("s3a")
        .split(',')
        .any(|scheme| scheme.trim().eq_ignore_ascii_case(url.url.scheme())))
}

/// Hadoop emits the immediate files in each directory before walking its child directories.
/// Preserve the listing order of sibling directories and of files in the same directory.
fn order_csv_directory_files(files: &mut Vec<ObjectMeta>, start: usize, root: &Path) {
    if files.len() - start < 2 {
        return;
    }
    fn relative<'a>(file: &'a ObjectMeta, root: &Path) -> &'a str {
        file.location
            .as_ref()
            .strip_prefix(root.as_ref())
            .unwrap_or(file.location.as_ref())
            .trim_start_matches('/')
    }
    if files[start..]
        .iter()
        .all(|file| !relative(file, root).contains('/'))
    {
        return;
    }
    let mut directories = HashMap::<String, usize>::new();
    let mut entries = Vec::new();
    for file in files.drain(start..) {
        let path = relative(&file, root);
        let mut order = Vec::new();
        for (end, _) in path.match_indices('/') {
            let directory = &path[..end];
            let id = match directories.get(directory) {
                Some(&id) => id,
                None => {
                    let id = directories.len();
                    directories.insert(directory.to_owned(), id);
                    id
                }
            };
            order.push(id);
        }
        entries.push((order, file));
    }
    // Ancestor keys are strict prefixes of their descendants.
    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    files.extend(entries.into_iter().map(|(_, file)| file));
}

/// Spark orders Parquet schemas by Hadoop Path.toString, a qualified, decoded UTF-16 string.
pub(crate) fn parquet_path_sort_key<'a>(
    url: &'a ListingTableUrl,
    path: &'a Path,
) -> impl Iterator<Item = u16> + 'a {
    url.get_url()[..url::Position::BeforePath]
        .encode_utf16()
        .chain([u16::from(b'/')])
        .chain(path.as_ref().encode_utf16())
}

// Spark prefers _common_metadata over _metadata, then the lexicographically first path.
fn keep_parquet_footer<'a>(
    current: &mut Option<(&'a ListingTableUrl, Arc<dyn ObjectStore>, ObjectMeta)>,
    url: &'a ListingTableUrl,
    store: &Arc<dyn ObjectStore>,
    file: &ObjectMeta,
) {
    let key = |file: &ObjectMeta| match file.location.filename() {
        Some("_common_metadata") => 0,
        Some("_metadata") => 1,
        _ => 2,
    };
    if current.as_ref().is_none_or(|(previous_url, _, previous)| {
        key(file)
            .cmp(&key(previous))
            .then_with(|| {
                parquet_path_sort_key(url, &file.location)
                    .cmp(parquet_path_sort_key(previous_url, &previous.location))
            })
            .is_lt()
    }) {
        *current = Some((url, Arc::clone(store), file.clone()));
    }
}

pub(super) fn is_direct_input(url: &ListingTableUrl, path: &Path) -> bool {
    url.strip_prefix(path)
        .is_some_and(|mut parts| parts.nth(1).is_none())
}

/// List only direct children. Nested prefixes may belong to other registered partitions.
pub(super) async fn list_partition_files<'a>(
    url: &'a ListingTableUrl,
    store: &dyn ObjectStore,
    filter: Option<&'a PathGlobFilter>,
) -> Result<BoxStream<'a, Result<ObjectMeta>>> {
    let listing = store.list_with_delimiter(Some(url.prefix())).await?;
    Ok(futures::stream::iter(
        listing
            .objects
            .into_iter()
            .filter(move |object| {
                // Object stores can return a directory marker for the prefix itself.
                &object.location != url.prefix()
                    && !has_hidden_path_component(url, &object.location)
                    && matches_path_glob_filter(filter, &object.location)
            })
            .map(Ok),
    )
    .boxed())
}

pub async fn list_all_files<'a>(
    root: &'a ListingReadPath,
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    path_glob_filter: Option<&'a PathGlobFilter>,
    partition_directories_only: bool,
) -> Result<BoxStream<'a, Result<ObjectMeta>>> {
    let url = &root.url;
    let exec_options = &ctx.config_options().execution;
    let ignore_subdirectory = exec_options.listing_table_ignore_subdirectory;
    // If the prefix is a file, use a head request, otherwise use a list request.
    let list = match url.is_collection() {
        true => list_with_cache(ctx, store, &url.object_store(), url.prefix(), None).await?,
        false => {
            let meta = head_with_cache(ctx, store, &url.object_store(), url.prefix())
                .await
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
            futures::stream::once(async move { Ok(meta) }).boxed()
        }
    };
    Ok(list
        .try_filter(move |meta| {
            let path = &meta.location;
            let included = root.selects(path, ignore_subdirectory)
                && (!partition_directories_only || in_partition_directories(url, path))
                && !has_hidden_path_component(url, path)
                && matches_path_glob_filter(path_glob_filter, path);
            futures::future::ready(included)
        })
        .boxed())
}

/// A migrated file table owns root files and Hive partition directories only.
pub(super) fn in_partition_directories(root: &ListingTableUrl, location: &Path) -> bool {
    root.strip_prefix(location).is_some_and(|segments| {
        let mut segments = segments.peekable();
        while let Some(part) = segments.next() {
            if segments.peek().is_some() && !part.contains('=') {
                return false;
            }
        }
        true
    })
}

pub fn matches_path_glob_filter(
    path_glob_filter: Option<&PathGlobFilter>,
    location: &Path,
) -> bool {
    path_glob_filter.is_none_or(|filter| {
        location
            .filename()
            .is_some_and(|filename| filter.matches(filename))
    })
}

fn has_metadata_prefix(name: &str) -> bool {
    name.starts_with("_common_metadata") || name.starts_with("_metadata")
}

pub fn is_metadata_file(name: &str) -> bool {
    !name.contains('=') && has_metadata_prefix(name)
}

pub fn is_hidden_path_name(name: &str) -> bool {
    let exclude = (name.starts_with('_') && !name.contains('='))
        || name.starts_with('.')
        || name.ends_with("._COPYING_");
    exclude && !has_metadata_prefix(name)
}

/// Returns `true` if the path is hidden per Spark's `HadoopFSUtils.shouldFilterOutPathName`.
pub fn has_hidden_path_component(url: &ListingTableUrl, location: &Path) -> bool {
    url.strip_prefix(location)
        .is_some_and(|mut segments| segments.any(is_hidden_path_name))
        || location.filename().is_some_and(is_hidden_path_name)
}

pub fn can_be_evaluated_for_partition_pruning(
    partition_column_names: &[&str],
    expr: &Expr,
) -> bool {
    if partition_column_names.is_empty() {
        return false;
    }
    // Stable functions can prune partitions because their values do not change
    // within a query. DataFusion's listing helper only accepts immutable UDFs.
    let unsupported = expr.exists(|expr| {
        Ok(match expr {
            Expr::Column(column) => !partition_column_names.contains(&column.name.as_str()),
            Expr::ScalarFunction(function) => {
                function.func.signature().volatility == Volatility::Volatile
            }
            Expr::HigherOrderFunction(function) => {
                function.func.signature().volatility == Volatility::Volatile
            }
            Expr::Literal(_, _)
            | Expr::Alias(_)
            | Expr::Not(_)
            | Expr::IsNotNull(_)
            | Expr::IsNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::IsNotUnknown(_)
            | Expr::Negative(_)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::BinaryExpr(_)
            | Expr::Between(_)
            | Expr::Like(_)
            | Expr::SimilarTo(_)
            | Expr::InList(_)
            | Expr::Case(_)
            | Expr::Lambda(_)
            | Expr::LambdaVariable(_) => false,
            _ => true,
        })
    });
    matches!(unsupported, Ok(false))
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::prelude::SessionContext;
    use datafusion_common::internal_datafusion_err;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use sail_common_datafusion::schema_evolution::find_matching_struct_field;

    use super::*;
    use crate::listing::helpers::pruned_partition_list;

    #[test]
    fn test_partition_pruning_function_volatility() {
        use datafusion::logical_expr::{col, create_udf, lit};

        for (volatility, expected) in [
            (Volatility::Immutable, true),
            (Volatility::Stable, true),
            (Volatility::Volatile, false),
        ] {
            let function = create_udf(
                "partition_value",
                vec![DataType::Utf8],
                DataType::Utf8,
                volatility,
                Arc::new(|args| {
                    args.first()
                        .cloned()
                        .ok_or_else(|| internal_datafusion_err!("missing input"))
                }),
            );
            let predicate = function.call(vec![col("p")]).eq(lit("2020-01-01"));
            assert_eq!(
                can_be_evaluated_for_partition_pruning(&["p"], &predicate),
                expected
            );
            assert!(!can_be_evaluated_for_partition_pruning(&["q"], &predicate));
            assert!(!can_be_evaluated_for_partition_pruning(&[], &predicate));
        }
    }

    #[test]
    fn test_has_hidden_path_component() {
        let dir = ListingTableUrl::parse("file:///data/").unwrap();
        let hidden = |path: &str| has_hidden_path_component(&dir, &Path::from(path));

        // Data files and partition directories are kept.
        assert!(!hidden("data/part-0.parquet"));
        assert!(!hidden("data/year=2020/part-0.parquet"));

        // Hidden markers and hidden directories are excluded.
        assert!(hidden("data/_SUCCESS"));
        assert!(hidden("data/.hidden.json"));
        assert!(hidden("data/_temporary/0/part-0.parquet"));
        assert!(hidden("data/visible/_hidden/bad.json"));

        // Files mid-copy (Hadoop `._COPYING_`) are excluded.
        assert!(hidden("data/part-0.parquet._COPYING_"));

        // Spark keeps the Parquet summary files.
        assert!(!hidden("data/_metadata"));
        assert!(!hidden("data/_common_metadata"));

        // Spark keeps `_`-prefixed partition directories (they contain `=`).
        assert!(!hidden("data/_part=1/part-0.parquet"));

        // A hidden listing root is not itself filtered.
        let hidden_root = ListingTableUrl::parse("file:///_root/").unwrap();
        assert!(!has_hidden_path_component(
            &hidden_root,
            &Path::from("_root/part-0.parquet")
        ));

        // A location outside the prefix falls back to judging its file name.
        assert!(!hidden("outside/part-0.parquet"));
        assert!(hidden("outside/_SUCCESS"));

        // An explicitly targeted hidden file is excluded.
        let file = ListingTableUrl::parse("file:///data/_data.json").unwrap();
        assert!(has_hidden_path_component(
            &file,
            &Path::from("data/_data.json")
        ));
    }

    #[test]
    fn test_rewrite_unsupported_fields() {
        let utc = Some("UTC".into());
        let metadata = HashMap::from([("k".to_string(), "v".to_string())]);
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("view", DataType::Utf8View, true),
                Field::new("binview", DataType::BinaryView, true),
                Field::new(
                    "ms",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                )
                .with_metadata(metadata.clone()),
                Field::new(
                    "ms_tz",
                    DataType::Timestamp(TimeUnit::Millisecond, utc.clone()),
                    true,
                ),
                Field::new("s", DataType::Timestamp(TimeUnit::Second, None), true),
                Field::new("us", DataType::Timestamp(TimeUnit::Microsecond, None), true),
                Field::new("ns", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
                Field::new("other", DataType::Int64, true),
            ])
            .with_metadata(metadata.clone()),
        );
        let schema = rewrite_unsupported_fields(schema);
        let field = |name: &str| schema.field_with_name(name).unwrap().clone();

        // Spark has neither `Utf8View` nor `BinaryView`; both coerce to their plain forms.
        assert_eq!(field("view").data_type(), &DataType::Utf8);
        assert_eq!(field("binview").data_type(), &DataType::Binary);

        // Second and millisecond timestamps widen to microseconds, keeping the time zone.
        let us = DataType::Timestamp(TimeUnit::Microsecond, None);
        assert_eq!(field("ms").data_type(), &us);
        assert_eq!(field("s").data_type(), &us);
        assert_eq!(
            field("ms_tz").data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, utc)
        );

        // Microsecond timestamps and unrelated types are left alone.
        assert_eq!(field("us").data_type(), &us);
        assert_eq!(field("other").data_type(), &DataType::Int64);

        // Nanoseconds are still reported rather than silently truncated.
        assert_eq!(
            field("ns").data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );

        // Rewriting a field preserves its nullability and metadata, and the schema keeps
        // its own metadata.
        assert!(!field("ms").is_nullable());
        assert_eq!(field("ms").metadata(), &metadata);
        assert_eq!(schema.metadata(), &metadata);
    }

    #[test]
    fn test_try_merge_normalized_mixed_timestamp_units() {
        let ts = |unit| {
            Schema::new(vec![Field::new(
                "ts",
                DataType::Timestamp(unit, None),
                true,
            )])
        };

        // Files that disagree only on timestamp unit merge into a single microsecond field.
        let merged = try_merge_normalized(
            [ts(TimeUnit::Millisecond), ts(TimeUnit::Microsecond)],
            NanosecondTimestamps::Report,
        )
        .unwrap();
        assert_eq!(
            merged.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );

        // Without normalizing first, that same merge fails - which is what this guards against.
        assert!(Schema::try_merge([ts(TimeUnit::Millisecond), ts(TimeUnit::Microsecond)]).is_err());

        // `Utf8View` and `Utf8` reconcile the same way.
        let merged = try_merge_normalized(
            [
                Schema::new(vec![Field::new("s", DataType::Utf8View, true)]),
                Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
            ],
            NanosecondTimestamps::Report,
        )
        .unwrap();
        assert_eq!(merged.field(0).data_type(), &DataType::Utf8);

        // Nanoseconds are deliberately left alone, so they still conflict.
        assert!(
            try_merge_normalized(
                [ts(TimeUnit::Nanosecond), ts(TimeUnit::Microsecond)],
                NanosecondTimestamps::Report
            )
            .is_err()
        );
    }

    #[test]
    fn test_try_merge_normalized_nanosecond_policy() {
        let ts = |unit| {
            Schema::new(vec![
                Field::new("ts", DataType::Timestamp(unit, None), true),
                Field::new("ts_tz", DataType::Timestamp(unit, Some("UTC".into())), true),
            ])
        };
        let us = DataType::Timestamp(TimeUnit::Microsecond, None);
        let us_tz = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

        // Under `Report`, nanoseconds pass through: the Arrow-to-Spark conversion rejects the
        // column rather than truncating it, which is what Spark's Parquet reader does.
        let merged =
            try_merge_normalized([ts(TimeUnit::Nanosecond)], NanosecondTimestamps::Report).unwrap();
        assert_eq!(
            merged.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );

        // Under `WidenToMicrosecond`, nanoseconds widen like seconds and milliseconds, keeping
        // the time zone, so a text format infers a Spark timestamp and truncates as Spark does.
        let merged = try_merge_normalized(
            [ts(TimeUnit::Nanosecond)],
            NanosecondTimestamps::WidenToMicrosecond,
        )
        .unwrap();
        assert_eq!(merged.field(0).data_type(), &us);
        assert_eq!(merged.field(1).data_type(), &us_tz);

        // And a directory mixing nanosecond and microsecond files then merges instead of failing.
        let merged = try_merge_normalized(
            [ts(TimeUnit::Nanosecond), ts(TimeUnit::Microsecond)],
            NanosecondTimestamps::WidenToMicrosecond,
        )
        .unwrap();
        assert_eq!(merged.field(0).data_type(), &us);
    }

    #[test]
    fn test_try_merge_normalized_with_matching_case_insensitive() {
        let s1 = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into()),
                true,
            ),
            Field::new(
                "arr",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(vec![Field::new("p", DataType::Int32, true)].into()),
                    true,
                ))),
                true,
            ),
        ]);
        let s2 = Schema::new(vec![
            Field::new("A", DataType::Int32, true),
            Field::new(
                "S",
                DataType::Struct(
                    vec![
                        Field::new("X", DataType::Int32, true),
                        Field::new("y", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                true,
            ),
            Field::new(
                "ARR",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(vec![Field::new("P", DataType::Int32, true)].into()),
                    true,
                ))),
                true,
            ),
        ]);

        // Case-insensitive merge aligns top-level and nested struct field names.
        let merged = try_merge_normalized_with_matching(
            [s1.clone(), s2.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert_eq!(merged.fields().len(), 3);
        assert_eq!(merged.field(0).name(), "a");
        assert_eq!(merged.field(1).name(), "s");
        assert!(matches!(
            merged.field(1).data_type(),
            DataType::Struct(fields)
                if fields.len() == 2 && fields[0].name() == "x" && fields[1].name() == "y"
        ));
        assert!(matches!(
            merged.field(2).data_type(),
            DataType::List(elem)
                if matches!(
                    elem.data_type(),
                    DataType::Struct(fields) if fields.len() == 1 && fields[0].name() == "p"
                )
        ));

        // Case-sensitive merge keeps distinct casings as separate fields.
        let merged_cs = try_merge_normalized_with_matching(
            [s1.clone(), s2],
            NanosecondTimestamps::Report,
            StructFieldMatching::Name,
        )
        .unwrap();
        assert_eq!(merged_cs.fields().len(), 6);

        // Single-file duplicate casing collides cleanly under CaseInsensitiveName.
        let dup = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("A", DataType::Int32, true),
        ]);
        assert!(
            try_merge_normalized_with_matching(
                [s1, dup],
                NanosecondTimestamps::Report,
                StructFieldMatching::CaseInsensitiveName,
            )
            .is_err()
        );
    }

    #[test]
    fn test_try_merge_normalized_with_matching_edge_cases() {
        // 0 schemas -> empty schema.
        let empty = try_merge_normalized_with_matching(
            [],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert!(empty.fields().is_empty());

        // 1 schema with exact duplicate identical-type columns deduplicates identically to Name.
        let dup_same = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let merged_ci = try_merge_normalized_with_matching(
            [dup_same.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        let merged_cs = try_merge_normalized_with_matching(
            [dup_same.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::Name,
        )
        .unwrap();
        assert_eq!(merged_ci, merged_cs);
        assert_eq!(merged_ci.fields().len(), 2);
        assert_eq!(merged_ci.field(0).name(), "a");
        assert!(merged_ci.field(0).is_nullable());
        assert_eq!(merged_ci.field(1).name(), "b");

        // 1 schema with exact duplicate conflicting-type columns fails cleanly with schema merge error.
        let dup_conflict = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let err = try_merge_normalized_with_matching(
            [dup_conflict],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("Fail to merge schema field 'a'"),
            "unexpected error: {err}"
        );

        // 1 schema with mixed-case collision preserves both fields (no exact duplicate) so
        // unrelated column projections succeed while projecting 'a' fails cleanly at scan time.
        let mixed_case = Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("A", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]);
        let merged_mixed = try_merge_normalized_with_matching(
            [mixed_case.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert_eq!(merged_mixed.fields().len(), 3);

        // 2 schemas: [a, a, b] + [A, B] and reversed [A, B] + [a, a, b] both merge cleanly.
        let clean_upper = Schema::new(vec![
            Field::new("A", DataType::Int32, true),
            Field::new("B", DataType::Int32, true),
        ]);
        let merged_ab = try_merge_normalized_with_matching(
            [dup_same.clone(), clean_upper.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert_eq!(merged_ab.fields().len(), 2);
        assert_eq!(merged_ab.field(0).name(), "a");
        assert_eq!(merged_ab.field(1).name(), "b");

        let merged_ba = try_merge_normalized_with_matching(
            [clean_upper.clone(), dup_same],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert_eq!(merged_ba.fields().len(), 2);
        assert_eq!(merged_ba.field(0).name(), "A");
        assert_eq!(merged_ba.field(1).name(), "B");

        // 2 schemas with mixed-case collision in first file fails cleanly with multiple-match error.
        let err_mixed_2 = try_merge_normalized_with_matching(
            [mixed_case, clean_upper],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err_mixed_2
                .to_string()
                .contains("Multiple physical fields match"),
            "unexpected error: {err_mixed_2}"
        );

        // Nested structs: duplicate/mixed-case fields inside a struct collide cleanly across files.
        let nested_mixed = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("x", DataType::Int32, true),
                    Field::new("X", DataType::Int32, true),
                ]
                .into(),
            ),
            true,
        )]);
        let nested_clean = Schema::new(vec![Field::new(
            "S",
            DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into()),
            true,
        )]);
        let err_nested_1 = try_merge_normalized_with_matching(
            [nested_mixed.clone(), nested_clean.clone()],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err_nested_1
                .to_string()
                .contains("Multiple physical fields match"),
            "unexpected error: {err_nested_1}"
        );
        let err_nested_2 = try_merge_normalized_with_matching(
            [nested_clean.clone(), nested_mixed],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err_nested_2
                .to_string()
                .contains("Multiple physical fields match"),
            "unexpected error: {err_nested_2}"
        );

        let nested_dup_exact = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(
                vec![
                    Field::new("x", DataType::Int32, true),
                    Field::new("x", DataType::Int32, true),
                ]
                .into(),
            ),
            true,
        )]);
        let err_nested_dup = try_merge_normalized_with_matching(
            [nested_dup_exact, nested_clean],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err_nested_dup
                .to_string()
                .contains("Multiple physical fields match"),
            "unexpected error: {err_nested_dup}"
        );
    }

    #[test]
    fn test_align_struct_fields_for_merge_ambiguity_and_unmatched() {
        // Duplicate normalized key in base_fields: when matched by incoming, error matches
        // `find_matching_struct_field` verbatim (reporting the incoming field's name).
        let base_dup: Fields = vec![
            Field::new("a", DataType::Int32, true),
            Field::new("A", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
        ]
        .into();
        let incoming_match: Fields = vec![Field::new("A", DataType::Int32, true)].into();
        let expected_err = find_matching_struct_field(
            &base_dup,
            &incoming_match[0],
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        let actual_err = align_struct_fields_for_merge(
            &base_dup,
            &incoming_match,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert_eq!(actual_err.to_string(), expected_err.to_string());
        assert!(
            actual_err
                .to_string()
                .contains("Multiple physical fields match 'A'"),
            "unexpected error: {actual_err}"
        );

        // Duplicate normalized key in base_fields that NO incoming field matches produces no
        // spurious error, matching `find_matching_struct_field`.
        let incoming_unmatched: Fields = vec![
            Field::new("B", DataType::Int32, true),
            Field::new("c", DataType::Utf8, true),
        ]
        .into();
        let aligned = align_struct_fields_for_merge(
            &base_dup,
            &incoming_unmatched,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert_eq!(aligned.len(), 2);
        assert_eq!(aligned[0].name(), "b");
        assert_eq!(aligned[1].name(), "c");

        let merged_unmatched = try_merge_normalized_with_matching(
            [
                Schema::new(base_dup.clone()),
                Schema::new(incoming_unmatched),
            ],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        let merged_names: Vec<&str> = merged_unmatched
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(merged_names, vec!["a", "A", "b", "c"]);

        // Duplicate normalized key in incoming_fields matching the same base field reports
        // the base field's name.
        let base_single: Fields = vec![Field::new("Col", DataType::Int32, true)].into();
        let incoming_dup: Fields = vec![
            Field::new("col", DataType::Int32, true),
            Field::new("COL", DataType::Int32, true),
        ]
        .into();
        let err_incoming = align_struct_fields_for_merge(
            &base_single,
            &incoming_dup,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err_incoming
                .to_string()
                .contains("Multiple physical fields match 'Col'"),
            "unexpected error: {err_incoming}"
        );

        // Empty incoming_fields returns empty without failing on base duplicates.
        let empty = align_struct_fields_for_merge(
            &base_dup,
            &Fields::empty(),
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        assert!(empty.is_empty());

        // Non-CaseInsensitiveName fallback matches exact names only.
        let aligned_name =
            align_struct_fields_for_merge(&base_single, &incoming_dup, StructFieldMatching::Name)
                .unwrap();
        assert_eq!(aligned_name.len(), 2);
        assert_eq!(aligned_name[0].name(), "col");
        assert_eq!(aligned_name[1].name(), "COL");
    }

    #[test]
    fn test_try_merge_normalized_with_matching_unicode_case_insensitive() {
        // Unicode casing uses `str::to_lowercase()`, matching `find_matching_struct_field`.
        let s1 = Schema::new(vec![
            Field::new("Ä", DataType::Int32, true),
            Field::new("Ω", DataType::Int32, true),
            Field::new("Σ", DataType::Int32, true),
            Field::new("ß", DataType::Int32, true),
            Field::new("İ", DataType::Int32, true),
        ]);
        let s2 = Schema::new(vec![
            Field::new("ä", DataType::Int32, true),
            Field::new("ω", DataType::Int32, true),
            Field::new("σ", DataType::Int32, true),
            Field::new("SS", DataType::Int32, true),
            Field::new("i", DataType::Int32, true),
        ]);
        let merged = try_merge_normalized_with_matching(
            [s1, s2],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        let names: Vec<&str> = merged.fields().iter().map(|f| f.name().as_str()).collect();
        // Ä/ä, Ω/ω, Σ/σ fold together; ß != ss and İ ("i\u{307}") != i stay distinct.
        assert_eq!(names, vec!["Ä", "Ω", "Σ", "ß", "İ", "SS", "i"]);

        // Duplicate Unicode keys in base behave identically when matched vs unmatched.
        let base_unicode_dup = Schema::new(vec![
            Field::new("Ä", DataType::Int32, true),
            Field::new("ä", DataType::Int32, true),
            Field::new("Ω", DataType::Int32, true),
        ]);
        let unmatched = Schema::new(vec![Field::new("ω", DataType::Int32, true)]);
        let merged_ok = try_merge_normalized_with_matching(
            [base_unicode_dup.clone(), unmatched],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();
        let ok_names: Vec<&str> = merged_ok
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(ok_names, vec!["Ä", "ä", "Ω"]);

        let matched = Schema::new(vec![Field::new("ä", DataType::Int32, true)]);
        let err = try_merge_normalized_with_matching(
            [base_unicode_dup, matched],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("Multiple physical fields match 'ä'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_try_merge_normalized_with_matching_wide_schema() {
        const NUM_COLS: usize = 2_000;
        let base_fields: Vec<Field> = (0..NUM_COLS)
            .map(|i| Field::new(format!("col_{i}"), DataType::Int32, true))
            .collect();
        // Second file lists all columns in reverse order with uppercase names plus one new column.
        let mut incoming_fields: Vec<Field> = (0..NUM_COLS)
            .rev()
            .map(|i| Field::new(format!("COL_{i}"), DataType::Int32, true))
            .collect();
        incoming_fields.push(Field::new("extra_col", DataType::Utf8, true));

        let merged = try_merge_normalized_with_matching(
            [Schema::new(base_fields), Schema::new(incoming_fields)],
            NanosecondTimestamps::Report,
            StructFieldMatching::CaseInsensitiveName,
        )
        .unwrap();

        assert_eq!(merged.fields().len(), NUM_COLS + 1);
        for i in 0..NUM_COLS {
            assert_eq!(merged.field(i).name(), &format!("col_{i}"));
        }
        assert_eq!(merged.field(NUM_COLS).name(), "extra_col");
    }

    #[tokio::test]
    async fn ordinary_partition_discovery_stops_after_the_sample() -> Result<()> {
        let ctx = SessionContext::new();
        let root = ListingTableUrl::parse("memory://bucket/table/")?;
        let store = Arc::new(InMemory::new());
        for index in 0..10 {
            let path = Path::from(format!("table/k=tenant={index}/s=region=us/row.json"));
            store.put(&path, PutPayload::from_static(b"{}")).await?;
        }
        ctx.runtime_env()
            .register_object_store(root.get_url(), store);
        // The second alternative fails if discovery continues after filling the sample.
        let inputs = [vec![
            root.into(),
            ListingTableUrl::parse("memory://bucket/missing.json")?.into(),
        ]];
        let (samples, discovery) = sample_listing_files(
            &ctx.state(),
            &inputs,
            None,
            false,
            None,
            false,
            false,
            SchemaSampling::Sample,
            &crate::url::ResolvedFileMetas::new(),
        )
        .await?;
        assert_eq!(samples[0].objects.len(), 10);
        let fields = discovery.fields(None, None)?;
        assert_eq!(fields[0].name(), "k");
        Ok(())
    }

    #[tokio::test]
    async fn file_listing_cache_keeps_object_stores_apart() -> Result<()> {
        let ctx = SessionContext::new();
        let cache = ctx
            .runtime_env()
            .cache_manager
            .get_list_files_cache()
            .ok_or_else(|| internal_datafusion_err!("missing file listing cache"))?;
        let state = ctx.state();
        let mut listed = vec![];
        for (bucket, file) in [("bucket-a", "a.parquet"), ("bucket-b", "b.parquet")] {
            let store = InMemory::new();
            store
                .put(
                    &Path::from(format!("data/{file}")),
                    PutPayload::from_static(b"x"),
                )
                .await?;
            let url = ListingTableUrl::parse(format!("s3://{bucket}/data/"))?;
            let files = list_all_files(&url.clone().into(), &state, &store, None, false)
                .await?
                .map_ok(|meta| meta.location.to_string())
                .try_collect::<Vec<_>>()
                .await?;
            listed.push(files);
            // The scan lists through `pruned_partition_list`, which must reuse the same cache entry.
            let scanned = pruned_partition_list(&state, &store, &url, &[], &[])
                .await?
                .map_ok(|file| file.object_meta.location.to_string())
                .try_collect::<Vec<_>>()
                .await?;
            listed.push(scanned);
        }
        assert_eq!(
            listed,
            vec![
                vec!["data/a.parquet".to_string()],
                vec!["data/a.parquet".to_string()],
                vec!["data/b.parquet".to_string()],
                vec!["data/b.parquet".to_string()]
            ]
        );
        assert_eq!(cache.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn in_flight_listing_does_not_repopulate_cache_after_invalidation() -> Result<()> {
        use std::fmt;
        use std::sync::atomic::{AtomicBool, Ordering};

        use datafusion::execution::cache::cache_manager::{CacheManagerConfig, ListFilesCache};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions,
            PutOptions, PutResult,
        };
        use sail_cache::file_listing_cache::MokaFileListingCache;
        use tokio::sync::Notify;

        struct GatedListStore {
            inner: InMemory,
            gate_first_list: AtomicBool,
            list_started: Arc<Notify>,
            release_list: Arc<Notify>,
        }

        impl fmt::Display for GatedListStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("GatedListStore")
            }
        }

        impl fmt::Debug for GatedListStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("GatedListStore")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for GatedListStore {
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
                self.inner.get_opts(location, options).await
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
                if self.gate_first_list.swap(false, Ordering::SeqCst) {
                    let snapshot_stream = self.inner.list(prefix);
                    let list_started = Arc::clone(&self.list_started);
                    let release_list = Arc::clone(&self.release_list);
                    return futures::stream::once(async move {
                        let items = snapshot_stream.try_collect::<Vec<_>>().await;
                        list_started.notify_one();
                        release_list.notified().await;
                        items
                    })
                    .flat_map(|res| match res {
                        Ok(items) => futures::stream::iter(items.into_iter().map(Ok)).boxed(),
                        Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
                    })
                    .boxed();
                }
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

        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(
                CacheManagerConfig::default()
                    .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>)),
            )
            .build_arc()?;
        let config = SessionConfig::new().with_extension(Arc::clone(&cache));
        let ctx = SessionContext::new_with_config_rt(config, runtime_env);
        let state = ctx.state();

        let list_started = Arc::new(Notify::new());
        let release_list = Arc::new(Notify::new());
        let store = Arc::new(GatedListStore {
            inner: InMemory::new(),
            gate_first_list: AtomicBool::new(true),
            list_started: Arc::clone(&list_started),
            release_list: Arc::clone(&release_list),
        });
        store
            .put(
                &Path::from("data/old.parquet"),
                PutPayload::from_static(b"1"),
            )
            .await?;

        let url = ListingTableUrl::parse("s3://bucket-a/data/")?;

        // Start a listing that misses the cache and pauses after reading `old.parquet`.
        let task_url: ListingReadPath = url.clone().into();
        let task_state = state.clone();
        let task_store = Arc::clone(&store);
        let reader = tokio::spawn(async move {
            list_all_files(&task_url, &task_state, task_store.as_ref(), None, false)
                .await?
                .map_ok(|meta| meta.location.to_string())
                .try_collect::<Vec<_>>()
                .await
        });

        list_started.notified().await;

        // While the listing is in flight, overwrite the directory and invalidate the cache.
        store.delete(&Path::from("data/old.parquet")).await?;
        store
            .put(
                &Path::from("data/new.parquet"),
                PutPayload::from_static(b"2"),
            )
            .await?;
        cache.invalidate_prefixes(
            &[(url.object_store(), url.prefix().clone())],
            state.session_id(),
        );

        // Allow the stale listing to finish; it must not poison the cache.
        release_list.notify_one();
        let in_flight_files = reader
            .await
            .map_err(|e| internal_datafusion_err!("reader task panicked: {e}"))??;
        assert_eq!(in_flight_files, vec!["data/old.parquet".to_string()]);

        // A subsequent read must see the newly written file rather than the stale listing.
        let read_path: ListingReadPath = url.into();
        let fresh_files = list_all_files(&read_path, &state, store.as_ref(), None, false)
            .await?
            .map_ok(|meta| meta.location.to_string())
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(fresh_files, vec!["data/new.parquet".to_string()]);

        // Scan listings routed through `pruned_partition_list` (including pruned partition
        // prefixes) must also reject stale fills after invalidation.
        use datafusion::logical_expr::{col, lit};

        store
            .put(
                &Path::from("part_tbl/p=1/old.parquet"),
                PutPayload::from_static(b"1"),
            )
            .await?;
        store
            .put(
                &Path::from("part_tbl/p=2/keep.parquet"),
                PutPayload::from_static(b"2"),
            )
            .await?;
        let part_url = ListingTableUrl::parse("s3://bucket-a/part_tbl/")?;
        let partition_cols = vec![("p".to_string(), DataType::Int32)];
        let filter = vec![col("p").eq(lit(1))];

        store.gate_first_list.store(true, Ordering::SeqCst);
        let task_url = part_url.clone();
        let task_state = state.clone();
        let task_store = Arc::clone(&store);
        let task_cols = partition_cols.clone();
        let task_filter = filter.clone();
        let scan_reader = tokio::spawn(async move {
            pruned_partition_list(
                &task_state,
                task_store.as_ref(),
                &task_url,
                &task_filter,
                &task_cols,
            )
            .await?
            .map_ok(|file| file.object_meta.location.to_string())
            .try_collect::<Vec<_>>()
            .await
        });

        list_started.notified().await;

        // While the pruned scan listing is in flight, overwrite partition `p=1` and invalidate.
        store
            .delete(&Path::from("part_tbl/p=1/old.parquet"))
            .await?;
        store
            .put(
                &Path::from("part_tbl/p=1/new.parquet"),
                PutPayload::from_static(b"3"),
            )
            .await?;
        cache.invalidate_prefixes(
            &[(part_url.object_store(), part_url.prefix().clone())],
            state.session_id(),
        );

        release_list.notify_one();
        let in_flight_scan = scan_reader
            .await
            .map_err(|e| internal_datafusion_err!("scan reader task panicked: {e}"))??;
        assert_eq!(in_flight_scan, vec!["part_tbl/p=1/old.parquet".to_string()]);

        // Subsequent scan must see the new file rather than the stale pruned-prefix listing.
        let fresh_scan =
            pruned_partition_list(&state, store.as_ref(), &part_url, &filter, &partition_cols)
                .await?
                .map_ok(|file| file.object_meta.location.to_string())
                .try_collect::<Vec<_>>()
                .await?;
        assert_eq!(fresh_scan, vec!["part_tbl/p=1/new.parquet".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn brace_glob_combining_file_glob_and_partition_directory_reads_unpartitioned()
    -> Result<()> {
        let store = Arc::new(InMemory::new());
        for path in ["table/a.parquet", "table/p=1/part-0.parquet"] {
            store
                .put(&Path::from(path), PutPayload::from_static(b"1"))
                .await?;
        }
        let ctx = SessionContext::new();
        let root = ListingTableUrl::parse("memory://bucket/table/")?;
        ctx.runtime_env()
            .register_object_store(root.get_url(), store);

        let inputs = crate::url::resolve_read_urls(
            &ctx.state(),
            vec!["memory://bucket/table/{a*.parquet,p=1}".to_string()],
            false,
            true,
        )
        .await?;
        let (samples, discovery) = sample_listing_files(
            &ctx.state(),
            &inputs,
            None,
            false,
            None,
            false,
            false,
            SchemaSampling::Sample,
            &crate::url::ResolvedFileMetas::new(),
        )
        .await?;
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0].objects.len(), 1);
        assert_eq!(samples[1].objects.len(), 1);
        assert!(discovery.fields(None, None)?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn merged_brace_alternatives_preserve_per_alternative_sampling() -> Result<()> {
        let store = Arc::new(InMemory::new());
        for index in 0..12 {
            store
                .put(
                    &Path::from(format!("table/a-{index:02}.parquet")),
                    PutPayload::from_static(b"1"),
                )
                .await?;
        }
        store
            .put(
                &Path::from("table/b-00.parquet"),
                PutPayload::from_static(b"1"),
            )
            .await?;

        let ctx = SessionContext::new();
        let root = ListingTableUrl::parse("memory://bucket/table/")?;
        ctx.runtime_env()
            .register_object_store(root.get_url(), store);

        let inputs = crate::url::resolve_read_urls(
            &ctx.state(),
            vec!["memory://bucket/table/{a*.parquet,b*.parquet}".to_string()],
            false,
            true,
        )
        .await?;
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].len(), 1);
        let (samples, _) = sample_listing_files(
            &ctx.state(),
            &inputs,
            None,
            false,
            None,
            false,
            false,
            SchemaSampling::SampleParquet,
            &crate::url::ResolvedFileMetas::new(),
        )
        .await?;
        assert_eq!(samples.len(), 1);
        let sampled_paths: Vec<_> = samples[0]
            .objects
            .iter()
            .map(|o| o.location.as_ref())
            .collect();
        assert_eq!(sampled_paths.len(), 11);
        assert!(sampled_paths.contains(&"table/b-00.parquet"));
        Ok(())
    }
}
