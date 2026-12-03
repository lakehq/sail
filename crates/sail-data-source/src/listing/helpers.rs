// SPDX-License-Identifier: Apache-2.0

//! Helper functions for the table implementation

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, FieldRef, Metadata};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::physical_expr::create_physical_expr;
use datafusion_common::{
    Column, DFSchema, HashMap, Result, ScalarValue, TableReference, assert_or_internal_err,
};
use datafusion_datasource::{FileExtensions, ListingTableUrl, PartitionedFile};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{BinaryExpr, Expr, Operator, lit, utils};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use sail_common::utils::hive_partition::{
    DEFAULT_PARTITION_NAME, needs_escaping_ascii, unescape_path_name,
};
use sail_common_datafusion::formatter::Date32Formatter;

use crate::listing::partition::{
    BasePathOptions, cast_partition_value_with_null_name, resolve_partition_read_options,
};
use crate::listing::partition_write::append_partition_directory;

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/catalog-listing/src/helpers.rs#L215-L499
#[derive(Debug, PartialEq)]
enum PartitionValue<'a> {
    Single(&'a ScalarValue),
    Null,
    Multi,
}

fn record_partition_value<'a>(
    partition_values: &mut HashMap<&'a str, PartitionValue<'a>>,
    name: &'a str,
    value: PartitionValue<'a>,
) {
    match partition_values.get(name) {
        None => {
            partition_values.insert(name, value);
        }
        Some(existing) if *existing == value => {}
        Some(_) => {
            partition_values.insert(name, PartitionValue::Multi);
        }
    }
}

fn populate_partition_values<'a>(
    partition_values: &mut HashMap<&'a str, PartitionValue<'a>>,
    filter: &'a Expr,
) {
    match filter {
        Expr::IsNull(inner) => {
            if let Expr::Column(Column { name, .. }) = inner.as_ref() {
                record_partition_value(partition_values, name, PartitionValue::Null);
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::Eq => match (left.as_ref(), right.as_ref()) {
                (Expr::Column(Column { name, .. }), Expr::Literal(val, _))
                | (Expr::Literal(val, _), Expr::Column(Column { name, .. }))
                    if !val.is_null() =>
                {
                    record_partition_value(partition_values, name, PartitionValue::Single(val));
                }
                _ => {}
            },
            Operator::IsNotDistinctFrom => match (left.as_ref(), right.as_ref()) {
                (Expr::Column(Column { name, .. }), Expr::Literal(val, _))
                | (Expr::Literal(val, _), Expr::Column(Column { name, .. })) => {
                    let criterion = if val.is_null() {
                        PartitionValue::Null
                    } else {
                        PartitionValue::Single(val)
                    };
                    record_partition_value(partition_values, name, criterion);
                }
                _ => {}
            },
            Operator::And => {
                populate_partition_values(partition_values, left);
                populate_partition_values(partition_values, right);
            }
            _ => {}
        },
        _ => {}
    }
}

fn is_unambiguous_prefix_str(s: &str) -> bool {
    // Prefix pruning is only sound when a single on-disk spelling maps to `s`.
    // Exclude characters escaped by Spark (Unix + Windows), DataFusion, or legacy
    // `object_store::PathPart::from`, plus Latin-1 `U+0080..=U+00FF` (`%80`..`%FF`).
    !s.chars().any(|c| match c {
        '\u{00}'..='\u{7F}' => {
            let b = c as u8;
            needs_escaping_ascii(b) || matches!(b, b' ' | b'<' | b'>' | b'|' | b'}' | b'`' | b'~')
        }
        '\u{80}'..='\u{FF}' => true,
        _ => false,
    })
}

fn format_prefix_value<'a>(col_type: &DataType, val: &'a ScalarValue) -> Option<Cow<'a, str>> {
    match (col_type, val) {
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, _) => {
            let s = val.try_as_str().flatten()?;
            if s.is_empty() || s == DEFAULT_PARTITION_NAME || !is_unambiguous_prefix_str(s) {
                return None;
            }
            Some(Cow::Borrowed(s))
        }
        (DataType::Int8, ScalarValue::Int8(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::Int16, ScalarValue::Int16(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::Int32, ScalarValue::Int32(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::Int64, ScalarValue::Int64(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::UInt8, ScalarValue::UInt8(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::UInt16, ScalarValue::UInt16(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::UInt32, ScalarValue::UInt32(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::UInt64, ScalarValue::UInt64(Some(v))) => Some(Cow::Owned(v.to_string())),
        (DataType::Boolean, ScalarValue::Boolean(Some(b))) => {
            Some(Cow::Borrowed(if *b { "true" } else { "false" }))
        }
        (DataType::Date32, ScalarValue::Date32(Some(days))) => {
            let s = Date32Formatter(*days).to_string();
            (s != "ERROR").then_some(Cow::Owned(s))
        }
        _ => None,
    }
}

fn evaluate_partition_prefix(partition_fields: &[FieldRef], filters: &[Expr]) -> Option<Path> {
    let mut partition_values = HashMap::new();
    for filter in filters {
        populate_partition_values(&mut partition_values, filter);
    }

    if partition_values.is_empty() {
        return None;
    }

    let mut prefix: Option<Path> = None;
    for field in partition_fields {
        let (p, col_type) = (field.name().as_str(), field.data_type());
        if !is_unambiguous_prefix_str(p) {
            break;
        }
        let escaped_val = match partition_values.get(p) {
            Some(PartitionValue::Null) if col_type.is_string() => {
                Some(Cow::Borrowed(DEFAULT_PARTITION_NAME))
            }
            Some(PartitionValue::Single(val)) => format_prefix_value(col_type, val),
            _ => None,
        };
        let Some(escaped_val) = escaped_val else {
            break;
        };
        let base = prefix.take().unwrap_or(Path::ROOT);
        let Ok(next) = append_partition_directory(base, p, &escaped_val) else {
            break;
        };
        prefix = Some(next);
    }
    prefix
}

pub fn filter_partitioned_file(
    pf: PartitionedFile,
    filters: &[Expr],
    df_schema: &DFSchema,
) -> Result<Option<PartitionedFile>> {
    if pf.partition_values.is_empty() && !filters.is_empty() {
        return Ok(None);
    } else if filters.is_empty() {
        return Ok(Some(pf));
    }

    let arrays = pf
        .partition_values
        .iter()
        .map(|v| v.to_array())
        .collect::<Result<_, _>>()?;

    let batch = RecordBatch::try_new(Arc::clone(df_schema.inner()), arrays)?;

    let filter = utils::conjunction(filters.iter().cloned()).unwrap_or_else(|| lit(true));
    let props = ExecutionProps::new();
    let expr = create_physical_expr(
        &filter,
        df_schema,
        &props,
        &PhysicalPlanningContext::default(),
    )?;

    // Since we're only operating on a single file, our batch and resulting "array" holds only one
    // value indicating if the input file matches the provided filters. A NULL is not a match:
    // a null partition value makes that reachable, as `part = 1` is NULL for a null partition.
    let matches = expr.evaluate(&batch)?.into_array(1)?;
    let matches = matches.as_boolean();
    if matches.is_valid(0) && matches.value(0) {
        return Ok(Some(pf));
    }

    Ok(None)
}

/// Returns `Ok(None)` when the file is not inside a valid partition path
/// (e.g. a stale file in the table root directory), as there is no value to
/// assign for non-partitioned files.
///
/// A partition directory named `null_partition_name` is read as NULL; see
/// [`ExecutionOptions::listing_table_hive_default_partition_name`].
///
/// [`ExecutionOptions::listing_table_hive_default_partition_name`]: datafusion_common::config::ExecutionOptions::listing_table_hive_default_partition_name
fn try_into_partitioned_file(
    object_meta: ObjectMeta,
    partition_fields: &[FieldRef],
    table_path: &ListingTableUrl,
    options: &BasePathOptions,
    null_partition_name: &str,
) -> Result<Option<PartitionedFile>> {
    let cols = partition_fields.iter().map(|field| field.name().as_str());
    let parsed = parse_partitions_for_path(table_path, &object_meta.location, cols);

    let Some(parsed) = parsed else {
        // parse_partitions_for_path already logs a debug message
        return Ok(None);
    };

    let partition_values = parsed
        .into_iter()
        .zip(partition_fields)
        .map(|(raw_val, field)| {
            cast_partition_value_with_null_name(options, raw_val, field, null_partition_name)
        })
        .collect::<Result<Vec<_>>>()?;

    let mut pf: PartitionedFile = object_meta.into();
    pf.partition_values = partition_values;
    pf.table_reference.clone_from(table_path.get_table_ref());

    Ok(Some(pf))
}

/// Discover the partitions on the given path and prune out files
/// that belong to irrelevant partitions using `filters` expressions.
/// `filters` should only contain expressions that can be evaluated
/// using only the partition columns.
#[cfg(test)]
pub async fn pruned_partition_list<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    file_extension: &'a str,
    partition_cols: &'a [(String, DataType)],
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let fields: Vec<FieldRef> = partition_cols
        .iter()
        .map(|(n, d)| Arc::new(arrow::datatypes::Field::new(n, d.clone(), true)))
        .collect();
    pruned_partition_list_inner(
        ctx,
        store,
        table_path,
        filters,
        file_extension,
        fields,
        None,
    )
    .await
}

/// Discover the partitions on the given path and prune out files that belong to irrelevant
/// partitions using `filters`, preserving `Field` metadata (such as Spark interval qualifiers)
/// and an optional reader `timeZone` override.
pub async fn pruned_partition_list_with_fields<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    file_extension: &'a str,
    partition_fields: &'a [FieldRef],
    partition_time_zone: Option<&'a str>,
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let fields: Vec<FieldRef> = partition_fields
        .iter()
        .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
        .collect();
    pruned_partition_list_inner(
        ctx,
        store,
        table_path,
        filters,
        file_extension,
        fields,
        partition_time_zone,
    )
    .await
}

async fn pruned_partition_list_inner<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    file_extension: &'a str,
    partition_fields: Vec<FieldRef>,
    partition_time_zone: Option<&'a str>,
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let prefix = (!partition_fields.is_empty())
        .then(|| evaluate_partition_prefix(&partition_fields, filters))
        .flatten();

    let objects = table_path
        .list_prefixed_files(ctx, store, prefix, file_extension)
        .await?
        .try_filter(|object_meta| futures::future::ready(object_meta.size > 0));

    if partition_fields.is_empty() {
        assert_or_internal_err!(
            filters.is_empty(),
            "Got partition filters for unpartitioned table {}",
            table_path
        );

        // if no partition col => list all the files
        Ok(objects
            .try_filter_map(|object_meta| {
                futures::future::ready(object_meta_to_partitioned_file(
                    object_meta,
                    table_path.get_table_ref().as_ref(),
                ))
            })
            .boxed())
    } else {
        let df_schema = DFSchema::from_unqualified_fields(
            partition_fields.iter().cloned().collect(),
            Metadata::new(),
        )?;
        let options = resolve_partition_read_options(ctx, partition_time_zone)?;

        let null_partition_name = ctx
            .config_options()
            .execution
            .listing_table_hive_default_partition_name
            .as_str();

        Ok(objects
            .try_filter_map(move |object_meta| {
                futures::future::ready(try_into_partitioned_file(
                    object_meta,
                    &partition_fields,
                    table_path,
                    &options,
                    null_partition_name,
                ))
            })
            .try_filter_map(move |pf| {
                futures::future::ready(filter_partitioned_file(pf, filters, &df_schema))
            })
            .boxed())
    }
}

fn object_meta_to_partitioned_file(
    object_meta: ObjectMeta,
    table_ref: Option<&TableReference>,
) -> Result<Option<PartitionedFile>> {
    Ok(Some(PartitionedFile {
        object_meta,
        arrow_schema: None,
        partition_values: vec![],
        range: None,
        statistics: None,
        ordering: None,
        extensions: FileExtensions::new(),
        metadata_size_hint: None,
        table_reference: table_ref.cloned(),
    }))
}

/// Extract the raw partition value segments for `file_path` (in `table_path`)
/// associated with `table_partition_cols`, unescaping Hive `%XX` escapes on column names
/// while returning raw value slices so `DEFAULT_PARTITION_NAME` is matched before unescaping.
pub fn parse_partitions_for_path<'a, I>(
    table_path: &ListingTableUrl,
    file_path: &'a Path,
    table_partition_cols: I,
) -> Option<Vec<&'a str>>
where
    I: IntoIterator<Item = &'a str>,
{
    let subpath = table_path.strip_prefix(file_path)?;

    let mut part_values = vec![];
    for (part, expected_partition) in subpath.zip(table_partition_cols) {
        match part.split_once('=') {
            Some((name, val))
                if !name.is_empty()
                    && !val.is_empty()
                    && unescape_path_name(name) == expected_partition =>
            {
                part_values.push(val);
            }
            _ => {
                debug!(
                    "Ignoring file: file_path='{file_path}', table_path='{table_path}', part='{part}', partition_col='{expected_partition}'",
                );
                return None;
            }
        }
    }
    Some(part_values)
}
// SPDX-SnippetEnd

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::ops::Range;
    use std::sync::Mutex;

    use arrow::datatypes::Field;
    use async_trait::async_trait;
    use bytes::Bytes;
    use datafusion::prelude::SessionContext;
    use datafusion_expr::col;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::PathPart;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStoreExt,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use sail_common::utils::hive_partition::get_partition_value_string;

    use super::*;
    use crate::listing::partition_write::append_partition_directory;

    #[derive(Debug)]
    struct CountingStore {
        inner: InMemory,
        list_prefixes: Mutex<Vec<Option<Path>>>,
    }

    impl CountingStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                list_prefixes: Mutex::new(Vec::new()),
            }
        }

        fn take_list_prefixes(&self) -> Vec<Option<Path>> {
            std::mem::take(&mut *self.list_prefixes.lock().unwrap_or_else(|e| e.into_inner()))
        }
    }

    impl fmt::Display for CountingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "CountingStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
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

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.inner.get_ranges(location, ranges).await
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
            self.list_prefixes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(prefix.cloned());
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.list_prefixes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(prefix.cloned());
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
    async fn test_single_list_prefix_pruning_for_clean_and_escaped_partitions() -> Result<()> {
        let store = CountingStore::new();
        let base = Path::from("table");
        for val in [
            Some("a 5"),
            Some("a:b"),
            Some("a=b"),
            Some("\u{65e5}\u{672c}"),
            Some("a@b.com"),
            None,
        ] {
            let escaped = get_partition_value_string(val);
            let dir = append_partition_directory(base.clone(), "k", &escaped)?;
            let file = dir.join("part-0.parquet");
            store.put(&file, PutPayload::from_static(b"data")).await?;
        }
        store.take_list_prefixes();

        let state = SessionContext::new().state();
        let url = ListingTableUrl::parse("memory:///table/")?;
        let cols = vec![("k".to_string(), DataType::Utf8)];

        // Unambiguous values prune directly to the single partition directory prefix.
        for query_val in ["\u{65e5}\u{672c}", "a@b.com"] {
            let filter = col("k").eq(lit(query_val));
            let files: Vec<PartitionedFile> =
                pruned_partition_list(&state, &store, &url, &[filter], "", &cols)
                    .await?
                    .try_collect()
                    .await?;
            let expected_prefix = append_partition_directory(base.clone(), "k", query_val)?;
            assert_eq!(
                store.take_list_prefixes(),
                vec![Some(expected_prefix)],
                "list prefix for {query_val}"
            );
            assert_eq!(files.len(), 1, "matched files for {query_val}");
            assert_eq!(
                files[0].partition_values,
                vec![ScalarValue::Utf8(Some(query_val.to_string()))]
            );
        }

        // `WHERE k IS NULL` prunes directly to `table/k=__HIVE_DEFAULT_PARTITION__`.
        let null_filter = col("k").is_null();
        let null_files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &store, &url, &[null_filter], "", &cols)
                .await?
                .try_collect()
                .await?;
        let expected_null_prefix =
            append_partition_directory(base.clone(), "k", DEFAULT_PARTITION_NAME)?;
        assert_eq!(store.take_list_prefixes(), vec![Some(expected_null_prefix)]);
        assert_eq!(null_files.len(), 1);
        assert_eq!(
            null_files[0].partition_values,
            vec![ScalarValue::Utf8(None)]
        );

        // `WHERE k = ''` skips prefix pruning and matches 0 files (`NULL = ''` is false).
        let empty_filter = col("k").eq(lit(""));
        let empty_files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &store, &url, &[empty_filter], "", &cols)
                .await?
                .try_collect()
                .await?;
        assert_eq!(store.take_list_prefixes(), vec![Some(base.clone())]);
        assert!(empty_files.is_empty());

        // Integer partition columns (`year = 2026`) prune directly to `table/year=2026`.
        let int_store = CountingStore::new();
        for year in ["2025", "2026"] {
            let dir = append_partition_directory(base.clone(), "year", year)?;
            int_store
                .put(&dir.join("part-0.parquet"), PutPayload::from_static(b"y"))
                .await?;
        }
        int_store.take_list_prefixes();
        let cold_state = SessionContext::new().state();
        let int_cols = vec![("year".to_string(), DataType::Int32)];
        let int_filter = col("year").eq(lit(2026_i32));
        let int_files: Vec<PartitionedFile> =
            pruned_partition_list(&cold_state, &int_store, &url, &[int_filter], "", &int_cols)
                .await?
                .try_collect()
                .await?;
        assert_eq!(
            int_store.take_list_prefixes(),
            vec![Some(append_partition_directory(base, "year", "2026")?)]
        );
        assert_eq!(int_files.len(), 1);
        assert_eq!(
            int_files[0].partition_values,
            vec![ScalarValue::Int32(Some(2026))]
        );
        Ok(())
    }

    fn raw_part(segment: &str) -> Result<PathPart<'_>> {
        PathPart::parse(segment).map_err(|e| datafusion_common::internal_datafusion_err!("{e}"))
    }

    #[tokio::test]
    async fn test_non_canonical_escaped_directories_do_not_lose_rows_under_filter() -> Result<()> {
        let store = CountingStore::new();
        let base = Path::from("table");
        // Legacy unescaped (`k=a=b`, `k=a:b`), lowercase hex (`k=a%2fb`),
        // malformed `%` (`k=a%ZZb`, `k=a%2`, `k=%%41`), Latin-1 (`k=%C3%A9`),
        // Windows Spark / DataFusion (`k=a%205`), and legacy `PathPart::from`
        // (`k=x%3Cy%3E`, `k=a%7Cb`, `k=a%60b`, `k=a%7Eb`, `k=a%7Db`).
        let cases = [
            ("k=a=b", "a=b"),
            ("k=a:b", "a:b"),
            ("k=a%2fb", "a/b"),
            ("k=a%ZZb", "a%ZZb"),
            ("k=a%2", "a%2"),
            ("k=%%41", "%A"),
            ("k=%C3%A9", "\u{c3}\u{a9}"),
            ("k=a%205", "a 5"),
            ("k=x%3Cy%3E", "x<y>"),
            ("k=a%7Cb", "a|b"),
            ("k=a%60b", "a`b"),
            ("k=a%7Eb", "a~b"),
            ("k=a%7Db", "a}b"),
        ];
        for (raw_segment, _) in cases {
            let dir = base.clone().join(raw_part(raw_segment)?);
            store
                .put(&dir.join("part-0.parquet"), PutPayload::from_static(b"x"))
                .await?;
        }
        store.take_list_prefixes();

        let url = ListingTableUrl::parse("memory:///table/")?;
        let cols = vec![("k".to_string(), DataType::Utf8)];
        for (raw_segment, logical_val) in cases {
            let state = SessionContext::new().state();
            let filter = col("k").eq(lit(logical_val));
            let files: Vec<PartitionedFile> =
                pruned_partition_list(&state, &store, &url, &[filter], "", &cols)
                    .await?
                    .try_collect()
                    .await?;
            assert_eq!(
                store.take_list_prefixes(),
                vec![Some(base.clone())],
                "must fall back to table prefix for {raw_segment}"
            );
            assert_eq!(files.len(), 1, "must match {raw_segment}");
            assert_eq!(
                files[0].partition_values,
                vec![ScalarValue::Utf8(Some(logical_val.to_string()))]
            );
        }

        // Escaped column name with lowercase hex (`a%3db=x%2fy`) also falls back safely.
        let col_store = CountingStore::new();
        let dir = base.clone().join(raw_part("a%3db=x%2fy")?);
        col_store
            .put(&dir.join("part-0.parquet"), PutPayload::from_static(b"x"))
            .await?;
        col_store.take_list_prefixes();
        let state = SessionContext::new().state();
        let escaped_cols = vec![("a=b".to_string(), DataType::Utf8)];
        let escaped_filter = col("a=b").eq(lit("x/y"));
        let escaped_files: Vec<PartitionedFile> = pruned_partition_list(
            &state,
            &col_store,
            &url,
            &[escaped_filter],
            "",
            &escaped_cols,
        )
        .await?
        .try_collect()
        .await?;
        assert_eq!(col_store.take_list_prefixes(), vec![Some(base)]);
        assert_eq!(escaped_files.len(), 1);
        assert_eq!(
            escaped_files[0].partition_values,
            vec![ScalarValue::Utf8(Some("x/y".to_string()))]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_percent_encoded_default_partition_name_is_not_treated_as_null() -> Result<()> {
        let store = InMemory::new();
        // `%5F_HIVE_DEFAULT_PARTITION__` unescapes to literal `"__HIVE_DEFAULT_PARTITION__"`,
        // whereas raw `"__HIVE_DEFAULT_PARTITION__"` is NULL.
        let base = Path::from("table");
        let literal_dir =
            append_partition_directory(base.clone(), "k", "%5F_HIVE_DEFAULT_PARTITION__")?;
        store
            .put(
                &literal_dir.join("part-0.parquet"),
                PutPayload::from_static(b"lit"),
            )
            .await?;
        let null_dir = append_partition_directory(base, "k", DEFAULT_PARTITION_NAME)?;
        store
            .put(
                &null_dir.join("part-1.parquet"),
                PutPayload::from_static(b"null"),
            )
            .await?;

        let state = SessionContext::new().state();
        let url = ListingTableUrl::parse("memory:///table/")?;
        let cols = vec![("k".to_string(), DataType::Utf8)];
        let filter = col("k").eq(lit(DEFAULT_PARTITION_NAME));
        let files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &store, &url, &[filter], "", &cols)
                .await?
                .try_collect()
                .await?;
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].partition_values,
            vec![ScalarValue::Utf8(Some(DEFAULT_PARTITION_NAME.to_string()))]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_pruned_partition_list_honors_explicit_time_zone() -> Result<()> {
        let store = InMemory::new();
        let dir = append_partition_directory(Path::from("table"), "ts", "1970-01-01 09%3A00%3A00")?;
        store
            .put(&dir.join("part-0.parquet"), PutPayload::from_static(b"ts"))
            .await?;

        let state = SessionContext::new().state();
        let url = ListingTableUrl::parse("memory:///table/")?;
        let fields = vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ))];
        let files: Vec<PartitionedFile> = pruned_partition_list_with_fields(
            &state,
            &store,
            &url,
            &[],
            "",
            &fields,
            Some("Asia/Tokyo"),
        )
        .await?
        .try_collect()
        .await?;
        assert_eq!(files.len(), 1);
        // 1970-01-01 09:00:00 in Asia/Tokyo (+09:00) is epoch 0 UTC.
        assert_eq!(
            files[0].partition_values,
            vec![ScalarValue::TimestampMicrosecond(
                Some(0),
                Some("UTC".into())
            )]
        );
        Ok(())
    }
}
