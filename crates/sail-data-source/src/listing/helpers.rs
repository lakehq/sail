// SPDX-License-Identifier: Apache-2.0

//! Helper functions for the table implementation

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow::array::{Array, AsArray};
#[cfg(test)]
use arrow::datatypes::DataType;
use arrow::datatypes::{FieldRef, Metadata};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::execution::cache::TableScopedPath;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion_common::{
    DFSchema, Result, ScalarValue, TableReference, assert_or_internal_err, internal_datafusion_err,
};
use datafusion_datasource::{FileExtensions, ListingTableUrl, PartitionedFile};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{BinaryExpr, Expr, Operator, utils};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use sail_common::utils::hive_partition::{partition_value_for_column, unescape_path_name};

use crate::listing::partition::{
    BasePathOptions, cast_partition_value_with_null_name, resolve_partition_read_options,
};

fn execution_props_with_config(ctx: &dyn Session) -> ExecutionProps {
    let mut props = ctx.execution_props().clone();
    props.config_options = Some(Arc::clone(ctx.config().options()));
    props
}

fn compile_partition_filter_with_props(
    filters: &[Expr],
    df_schema: &DFSchema,
    execution_props: &ExecutionProps,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let Some(filter) = utils::conjunction(filters.iter().cloned()) else {
        return Ok(None);
    };
    Ok(Some(create_physical_expr(
        &filter,
        df_schema,
        execution_props,
        &PhysicalPlanningContext::default(),
    )?))
}

pub fn compile_partition_filter(
    ctx: &dyn Session,
    filters: &[Expr],
    df_schema: &DFSchema,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let props = execution_props_with_config(ctx);
    compile_partition_filter_with_props(filters, df_schema, &props)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/catalog-listing/src/helpers.rs#L215-L499
pub fn filter_partitioned_file(
    pf: PartitionedFile,
    filter: Option<&dyn PhysicalExpr>,
    df_schema: &DFSchema,
) -> Result<Option<PartitionedFile>> {
    let Some(expr) = filter else {
        return Ok(Some(pf));
    };
    if pf.partition_values.is_empty() {
        return Ok(None);
    }
    Ok(partition_values_match(&pf.partition_values, df_schema, expr)?.then_some(pf))
}

fn partition_values_match(
    values: &[ScalarValue],
    schema: &DFSchema,
    expr: &dyn PhysicalExpr,
) -> Result<bool> {
    let arrays = values
        .iter()
        .map(ScalarValue::to_array)
        .collect::<Result<_>>()?;
    let batch = RecordBatch::try_new(Arc::clone(schema.inner()), arrays)?;
    let result = expr.evaluate(&batch)?.into_array(1)?;
    let result = result.as_boolean();
    Ok(result.is_valid(0) && result.value(0))
}

struct PartitionEquality {
    schema: DFSchema,
    expr: Arc<dyn PhysicalExpr>,
    non_null_literal: bool,
}

impl PartitionEquality {
    fn matches(&self, value: &Result<ScalarValue>) -> Result<bool> {
        // A malformed key cannot equal a non-null literal. Otherwise retain the
        // prefix until we know whether any file passes all leading predicates.
        let Ok(value) = value else {
            return Ok(!self.non_null_literal);
        };
        partition_values_match(
            std::slice::from_ref(value),
            &self.schema,
            self.expr.as_ref(),
        )
    }
}

fn leading_equalities(
    fields: &[FieldRef],
    filters: &[Expr],
    execution_props: &ExecutionProps,
) -> Result<Vec<PartitionEquality>> {
    let mut predicates = HashMap::new();
    for expr in filters.iter().flat_map(utils::split_conjunction) {
        let (column, non_null_literal) = match expr {
            Expr::IsNull(inner) => (inner.as_ref(), false),
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq | Operator::IsNotDistinctFrom,
                right,
            }) => match (left.as_ref(), right.as_ref()) {
                (column, Expr::Literal(value, _)) | (Expr::Literal(value, _), column) => {
                    (column, !value.is_null())
                }
                _ => continue,
            },
            _ => continue,
        };
        if let Expr::Column(column) = column {
            predicates.insert(column.name.as_str(), (expr, non_null_literal));
        }
    }
    let mut equalities = Vec::new();
    for field in fields {
        let Some(&(predicate, non_null_literal)) = predicates.get(field.name().as_str()) else {
            break;
        };
        let schema =
            DFSchema::from_unqualified_fields(vec![Arc::clone(field)].into(), Metadata::new())?;
        let expr = create_physical_expr(
            predicate,
            &schema,
            execution_props,
            &PhysicalPlanningContext::default(),
        )?;
        equalities.push(PartitionEquality {
            schema,
            expr,
            non_null_literal,
        });
    }
    Ok(equalities)
}

/// Find the physical spellings of each leading equality key without listing files in
/// unrelated partitions. A full cached listing already contains the directory snapshot.
async fn matching_partition_prefixes(
    ctx: &dyn Session,
    store: &dyn ObjectStore,
    table: &ListingTableUrl,
    equalities: &[PartitionEquality],
    options: &BasePathOptions,
    null_name: &str,
    concurrency: usize,
) -> Result<Vec<Option<Path>>> {
    if !table.is_collection() || equalities.is_empty() {
        return Ok(vec![None]);
    }
    enum CandidateParent {
        Live(Path),
        VirtualNotFound(Path),
        VirtualDenied { path: Path, denied_id: usize },
    }
    let vended = ctx
        .config()
        .get_extension::<sail_object_store::VendedObjectStores>();
    let store_url = table.object_store();
    let mut parents = vec![CandidateParent::Live(table.prefix().clone())];
    let mut denied_errors: Vec<Option<object_store::Error>> = Vec::new();
    for equality in equalities {
        let field = equality.schema.field(0);
        let matches_dir = |dir: &Path| -> Result<bool> {
            let Some(raw) = dir
                .filename()
                .and_then(|part| partition_value_for_column(part, field.name(), true))
            else {
                return Ok(false);
            };
            let value = cast_partition_value_with_null_name(options, raw, field, null_name);
            equality.matches(&value)
        };
        let listed_parents: Vec<_> = stream::iter(parents)
            .map(|candidate| async move {
                match candidate {
                    CandidateParent::Live(parent) => {
                        let result = store.list_with_delimiter(Some(&parent)).await;
                        (CandidateParent::Live(parent), Some(result))
                    }
                    other => (other, None),
                }
            })
            .buffered(concurrency)
            .collect()
            .await;
        let mut matches = Vec::new();
        for (candidate, listed) in listed_parents {
            match candidate {
                CandidateParent::Live(parent) => {
                    let descendant_dirs = vended.as_deref().map_or_else(Vec::new, |v| {
                        v.descendant_read_child_prefixes(store_url.as_ref(), &parent)
                    });
                    let Some(listed) = listed else {
                        unreachable!("Live candidate always fetches listing");
                    };
                    match listed {
                        Ok(listing) => {
                            for dir in &listing.common_prefixes {
                                if matches_dir(dir)? {
                                    matches.push(CandidateParent::Live(dir.clone()));
                                }
                            }
                            for child in descendant_dirs {
                                if !listing.common_prefixes.contains(&child.path)
                                    && matches_dir(&child.path)?
                                {
                                    matches.push(if child.has_own_reader {
                                        CandidateParent::Live(child.path)
                                    } else {
                                        CandidateParent::VirtualNotFound(child.path)
                                    });
                                }
                            }
                        }
                        Err(object_store::Error::NotFound { .. }) => {
                            for child in descendant_dirs {
                                if matches_dir(&child.path)? {
                                    matches.push(if child.has_own_reader {
                                        CandidateParent::Live(child.path)
                                    } else {
                                        CandidateParent::VirtualNotFound(child.path)
                                    });
                                }
                            }
                        }
                        Err(
                            object_store::Error::NotSupported { .. }
                            | object_store::Error::NotImplemented { .. },
                        ) => return Ok(vec![None]),
                        Err(error) => {
                            let mut routed_matches = Vec::new();
                            for child in descendant_dirs {
                                if matches_dir(&child.path)? {
                                    routed_matches.push(child);
                                }
                            }
                            if routed_matches.is_empty() {
                                return Err(error.into());
                            }
                            let denied_id = denied_errors.len();
                            let mut reached_own = false;
                            for child in routed_matches {
                                if child.has_own_reader {
                                    reached_own = true;
                                    matches.push(CandidateParent::Live(child.path));
                                } else {
                                    matches.push(CandidateParent::VirtualDenied {
                                        path: child.path,
                                        denied_id,
                                    });
                                }
                            }
                            denied_errors.push(if reached_own { None } else { Some(error) });
                        }
                    }
                }
                CandidateParent::VirtualNotFound(parent) => {
                    let descendant_dirs = vended.as_deref().map_or_else(Vec::new, |v| {
                        v.descendant_read_child_prefixes(store_url.as_ref(), &parent)
                    });
                    for child in descendant_dirs {
                        if matches_dir(&child.path)? {
                            matches.push(if child.has_own_reader {
                                CandidateParent::Live(child.path)
                            } else {
                                CandidateParent::VirtualNotFound(child.path)
                            });
                        }
                    }
                }
                CandidateParent::VirtualDenied {
                    path: parent,
                    denied_id,
                } => {
                    let descendant_dirs = vended.as_deref().map_or_else(Vec::new, |v| {
                        v.descendant_read_child_prefixes(store_url.as_ref(), &parent)
                    });
                    for child in descendant_dirs {
                        if matches_dir(&child.path)? {
                            if child.has_own_reader {
                                if let Some(slot) = denied_errors.get_mut(denied_id) {
                                    *slot = None;
                                }
                                matches.push(CandidateParent::Live(child.path));
                            } else {
                                matches.push(CandidateParent::VirtualDenied {
                                    path: child.path,
                                    denied_id,
                                });
                            }
                        }
                    }
                }
            }
        }
        for (id, slot) in denied_errors.iter_mut().enumerate() {
            if slot.is_some()
                && !matches.iter().any(|c| {
                    matches!(
                        c,
                        CandidateParent::VirtualDenied { denied_id, .. } if *denied_id == id
                    )
                })
                && let Some(err) = slot.take()
            {
                return Err(err.into());
            }
        }
        parents = matches;
    }
    parents
        .into_iter()
        .map(|candidate| {
            let dir = match candidate {
                CandidateParent::Live(dir) | CandidateParent::VirtualNotFound(dir) => dir,
                CandidateParent::VirtualDenied {
                    path: dir,
                    denied_id,
                } => {
                    if let Some(slot) = denied_errors.get_mut(denied_id)
                        && let Some(err) = slot.take()
                    {
                        return Err(err.into());
                    }
                    dir
                }
            };
            let parts = dir.prefix_match(table.prefix()).ok_or_else(|| {
                internal_datafusion_err!(
                    "partition directory {dir} outside table prefix {}",
                    table.prefix()
                )
            })?;
            Ok(Some(Path::from_iter(parts)))
        })
        .collect()
}

/// Check Hive directory components relative to this input, excluding the file name.
pub(super) fn validate_partition_directory(table: &ListingTableUrl, path: &Path) -> Result<()> {
    let Some(segments) = table.strip_prefix(path) else {
        return Ok(());
    };
    let mut segments = segments.peekable();
    while let Some(part) = segments.next() {
        if segments.peek().is_none() {
            break;
        }
        match part.split_once('=') {
            Some(("", _)) => {
                return datafusion_common::plan_err!("Empty partition column name in {path}");
            }
            Some((_, "")) => {
                return datafusion_common::plan_err!("Empty partition column value in {path}");
            }
            _ => {}
        }
    }
    Ok(())
}

/// Returns `Ok(None)` when the file is not inside a valid partition path
/// (e.g. a stale file in the table root directory), as there is no value to
/// assign for non-partitioned files.
///
/// A partition directory named `null_partition_name` is read as NULL; see
/// [`ExecutionOptions::listing_table_hive_default_partition_name`].
///
/// [`ExecutionOptions::listing_table_hive_default_partition_name`]: datafusion_common::config::ExecutionOptions::listing_table_hive_default_partition_name
fn partition_values_for_file(
    file: &Path,
    partition_fields: &[FieldRef],
    equalities: &[PartitionEquality],
    table_path: &ListingTableUrl,
    options: &BasePathOptions,
    null_partition_name: &str,
) -> Result<Option<Vec<ScalarValue>>> {
    let directory = validate_partition_directory(table_path, file);
    // A malformed layout may omit one of the declared names. Match only the leading
    // predicates first, so a selected file reports its error even if its layout is incomplete.
    let fields = if directory.is_err() {
        &partition_fields[..equalities.len()]
    } else {
        partition_fields
    };
    let cols = fields.iter().map(|field| field.name().as_str());
    let parsed = parse_partitions_for_path(table_path, file, cols);

    let Some(parsed) = parsed else {
        // parse_partitions_for_path already logs a debug message
        return Ok(None);
    };

    let mut partition_values = Vec::with_capacity(partition_fields.len());
    for (index, (raw, field)) in parsed.into_iter().zip(partition_fields).enumerate() {
        let value = cast_partition_value_with_null_name(options, raw, field, null_partition_name);
        if let Some(equality) = equalities.get(index)
            && !equality.matches(&value)?
        {
            return Ok(None);
        }
        partition_values.push(value);
    }

    directory?;
    Ok(Some(partition_values.into_iter().collect::<Result<_>>()?))
}

/// Parses and prunes partition values for URL-glob reads whose Hive partition
/// directories may be separated by ordinary directory components.
pub(super) struct GlobPartitionMatcher {
    fields: Vec<FieldRef>,
    schema: DFSchema,
    options: BasePathOptions,
    null_name: String,
    equalities: Vec<PartitionEquality>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
}

impl GlobPartitionMatcher {
    pub(super) fn try_new(
        ctx: &dyn Session,
        partition_fields: &[FieldRef],
        filters: &[Expr],
        partition_time_zone: Option<&str>,
    ) -> Result<Self> {
        let fields: Vec<FieldRef> = partition_fields
            .iter()
            .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
            .collect();
        let schema =
            DFSchema::from_unqualified_fields(fields.iter().cloned().collect(), Metadata::new())?;
        let options = resolve_partition_read_options(ctx, partition_time_zone)?;
        let null_name = ctx
            .config_options()
            .execution
            .listing_table_hive_default_partition_name
            .clone();
        let execution_props = execution_props_with_config(ctx);
        let equalities = leading_equalities(&fields, filters, &execution_props)?;
        let predicate = compile_partition_filter_with_props(filters, &schema, &execution_props)?;
        Ok(Self {
            fields,
            schema,
            options,
            null_name,
            equalities,
            predicate,
        })
    }

    pub(super) fn match_file(
        &self,
        table_path: &ListingTableUrl,
        object: ObjectMeta,
    ) -> Result<Option<PartitionedFile>> {
        let mut file =
            PartitionedFile::from(object).with_table_reference(table_path.get_table_ref().clone());
        if self.fields.is_empty() {
            return Ok(Some(file));
        }
        let path = &file.object_meta.location;
        let directory = validate_partition_directory(table_path, path);
        let expected_fields = if directory.is_err() {
            &self.fields[..self.equalities.len()]
        } else {
            &self.fields[..]
        };
        let Some(parts) = table_path.strip_prefix(path) else {
            return Err(internal_datafusion_err!(
                "file {path} is outside the partition discovery root {table_path}"
            ));
        };
        let mut directories = parts.collect::<Vec<_>>();
        directories.pop();
        let parsed: Vec<_> = directories
            .into_iter()
            .filter_map(|part| part.split_once('='))
            .filter(|(name, _)| !name.is_empty())
            .map(|(name, value)| (unescape_path_name(name), value))
            .collect();
        if parsed.len() < expected_fields.len()
            || parsed
                .iter()
                .zip(expected_fields)
                .any(|((name, _), field)| name.as_ref() != field.name())
        {
            return Ok(None);
        }
        let mut partition_values = Vec::with_capacity(self.fields.len());
        for (index, ((_, raw), field)) in parsed.into_iter().zip(&self.fields).enumerate() {
            let value =
                cast_partition_value_with_null_name(&self.options, raw, field, &self.null_name);
            if let Some(equality) = self.equalities.get(index)
                && !equality.matches(&value)?
            {
                return Ok(None);
            }
            partition_values.push(value);
        }
        directory?;
        let values = partition_values.into_iter().collect::<Result<Vec<_>>>()?;
        if let Some(predicate) = &self.predicate
            && !partition_values_match(&values, &self.schema, predicate.as_ref())?
        {
            return Ok(None);
        }
        file.partition_values = values;
        Ok(Some(file))
    }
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
    partition_cols: &'a [(String, DataType)],
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let fields: Vec<FieldRef> = partition_cols
        .iter()
        .map(|(n, d)| Arc::new(arrow::datatypes::Field::new(n, d.clone(), true)))
        .collect();
    pruned_partition_list_inner(ctx, store, table_path, filters, |_| true, fields, None).await
}

/// Discover the partitions on the given path and prune out files that belong to irrelevant
/// partitions using `filters`, preserving `Field` metadata (such as Spark interval qualifiers)
/// and an optional reader `timeZone` override.
pub async fn pruned_partition_list_with_fields<'a>(
    ctx: &'a dyn Session,
    store: &'a dyn ObjectStore,
    table_path: &'a ListingTableUrl,
    filters: &'a [Expr],
    include_file: impl Fn(&Path) -> bool + Send + Sync + 'a,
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
        include_file,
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
    include_file: impl Fn(&Path) -> bool + Send + Sync + 'a,
    partition_fields: Vec<FieldRef>,
    partition_time_zone: Option<&'a str>,
) -> Result<BoxStream<'a, Result<PartitionedFile>>> {
    let selected = move |object: &ObjectMeta| object.size > 0 && include_file(&object.location);
    if partition_fields.is_empty() {
        assert_or_internal_err!(
            filters.is_empty(),
            "Got partition filters for unpartitioned table {}",
            table_path
        );
        return Ok(super::pruned_partition_list::list_prefixed_files(
            table_path, ctx, store, None, "",
        )
        .await?
        .try_filter(move |object| futures::future::ready(selected(object)))
        .try_filter_map(|object_meta| {
            futures::future::ready(object_meta_to_partitioned_file(
                object_meta,
                table_path.get_table_ref().as_ref(),
            ))
        })
        .boxed());
    }
    let schema = DFSchema::from_unqualified_fields(
        partition_fields.iter().cloned().collect(),
        Metadata::new(),
    )?;
    let options = resolve_partition_read_options(ctx, partition_time_zone)?;
    let null_name = ctx
        .config_options()
        .execution
        .listing_table_hive_default_partition_name
        .as_str();
    let execution_props = execution_props_with_config(ctx);
    let equalities = leading_equalities(&partition_fields, filters, &execution_props)?;
    let cached = if table_path.is_collection() && !equalities.is_empty() {
        ctx.runtime_env()
            .cache_manager
            .get_list_files_cache()
            .and_then(|cache| {
                let table_ref = sail_cache::scope::try_uniform_listing_table_ref_for_subtree(
                    &table_path.object_store(),
                    table_path.prefix(),
                    ctx,
                )?;
                cache.get(&TableScopedPath {
                    table: Some(table_ref),
                    path: table_path.prefix().clone(),
                })
            })
    } else {
        None
    };
    let prefixes = if cached.is_none() {
        let concurrency: usize = ctx.config_options().execution.meta_fetch_concurrency.into();
        matching_partition_prefixes(
            ctx,
            store,
            table_path,
            &equalities,
            &options,
            null_name,
            concurrency,
        )
        .await?
    } else {
        vec![]
    };
    let predicate = compile_partition_filter_with_props(filters, &schema, &execution_props)?;
    let matching_values = move |file: &Path| -> Result<Option<Vec<ScalarValue>>> {
        let Some(values) = partition_values_for_file(
            file,
            &partition_fields,
            &equalities,
            table_path,
            &options,
            null_name,
        )?
        else {
            return Ok(None);
        };
        if let Some(predicate) = &predicate
            && !partition_values_match(&values, &schema, predicate.as_ref())?
        {
            return Ok(None);
        }
        Ok(Some(values))
    };
    let make_file = move |meta, values| {
        let mut file = PartitionedFile::from(meta);
        file.partition_values = values;
        file.table_reference.clone_from(table_path.get_table_ref());
        file
    };
    if let Some(cached) = cached {
        // Use the same snapshot throughout this scan. Only matching files need owned metadata.
        let ignore_subdirectory = ctx
            .config_options()
            .execution
            .listing_table_ignore_subdirectory;
        return Ok(async_stream::try_stream! {
            let mut directories = HashMap::new();
            for object in cached.files.iter() {
                if !table_path.contains(&object.location, ignore_subdirectory) || !selected(object) {
                    continue;
                }
                let parent = object.location.as_ref().rsplit_once('/').map_or("", |(dir, _)| dir);
                let values = match directories.entry(parent) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(matching_values(&object.location)?),
                };
                if let Some(values) = values {
                    yield make_file(object.clone(), values.clone());
                }
            }
        }.boxed());
    }
    Ok(stream::iter(prefixes)
        .then(move |prefix| {
            super::pruned_partition_list::list_prefixed_files(table_path, ctx, store, prefix, "")
        })
        .try_flatten()
        .try_filter(move |object| futures::future::ready(selected(object)))
        .try_filter_map(move |object| {
            futures::future::ready(
                matching_values(&object.location)
                    .map(|values| values.map(|values| make_file(object, values))),
            )
        })
        .boxed())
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
    let mut subpath = table_path.strip_prefix(file_path)?;

    let mut part_values = vec![];
    for expected_partition in table_partition_cols {
        let part = subpath.next()?;
        match partition_value_for_column(part, expected_partition, true) {
            Some(val) if !expected_partition.is_empty() => part_values.push(val),
            _ => {
                debug!(
                    "Ignoring file: file_path='{file_path}', table_path='{table_path}', part='{part}', partition_col='{expected_partition}'",
                );
                return None;
            }
        }
    }
    // At least the file name must remain after all partition directories.
    subpath.next().map(|_| part_values)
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
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::PathPart;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStoreExt,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use sail_common::utils::hive_partition::{DEFAULT_PARTITION_NAME, get_partition_value_string};

    use super::*;
    use crate::listing::partition_write::append_partition_directory;

    #[derive(Debug)]
    struct CountingStore {
        inner: InMemory,
        deny: bool,
        list_prefixes: Mutex<Vec<Option<Path>>>,
        delimiter_prefixes: Mutex<Vec<Option<Path>>>,
    }

    impl CountingStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                deny: false,
                list_prefixes: Mutex::new(Vec::new()),
                delimiter_prefixes: Mutex::new(Vec::new()),
            }
        }

        fn denied() -> Self {
            Self {
                inner: InMemory::new(),
                deny: true,
                list_prefixes: Mutex::new(Vec::new()),
                delimiter_prefixes: Mutex::new(Vec::new()),
            }
        }

        fn take_list_prefixes(&self) -> Vec<Option<Path>> {
            std::mem::take(&mut *self.list_prefixes.lock().unwrap_or_else(|e| e.into_inner()))
        }

        fn take_delimiter_prefixes(&self) -> Vec<Option<Path>> {
            std::mem::take(
                &mut *self
                    .delimiter_prefixes
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            )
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
            if self.deny {
                let path = prefix.cloned().unwrap_or_default().to_string();
                return stream::once(async move {
                    Err(object_store::Error::PermissionDenied {
                        path,
                        source: "403 Forbidden".into(),
                    })
                })
                .boxed();
            }
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.delimiter_prefixes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(prefix.cloned());
            if self.deny {
                return Err(object_store::Error::PermissionDenied {
                    path: prefix.cloned().unwrap_or_default().to_string(),
                    source: "403 Forbidden".into(),
                });
            }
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
    async fn test_equality_filters_list_files_only_under_matching_directories() -> Result<()> {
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

        let url = ListingTableUrl::parse("memory:///table/")?;
        let cols = vec![("k".to_string(), DataType::Utf8)];

        // Only matching directories need recursive file listings.
        for query_val in ["\u{65e5}\u{672c}", "a@b.com"] {
            let state = SessionContext::new().state();
            let filter = col("k").eq(lit(query_val));
            let files: Vec<PartitionedFile> =
                pruned_partition_list(&state, &store, &url, &[filter], &cols)
                    .await?
                    .try_collect()
                    .await?;
            assert_eq!(
                store.take_list_prefixes(),
                vec![Some(append_partition_directory(
                    base.clone(),
                    "k",
                    &get_partition_value_string(Some(query_val))
                )?)],
                "list prefix for {query_val}"
            );
            assert_eq!(files.len(), 1, "matched files for {query_val}");
            assert_eq!(
                files[0].partition_values,
                vec![ScalarValue::Utf8(Some(query_val.to_string()))]
            );
        }

        // The null marker is interpreted before evaluating IS NULL.
        let state = SessionContext::new().state();
        let null_filter = col("k").is_null();
        let null_files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &store, &url, &[null_filter], &cols)
                .await?
                .try_collect()
                .await?;
        assert_eq!(
            store.take_list_prefixes(),
            vec![Some(append_partition_directory(
                base.clone(),
                "k",
                DEFAULT_PARTITION_NAME
            )?)]
        );
        assert_eq!(null_files.len(), 1);
        assert_eq!(
            null_files[0].partition_values,
            vec![ScalarValue::Utf8(None)]
        );

        // No directory matches the empty string.
        let state = SessionContext::new().state();
        let empty_filter = col("k").eq(lit(""));
        let empty_files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &store, &url, &[empty_filter], &cols)
                .await?
                .try_collect()
                .await?;
        assert!(store.take_list_prefixes().is_empty());
        assert!(empty_files.is_empty());

        // Integer predicates use the parsed partition values.
        let int_store = CountingStore::new();
        for year in ["2025", "02026", "2026", "bad"] {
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
            pruned_partition_list(&cold_state, &int_store, &url, &[int_filter], &int_cols)
                .await?
                .try_collect()
                .await?;
        let mut listed = int_store.take_list_prefixes();
        listed.sort();
        assert_eq!(
            listed,
            vec![
                Some(base.clone().join("year=02026")),
                Some(base.join("year=2026"))
            ]
        );
        assert_eq!(int_files.len(), 2);
        assert_eq!(
            int_files[0].partition_values,
            vec![ScalarValue::Int32(Some(2026))]
        );
        // A cached full listing uses the same typed equality before reading any sibling key.
        crate::listing::pruned_partition_list::list_prefixed_files(
            &url,
            &cold_state,
            &int_store,
            None,
            "",
        )
        .await?
        .try_collect::<Vec<_>>()
        .await?;
        int_store.take_list_prefixes();
        let filter = [col("year").eq(lit(2026_i32))];
        let warm_files = pruned_partition_list(&cold_state, &int_store, &url, &filter, &int_cols)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(warm_files.len(), 2);
        assert!(int_store.take_list_prefixes().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cached_scan_evaluates_filters_once_per_matching_directory() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use datafusion_expr::{ColumnarValue, Volatility, create_udf};

        let state = SessionContext::new().state();
        let store = CountingStore::new();
        let table = ListingTableUrl::parse("memory:///table/")?;
        for k in ["01", "1", "2"] {
            for file in ["one", "two", "three"] {
                let path = Path::from(format!("table/k={k}/{file}.json"));
                store.put(&path, PutPayload::from_static(b"data")).await?;
            }
        }
        crate::listing::pruned_partition_list::list_prefixed_files(
            &table, &state, &store, None, "",
        )
        .await?
        .try_collect::<Vec<_>>()
        .await?;
        store.take_list_prefixes();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let predicate = create_udf(
            "count_partition_checks",
            vec![DataType::Int32],
            DataType::Boolean,
            Volatility::Stable,
            Arc::new(move |_| {
                counter.fetch_add(1, Ordering::Relaxed);
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
            }),
        );
        let filters = [col("k").eq(lit(1)), predicate.call(vec![col("k")])];
        let fields = [("k".into(), DataType::Int32)];
        let files = pruned_partition_list(&state, &store, &table, &filters, &fields)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(files.len(), 6);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert!(store.take_list_prefixes().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cached_null_predicate_checks_later_keys_before_reporting_invalid_values() -> Result<()>
    {
        let store = CountingStore::new();
        let state = SessionContext::new().state();
        let table = ListingTableUrl::parse("memory:///table/")?;
        for (k, s) in [(DEFAULT_PARTITION_NAME, "1"), ("bad", "2")] {
            let file = Path::from(format!("table/k={k}/s={s}/row.json"));
            store.put(&file, PutPayload::from_static(b"data")).await?;
        }
        let fields = [("k".into(), DataType::Int32), ("s".into(), DataType::Int32)];
        for warm in [false, true] {
            if warm {
                crate::listing::pruned_partition_list::list_prefixed_files(
                    &table, &state, &store, None, "",
                )
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            }
            for s in [1, 2] {
                let filters = [col("k").is_null(), col("s").eq(lit(s))];
                let files = pruned_partition_list(&state, &store, &table, &filters, &fields)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await;
                if s == 1 {
                    assert_eq!(files?.len(), 1);
                } else {
                    assert!(files.is_err());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_reports_malformed_directories_beyond_the_sample() -> Result<()> {
        let url = ListingTableUrl::parse("memory:///table/")?;
        let fields = [("k".into(), DataType::Int32), ("s".into(), DataType::Utf8)];
        for malformed in ["=extra", "k=2/=extra", "k=2/s="] {
            let state = SessionContext::new().state();
            let store = CountingStore::new();
            for directory in ["k=1/s=ok", malformed] {
                let file = Path::parse(format!("table/{directory}/row.json"))?;
                store.put(&file, PutPayload::from_static(b"data")).await?;
            }
            let filters = [col("k").eq(lit(1))];
            let selected = pruned_partition_list(&state, &store, &url, &filters, &fields)
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(selected.len(), 1);
            let files = pruned_partition_list(&state, &store, &url, &[], &fields)
                .await?
                .try_collect::<Vec<_>>()
                .await;
            assert!(files.is_err_and(|err| err.to_string().contains("Empty partition column")));
        }
        Ok(())
    }

    #[tokio::test]
    async fn partition_keys_only_come_from_directories() -> Result<()> {
        let url = ListingTableUrl::parse("memory:///table/")?;
        for (keys, orphan, valid) in [
            (
                vec!["k"],
                "table/k=orphan file.json",
                "table/k=valid/row.json",
            ),
            (
                vec!["k", "s"],
                "table/k=x/s=orphan file.json",
                "table/k=x/s=valid/row.json",
            ),
        ] {
            let store = CountingStore::new();
            let state = SessionContext::new().state();
            for path in [orphan, valid] {
                store
                    .put(&Path::parse(path)?, PutPayload::from_static(b"data"))
                    .await?;
            }
            let fields: Vec<_> = keys
                .iter()
                .map(|key| (key.to_string(), DataType::Utf8))
                .collect();
            let filters: Vec<_> = keys
                .iter()
                .map(|key| {
                    col(*key).eq(lit(if keys.last() == Some(key) {
                        "orphan file.json"
                    } else {
                        "x"
                    }))
                })
                .collect();
            for predicates in [&filters[..], &[], &filters[..]] {
                let files = pruned_partition_list(&state, &store, &url, predicates, &fields)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                if predicates.is_empty() {
                    assert_eq!(files.len(), 1);
                    assert_eq!(files[0].object_meta.location.as_ref(), valid);
                } else {
                    assert!(files.is_empty());
                }
            }
        }
        Ok(())
    }

    fn raw_part(segment: &str) -> Result<PathPart<'_>> {
        PathPart::parse(segment).map_err(|e| datafusion_common::internal_datafusion_err!("{e}"))
    }

    #[tokio::test]
    async fn test_non_canonical_escaped_directories_do_not_lose_rows_under_filter() -> Result<()> {
        let store = CountingStore::new();
        let base = Path::from("table");
        // Unescaped (`k=a=b`, `k=a:b`), lowercase hex (`k=a%2fb`),
        // malformed `%` (`k=a%ZZb`, `k=a%2`, `k=%%41`), Latin-1 (`k=%C3%A9`),
        // Percent-encoded spaces (`k=a%205`) and other escaped characters
        // (`k=x%3Cy%3E`, `k=a%7Cb`, `k=a%60b`, `k=a%7Eb`, `k=a%7Db`).
        let cases = [
            ("k=a=b", "a=b"),
            ("k=a:b", "a:b"),
            ("k=a%2fb", "a/b"),
            ("k=a%ZZb", "a%ZZb"),
            ("k=a%2", "a%2"),
            ("k=%%41", "%A"),
            ("k=%C3%A9", "Ã©"),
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
                pruned_partition_list(&state, &store, &url, &[filter], &cols)
                    .await?
                    .try_collect()
                    .await?;
            assert_eq!(
                store.take_list_prefixes(),
                vec![Some(base.clone().join(raw_part(raw_segment)?))],
                "must list the matching physical spelling {raw_segment}"
            );
            assert_eq!(files.len(), 1, "must match {raw_segment}");
            assert_eq!(
                files[0].partition_values,
                vec![ScalarValue::Utf8(Some(logical_val.to_string()))]
            );
        }

        // Resolve lowercase escapes in both the key and value.
        let col_store = CountingStore::new();
        let dir = base.clone().join(raw_part("a%3db=x%2fy")?);
        col_store
            .put(
                &dir.clone().join("part-0.parquet"),
                PutPayload::from_static(b"x"),
            )
            .await?;
        col_store.take_list_prefixes();
        let state = SessionContext::new().state();
        let escaped_cols = vec![("a=b".to_string(), DataType::Utf8)];
        let escaped_filter = col("a=b").eq(lit("x/y"));
        let escaped_files: Vec<PartitionedFile> =
            pruned_partition_list(&state, &col_store, &url, &[escaped_filter], &escaped_cols)
                .await?
                .try_collect()
                .await?;
        assert_eq!(col_store.take_list_prefixes(), vec![Some(dir)]);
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
            pruned_partition_list(&state, &store, &url, &[filter], &cols)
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
            |_| true,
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

    fn build_routed_test_env(
        base_store: Arc<CountingStore>,
        routes: Vec<(&str, Arc<CountingStore>)>,
    ) -> Result<(datafusion::execution::SessionState, Arc<dyn ObjectStore>)> {
        use datafusion::execution::object_store::ObjectStoreRegistry;
        use datafusion::prelude::SessionConfig;
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::catalog::{
            StorageAccess, StorageCredential, TableStorageCredentials,
        };
        use sail_object_store::{
            DynamicObjectStoreRegistry, ScopedRouteInstall, StorageCredentialFetch,
            StorageRouteTarget, TableOwnerKey, VendedObjectStores, VendedRegistryTarget,
            VendedStoreFactory,
        };
        use url::Url;

        let handle = tokio::runtime::Handle::current();
        let reg = Arc::new(DynamicObjectStoreRegistry::new(RuntimeHandle::new(
            handle.clone(),
            handle,
        )));
        let root_url =
            Url::parse("s3://bucket").map_err(|e| internal_datafusion_err!("invalid url: {e}"))?;
        reg.register_store(&root_url, base_store);

        let mut by_key: HashMap<String, Arc<dyn ObjectStore>> = HashMap::new();
        for (idx, (_, store)) in routes.iter().enumerate() {
            by_key.insert(
                format!("route-{idx}"),
                Arc::clone(store) as Arc<dyn ObjectStore>,
            );
        }
        let factory: VendedStoreFactory = Arc::new(move |req| {
            let key = match req.initial.as_ref().map(|c| &c.credential) {
                Some(StorageCredential::S3 { access_key_id, .. }) => access_key_id.as_str(),
                _ => "",
            };
            by_key
                .get(key)
                .cloned()
                .ok_or_else(|| object_store::Error::Generic {
                    store: "test",
                    source: format!("missing route store for {key}").into(),
                })
        });
        let vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Dynamic(Arc::clone(&reg)),
            factory,
        ));

        for (idx, (prefix, _)) in routes.into_iter().enumerate() {
            let key = format!("route-{idx}");
            let creds = TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: key.clone(),
                    secret_access_key: "secret".to_string(),
                    session_token: None,
                    endpoint: None,
                },
                expires_at_ms: None,
                access: StorageAccess::ReadWrite,
            };
            let creds_for_fetch = creds.clone();
            let fetch: StorageCredentialFetch =
                Arc::new(move |_| Box::pin(futures::future::ready(Ok(creds_for_fetch.clone()))));
            let owner = TableOwnerKey::new("cat", ["db"], &key, false);
            let target = StorageRouteTarget::new(root_url.clone(), Path::from(prefix));
            vended.install_all(&owner, vec![ScopedRouteInstall::new(target, creds, fetch)])?;
        }

        let routed_store = reg.get_store(&root_url)?;
        let config = SessionConfig::new().with_extension(vended);
        let state = SessionContext::new_with_config(config).state();
        Ok((state, routed_store))
    }

    #[tokio::test]
    async fn test_vended_subpartition_discovery_merges_live_and_virtual_not_found() -> Result<()> {
        let base_store = Arc::new(CountingStore::new());
        base_store
            .put(
                &Path::from("table/a=1/b=1/part-0.parquet"),
                PutPayload::from_static(b"base"),
            )
            .await?;

        let store_12 = Arc::new(CountingStore::new());
        store_12
            .put(
                &Path::from("table/a=1/b=2/part-0.parquet"),
                PutPayload::from_static(b"sub12"),
            )
            .await?;

        let store_23 = Arc::new(CountingStore::new());
        store_23
            .put(
                &Path::from("table/a=2/b=3/part-0.parquet"),
                PutPayload::from_static(b"sub23"),
            )
            .await?;

        let (state, routed_store) = build_routed_test_env(
            Arc::clone(&base_store),
            vec![
                ("table/a=1/b=2", Arc::clone(&store_12)),
                ("table/a=2/b=3", Arc::clone(&store_23)),
            ],
        )?;
        let url = ListingTableUrl::parse("s3://bucket/table/")?;
        let cols = vec![
            ("a".to_string(), DataType::Int32),
            ("b".to_string(), DataType::Int32),
        ];

        // `Ok` merge: `table/a=1` exists on `base_store`, `table/a=1/b=2` is merged from routes.
        base_store.take_delimiter_prefixes();
        let files_12: Vec<PartitionedFile> = pruned_partition_list(
            &state,
            routed_store.as_ref(),
            &url,
            &[col("a").eq(lit(1_i32)), col("b").eq(lit(2_i32))],
            &cols,
        )
        .await?
        .try_collect()
        .await?;
        assert_eq!(files_12.len(), 1);
        assert_eq!(
            files_12[0].object_meta.location,
            Path::from("table/a=1/b=2/part-0.parquet")
        );

        // `VirtualNotFound` zero-RPC intermediate walk: `table/a=2` does not exist on `base_store`,
        // so `table/a=2` is not queried via `list_with_delimiter`.
        base_store.take_delimiter_prefixes();
        let files_23: Vec<PartitionedFile> = pruned_partition_list(
            &state,
            routed_store.as_ref(),
            &url,
            &[col("a").eq(lit(2_i32)), col("b").eq(lit(3_i32))],
            &cols,
        )
        .await?
        .try_collect()
        .await?;
        assert_eq!(files_23.len(), 1);
        assert_eq!(
            files_23[0].object_meta.location,
            Path::from("table/a=2/b=3/part-0.parquet")
        );
        assert_eq!(
            base_store.take_delimiter_prefixes(),
            vec![Some(Path::from("table"))]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_vended_subpartition_virtual_denied_sibling_spellings_and_403_propagation()
    -> Result<()> {
        let denied_base = Arc::new(CountingStore::denied());

        let store_1_2 = Arc::new(CountingStore::new());
        store_1_2
            .put(
                &Path::from("table/a=1/b=2/part-0.parquet"),
                PutPayload::from_static(b"s12"),
            )
            .await?;

        let store_01_3 = Arc::new(CountingStore::new());
        store_01_3
            .put(
                &Path::from("table/a=01/b=3/part-0.parquet"),
                PutPayload::from_static(b"s013"),
            )
            .await?;

        let (state, routed_store) = build_routed_test_env(
            Arc::clone(&denied_base),
            vec![
                ("table/a=1/b=2", Arc::clone(&store_1_2)),
                ("table/a=01/b=3", Arc::clone(&store_01_3)),
            ],
        )?;
        let url = ListingTableUrl::parse("s3://bucket/table/")?;
        let cols = vec![
            ("a".to_string(), DataType::Int32),
            ("b".to_string(), DataType::Int32),
        ];

        // Sibling physical spellings (`a=1/b=2` and `a=01/b=3`) under a `403` parent:
        // `WHERE a = 1 AND b = 3` must NOT abort when `a=1/b=2` fails `b = 3`, because
        // sibling `a=01/b=3` matches and reaches its own authorized reader with zero
        // intermediate `list_with_delimiter` calls on `a=1` or `a=01`.
        denied_base.take_delimiter_prefixes();
        let files: Vec<PartitionedFile> = pruned_partition_list(
            &state,
            routed_store.as_ref(),
            &url,
            &[col("a").eq(lit(1_i32)), col("b").eq(lit(3_i32))],
            &cols,
        )
        .await?
        .try_collect()
        .await?;
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].object_meta.location,
            Path::from("table/a=01/b=3/part-0.parquet")
        );
        assert_eq!(
            files[0].partition_values,
            vec![ScalarValue::Int32(Some(1)), ScalarValue::Int32(Some(3))]
        );
        assert_eq!(
            denied_base.take_delimiter_prefixes(),
            vec![Some(Path::from("table"))]
        );

        // Unauthorized sub-partition (`WHERE a = 1 AND b = 99`): all virtual branches die out
        // without reaching an authorized reader, so the parent `403` error must propagate.
        let sub_filters = [col("a").eq(lit(1_i32)), col("b").eq(lit(99_i32))];
        let err_sub =
            pruned_partition_list(&state, routed_store.as_ref(), &url, &sub_filters, &cols).await;
        assert!(
            err_sub.is_err_and(|e| e.to_string().contains("403 Forbidden")),
            "expected 403 propagation when all virtual branches die out"
        );

        // Unauthorized top-level partition (`WHERE a = 99`): propagates `403` immediately.
        let top_filters = [col("a").eq(lit(99_i32))];
        let err_top =
            pruned_partition_list(&state, routed_store.as_ref(), &url, &top_filters, &cols).await;
        assert!(
            err_top.is_err_and(|e| e.to_string().contains("403 Forbidden")),
            "expected 403 propagation on unauthorized top-level partition"
        );

        // Stopping short of `has_own_reader` (`WHERE a = 1` without constraining `b`):
        // `VirtualDenied` remains unresolved, so `403` propagates instead of listing `a=1`.
        let partial_filters = [col("a").eq(lit(1_i32))];
        let err_partial =
            pruned_partition_list(&state, routed_store.as_ref(), &url, &partial_filters, &cols)
                .await;
        assert!(
            err_partial.is_err_and(|e| e.to_string().contains("403 Forbidden")),
            "expected 403 propagation when predicate stops short of authorized leaf route"
        );
        Ok(())
    }

    #[test]
    fn glob_partition_matcher_preserves_hive_escaping_nulls_and_timezone() -> Result<()> {
        use arrow::datatypes::TimeUnit;

        let ctx = SessionContext::new();
        let state = ctx.state();
        let root = ListingTableUrl::parse("memory://bucket/table/")?;
        let base = Path::from("table/dir");
        let make_object = |location: Path| ObjectMeta {
            location,
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 1,
            e_tag: None,
            version: None,
        };

        let string_fields = vec![Arc::new(Field::new("p", DataType::Utf8, true))];
        let matcher = GlobPartitionMatcher::try_new(&state, &string_fields, &[], None)?;

        let null_file = matcher
            .match_file(
                &root,
                make_object(
                    append_partition_directory(base.clone(), "p", DEFAULT_PARTITION_NAME)?
                        .join("part.parquet"),
                ),
            )?
            .ok_or_else(|| internal_datafusion_err!("expected null partition match"))?;
        assert_eq!(null_file.partition_values, vec![ScalarValue::Utf8(None)]);

        let escaped_default = matcher
            .match_file(
                &root,
                make_object(
                    append_partition_directory(base.clone(), "p", "%5F_HIVE_DEFAULT_PARTITION__")?
                        .join("part.parquet"),
                ),
            )?
            .ok_or_else(|| internal_datafusion_err!("expected escaped literal match"))?;
        assert_eq!(
            escaped_default.partition_values,
            vec![ScalarValue::Utf8(Some(DEFAULT_PARTITION_NAME.to_string()))]
        );

        let escaped_bytes = matcher
            .match_file(
                &root,
                make_object(
                    append_partition_directory(base.clone(), "p", "%C3%A9")?.join("part.parquet"),
                ),
            )?
            .ok_or_else(|| internal_datafusion_err!("expected escaped bytes match"))?;
        assert_eq!(
            escaped_bytes.partition_values,
            vec![ScalarValue::Utf8(Some("Ã©".to_string()))]
        );

        let ts_fields = vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ))];
        let utc_matcher = GlobPartitionMatcher::try_new(&state, &ts_fields, &[], Some("UTC"))?;
        let plus_two_matcher =
            GlobPartitionMatcher::try_new(&state, &ts_fields, &[], Some("+02:00"))?;
        let ts_object = make_object(
            append_partition_directory(base, "ts", "2024-01-02 03%3A04%3A05")?.join("part.parquet"),
        );
        let utc_file = utc_matcher
            .match_file(&root, ts_object.clone())?
            .ok_or_else(|| internal_datafusion_err!("expected UTC timestamp match"))?;
        let plus_two_file = plus_two_matcher
            .match_file(&root, ts_object)?
            .ok_or_else(|| internal_datafusion_err!("expected +02:00 timestamp match"))?;
        let (
            ScalarValue::TimestampMicrosecond(Some(utc_micros), _),
            ScalarValue::TimestampMicrosecond(Some(plus_two_micros), _),
        ) = (
            &utc_file.partition_values[0],
            &plus_two_file.partition_values[0],
        )
        else {
            return Err(internal_datafusion_err!("expected timestamp scalars"));
        };
        assert_eq!(utc_micros - plus_two_micros, 2 * 3600 * 1_000_000);
        Ok(())
    }

    #[test]
    fn glob_partition_matcher_prunes_leading_equality_before_casting_remaining_keys() -> Result<()>
    {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let root = ListingTableUrl::parse("memory://bucket/table/")?;
        let fields = vec![
            Arc::new(Field::new("k", DataType::Int32, true)),
            Arc::new(Field::new("s", DataType::Int32, true)),
        ];
        let filters = [col("k").eq(lit(1_i32))];
        let matcher = GlobPartitionMatcher::try_new(&state, &fields, &filters, None)?;
        let make_object = |location: &str| ObjectMeta {
            location: Path::from(location),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 1,
            e_tag: None,
            version: None,
        };

        let matching = matcher
            .match_file(&root, make_object("table/dir/k=1/s=2/part.parquet"))?
            .ok_or_else(|| internal_datafusion_err!("expected matching partition"))?;
        assert_eq!(
            matching.partition_values,
            vec![ScalarValue::Int32(Some(1)), ScalarValue::Int32(Some(2))]
        );

        let excluded =
            matcher.match_file(&root, make_object("table/dir/k=2/s=bad/part.parquet"))?;
        assert!(excluded.is_none());
        Ok(())
    }
}
