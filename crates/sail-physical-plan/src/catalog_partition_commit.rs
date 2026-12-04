// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, PlanProperties,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use percent_encoding::percent_decode_str;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CreateFilePartitionOptions;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_logical_plan::catalog_partition_commit::CatalogPartitionWriteMode;
use url::{Position, Url};

/// A physical plan node that commits written file partitions to an external catalog.
#[derive(Debug, Clone)]
pub struct CatalogPartitionCommitExec {
    input: Arc<dyn ExecutionPlan>,
    catalog_table: Vec<String>,
    table_url: String,
    partition_columns: Vec<String>,
    static_partition: Vec<Option<String>>,
    mode: CatalogPartitionWriteMode,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl CatalogPartitionCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        catalog_table: Vec<String>,
        table_url: String,
        partition_columns: Vec<String>,
        static_partition: Vec<Option<String>>,
        mode: CatalogPartitionWriteMode,
    ) -> Self {
        let schema = Arc::new(Schema::empty());
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            catalog_table,
            table_url,
            partition_columns,
            static_partition,
            mode,
            schema,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn catalog_table(&self) -> &[String] {
        &self.catalog_table
    }

    pub fn table_url(&self) -> &str {
        &self.table_url
    }

    pub fn partition_columns(&self) -> &[String] {
        &self.partition_columns
    }

    pub fn static_partition(&self) -> &[Option<String>] {
        &self.static_partition
    }

    pub fn mode(&self) -> CatalogPartitionWriteMode {
        self.mode
    }
}

impl DisplayAs for CatalogPartitionCommitExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "CatalogPartitionCommitExec: table={}, mode={:?}",
            self.catalog_table.join("."),
            self.mode
        )
    }
}

impl ExecutionPlan for CatalogPartitionCommitExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let child = children.one()?;
        Ok(Arc::new(Self::new(
            child,
            self.catalog_table.clone(),
            self.table_url.clone(),
            self.partition_columns.clone(),
            self.static_partition.clone(),
            self.mode,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let child_stream = self.input.execute(0, Arc::clone(&context))?;
        let catalog_table = self.catalog_table.clone();
        let table_url = self.table_url.clone();
        let partition_columns = self.partition_columns.clone();
        let static_partition = self.static_partition.clone();
        let mode = self.mode;
        let schema = Arc::clone(&self.schema);
        let stream = futures::stream::once(async move {
            commit_catalog_partitions(
                child_stream,
                context,
                &catalog_table,
                &table_url,
                &partition_columns,
                &static_partition,
                mode,
            )
            .await?;
            Ok(RecordBatch::new_empty(schema))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}

async fn commit_catalog_partitions(
    mut child_stream: SendableRecordBatchStream,
    context: Arc<TaskContext>,
    catalog_table: &[String],
    table_url: &str,
    partition_columns: &[String],
    static_partition: &[Option<String>],
    mode: CatalogPartitionWriteMode,
) -> Result<()> {
    let mut files_by_partition: BTreeMap<String, Vec<String>> = BTreeMap::new();
    while let Some(batch) = child_stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        if batch.num_columns() < 2 {
            return internal_err!(
                "expected at least 2 columns in written files batch, got {}",
                batch.num_columns()
            );
        }
        let partition_paths = batch.column(0).as_string_opt::<i32>().ok_or_else(|| {
            exec_datafusion_err!("expected Utf8 partition_path column in written files batch")
        })?;
        let file_paths = batch.column(1).as_string_opt::<i32>().ok_or_else(|| {
            exec_datafusion_err!("expected Utf8 file_path column in written files batch")
        })?;
        for row in 0..batch.num_rows() {
            let partition_path = partition_paths.value(row).to_string();
            let file_path = file_paths.value(row).to_string();
            files_by_partition
                .entry(partition_path)
                .or_default()
                .push(file_path);
        }
    }

    let parsed_table_url = Url::parse(table_url)
        .map_err(|e| exec_datafusion_err!("invalid table URL {table_url}: {e}"))?;
    let table_listing_url = ListingTableUrl::try_new(parsed_table_url.clone(), None)?;
    let table_store_url = table_listing_url.object_store();
    let table_prefix = table_listing_url.prefix().clone();
    let table_origin = &parsed_table_url[..Position::BeforePath];

    let mut written: BTreeMap<Vec<String>, (Path, String, Vec<String>)> = BTreeMap::new();
    for (partition_path, rel_files) in files_by_partition {
        let values = parse_partition_values(&partition_path, partition_columns.len())?;
        let dir_path = join_raw_path(&table_prefix, &partition_path)?;
        let hadoop_location = format_hadoop_location(table_origin, &dir_path);
        written
            .entry(values)
            .and_modify(|(_, _, files)| files.extend(rel_files.iter().cloned()))
            .or_insert((dir_path, hadoop_location, rel_files));
    }

    // Preserve empty full-static overwrite partitions so catalog metadata reflects them.
    if mode == CatalogPartitionWriteMode::OverwriteStatic
        && written.is_empty()
        && static_partition.len() == partition_columns.len()
        && static_partition.iter().all(Option::is_some)
    {
        let values: Vec<String> = static_partition
            .iter()
            .filter_map(|value| value.clone())
            .collect();
        let dir_path = partition_columns
            .iter()
            .zip(&values)
            .fold(table_prefix.clone(), |acc, (col, val)| {
                acc.join(format!("{col}={val}"))
            });
        let hadoop_location = format_hadoop_location(table_origin, &dir_path);
        written.insert(values, (dir_path, hadoop_location, vec![]));
    }

    if written.is_empty() && mode != CatalogPartitionWriteMode::OverwriteStatic {
        return Ok(());
    }

    let manager = context.extension::<CatalogManager>()?;
    let list_filter = if static_partition.len() == partition_columns.len() {
        static_partition.to_vec()
    } else {
        vec![None; partition_columns.len()]
    };
    let existing = manager
        .list_file_partitions(catalog_table, &list_filter)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?
        .unwrap_or_default();

    let existing_by_values: HashMap<Vec<String>, Option<String>> = existing
        .into_iter()
        .map(|partition| (partition.values, partition.location))
        .collect();

    let table_store = context.runtime_env().object_store(&table_store_url)?;
    let mut to_create = Vec::new();
    for (values, (default_dir_path, default_hadoop_location, rel_files)) in &written {
        match existing_by_values.get(values) {
            None => {
                to_create.push(CreateFilePartitionOptions {
                    values: values.clone(),
                    location: Some(default_hadoop_location.clone()),
                });
            }
            Some(Some(existing_location)) => {
                let (existing_store_url, existing_dir_path) =
                    parse_store_and_path(existing_location)?;
                if existing_store_url != table_store_url || existing_dir_path != *default_dir_path {
                    let dest_store = context.runtime_env().object_store(&existing_store_url)?;
                    if matches!(
                        mode,
                        CatalogPartitionWriteMode::OverwriteStatic
                            | CatalogPartitionWriteMode::OverwriteDynamic
                    ) {
                        delete_directory_objects(dest_store.as_ref(), &existing_dir_path).await?;
                    }
                    move_written_files(
                        table_store.as_ref(),
                        &table_store_url,
                        &table_prefix,
                        dest_store.as_ref(),
                        &existing_store_url,
                        &existing_dir_path,
                        rel_files,
                    )
                    .await?;
                }
            }
            Some(None) => {}
        }
    }

    let mut to_drop = Vec::new();
    if mode == CatalogPartitionWriteMode::OverwriteStatic {
        let cleared_prefix = partition_columns
            .iter()
            .zip(static_partition.iter())
            .take_while(|(_, value)| value.is_some())
            .fold(table_prefix.clone(), |acc, (col, value)| {
                let val = value.as_deref().unwrap_or_default();
                acc.join(format!("{col}={val}"))
            });
        for (values, existing_location) in &existing_by_values {
            if written.contains_key(values) {
                continue;
            }
            if let Some(existing_location) = existing_location {
                let (existing_store_url, existing_dir_path) =
                    parse_store_and_path(existing_location)?;
                if existing_store_url != table_store_url
                    || !is_under_prefix(&existing_dir_path, &cleared_prefix)
                {
                    let dest_store = context.runtime_env().object_store(&existing_store_url)?;
                    delete_directory_objects(dest_store.as_ref(), &existing_dir_path).await?;
                }
            }
            to_drop.push(values.clone());
        }
    }

    if !to_create.is_empty() {
        manager
            .create_file_partitions(catalog_table, to_create, true)
            .await
            .map_err(|e| exec_datafusion_err!("{e}"))?;
    }
    if !to_drop.is_empty() {
        manager
            .drop_file_partitions(catalog_table, to_drop, true)
            .await
            .map_err(|e| exec_datafusion_err!("{e}"))?;
    }
    Ok(())
}

fn parse_partition_values(partition_path: &str, expected_len: usize) -> Result<Vec<String>> {
    let segments: Vec<&str> = partition_path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != expected_len {
        return internal_err!(
            "written partition path '{partition_path}' has {} segments, expected {expected_len}",
            segments.len()
        );
    }
    segments
        .into_iter()
        .map(|segment| {
            let Some((_, raw_value)) = segment.split_once('=') else {
                return internal_err!(
                    "invalid Hive partition segment '{segment}' in '{partition_path}'"
                );
            };
            let decoded = percent_decode_str(raw_value).decode_utf8().map_err(|e| {
                exec_datafusion_err!("invalid UTF-8 in partition segment '{segment}': {e}")
            })?;
            Ok(decoded.into_owned())
        })
        .collect()
}

fn join_raw_path(prefix: &Path, relative: &str) -> Result<Path> {
    let relative = relative.trim_matches('/');
    let combined = if prefix.as_ref().is_empty() {
        relative.to_string()
    } else if relative.is_empty() {
        prefix.as_ref().to_string()
    } else {
        format!("{}/{}", prefix.as_ref(), relative)
    };
    Path::parse(&combined)
        .map_err(|e| exec_datafusion_err!("invalid object store path '{combined}': {e}"))
}

fn format_hadoop_location(origin: &str, dir_path: &Path) -> String {
    if dir_path.as_ref().is_empty() {
        format!("{origin}/")
    } else {
        format!("{origin}/{}", dir_path.as_ref())
    }
}

fn parse_store_and_path(location: &str) -> Result<(ObjectStoreUrl, Path)> {
    let url = Url::parse(location)
        .ok()
        .filter(|url| url.scheme().len() > 1)
        .or_else(|| Url::from_file_path(location).ok())
        .ok_or_else(|| exec_datafusion_err!("invalid partition location: {location}"))?;
    let store_url = ObjectStoreUrl::parse(&url[..Position::BeforePath])?;
    let path = Path::from_url_path(url.path())
        .map_err(|e| exec_datafusion_err!("invalid partition path in '{location}': {e}"))?;
    Ok((store_url, path))
}

fn is_under_prefix(path: &Path, prefix: &Path) -> bool {
    path == prefix || path.prefix_match(prefix).is_some()
}

async fn delete_directory_objects(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    let objects: Vec<_> = store.list(Some(prefix)).try_collect().await?;
    for object in objects {
        store.delete(&object.location).await?;
    }
    Ok(())
}

async fn move_written_files(
    source_store: &dyn ObjectStore,
    source_store_url: &ObjectStoreUrl,
    table_prefix: &Path,
    dest_store: &dyn ObjectStore,
    dest_store_url: &ObjectStoreUrl,
    dest_dir: &Path,
    rel_files: &[String],
) -> Result<()> {
    for rel_file in rel_files {
        let src = join_raw_path(table_prefix, rel_file)?;
        let Some(last_part) = src.parts().next_back() else {
            return internal_err!("written file path '{rel_file}' has no filename");
        };
        let dst = join_raw_path(dest_dir, last_part.as_ref())?;
        if source_store_url == dest_store_url {
            match source_store.rename(&src, &dst).await {
                Ok(()) => {}
                Err(object_store::Error::NotImplemented { .. }) => {
                    source_store.copy(&src, &dst).await?;
                    source_store.delete(&src).await?;
                }
                Err(e) => return Err(e.into()),
            }
        } else {
            let bytes = source_store.get(&src).await?.bytes().await?;
            dest_store.put(&dst, bytes.into()).await?;
            source_store.delete(&src).await?;
        }
    }
    Ok(())
}
