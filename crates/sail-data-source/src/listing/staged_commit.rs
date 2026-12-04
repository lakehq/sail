// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_common::cast::as_uint64_array;
use datafusion_common::{DataFusionError, Result, exec_err, internal_datafusion_err, internal_err};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use uuid::Uuid;

use crate::listing::commit::{
    FileWriteOverwriteMode, count_schema, written_files_batch, written_files_schema,
};
use crate::listing::staging::is_staged_name;

/// Returns the hidden staging directory path for a staged listing write.
pub(crate) fn staging_directory_path(table_path: &Path, write_id: &Uuid) -> Path {
    table_path
        .clone()
        .join(format!("._sail_staging_{write_id}"))
}

/// Commits files written by a non-Parquet listing sink into a hidden staging directory,
/// applying full, static-partition, or dynamic-partition overwrite semantics and optionally
/// emitting the published `(partition_path, file_path)` rows for catalog partition sync.
#[derive(Debug, Clone)]
pub struct StagedFileWriteCommitExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    table_path: Path,
    write_id: Uuid,
    overwrite: FileWriteOverwriteMode,
    emit_written_files: bool,
    properties: Arc<PlanProperties>,
}

impl StagedFileWriteCommitExec {
    fn build_properties(emit_written_files: bool) -> Arc<PlanProperties> {
        let schema = if emit_written_files {
            written_files_schema()
        } else {
            count_schema()
        };
        Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        )
    }

    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
        overwrite: FileWriteOverwriteMode,
        emit_written_files: bool,
    ) -> Self {
        let properties = Self::build_properties(emit_written_files);
        Self {
            input,
            object_store_url,
            table_path,
            write_id,
            overwrite,
            emit_written_files,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn table_path(&self) -> &Path {
        &self.table_path
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    pub fn overwrite_mode(&self) -> &FileWriteOverwriteMode {
        &self.overwrite
    }

    pub fn emit_written_files(&self) -> bool {
        self.emit_written_files
    }
}

impl DisplayAs for StagedFileWriteCommitExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.table_path)?;
        match &self.overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Full => write!(f, ", overwrite")?,
            FileWriteOverwriteMode::Static { prefix } => {
                write!(f, ", overwrite_static={prefix}")?;
            }
            FileWriteOverwriteMode::Dynamic => write!(f, ", overwrite_dynamic")?,
        }
        Ok(())
    }
}

impl ExecutionPlan for StagedFileWriteCommitExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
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
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.table_path.clone(),
            self.write_id,
            self.overwrite.clone(),
            self.emit_written_files,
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
        let store = context.runtime_env().object_store(&self.object_store_url)?;
        let local_fs_root = self.object_store_url.as_str() == "file:///";
        let table_path = self.table_path.clone();
        let write_id = self.write_id;
        let overwrite = self.overwrite.clone();
        let emit_written_files = self.emit_written_files;
        let input = self.input.execute(0, context)?;
        let schema = self.schema();

        let output = stream::once(async move {
            let staging_path = staging_directory_path(&table_path, &write_id);
            let mut input = input;
            let mut total_rows: u64 = 0;
            while let Some(item) = input.next().await {
                match item {
                    Ok(batch) => {
                        if let Some(col) = batch.columns().first()
                            && let Ok(counts) = as_uint64_array(col)
                        {
                            for i in 0..counts.len() {
                                if !counts.is_null(i) {
                                    total_rows = total_rows.saturating_add(counts.value(i));
                                }
                            }
                        }
                    }
                    Err(error) => {
                        cleanup_staging(&store, &staging_path, local_fs_root).await;
                        return Err(error);
                    }
                }
            }
            drop(input);

            let result =
                publish_staged_directory(&store, &table_path, &staging_path, &write_id, &overwrite)
                    .await;
            cleanup_staging(&store, &staging_path, local_fs_root).await;
            let published = result?;
            if emit_written_files {
                written_files_batch(&table_path, &published)
            } else {
                let count = Arc::new(datafusion::arrow::array::UInt64Array::from(vec![
                    total_rows,
                ]));
                Ok(RecordBatch::try_new(count_schema(), vec![count])?)
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

fn is_under_staging(staging_path: &Path, location: &Path) -> bool {
    let prefix = staging_path.as_ref();
    let loc = location.as_ref();
    loc == prefix
        || loc
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn strip_prefix_relative<'a>(prefix: &Path, location: &'a Path) -> Result<&'a str> {
    let raw = location.as_ref();
    let rel = if prefix.as_ref().is_empty() {
        Some(raw)
    } else {
        raw.strip_prefix(prefix.as_ref())
            .and_then(|s| s.strip_prefix('/'))
    };
    rel.filter(|s| !s.is_empty()).ok_or_else(|| {
        internal_datafusion_err!("staged file {location} is outside staging directory {prefix}")
    })
}

fn join_relative(base: &Path, relative: &str) -> Result<Path> {
    let full = if base.as_ref().is_empty() {
        relative.to_string()
    } else {
        format!("{}/{relative}", base.as_ref())
    };
    Path::parse(full).map_err(|e| internal_datafusion_err!("invalid destination path: {e}"))
}

async fn publish_staged_directory(
    store: &Arc<dyn ObjectStore>,
    table_path: &Path,
    staging_path: &Path,
    write_id: &Uuid,
    overwrite: &FileWriteOverwriteMode,
) -> Result<Vec<Path>> {
    let mut staged_moves: Vec<(Path, Path)> = Vec::new();
    let mut staged_stream = store.list(Some(staging_path));
    while let Some(meta) = staged_stream.try_next().await? {
        if &meta.location == staging_path {
            continue;
        }
        let rel = strip_prefix_relative(staging_path, &meta.location)?;
        // Prefix the leaf file name with `write_id` so concurrent or repeated appends
        // never overwrite existing files in the same partition directory.
        let unique_rel = match rel.rsplit_once('/') {
            Some((dir, file)) => format!("{dir}/part-{write_id}-{file}"),
            None => format!("part-{write_id}-{rel}"),
        };
        let dst = join_relative(table_path, &unique_rel)?;
        staged_moves.push((meta.location, dst));
    }

    let old_files =
        list_old_files(store, table_path, staging_path, overwrite, &staged_moves).await?;
    if !old_files.is_empty() {
        let stream = stream::iter(old_files.into_iter().map(Ok)).boxed();
        store
            .delete_stream(stream)
            .try_for_each(|_| futures::future::ready(Ok(())))
            .await?;
    }

    let mut published = Vec::with_capacity(staged_moves.len());
    for (src, dst) in staged_moves {
        match store.rename(&src, &dst).await {
            Ok(()) => {}
            Err(object_store::Error::NotSupported { .. }) => {
                store.copy(&src, &dst).await?;
                store.delete(&src).await?;
            }
            Err(err) => return Err(DataFusionError::from(err)),
        }
        published.push(dst);
    }

    Ok(published)
}

async fn list_old_files(
    store: &Arc<dyn ObjectStore>,
    table_path: &Path,
    staging_path: &Path,
    overwrite: &FileWriteOverwriteMode,
    staged_moves: &[(Path, Path)],
) -> Result<Vec<Path>> {
    let mut old_files = Vec::new();
    match overwrite {
        FileWriteOverwriteMode::None => {}
        FileWriteOverwriteMode::Full => {
            let mut objects = store.list(Some(table_path));
            while let Some(object) = objects.try_next().await? {
                if !is_under_staging(staging_path, &object.location)
                    && !object.location.filename().is_some_and(is_staged_name)
                    && !object
                        .location
                        .parts()
                        .any(|part| part.as_ref().starts_with("._sail_staging_"))
                {
                    old_files.push(object.location);
                }
            }
        }
        FileWriteOverwriteMode::Static { prefix } => {
            let target = if prefix.as_ref().is_empty() {
                table_path.clone()
            } else {
                join_relative(table_path, prefix.as_ref())?
            };
            let mut objects = store.list(Some(&target));
            while let Some(object) = objects.try_next().await? {
                if !is_under_staging(staging_path, &object.location)
                    && !object.location.filename().is_some_and(is_staged_name)
                {
                    old_files.push(object.location);
                }
            }
        }
        FileWriteOverwriteMode::Dynamic => {
            let mut partition_dirs: HashSet<Path> = HashSet::new();
            for (_, dst) in staged_moves {
                if let Some(parent) = dst.parent()
                    && parent != *table_path
                {
                    partition_dirs.insert(parent);
                }
            }
            for dir in partition_dirs {
                let listing = store.list_with_delimiter(Some(&dir)).await?;
                for object in listing.objects {
                    if object.location != dir
                        && !is_under_staging(staging_path, &object.location)
                        && !object.location.filename().is_some_and(is_staged_name)
                    {
                        old_files.push(object.location);
                    }
                }
            }
        }
    }
    Ok(old_files)
}

async fn cleanup_staging(store: &Arc<dyn ObjectStore>, staging_path: &Path, local_fs_root: bool) {
    let files = store
        .list(Some(staging_path))
        .map_ok(|meta| meta.location)
        .boxed();
    let _ = store
        .delete_stream(files)
        .try_for_each(|_| futures::future::ready(Ok(())))
        .await;
    if local_fs_root {
        let local = object_store::local::LocalFileSystem::new();
        if let Ok(fs_path) = local.path_to_filesystem(staging_path) {
            let _ = tokio::fs::remove_dir_all(fs_path).await;
        }
    }
}
