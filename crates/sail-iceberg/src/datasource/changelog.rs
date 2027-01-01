// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::scalar::ScalarValue;
use datafusion::common::{DataFusionError, Result, ToDFSchema, plan_err};
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use futures::{StreamExt, TryStreamExt, stream};
use sail_cache::scope::ScopedParquetFileReaderFactory;
use url::Url;

use crate::datasource::expressions::simplify_expr;
use crate::datasource::partition_defaults::create_data_scan;
use crate::datasource::scan::{IcebergScan, ManifestDataFile, iceberg_schema_evolution_adapter};
use crate::io::{StoreContext, load_manifest, load_snapshot_manifest_list};
use crate::physical_plan::delete_apply_exec::IcebergDeleteApplyExec;
use crate::spec::delete_index::{
    DeleteFileIndex, DeleteFileRef, EqualityDeleteFile, PositionDeleteFile,
};
use crate::spec::{
    DataFile, DataFileFormat, ManifestContentType, ManifestStatus, Operation, Snapshot,
    TableMetadata,
};
use crate::utils::get_object_store_from_session;

pub const CHANGE_TYPE_COLUMN: &str = "_change_type";
pub const CHANGE_ORDINAL_COLUMN: &str = "_change_ordinal";
pub const COMMIT_SNAPSHOT_ID_COLUMN: &str = "_commit_snapshot_id";

pub const CHANGE_TYPE_INSERT: &str = "INSERT";
pub const CHANGE_TYPE_DELETE: &str = "DELETE";
pub const CHANGE_TYPE_UPDATE_BEFORE: &str = "UPDATE_BEFORE";
pub const CHANGE_TYPE_UPDATE_AFTER: &str = "UPDATE_AFTER";

#[derive(Debug, Clone)]
pub struct ChangelogSnapshot {
    pub change_ordinal: i32,
    pub snapshot: Snapshot,
    pub parent_snapshot: Option<Snapshot>,
}

/// An Iceberg incremental changelog scan over an ordered range of snapshots.
#[derive(Debug, Clone)]
pub struct IcebergChangelogScan {
    base_scan: IcebergScan,
    snapshots: Vec<ChangelogSnapshot>,
    data_arrow_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl IcebergChangelogScan {
    pub fn try_new(
        table_uri: impl ToString,
        metadata: &TableMetadata,
        snapshots: Vec<ChangelogSnapshot>,
    ) -> Result<Self> {
        let current_schema = metadata
            .current_schema()
            .ok_or_else(|| {
                DataFusionError::Plan("Iceberg table has no current schema".to_string())
            })?
            .clone();
        let mut base_scan = IcebergScan::new_empty(
            table_uri,
            current_schema,
            metadata.partition_specs.clone(),
            metadata.default_spec_id,
        )?;
        base_scan.set_table_metadata(metadata)?;
        let data_arrow_schema = base_scan.schema();
        let mut fields = data_arrow_schema
            .fields()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(
            CHANGE_TYPE_COLUMN,
            DataType::Utf8,
            false,
        )));
        fields.push(Arc::new(Field::new(
            CHANGE_ORDINAL_COLUMN,
            DataType::Int32,
            false,
        )));
        fields.push(Arc::new(Field::new(
            COMMIT_SNAPSHOT_ID_COLUMN,
            DataType::Int64,
            false,
        )));
        let output_schema = Arc::new(ArrowSchema::new(fields));
        Ok(Self {
            base_scan,
            snapshots,
            data_arrow_schema,
            output_schema,
        })
    }

    pub fn table_uri(&self) -> &str {
        self.base_scan.table_uri()
    }

    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn projected_schema(&self, projection: Option<&Vec<usize>>) -> Result<SchemaRef> {
        match projection {
            Some(indices) => Ok(Arc::new(self.output_schema.project(indices)?)),
            None => Ok(Arc::clone(&self.output_schema)),
        }
    }

    pub(crate) async fn create_physical_plan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.snapshots.is_empty() {
            return Ok(Arc::new(EmptyExec::new(self.projected_schema(projection)?)));
        }

        let table_url = Url::parse(self.base_scan.table_uri())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let base_store = get_object_store_from_session(session, &table_url)?;
        let store_ctx =
            StoreContext::new(base_store, &table_url)?.with_session_cache(session, &table_url);
        let concurrency = usize::from(session.config().options().execution.meta_fetch_concurrency);
        let object_store_url = self.base_scan.object_store_url()?;
        let reader_factory: Arc<dyn ParquetFileReaderFactory> = Arc::new(
            ScopedParquetFileReaderFactory::new(
                session.runtime_env().object_store(&object_store_url)?,
                &object_store_url,
                session,
                session
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            )
            .with_immutable_files(true),
        );
        let unpartitioned_specs: HashMap<i32, bool> = self
            .base_scan
            .partition_specs()
            .iter()
            .map(|spec| (spec.spec_id(), spec.is_unpartitioned()))
            .collect();

        let list_futures: Vec<_> = self
            .snapshots
            .iter()
            .map(|entry| {
                let store_ctx = &store_ctx;
                async move {
                    let list = load_snapshot_manifest_list(store_ctx, &entry.snapshot).await?;
                    Ok::<_, DataFusionError>((entry, list))
                }
            })
            .collect();
        let mut manifest_lists = stream::iter(list_futures).buffered(concurrency.max(1));
        // Only adjacent snapshots need to share a decoded parent list.
        let mut previous = None;
        let mut branches: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        while let Some((entry, manifest_list)) = manifest_lists.try_next().await? {
            let snapshot_id = entry.snapshot.snapshot_id();
            let mut added_data_files: Vec<ManifestDataFile> = Vec::new();
            let mut deleted_data_files: Vec<ManifestDataFile> = Vec::new();
            let mut added_delete_files: Vec<DeleteFileRef> = Vec::new();

            let added_manifests: Vec<_> = manifest_list
                .entries()
                .iter()
                .filter(|m| m.added_snapshot_id == snapshot_id)
                .collect();
            let manifest_futures: Vec<_> = added_manifests
                .into_iter()
                .map(|manifest_file| {
                    let store_ctx = &store_ctx;
                    async move {
                        let manifest =
                            load_manifest(store_ctx, &manifest_file.manifest_path).await?;
                        Ok::<_, DataFusionError>((manifest_file, manifest))
                    }
                })
                .collect();
            let mut loaded_manifests = stream::iter(manifest_futures).buffered(concurrency.max(1));
            while let Some((manifest_file, manifest)) = loaded_manifests.try_next().await? {
                let partition_spec_id = manifest_file.partition_spec_id;
                let parent_seq = manifest_file.sequence_number;
                let is_unpartitioned_spec = unpartitioned_specs
                    .get(&partition_spec_id)
                    .copied()
                    .unwrap_or(false);

                match manifest_file.content {
                    ManifestContentType::Data => {
                        let mut inherited_next_row_id = manifest_file.first_row_id;
                        for manifest_entry in manifest.entries() {
                            let manifest_entry = manifest_entry.as_ref();
                            let entry_snapshot_id = manifest_entry
                                .snapshot_id
                                .unwrap_or(manifest_file.added_snapshot_id);
                            let mut df = manifest_entry.data_file.clone();
                            df.partition_spec_id = partition_spec_id;
                            if df.first_row_id.is_none()
                                && matches!(
                                    manifest_entry.status,
                                    ManifestStatus::Added | ManifestStatus::Existing
                                )
                            {
                                df.first_row_id = inherited_next_row_id;
                                if let Some(next_row_id) = &mut inherited_next_row_id {
                                    let count =
                                        i64::try_from(df.record_count).map_err(|error| {
                                            datafusion_common::plan_datafusion_err!(
                                                "Iceberg row count overflow: {error}"
                                            )
                                        })?;
                                    *next_row_id =
                                        next_row_id.checked_add(count).ok_or_else(|| {
                                            datafusion_common::plan_datafusion_err!(
                                                "Iceberg row ID overflow"
                                            )
                                        })?;
                                }
                            }
                            if entry_snapshot_id != snapshot_id {
                                continue;
                            }
                            // Deleted entries identify the deleting snapshot, not the import.
                            let added = (manifest_entry.status == ManifestStatus::Added)
                                .then_some(entry_snapshot_id);
                            self.base_scan.trusted_imports.discard_unverified_metrics(
                                &mut df,
                                added,
                                Some(&manifest.metadata().schema),
                            );
                            match manifest_entry.status {
                                ManifestStatus::Added => {
                                    added_data_files.push(ManifestDataFile {
                                        data_file: df,
                                        data_sequence_number: manifest_entry
                                            .sequence_number
                                            .unwrap_or(parent_seq),
                                        added_snapshot_id: entry_snapshot_id,
                                    });
                                }
                                ManifestStatus::Deleted => {
                                    deleted_data_files.push(ManifestDataFile {
                                        data_file: df,
                                        data_sequence_number: manifest_entry
                                            .sequence_number
                                            .unwrap_or(parent_seq),
                                        added_snapshot_id: entry_snapshot_id,
                                    });
                                }
                                ManifestStatus::Existing => {}
                            }
                        }
                    }
                    ManifestContentType::Deletes => {
                        for manifest_entry in manifest.entries() {
                            let manifest_entry = manifest_entry.as_ref();
                            let entry_snapshot_id = manifest_entry
                                .snapshot_id
                                .unwrap_or(manifest_file.added_snapshot_id);
                            if manifest_entry.status != ManifestStatus::Added
                                || entry_snapshot_id != snapshot_id
                            {
                                continue;
                            }
                            let mut df = manifest_entry.data_file.clone();
                            df.partition_spec_id = partition_spec_id;
                            added_delete_files.push(DeleteFileRef {
                                data_file: df,
                                data_sequence_number: manifest_entry
                                    .sequence_number
                                    .unwrap_or(parent_seq),
                                partition_spec_id,
                                is_unpartitioned_spec,
                            });
                        }
                    }
                }
            }

            drop(loaded_manifests);
            let mut new_delete_index = DeleteFileIndex::new();
            for delete_ref in added_delete_files {
                new_delete_index
                    .insert(delete_ref)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
            }

            // 1. Added data files -> INSERT (applying any deletes written in the same snapshot)
            if !added_data_files.is_empty() {
                let mut clean_added = Vec::new();
                for file in added_data_files {
                    let same_snapshot_deletes = if new_delete_index.is_empty() {
                        Default::default()
                    } else {
                        new_delete_index.for_data_file(&file.data_file, file.data_sequence_number)
                    };
                    if same_snapshot_deletes.is_empty() {
                        clean_added.push((file.data_file, file.added_snapshot_id));
                    } else {
                        let plan = self
                            .scan_file_with_deletes(
                                session,
                                &store_ctx,
                                &object_store_url,
                                &reader_factory,
                                &file.data_file,
                                file.added_snapshot_id,
                                &same_snapshot_deletes.positional,
                                &same_snapshot_deletes.equality,
                                &[],
                                &[],
                            )
                            .await?;
                        branches.push(self.with_changelog_columns(
                            plan,
                            CHANGE_TYPE_INSERT,
                            entry.change_ordinal,
                            snapshot_id,
                        )?);
                    }
                }
                if !clean_added.is_empty() {
                    for plan in self
                        .scan_clean_files(
                            session,
                            &store_ctx,
                            &object_store_url,
                            &reader_factory,
                            clean_added,
                        )
                        .await?
                    {
                        branches.push(self.with_changelog_columns(
                            plan,
                            CHANGE_TYPE_INSERT,
                            entry.change_ordinal,
                            snapshot_id,
                        )?);
                    }
                }
            }

            let operation = &entry.snapshot.summary().operation;
            let may_drop_parent_manifests =
                matches!(operation, Operation::Overwrite | Operation::Delete)
                    && entry.snapshot.parent_snapshot_id().is_some();
            let needs_parent_index = !deleted_data_files.is_empty()
                || !new_delete_index.is_empty()
                || may_drop_parent_manifests;
            let parent_manifest_list = if needs_parent_index {
                match (&entry.parent_snapshot, entry.snapshot.parent_snapshot_id()) {
                    (Some(parent), _) => {
                        if let Some((id, cached)) = previous.take()
                            && id == parent.snapshot_id()
                        {
                            Some(cached)
                        } else {
                            Some(load_snapshot_manifest_list(&store_ctx, parent).await?)
                        }
                    }
                    (None, Some(parent_id)) => {
                        return plan_err!(
                            "Cannot compute changelog for snapshot {snapshot_id} because its parent snapshot {parent_id} is unavailable or expired"
                        );
                    }
                    (None, None) => None,
                }
            } else {
                None
            };
            let parent_delete_index = match &parent_manifest_list {
                Some(parent_manifests) => {
                    self.base_scan
                        .build_delete_file_index(&store_ctx, parent_manifests, concurrency)
                        .await?
                }
                None => DeleteFileIndex::new(),
            };

            let mut deleted_paths: HashSet<String> = deleted_data_files
                .iter()
                .map(|file| file.data_file.file_path.clone())
                .collect();

            // Full overwrites (e.g. INSERT OVERWRITE) can drop parent data manifests without
            // emitting ManifestStatus::Deleted entries. Compare parent live files against
            // current live files whenever a parent data manifest was not carried over verbatim.
            let mut cached_parent_live_files: Option<Vec<ManifestDataFile>> = None;
            if may_drop_parent_manifests && let Some(parent_manifests) = &parent_manifest_list {
                let current_manifest_paths: HashSet<&str> = manifest_list
                    .entries()
                    .iter()
                    .filter(|m| m.content == ManifestContentType::Data)
                    .map(|m| m.manifest_path.as_str())
                    .collect();
                let parent_dropped_manifest = parent_manifests.entries().iter().any(|m| {
                    m.content == ManifestContentType::Data
                        && !current_manifest_paths.contains(m.manifest_path.as_str())
                });
                if parent_dropped_manifest {
                    let current_live_files = self
                        .base_scan
                        .load_data_files_with_seq(&[], &store_ctx, &manifest_list, concurrency)
                        .await?;
                    let current_live_paths: HashSet<String> = current_live_files
                        .into_iter()
                        .map(|file| file.data_file.file_path)
                        .collect();
                    let parent_live_files = self
                        .base_scan
                        .load_data_files_with_seq(&[], &store_ctx, parent_manifests, concurrency)
                        .await?;
                    for file in &parent_live_files {
                        if !current_live_paths.contains(&file.data_file.file_path)
                            && deleted_paths.insert(file.data_file.file_path.clone())
                        {
                            deleted_data_files.push(ManifestDataFile {
                                data_file: file.data_file.clone(),
                                data_sequence_number: file.data_sequence_number,
                                added_snapshot_id: file.added_snapshot_id,
                            });
                        }
                    }
                    cached_parent_live_files = Some(parent_live_files);
                }
            }

            // 2. Deleted data files -> DELETE (with parent snapshot's prior deletes applied)
            if !deleted_data_files.is_empty() {
                let mut clean_deleted = Vec::new();
                for file in deleted_data_files {
                    let prior = parent_delete_index
                        .for_data_file(&file.data_file, file.data_sequence_number);
                    if prior.is_empty() {
                        clean_deleted.push((file.data_file, file.added_snapshot_id));
                    } else {
                        let plan = self
                            .scan_file_with_deletes(
                                session,
                                &store_ctx,
                                &object_store_url,
                                &reader_factory,
                                &file.data_file,
                                file.added_snapshot_id,
                                &prior.positional,
                                &prior.equality,
                                &[],
                                &[],
                            )
                            .await?;
                        branches.push(self.with_changelog_columns(
                            plan,
                            CHANGE_TYPE_DELETE,
                            entry.change_ordinal,
                            snapshot_id,
                        )?);
                    }
                }
                if !clean_deleted.is_empty() {
                    for plan in self
                        .scan_clean_files(
                            session,
                            &store_ctx,
                            &object_store_url,
                            &reader_factory,
                            clean_deleted,
                        )
                        .await?
                    {
                        branches.push(self.with_changelog_columns(
                            plan,
                            CHANGE_TYPE_DELETE,
                            entry.change_ordinal,
                            snapshot_id,
                        )?);
                    }
                }
            }

            // 3. Added delete files (MOR deletes) -> DELETE rows matched by new deletes and not
            //    already deleted by parent snapshot's prior deletes.
            if !new_delete_index.is_empty()
                && let Some(parent_manifests) = &parent_manifest_list
            {
                let parent_live_files = match cached_parent_live_files {
                    Some(files) => files,
                    None => {
                        self.base_scan
                            .load_data_files_with_seq(
                                &[],
                                &store_ctx,
                                parent_manifests,
                                concurrency,
                            )
                            .await?
                    }
                };
                for file in parent_live_files {
                    if deleted_paths.contains(&file.data_file.file_path) {
                        continue;
                    }
                    let new_deletes =
                        new_delete_index.for_data_file(&file.data_file, file.data_sequence_number);
                    if new_deletes.is_empty() {
                        continue;
                    }
                    let prior = parent_delete_index
                        .for_data_file(&file.data_file, file.data_sequence_number);
                    let plan = self
                        .scan_file_with_deletes(
                            session,
                            &store_ctx,
                            &object_store_url,
                            &reader_factory,
                            &file.data_file,
                            file.added_snapshot_id,
                            &prior.positional,
                            &prior.equality,
                            &new_deletes.positional,
                            &new_deletes.equality,
                        )
                        .await?;
                    branches.push(self.with_changelog_columns(
                        plan,
                        CHANGE_TYPE_DELETE,
                        entry.change_ordinal,
                        snapshot_id,
                    )?);
                }
            }
            previous = Some((snapshot_id, manifest_list));
        }

        if branches.is_empty() {
            return Ok(Arc::new(EmptyExec::new(self.projected_schema(projection)?)));
        }

        let mut plan: Arc<dyn ExecutionPlan> = if branches.len() == 1 {
            branches.pop().ok_or_else(|| {
                DataFusionError::Internal("expected single changelog branch".to_string())
            })?
        } else {
            UnionExec::try_new(branches)?
        };

        if let Some(predicate) = conjunction(filters.iter().cloned()) {
            let df_schema = self.output_schema.clone().to_dfschema()?;
            let simplified = simplify_expr(session, &df_schema, predicate)?;
            plan = Arc::new(FilterExec::try_new(simplified, plan)?);
        }

        if let Some(proj) = projection {
            let proj_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = proj
                .iter()
                .map(|&idx| {
                    let field = self.output_schema.field(idx);
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
                    (col, field.name().to_string())
                })
                .collect();
            plan = Arc::new(ProjectionExec::try_new(proj_exprs, plan)?);
        }

        if let Some(lim) = limit {
            plan = Arc::new(GlobalLimitExec::new(plan, 0, Some(lim)));
        }

        Ok(plan)
    }

    async fn scan_clean_files(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        object_store_url: &datafusion::execution::object_store::ObjectStoreUrl,
        reader_factory: &Arc<dyn ParquetFileReaderFactory>,
        files: Vec<(DataFile, i64)>,
    ) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
        let mut parquet_files = Vec::new();
        let mut avro_files = Vec::new();
        for (file, added_snapshot_id) in files {
            match file.file_format {
                DataFileFormat::Parquet => parquet_files.push((file, added_snapshot_id)),
                DataFileFormat::Avro => avro_files.push((file, added_snapshot_id)),
                format => {
                    return plan_err!("Unsupported Iceberg data file format: {format:?}");
                }
            }
        }
        let mut plans = Vec::new();
        for (format, group) in [
            (DataFileFormat::Parquet, parquet_files),
            (DataFileFormat::Avro, avro_files),
        ] {
            if group.is_empty() {
                continue;
            }
            let source = if format == DataFileFormat::Parquet {
                self.base_scan
                    .build_parquet_source(session, false, Arc::clone(reader_factory))
            } else {
                Arc::new(super::imported_source::IcebergImportedFileSource::new(
                    TableSchema::from(Arc::clone(&self.data_arrow_schema)),
                ))
            };
            let partitioned = self.base_scan.create_partitioned_files(store_ctx, group)?;
            let config = FileScanConfigBuilder::new(object_store_url.clone(), source)
                .with_file_groups(self.base_scan.create_file_groups(partitioned))
                .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
                .build();
            plans.push(create_data_scan(session, config).await?);
        }
        Ok(plans)
    }

    #[expect(clippy::too_many_arguments)]
    async fn scan_file_with_deletes(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        object_store_url: &datafusion::execution::object_store::ObjectStoreUrl,
        reader_factory: &Arc<dyn ParquetFileReaderFactory>,
        data_file: &DataFile,
        added_snapshot_id: i64,
        prior_pos_deletes: &[DeleteFileRef],
        prior_eq_deletes: &[DeleteFileRef],
        include_pos_deletes: &[DeleteFileRef],
        include_eq_deletes: &[DeleteFileRef],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if data_file.file_format != DataFileFormat::Parquet {
            return plan_err!("Row-level deletes on imported Avro/ORC files are not supported");
        }
        let mut all_eq_deletes =
            Vec::with_capacity(prior_eq_deletes.len() + include_eq_deletes.len());
        all_eq_deletes.extend_from_slice(prior_eq_deletes);
        all_eq_deletes.extend_from_slice(include_eq_deletes);

        let delete_scan = self.base_scan.equality_scan(&all_eq_deletes)?;
        let partitioned = delete_scan
            .create_partitioned_files(store_ctx, vec![(data_file.clone(), added_snapshot_id)])?;
        let parquet_source =
            delete_scan.build_parquet_source(session, false, Arc::clone(reader_factory));
        let file_scan_config = FileScanConfigBuilder::new(object_store_url.clone(), parquet_source)
            .with_file_groups(vec![FileGroup::from(partitioned)])
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
            .with_preserve_order(true)
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let data_scan = create_data_scan(session, file_scan_config).await?;
        let apply = IcebergDeleteApplyExec::new(
            data_scan,
            data_file.file_path().to_string(),
            prior_pos_deletes
                .iter()
                .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?,
            prior_eq_deletes
                .iter()
                .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?,
            self.base_scan.table_uri().to_string(),
            delete_scan.iceberg_schema().clone(),
        )
        .with_include_deletes(
            include_pos_deletes
                .iter()
                .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?,
            include_eq_deletes
                .iter()
                .map(|delete| EqualityDeleteFile::try_from(&delete.data_file))
                .collect::<Result<_>>()?,
        );
        self.base_scan
            .project_scan_schema(Arc::new(apply), &self.data_arrow_schema)
    }

    fn with_changelog_columns(
        &self,
        input: Arc<dyn ExecutionPlan>,
        change_type: &str,
        change_ordinal: i32,
        commit_snapshot_id: i64,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
            Vec::with_capacity(self.output_schema.fields().len());
        for (idx, field) in self.data_arrow_schema.fields().iter().enumerate() {
            exprs.push((
                Arc::new(Column::new(field.name(), idx)),
                field.name().to_string(),
            ));
        }
        exprs.push((
            Arc::new(Literal::new(ScalarValue::Utf8(Some(
                change_type.to_string(),
            )))),
            CHANGE_TYPE_COLUMN.to_string(),
        ));
        exprs.push((
            Arc::new(Literal::new(ScalarValue::Int32(Some(change_ordinal)))),
            CHANGE_ORDINAL_COLUMN.to_string(),
        ));
        exprs.push((
            Arc::new(Literal::new(ScalarValue::Int64(Some(commit_snapshot_id)))),
            COMMIT_SNAPSHOT_ID_COLUMN.to_string(),
        ));
        Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
    }
}
