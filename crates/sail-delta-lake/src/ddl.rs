// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use chrono::Utc;
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogMetadataSync, DeltaCommitActions, DeltaDomainMetadataInfo, DeltaMetadataHistory,
};
use sail_common_datafusion::catalog::{
    LakehouseAuthority, LakehouseExecutionContext, TableLifecycle,
};
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::{CommitAction, DeltaOperation};
use crate::table::{
    DeltaTable, create_logstore_with_object_store, is_catalog_managed_commit, open_catalog_table,
    open_table_error, resolved_delta_catalog_context,
};
use crate::transaction::{CommitBuilder, CommitProperties};

pub(crate) async fn sync_identity(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    column_path: &[String],
    case_sensitive: bool,
) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
    use datafusion::arrow::datatypes::Schema as ArrowSchema;

    use crate::spec::{ColumnMetadataKey, DataType, MetadataValue, PrimitiveType};

    if column_path.is_empty() {
        return plan_err!("ALTER COLUMN SYNC IDENTITY requires a column name");
    }
    if column_path.len() > 1 {
        return plan_err!(
            "IDENTITY column cannot be a nested column: '{}'",
            column_path.join(".")
        );
    }

    let table = open_table_with_files(ctx, path, lakehouse, true).await?;
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    if resolved_delta_catalog_context(lakehouse).is_none() {
        crate::lake_source::ensure_not_catalog_managed_delta(
            &snapshot,
            "ALTER TABLE ALTER COLUMN SYNC IDENTITY",
        )?;
    }
    snapshot
        .ensure_data_read_supported()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    crate::transaction::PROTOCOL
        .can_write_to_protocol(snapshot.protocol())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    // Preserve typed user metadata that can be lost in an Arrow round trip.
    let current_kernel = snapshot
        .metadata()
        .parse_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let target_name = &column_path[0];
    let matches: Vec<_> = current_kernel
        .fields()
        .filter(|field| {
            if case_sensitive {
                field.name() == target_name
            } else {
                spark_case_insensitive_name_eq(field.name(), target_name)
            }
        })
        .collect();
    let field = match matches.as_slice() {
        [field] => *field,
        [] => {
            return plan_err!(
                "[UNRESOLVED_COLUMN] Column '{}' not found in table schema",
                target_name
            );
        }
        _ => {
            return plan_err!("Ambiguous column name '{}' in table schema", target_name);
        }
    };

    let parse_i64 = |key: &ColumnMetadataKey| match field.metadata.get(key.as_ref())? {
        MetadataValue::Number(v) => Some(*v),
        MetadataValue::String(v) => v.parse().ok(),
        _ => None,
    };
    let parse_bool = |key: &ColumnMetadataKey| match field.metadata.get(key.as_ref())? {
        MetadataValue::Boolean(v) => Some(*v),
        MetadataValue::String(v) => v.parse().ok(),
        _ => None,
    };
    let (Some(_start), Some(step), Some(_allow_explicit)) = (
        parse_i64(&ColumnMetadataKey::IdentityStart),
        parse_i64(&ColumnMetadataKey::IdentityStep),
        parse_bool(&ColumnMetadataKey::IdentityAllowExplicitInsert),
    ) else {
        return plan_err!(
            "[DELTA_IDENTITY_COLUMNS_ALTER_NON_IDENTITY_COLUMN] ALTER TABLE ALTER COLUMN SYNC IDENTITY cannot be called on non IDENTITY columns."
        );
    };
    if step == 0 {
        return plan_err!("identity column `{}` has invalid step 0", field.name());
    }
    if field.data_type() != &DataType::Primitive(PrimitiveType::Long) {
        return plan_err!("identity column `{}` must be BIGINT", field.name());
    }

    let canonical_name = field.name().clone();
    let operation_column = crate::lake_source::operation_column_json_for_field(
        field,
        std::slice::from_ref(&canonical_name),
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let candidate = scan_identity_column_extremum(
        ctx,
        &snapshot,
        &table.log_store(),
        &current_kernel,
        &canonical_name,
        step > 0,
    )
    .await?;

    let allow_lowering =
        crate::options::session_allow_sync_identity_to_lower_high_water_mark(ctx.session_config())?;
    let (updated_kernel, _changed) = crate::physical_plan::sync_identity_high_water_mark_in_schema(
        current_kernel,
        &canonical_name,
        candidate,
        allow_lowering,
    )?;

    let updated_metadata = snapshot
        .metadata()
        .clone()
        .with_schema(&updated_kernel)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let (protocol, protocol_upgraded) =
        crate::schema::manager::protocol_for_existing_table(snapshot.protocol(), &updated_metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut actions = Vec::new();
    if protocol_upgraded {
        actions.push(CommitAction::Protocol(protocol));
    }
    actions.push(CommitAction::Metadata(updated_metadata));

    let operation = DeltaOperation::AlterColumn {
        column: operation_column,
        position: None,
    };
    let commit_properties = CommitProperties::from_session_config(ctx.session_config())?
        .with_reads_target_table(true)
        .with_read_scope(Some(crate::transaction::CommitReadScope::WholeTable))
        .with_tag(crate::transaction::IDENTITY_COMMITINFO_TAG, "true");

    let catalog_updated = commit_with_properties(
        ctx,
        lakehouse,
        snapshot,
        table.log_store(),
        actions,
        operation,
        commit_properties,
    )
    .await?;
    let schema = Arc::new(ArrowSchema::try_from(&updated_kernel)?);
    Ok(
        sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
            catalog_updated,
            schema: Some(schema),
            ..Default::default()
        },
    )
}

async fn scan_identity_column_extremum(
    ctx: &TaskContext,
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    logical_kernel: &crate::spec::StructType,
    column_name: &str,
    positive_step: bool,
) -> Result<Option<i64>> {
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::physical_plan::ExecutionPlan;

    if snapshot.adds().is_empty() {
        return Ok(None);
    }

    let session_state = SessionStateBuilder::new()
        .with_session_id(ctx.session_id())
        .with_config(ctx.session_config().clone())
        .with_runtime_env(ctx.runtime_env())
        .build();

    let file_scan_config = build_identity_scan_config(
        &session_state,
        snapshot,
        log_store,
        logical_kernel,
        column_name,
    )
    .await?;

    let target_partitions = session_state.config().target_partitions().max(1);
    let repartition_file_min_size = session_state
        .config()
        .options()
        .optimizer
        .repartition_file_min_size;
    let file_scan_config = repartition_scan_config(
        file_scan_config,
        target_partitions,
        repartition_file_min_size,
    )?;

    let scan_exec: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(file_scan_config);
    let task_ctx = session_state.task_ctx();
    collect_scan_extremum(
        scan_exec,
        task_ctx,
        column_name,
        positive_step,
        target_partitions,
    )
    .await
}

async fn build_identity_scan_config(
    session_state: &dyn datafusion::catalog::Session,
    snapshot: &DeltaSnapshot,
    log_store: &LogStoreRef,
    logical_kernel: &crate::spec::StructType,
    column_name: &str,
) -> Result<datafusion::datasource::physical_plan::FileScanConfig> {
    use std::collections::HashSet;

    use datafusion::arrow::datatypes::Schema as ArrowSchema;

    use crate::datasource::scan::{
        FileScanParams, TableStatsMode, file_scan_projection_for_schema,
    };
    use crate::datasource::{DeltaScanConfig, build_file_scan_config};
    use crate::schema::{arrow_field_physical_name, get_physical_schema};

    let logical_arrow = snapshot.schema();
    let kmode = snapshot.effective_column_mapping_mode();
    let physical_arrow = get_physical_schema(logical_kernel, kmode)?;
    let physical_partition_cols: HashSet<String> = snapshot
        .metadata()
        .partition_columns()
        .iter()
        .map(|col| {
            logical_arrow
                .field_with_name(col)
                .map(|f| arrow_field_physical_name(f, kmode).to_string())
                .unwrap_or_else(|_| col.clone())
        })
        .collect();
    let file_fields = physical_arrow
        .fields()
        .iter()
        .filter(|f| !physical_partition_cols.contains(f.name()))
        .cloned()
        .collect::<Vec<_>>();
    let file_schema = Arc::new(ArrowSchema::new(file_fields));

    let scan_config = DeltaScanConfig {
        schema: Some(Arc::new(logical_arrow.clone())),
        ..Default::default()
    };
    let logical_field = logical_arrow.field_with_name(column_name)?;
    let output_schema = Arc::new(ArrowSchema::new(vec![Arc::new(logical_field.clone())]));
    let file_projection =
        file_scan_projection_for_schema(snapshot, &scan_config, &file_schema, &output_schema)?;

    build_file_scan_config(
        snapshot,
        log_store,
        snapshot.adds(),
        &scan_config,
        FileScanParams {
            projection: Some(&file_projection),
            limit: None,
            pushdown_filter: None,
            sort_order: None,
            table_stats_mode: TableStatsMode::AddsOnly,
        },
        session_state,
        file_schema,
    )
    .await
}

fn repartition_scan_config(
    mut file_scan_config: datafusion::datasource::physical_plan::FileScanConfig,
    target_partitions: usize,
    repartition_file_min_size: usize,
) -> Result<datafusion::datasource::physical_plan::FileScanConfig> {
    use datafusion::datasource::physical_plan::FileGroup;

    let target_partitions = target_partitions.max(1);
    if let Some(config) = file_scan_config.file_source.repartitioned(
        target_partitions,
        repartition_file_min_size,
        None,
        &file_scan_config,
    )? {
        file_scan_config = config;
    } else {
        // Small files are not byte-split. Partition values remain attached to each file,
        // so files can be distributed across a bounded number of scan partitions.
        let files = std::mem::take(&mut file_scan_config.file_groups)
            .into_iter()
            .flat_map(|group| group.into_inner())
            .collect();
        file_scan_config.file_groups = FileGroup::new(files).split_files(target_partitions);
    }
    if file_scan_config.file_groups.is_empty() {
        file_scan_config.file_groups.push(FileGroup::new(vec![]));
    }
    Ok(file_scan_config)
}

fn merge_extremum(
    current: Option<i64>,
    candidate: Option<i64>,
    positive_step: bool,
) -> Option<i64> {
    match (current, candidate) {
        (Some(curr), Some(val)) if positive_step => Some(curr.max(val)),
        (Some(curr), Some(val)) => Some(curr.min(val)),
        (None, val) => val,
        (curr, None) => curr,
    }
}

async fn scan_partition_extremum(
    scan_exec: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    partition: usize,
    task_ctx: Arc<TaskContext>,
    column_name: String,
    positive_step: bool,
) -> Result<Option<i64>> {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::compute;
    use datafusion::arrow::datatypes::DataType as ArrowDataType;
    use futures::TryStreamExt;

    let mut stream = scan_exec.execute(partition, task_ctx)?;
    let mut extremum: Option<i64> = None;
    while let Some(batch) = stream.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let array = batch.column(0);
        let casted;
        let int_array = if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
            arr
        } else {
            casted = compute::cast(array, &ArrowDataType::Int64)?;
            casted
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "expected Int64 array when scanning identity column '{column_name}'"
                    ))
                })?
        };
        let batch_val = if positive_step {
            compute::max(int_array)
        } else {
            compute::min(int_array)
        };
        extremum = merge_extremum(extremum, batch_val, positive_step);
    }
    Ok(extremum)
}

async fn collect_scan_extremum(
    scan_exec: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    task_ctx: Arc<TaskContext>,
    column_name: &str,
    positive_step: bool,
    max_concurrency: usize,
) -> Result<Option<i64>> {
    use datafusion::common::runtime::SpawnedTask;
    use futures::{StreamExt, TryStreamExt, stream};

    let partition_count = scan_exec
        .properties()
        .output_partitioning()
        .partition_count();
    match partition_count {
        0 => Ok(None),
        1 => {
            scan_partition_extremum(
                scan_exec,
                0,
                task_ctx,
                column_name.to_string(),
                positive_step,
            )
            .await
        }
        _ => {
            let concurrency = max_concurrency.max(1);
            stream::iter(0..partition_count)
                .map(|partition| {
                    let scan_exec = Arc::clone(&scan_exec);
                    let task_ctx = Arc::clone(&task_ctx);
                    let column_name = column_name.to_string();
                    async move {
                        let task = SpawnedTask::spawn(scan_partition_extremum(
                            scan_exec,
                            partition,
                            task_ctx,
                            column_name,
                            positive_step,
                        ));
                        task.await.map_err(|e| {
                            DataFusionError::Execution(format!(
                                "identity scan partition {partition} task failed: {e}"
                            ))
                        })?
                    }
                })
                .buffer_unordered(concurrency)
                .try_fold(None, |acc, part_extremum| async move {
                    Ok(merge_extremum(acc, part_extremum, positive_step))
                })
                .await
        }
    }
}

pub(crate) async fn alter_clustering(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    columns: Vec<Vec<String>>,
    case_sensitive: bool,
) -> Result<bool> {
    use crate::clustering::{
        ClusteringMetadata, extract_logical_clustering_columns, format_logical_column_path,
        protocol_with_clustering, resolve_and_validate_clustering_columns,
    };
    use crate::lake_source::merge_protocol_for_upgrade;
    use crate::spec::StructType;

    let table = open_table_with_files(ctx, path, lakehouse, !columns.is_empty()).await?;
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    if resolved_delta_catalog_context(lakehouse).is_none() {
        crate::lake_source::ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE CLUSTER BY")?;
    }

    let current_schema = StructType::try_from(snapshot.schema())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let effective_mode = snapshot.effective_column_mapping_mode();
    let physical_cols = resolve_and_validate_clustering_columns(
        &current_schema,
        effective_mode,
        snapshot.metadata().partition_columns(),
        &columns,
        case_sensitive,
    )
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;

    if columns.is_empty() && !crate::clustering::is_liquid_clustered(&snapshot) {
        return sync_unchanged_table(ctx, lakehouse, &table).await;
    }

    if !physical_cols.is_empty() {
        validate_existing_file_stats_for_clustering(&snapshot, &columns, &physical_cols)?;
    }

    let old_clustering_columns = extract_logical_clustering_columns(&snapshot)
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .iter()
        .map(|p| format_logical_column_path(p))
        .collect::<Vec<_>>();
    let new_clustering_columns = columns
        .iter()
        .map(|p| format_logical_column_path(p))
        .collect::<Vec<_>>();

    let mut actions = Vec::new();
    let desired_protocol = protocol_with_clustering(snapshot.protocol());
    let (merged_protocol, protocol_upgraded) =
        merge_protocol_for_upgrade(snapshot.protocol(), &desired_protocol);
    if protocol_upgraded {
        actions.push(CommitAction::Protocol(merged_protocol));
    }
    let domain_metadata = ClusteringMetadata::new(physical_cols)
        .to_domain_metadata()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    actions.push(CommitAction::DomainMetadata(domain_metadata));

    commit(
        ctx,
        lakehouse,
        snapshot,
        table.log_store(),
        actions,
        DeltaOperation::ClusterBy {
            old_clustering_columns,
            new_clustering_columns,
        },
    )
    .await
}

fn validate_existing_file_stats_for_clustering(
    snapshot: &DeltaSnapshot,
    logical_cols: &[Vec<String>],
    physical_cols: &[Vec<String>],
) -> Result<()> {
    use crate::clustering::format_logical_column_path;

    for add in snapshot.adds() {
        let stats = add
            .get_stats()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let Some(stats) = stats else {
            let first = logical_cols
                .first()
                .map(|p| format_logical_column_path(p))
                .unwrap_or_default();
            return plan_err!(
                "Cannot cluster by column '{first}': existing file '{}' is missing statistics",
                add.path
            );
        };
        if stats.num_records == 0 {
            continue;
        }
        for (logical_path, physical_path) in logical_cols.iter().zip(physical_cols.iter()) {
            let Some((first_seg, rest)) = physical_path.split_first() else {
                continue;
            };
            let rest_refs: Vec<&str> = rest.iter().map(String::as_str).collect();
            let has_min = stats
                .min_values
                .get(first_seg)
                .and_then(|v| v.get_path(&rest_refs))
                .and_then(|v| v.as_value())
                .is_some();
            let has_max = stats
                .max_values
                .get(first_seg)
                .and_then(|v| v.get_path(&rest_refs))
                .and_then(|v| v.as_value())
                .is_some();
            let all_null = stats
                .null_count
                .get(first_seg)
                .and_then(|v| v.get_path(&rest_refs))
                .and_then(|v| v.as_value())
                == Some(stats.num_records);
            if !(has_min && has_max) && !all_null {
                return plan_err!(
                    "Cannot cluster by column '{}': existing file '{}' is missing statistics for this column",
                    format_logical_column_path(logical_path),
                    add.path
                );
            }
        }
    }
    Ok(())
}

pub(crate) async fn drop_check_constraint(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    name: String,
    if_exists: bool,
) -> Result<bool> {
    let table = open_table(ctx, path, lakehouse).await?;
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    if resolved_delta_catalog_context(lakehouse).is_none() {
        crate::lake_source::ensure_not_catalog_managed_delta(
            &snapshot,
            "ALTER TABLE DROP CONSTRAINT",
        )?;
    }
    let name = name.to_lowercase();
    let key = format!("delta.constraints.{name}");
    let expr = snapshot.metadata().configuration().get(&key).cloned();
    if expr.is_none() && !if_exists {
        return plan_err!("Constraint '{name}' does not exist");
    }
    let metadata = snapshot.metadata().clone().remove_config_key(&key);
    commit(
        ctx,
        lakehouse,
        snapshot,
        table.log_store(),
        vec![CommitAction::Metadata(metadata)],
        DeltaOperation::DropConstraint { name, expr },
    )
    .await
}

pub(crate) async fn set_location(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    location: &str,
) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
    if lakehouse.is_none() {
        return plan_err!("SET LOCATION requires a catalog table");
    }
    let current = open_table(ctx, path, lakehouse).await?;
    let target = open_table(ctx, location, None).await?;
    let current = current
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let target = target
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    crate::lake_source::ensure_not_catalog_managed_delta(current, "ALTER TABLE SET LOCATION")?;
    crate::lake_source::ensure_not_catalog_managed_delta(target, "ALTER TABLE SET LOCATION")?;
    if crate::schema::normalize::strip_internal_delta_metadata(current.schema())
        != crate::schema::normalize::strip_internal_delta_metadata(target.schema())
        || current.metadata().partition_columns() != target.metadata().partition_columns()
    {
        return plan_err!(
            "SET LOCATION requires the same schema and partition columns at the new Delta location"
        );
    }
    Ok(
        sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
            schema: Some(Arc::new(target.schema().clone())),
            properties: target
                .metadata()
                .configuration()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            removed_properties: current
                .metadata()
                .configuration()
                .keys()
                .filter(|key| !target.metadata().configuration().contains_key(*key))
                .cloned()
                .collect(),
            ..Default::default()
        },
    )
}

pub(crate) async fn replace_columns(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    requested: &datafusion::arrow::datatypes::Schema,
    case_sensitive: bool,
) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
    use datafusion::arrow::datatypes::{DataType, Schema};
    use sail_common::spec::ColumnChange;
    use sail_common_datafusion::column_features::ColumnFeatures;

    use crate::schema::type_widening::{
        add_type_widening_metadata, collect_type_changes, is_supported_type_change_for_write,
        protocol_can_write_type_widening,
    };
    use crate::spec::{ColumnMappingMode, StructType};

    let table = open_table(ctx, path, lakehouse).await?;
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    if resolved_delta_catalog_context(lakehouse).is_none() {
        crate::lake_source::ensure_not_catalog_managed_delta(
            &snapshot,
            "ALTER TABLE REPLACE COLUMNS",
        )?;
    }
    if snapshot
        .schema()
        .fields()
        .iter()
        .any(|f| ColumnFeatures::from_field(f).identity().is_some())
    {
        return plan_err!("REPLACE COLUMNS is not supported for Delta identity columns");
    }
    let current = StructType::try_from(snapshot.schema())?;
    let arrow = Schema::try_from(&current)?;
    let mut drops = Vec::new();
    let DataType::Struct(fields) = replace_delta_type(
        &DataType::Struct(arrow.fields().clone()),
        &DataType::Struct(requested.fields().clone()),
        &[],
        snapshot.effective_column_mapping_mode() != ColumnMappingMode::None,
        case_sensitive,
        &mut drops,
    )?
    else {
        return plan_err!("Invalid replacement schema");
    };
    if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        validate_unmapped_names(&fields)?;
    }
    for partition in snapshot.metadata().partition_columns() {
        if !fields.iter().any(|f| f.name() == partition) {
            return plan_err!("Cannot drop a partition column");
        }
    }
    if !drops.is_empty()
        && (snapshot
            .metadata()
            .configuration()
            .keys()
            .any(|key| key.starts_with("delta.constraints."))
            || arrow.fields().iter().any(|f| {
                ColumnFeatures::from_field(f)
                    .generation_expression()
                    .is_some()
            }))
    {
        return plan_err!(
            "Cannot drop columns while CHECK constraints or generated columns depend on the schema"
        );
    }
    let updated = Schema::new(fields);
    let candidate =
        preserve_schema_metadata(&current, &StructType::try_from(&updated)?, updated.fields())?;
    crate::clustering::validate_clustering_columns_present(&snapshot, &candidate)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let type_changes = collect_type_changes(&current, &candidate)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if !type_changes.is_empty() {
        if !snapshot.table_properties().enable_type_widening()
            || !protocol_can_write_type_widening(snapshot.protocol())
        {
            return plan_err!(
                "Changing column types requires delta.enableTypeWidening=true and the typeWidening table feature"
            );
        }
        for (_, change) in &type_changes {
            if !is_supported_type_change_for_write(
                snapshot.protocol(),
                &change.from_type,
                &change.to_type,
            ) {
                return plan_err!(
                    "Unsupported column type change: {} -> {}",
                    change.from_type,
                    change.to_type
                );
            }
        }
    }
    let candidate = add_type_widening_metadata(&current, &candidate)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let (candidate, mut metadata) = crate::schema::manager::evolve_schema(
        &current,
        &candidate,
        snapshot.metadata(),
        snapshot.effective_column_mapping_mode(),
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut properties = Vec::new();
    const STATS: &str = "delta.dataSkippingStatsColumns";
    let changes = drops
        .into_iter()
        .map(|path| ColumnChange::Drop {
            path,
            if_exists: false,
        })
        .collect::<Vec<_>>();
    if let Some(value) = metadata.configuration().get(STATS)
        && let Some(value) = update_statistics_columns(value, &changes, case_sensitive)?
    {
        metadata = metadata.add_config_key(STATS.into(), value.clone());
        properties.push((STATS.into(), value));
    }
    let requested_native = preserve_schema_metadata(
        &StructType::try_new(vec![])?,
        &StructType::try_from(requested)?,
        requested.fields(),
    )?;
    let columns = requested
        .fields()
        .iter()
        .map(|field| {
            crate::lake_source::operation_column_json(&requested_native, &[field.name().clone()])
                .map_err(|e| DataFusionError::External(Box::new(e)))
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::try_from(&candidate)?);
    let (protocol, protocol_upgraded) =
        crate::schema::manager::protocol_for_existing_table(snapshot.protocol(), &metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut actions = Vec::new();
    if protocol_upgraded {
        actions.push(CommitAction::Protocol(protocol));
    }
    actions.push(CommitAction::Metadata(metadata));
    let catalog_updated = commit(
        ctx,
        lakehouse,
        snapshot,
        table.log_store(),
        actions,
        DeltaOperation::ReplaceColumns { columns },
    )
    .await?;
    Ok(
        sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
            catalog_updated,
            schema: Some(schema),
            properties,
            ..Default::default()
        },
    )
}

/// Match existing columns by name, preserving their identity and collection nullability.
fn replace_delta_type(
    current: &datafusion::arrow::datatypes::DataType,
    target: &datafusion::arrow::datatypes::DataType,
    path: &[String],
    mapping: bool,
    case_sensitive: bool,
    drops: &mut Vec<Vec<String>>,
) -> Result<datafusion::arrow::datatypes::DataType> {
    use datafusion::arrow::datatypes::{DataType, FieldRef};
    fn field(
        old: &FieldRef,
        new: &FieldRef,
        path: &[String],
        mapping: bool,
        case_sensitive: bool,
        drops: &mut Vec<Vec<String>>,
        collection: bool,
    ) -> Result<FieldRef> {
        if old.is_nullable() && !new.is_nullable() {
            return plan_err!("Cannot tighten nullability of '{}'", path.join("."));
        }
        let ty = replace_delta_type(
            old.data_type(),
            new.data_type(),
            path,
            mapping,
            case_sensitive,
            drops,
        )?;
        let mut updated = old.as_ref().clone().with_data_type(ty);
        if !collection {
            updated = updated.with_nullable(new.is_nullable());
        }
        if let Some(comment) = new.metadata().get("comment") {
            updated.metadata_mut().insert("comment", comment.clone());
        }
        Ok(Arc::new(updated))
    }
    match (current, target) {
        (DataType::Struct(old), DataType::Struct(new)) => {
            let matches = |left: &str, right: &str| {
                left == right || (!case_sensitive && left.eq_ignore_ascii_case(right))
            };
            let removed = old
                .iter()
                .filter(|f| !new.iter().any(|n| matches(n.name(), f.name())))
                .collect::<Vec<_>>();
            let added = new
                .iter()
                .any(|f| !old.iter().any(|o| matches(o.name(), f.name())));
            if !removed.is_empty() {
                if added {
                    return plan_err!(
                        "Ambiguous REPLACE COLUMNS: cannot add and drop fields in the same struct"
                    );
                }
                if !mapping {
                    return plan_err!("Delta DROP COLUMN requires column mapping");
                }
                for removed in removed {
                    let mut removed_path = path.to_vec();
                    removed_path.push(removed.name().clone());
                    drops.push(removed_path);
                }
            }
            let fields = new
                .iter()
                .map(|new| {
                    let mut nested = path.to_vec();
                    nested.push(new.name().clone());
                    if let Some(old) = old.iter().find(|old| matches(old.name(), new.name())) {
                        field(old, new, &nested, mapping, case_sensitive, drops, false)
                    } else {
                        if !new.is_nullable() {
                            return plan_err!(
                                "Cannot add a required column to an existing Delta table"
                            );
                        }
                        reject_nested_required_fields(new.data_type())?;
                        Ok(new.clone())
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(old), DataType::List(new)) => {
            let mut nested = path.to_vec();
            nested.push("element".into());
            Ok(DataType::List(field(
                old,
                new,
                &nested,
                mapping,
                case_sensitive,
                drops,
                true,
            )?))
        }
        (DataType::Map(old, sorted), DataType::Map(new, _)) => {
            let (DataType::Struct(old_fields), DataType::Struct(new_fields)) =
                (old.data_type(), new.data_type())
            else {
                return plan_err!("Invalid map schema");
            };
            let fields = old_fields
                .iter()
                .zip(new_fields)
                .map(|(old, new)| {
                    let mut nested = path.to_vec();
                    nested.push(if old.name() == "keys" { "key" } else { "value" }.into());
                    field(old, new, &nested, mapping, case_sensitive, drops, true)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Map(
                Arc::new(
                    old.as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(fields.into())),
                ),
                *sorted,
            ))
        }
        (old, new) if old == new || (!old.is_nested() && !new.is_nested()) => Ok(new.clone()),
        _ => plan_err!("Cannot change the structure of column '{}'", path.join(".")),
    }
}

pub(crate) async fn alter_columns(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    changes: &[sail_common::spec::ColumnChange<datafusion::arrow::datatypes::DataType>],
    case_sensitive: bool,
) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
    use datafusion::arrow::datatypes::Schema;
    use sail_common::spec::ColumnChange;

    use crate::spec::{ColumnMappingMode, StructType};

    let table = open_table(ctx, path, lakehouse).await?;
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    if resolved_delta_catalog_context(lakehouse).is_none() {
        crate::lake_source::ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE COLUMNS")?;
    }
    let current = StructType::try_from(snapshot.schema())?;
    let mut partitions = snapshot.metadata().partition_columns().clone();
    for change in changes {
        if matches!(
            change,
            ColumnChange::Comment { .. } | ColumnChange::Nullability { .. }
        ) && is_collection_slot(snapshot.schema().fields(), change.path())
        {
            return plan_err!(
                "Delta does not support changing comments or nullability of collection elements"
            );
        }
        if let ColumnChange::Add { data_type, .. } = change {
            reject_nested_required_fields(data_type)?;
        }
        if matches!(
            change,
            ColumnChange::Rename { .. } | ColumnChange::Drop { .. }
        ) {
            if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
                return plan_err!("Delta RENAME/DROP COLUMN requires column mapping");
            }
            // Dependencies must be rewritten or removed before their columns can change.
            if snapshot
                .metadata()
                .configuration()
                .keys()
                .any(|key| key.starts_with("delta.constraints."))
                || snapshot.schema().fields().iter().any(|field| {
                    sail_common_datafusion::column_features::ColumnFeatures::from_field(field)
                        .generation_expression()
                        .is_some()
                })
            {
                return plan_err!(
                    "Cannot rename or drop columns while CHECK constraints or generated columns depend on the schema"
                );
            }
            if let [name] = change.path()
                && let Some(index) = partitions
                    .iter()
                    .position(|p| p == name || (!case_sensitive && p.eq_ignore_ascii_case(name)))
            {
                match change {
                    ColumnChange::Rename { name, .. } => partitions[index] = name.clone(),
                    ColumnChange::Drop { .. } => {
                        return plan_err!("Cannot drop a partition column");
                    }
                    _ => {}
                }
            }
        }
    }
    let arrow = Schema::try_from(&current)?;
    let updated =
        sail_common_datafusion::column_change::alter_schema(&arrow, changes, case_sensitive)?;
    // Delta requires case-insensitively unique names regardless of session resolution.
    sail_common_datafusion::column_change::validate_field_names(updated.fields(), false)?;
    if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        validate_unmapped_names(updated.fields())?;
    }
    let (candidate, metadata) = crate::schema::manager::evolve_schema(
        &current,
        &StructType::try_from(&updated)?,
        snapshot.metadata(),
        snapshot.effective_column_mapping_mode(),
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    // Apply comment removals after column mapping has inherited existing metadata.
    let candidate = preserve_schema_metadata(&current, &candidate, updated.fields())?;
    crate::clustering::validate_clustering_columns_present(&snapshot, &candidate)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let mut metadata = metadata
        .with_schema(&candidate)?
        .with_partition_columns(partitions);
    let mut properties = Vec::new();
    const STATS_COLUMNS: &str = "delta.dataSkippingStatsColumns";
    if let Some(value) = metadata.configuration().get(STATS_COLUMNS)
        && let Some(value) = update_statistics_columns(value, changes, case_sensitive)?
    {
        metadata = metadata.add_config_key(STATS_COLUMNS.into(), value.clone());
        properties.push((STATS_COLUMNS.into(), value));
    }
    let operation = match changes {
        [ColumnChange::Rename { path, name }] => {
            let mut renamed = path.clone();
            if let Some(last) = renamed.last_mut() {
                *last = name.clone();
            }
            DeltaOperation::RenameColumn {
                old_column_path: path.join("."),
                new_column_path: renamed.join("."),
            }
        }
        changes
            if changes
                .iter()
                .all(|c| matches!(c, ColumnChange::Drop { .. })) =>
        {
            DeltaOperation::DropColumns {
                columns: changes.iter().map(|c| c.path().join(".")).collect(),
            }
        }
        changes
            if changes
                .iter()
                .all(|c| matches!(c, ColumnChange::Add { .. })) =>
        {
            DeltaOperation::AddColumns {
                columns: changes
                    .iter()
                    .map(|change| {
                        let mut column =
                            crate::lake_source::operation_column_json(&candidate, change.path())
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                        if let Some(metadata) = column
                            .get_mut("metadata")
                            .and_then(serde_json::Value::as_object_mut)
                        {
                            metadata.retain(|key, _| !key.starts_with("delta.columnMapping."));
                        }
                        let mut value = serde_json::json!({"column": column});
                        if let ColumnChange::Add {
                            position: Some(position),
                            ..
                        } = change
                        {
                            value["position"] =
                                serde_json::Value::String(column_position(position));
                        }
                        Ok(value)
                    })
                    .collect::<Result<Vec<_>>>()?,
            }
        }
        [change] => DeltaOperation::AlterColumn {
            column: crate::lake_source::operation_column_json(&candidate, change.path())
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            position: match change {
                ColumnChange::Position { position, .. } => Some(column_position(position)),
                _ => None,
            },
        },
        _ => return plan_err!("Invalid combination of column changes"),
    };
    let schema = Arc::new(Schema::try_from(&candidate)?);
    let (protocol, protocol_upgraded) =
        crate::schema::manager::protocol_for_existing_table(snapshot.protocol(), &metadata)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut actions = Vec::new();
    if protocol_upgraded {
        actions.push(CommitAction::Protocol(protocol));
    }
    actions.push(CommitAction::Metadata(metadata));
    let catalog_updated = commit(
        ctx,
        lakehouse,
        snapshot,
        table.log_store(),
        actions,
        operation,
    )
    .await?;
    Ok(
        sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
            catalog_updated,
            schema: Some(schema),
            properties,
            ..Default::default()
        },
    )
}

fn update_statistics_columns(
    value: &str,
    changes: &[sail_common::spec::ColumnChange<datafusion::arrow::datatypes::DataType>],
    case_sensitive: bool,
) -> Result<Option<String>> {
    use sail_common::spec::ColumnChange;
    let mut columns = crate::spec::ColumnName::parse_column_name_list(value)
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .into_iter()
        .map(crate::spec::ColumnName::into_inner)
        .collect::<Vec<_>>();
    let mut changed = false;
    for change in changes {
        let path = change.path();
        columns.retain_mut(|column| {
            if column.len() < path.len()
                || !column
                    .iter()
                    .zip(path)
                    .all(|(a, b)| a == b || (!case_sensitive && a.eq_ignore_ascii_case(b)))
            {
                return true;
            }
            match change {
                ColumnChange::Rename { name, .. } => {
                    column[path.len() - 1] = name.clone();
                    changed = true;
                    true
                }
                ColumnChange::Drop { .. } => {
                    changed = true;
                    false
                }
                _ => true,
            }
        });
    }
    Ok(changed.then(|| {
        columns
            .iter()
            .map(|path| {
                path.iter()
                    .map(|part| format!("`{}`", part.replace('`', "``")))
                    .collect::<Vec<_>>()
                    .join(".")
            })
            .collect::<Vec<_>>()
            .join(",")
    }))
}

fn is_collection_slot(fields: &datafusion::arrow::datatypes::Fields, path: &[String]) -> bool {
    use datafusion::arrow::datatypes::DataType;
    let mut ty = DataType::Struct(fields.clone());
    for (i, name) in path.iter().enumerate() {
        ty = match ty {
            DataType::Struct(fields) => {
                let Some(field) = fields.iter().find(|f| f.name().eq_ignore_ascii_case(name))
                else {
                    return false;
                };
                field.data_type().clone()
            }
            DataType::List(field) | DataType::LargeList(field)
                if name.eq_ignore_ascii_case("element") =>
            {
                if i + 1 == path.len() {
                    return true;
                }
                field.data_type().clone()
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return false;
                };
                let index = if name.eq_ignore_ascii_case("key") {
                    0
                } else if name.eq_ignore_ascii_case("value") {
                    1
                } else {
                    return false;
                };
                if i + 1 == path.len() {
                    return true;
                }
                fields[index].data_type().clone()
            }
            _ => return false,
        };
    }
    false
}

fn reject_nested_required_fields(ty: &datafusion::arrow::datatypes::DataType) -> Result<()> {
    use datafusion::arrow::datatypes::DataType;
    match ty {
        DataType::Struct(fields) => {
            for field in fields {
                if !field.is_nullable() {
                    return plan_err!("Cannot add a required column to an existing Delta table");
                }
                reject_nested_required_fields(field.data_type())?;
            }
        }
        DataType::List(field) | DataType::LargeList(field) => {
            reject_nested_required_fields(field.data_type())?
        }
        DataType::Map(field, _) => {
            if let DataType::Struct(fields) = field.data_type() {
                for field in fields {
                    reject_nested_required_fields(field.data_type())?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn validate_unmapped_names(fields: &datafusion::arrow::datatypes::Fields) -> Result<()> {
    use datafusion::arrow::datatypes::DataType;
    fn nested(ty: &DataType) -> Result<()> {
        match ty {
            DataType::Struct(fields) => validate_unmapped_names(fields),
            DataType::List(field) | DataType::LargeList(field) | DataType::Map(field, _) => {
                nested(field.data_type())
            }
            _ => Ok(()),
        }
    }
    for field in fields {
        if field
            .name()
            .contains([' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '='])
        {
            return plan_err!(
                "Invalid Delta column name '{}'; enable column mapping to use special characters",
                field.name()
            );
        }
        nested(field.data_type())?;
    }
    Ok(())
}

pub(crate) async fn open_table<C>(
    ctx: &C,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
) -> Result<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    open_table_with_files(ctx, path, lakehouse, false).await
}

pub(crate) async fn open_table_with_files<C>(
    ctx: &C,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    require_files: bool,
) -> Result<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let mut url = if lakehouse.is_some() {
        crate::lake_source::parse_location_to_url(path)?
    } else {
        sail_data_source::resolve_table_url(path.to_string())?
    };
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    let store = ctx.runtime_env().object_store_registry.get_store(&url)?;
    let log_store = create_logstore_with_object_store(store, url.clone(), StorageConfig)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let config = DeltaSnapshotConfig {
        require_files,
        ..Default::default()
    };
    open_catalog_table(ctx, lakehouse, log_store, config, None)
        .await
        .map_err(open_table_error)
}

/// Keep a small backfill atomic with ALTER. For larger tables, make each
/// completed batch durable while leaving row tracking disabled until ALTER.
/// The first batch also enables assignment for subsequent concurrent writes.
pub(crate) async fn backfill_row_tracking(
    ctx: &TaskContext,
    lakehouse: Option<&LakehouseExecutionContext>,
    mut snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    max_files: usize,
) -> Result<Arc<DeltaSnapshot>> {
    use crate::spec::{ROW_TRACKING_SUSPENDED_KEY, TableFeature, row_tracking_suspended};
    use crate::transaction::row_tracking::untracked_files;

    if untracked_files(&snapshot).nth(max_files).is_none() {
        return Ok(snapshot);
    }

    // Do not publish unrelated properties from the final ALTER in a partial batch.
    let mut metadata = snapshot.metadata().clone();
    let mut protocol = snapshot.protocol().clone();
    let mut actions = vec![];
    if !protocol.supports_writer_feature(&TableFeature::RowTracking) {
        let upgrade = metadata
            .clone()
            .add_config_key("delta.feature.rowtracking".into(), "supported".into());
        protocol = crate::schema::manager::protocol_for_existing_table(&protocol, &upgrade)?.0;
        actions.push(CommitAction::Protocol(protocol.clone()));
    }
    if row_tracking_suspended(metadata.configuration()) {
        metadata = metadata.add_config_key(ROW_TRACKING_SUSPENDED_KEY.into(), "false".into());
        actions.push(CommitAction::Metadata(metadata.clone()));
    }

    let mut batch_id = 0;
    while untracked_files(&snapshot).next().is_some() {
        let previous_version = snapshot.version();
        commit(
            ctx,
            lakehouse,
            snapshot,
            log_store.clone(),
            std::mem::take(&mut actions),
            DeltaOperation::RowTrackingBackfill {
                batch_id,
                max_files,
            },
        )
        .await?;

        // A catalog can still have unpublished ratified commits. Never rely on
        // the statement's initial list of commits after a successful batch.
        let refreshed = match lakehouse {
            Some(context) => {
                Some(crate::table::refresh_catalog_managed_commits(ctx, context.clone()).await?)
            }
            None => None,
        };
        let table = crate::table::open_catalog_table_authoritative(
            ctx,
            refreshed.as_ref(),
            log_store.clone(),
            DeltaSnapshotConfig::default(),
            None,
        )
        .await?;
        snapshot = table.snapshot()?.clone();
        if snapshot.version() <= previous_version
            || snapshot.protocol() != &protocol
            || snapshot.metadata() != &metadata
        {
            return plan_err!(
                "Delta table changed during row tracking backfill, retry ALTER TABLE"
            );
        }
        batch_id += 1;
    }
    Ok(snapshot)
}

/// Commits the actions to the table, and returns whether the commit went to the catalog.
/// Only a commit that uses the catalog-managed protocol goes to the catalog. Any other
/// commit goes to the file system, which refuses to write a catalog-managed table.
pub(crate) async fn commit<C>(
    ctx: &C,
    lakehouse: Option<&LakehouseExecutionContext>,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    actions: Vec<CommitAction>,
    operation: DeltaOperation,
) -> Result<bool>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let session_config = ctx.session_config();
    let commit_properties = CommitProperties::from_session_config(&session_config)?;
    commit_with_properties(
        ctx,
        lakehouse,
        snapshot,
        log_store,
        actions,
        operation,
        commit_properties,
    )
    .await
}

async fn commit_with_properties<C>(
    ctx: &C,
    lakehouse: Option<&LakehouseExecutionContext>,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    actions: Vec<CommitAction>,
    operation: DeltaOperation,
    commit_properties: CommitProperties,
) -> Result<bool>
where
    C: SessionExtensionAccessor + ?Sized,
{
    crate::table::ensure_not_upgrading_to_catalog_managed(Some(snapshot.as_ref()), &actions)?;
    let Some(managed_lakehouse) = resolved_delta_catalog_context(lakehouse)
        .filter(|_| is_catalog_managed_commit(Some(snapshot.as_ref()), &actions))
    else {
        let finalized = CommitBuilder::from(commit_properties)
            .with_actions(actions)
            .build(Some(snapshot), Arc::clone(&log_store), operation)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let delta_log = finalized.commit_actions.unwrap_or_default();
        let timestamp = finalized
            .commit_timestamp
            .or_else(|| {
                finalized
                    .snapshot
                    .as_ref()
                    .and_then(|s| s.version_timestamp(finalized.version))
            })
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        return sync_filesystem_delta_metadata(
            ctx,
            lakehouse,
            log_store,
            finalized.version,
            timestamp,
            delta_log,
            true,
        )
        .await;
    };
    let Some(table) = DeltaCatalogManagedTable::from_context(managed_lakehouse) else {
        return plan_err!("Missing catalog table identity for catalog-managed Delta commit");
    };
    // The coordinator deletes the staged file when the catalog rejects the commit. An
    // uncertain catalog response must retain the staged file for reconciliation.
    DeltaCatalogCommitCoordinator::new(ctx, managed_lakehouse)
        .commit_actions(
            &table,
            &log_store,
            Some(snapshot),
            &actions,
            &operation,
            commit_properties,
        )
        .await?;
    Ok(true)
}

pub(crate) fn delta_commit_actions_from_actions(
    base: &DeltaSnapshot,
    actions: &[CommitAction],
) -> DeltaCommitActions {
    let metadata = actions.iter().rev().find_map(|action| match action {
        CommitAction::Metadata(m) => Some(crate::lake_source::delta_metadata_info(m)),
        _ => None,
    });
    let protocol = actions.iter().rev().find_map(|action| match action {
        CommitAction::Protocol(p) => Some(crate::lake_source::delta_protocol_info(p)),
        _ => None,
    });
    let domain_info = |action: &crate::spec::DomainMetadata| DeltaDomainMetadataInfo {
        domain: action.domain.clone(),
        configuration: action.configuration.clone(),
        removed: action.removed,
    };
    let domain_metadata: Vec<DeltaDomainMetadataInfo> = actions
        .iter()
        .filter_map(|action| match action {
            CommitAction::DomainMetadata(dm) => Some(domain_info(dm)),
            _ => None,
        })
        .collect();
    let base_domain_metadata = [
        crate::spec::CLUSTERING_DOMAIN_NAME,
        crate::spec::ROW_TRACKING_DOMAIN_NAME,
    ]
    .iter()
    .filter_map(|name| base.domain_metadata().get(*name))
    .map(domain_info)
    .collect();
    DeltaCommitActions {
        metadata,
        base_metadata: Some(crate::lake_source::delta_metadata_info(base.metadata())),
        protocol,
        base_protocol: Some(crate::lake_source::delta_protocol_info(base.protocol())),
        domain_metadata,
        base_domain_metadata,
    }
}

const METADATA_HISTORY_READ_BATCH_SIZE: i64 = 16;

struct MetadataHistory(LogStoreRef);

#[async_trait::async_trait]
impl DeltaMetadataHistory for MetadataHistory {
    async fn definition(&self, version: i64) -> Result<Option<DeltaCommitActions>> {
        use object_store::ObjectStoreExt;

        // The published version can predate the oldest retained log entry.
        match self
            .0
            .object_store(None)
            .head(&crate::spec::commit_path(version))
            .await
        {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let config = DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        };
        let snapshot = DeltaSnapshot::try_new(self.0.as_ref(), config, Some(version), None).await?;
        Ok((snapshot.version() == version)
            .then(|| delta_commit_actions_from_actions(&snapshot, &[])))
    }

    async fn latest_metadata_commit(&self, start: i64, end: i64) -> Result<Option<(i64, i64)>> {
        use crate::spec::Action;

        // A failed DDL can be followed by data writes. Their versions and timestamps
        // do not identify the last metadata update. Read the unpublished range in
        // descending concurrent batches and inspect in strict descending order.
        let mut batch_end = end;
        while batch_end >= start {
            let batch_start = (batch_end - METADATA_HISTORY_READ_BATCH_SIZE + 1).max(start);
            let versions: Vec<i64> = (batch_start..=batch_end).rev().collect();
            let entries = futures::future::join_all(versions.iter().map(|&version| {
                let log_store = Arc::clone(&self.0);
                async move { (version, log_store.read_commit_entry(version).await) }
            }))
            .await;
            for (version, entry) in entries {
                let Some(bytes) = entry? else {
                    // A checkpoint may cover entries removed by retention cleanup.
                    let listed = crate::delta_log::list_delta_log_entries_from(
                        self.0.object_store(None),
                        version,
                    )
                    .await?;
                    if crate::delta_log::complete_checkpoint_file_sets(listed)
                        .iter()
                        .any(|set| (version..=end).contains(&set.version()))
                    {
                        log::warn!(
                            "Cannot verify the last metadata change before checkpoint cleanup at Delta version {version}. Leaving the catalog version unchanged."
                        );
                        return Ok(None);
                    }
                    return plan_err!(
                        "Delta log version {version} is unavailable for catalog metadata recovery"
                    );
                };
                let actions = crate::delta_log::get_actions(version, &bytes)?;
                if !actions.iter().any(|action| match action {
                    Action::Metadata(_) | Action::Protocol(_) => true,
                    // A data append may advance only the row ID high-water mark.
                    Action::DomainMetadata(domain) => {
                        domain.removed || domain.domain == crate::spec::CLUSTERING_DOMAIN_NAME
                    }
                    _ => false,
                }) {
                    continue;
                }
                let timestamp = actions.iter().find_map(|action| match action {
                    Action::CommitInfo(info) => info.in_commit_timestamp.or(info.timestamp),
                    _ => None,
                });
                let timestamp = if let Some(timestamp) = timestamp {
                    timestamp
                } else {
                    use object_store::ObjectStoreExt;
                    self.0
                        .object_store(None)
                        .head(&crate::spec::commit_path(version))
                        .await?
                        .last_modified
                        .timestamp_millis()
                };
                return Ok(Some((version, timestamp)));
            }
            batch_end = batch_start - 1;
        }
        Ok(None)
    }
}

/// An identical retry can follow a committed DDL whose catalog update failed.
/// Preserve the provider's fallback decision for filesystem-committed tables.
pub(crate) async fn sync_unchanged_table(
    ctx: &TaskContext,
    lakehouse: Option<&LakehouseExecutionContext>,
    table: &DeltaTable,
) -> Result<bool> {
    let snapshot = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if snapshot.protocol().is_catalog_managed() {
        return Ok(true);
    }
    let version = snapshot.version();
    let log_store = table.log_store();
    let timestamp = snapshot
        .version_timestamp(version)
        .unwrap_or_else(|| Utc::now().timestamp_millis());
    sync_filesystem_delta_metadata(
        ctx,
        lakehouse,
        log_store,
        version,
        timestamp,
        delta_commit_actions_from_actions(snapshot, &[]),
        false,
    )
    .await
}

fn is_external(context: &LakehouseExecutionContext) -> bool {
    matches!(
        context.authority,
        LakehouseAuthority::CatalogRegistered {
            lifecycle: TableLifecycle::External,
            ..
        } | LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::External,
            ..
        }
    )
}

async fn sync_filesystem_delta_metadata<C>(
    ctx: &C,
    lakehouse: Option<&LakehouseExecutionContext>,
    log_store: LogStoreRef,
    version: i64,
    timestamp: i64,
    delta_log: DeltaCommitActions,
    committed: bool,
) -> Result<bool>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let Some(context) = lakehouse else {
        return Ok(false);
    };
    if context.catalog_table().is_empty() {
        return Ok(false);
    }
    let table_id = context
        .table_identity
        .table_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    let table_uri = context
        .table_identity
        .table_uri
        .as_deref()
        .filter(|uri| !uri.is_empty())
        .map(str::to_string);
    let Ok(manager) = ctx.extension::<CatalogManager>() else {
        return Ok(false);
    };
    let sync = DeltaCatalogMetadataSync {
        table_id,
        table_uri,
        is_external: is_external(context),
        version,
        timestamp,
        delta_log,
        history: Some(Arc::new(MetadataHistory(log_store))),
    };
    manager
        .sync_delta_table_metadata(context.catalog_table(), sync)
        .await
        .map_err(|error| {
            if committed {
                post_commit_metadata_sync_error(version, error)
            } else {
                DataFusionError::External(Box::new(error))
            }
        })
}

fn post_commit_metadata_sync_error(version: i64, error: CatalogError) -> DataFusionError {
    let prefix = format!(
        "Delta log commit succeeded at version {version}, \
         but syncing catalog metadata failed"
    );
    let wrapped = match error {
        CatalogError::CommitStateUnknown(inner) => {
            CatalogError::CommitStateUnknown(CommitStateUnknownError::with_source(prefix, inner))
        }
        CatalogError::InvalidArgument(msg) => {
            CatalogError::InvalidArgument(format!("{prefix}: {msg}"))
        }
        CatalogError::Conflict(msg) => CatalogError::Conflict(format!("{prefix}: {msg}")),
        CatalogError::Unauthorized(msg) => CatalogError::Unauthorized(format!("{prefix}: {msg}")),
        CatalogError::Forbidden(msg) => CatalogError::Forbidden(format!("{prefix}: {msg}")),
        CatalogError::AuthExpired(msg) => CatalogError::AuthExpired(format!("{prefix}: {msg}")),
        CatalogError::RateLimited(msg) => CatalogError::RateLimited(format!("{prefix}: {msg}")),
        CatalogError::ResourceExhausted(msg) => {
            CatalogError::ResourceExhausted(format!("{prefix}: {msg}"))
        }
        CatalogError::External(msg) => CatalogError::External(format!("{prefix}: {msg}")),
        other => CatalogError::External(format!("{prefix}: {other}")),
    };
    DataFusionError::External(Box::new(wrapped))
}

fn column_position(position: &sail_common::spec::ColumnPosition) -> String {
    match position {
        sail_common::spec::ColumnPosition::First => "FIRST".into(),
        sail_common::spec::ColumnPosition::After(name) => format!("AFTER {name}"),
    }
}

fn preserve_schema_metadata(
    current: &crate::spec::StructType,
    candidate: &crate::spec::StructType,
    arrow: &datafusion::arrow::datatypes::Fields,
) -> Result<crate::spec::StructType> {
    use crate::spec::{ColumnMetadataKey, MetadataValue, StructType};
    let fields = candidate
        .fields()
        .zip(arrow)
        .map(|(field, arrow)| {
            let id = field.get_config_value(&ColumnMetadataKey::ColumnMappingId);
            let old = current.fields().find(|old| {
                if let Some(id) = id {
                    old.get_config_value(&ColumnMetadataKey::ColumnMappingId) == Some(id)
                } else {
                    old.name() == field.name()
                }
            });
            let mut field = field.clone();
            if let Some(old) = old {
                field.metadata = old.metadata.clone();
            }
            if let Some(comment) = arrow.metadata().get("comment") {
                field
                    .metadata
                    .insert("comment".into(), MetadataValue::String(comment.clone()));
            } else {
                field.metadata.remove("comment");
            }
            preserve_type_metadata(
                old.map(|f| f.data_type()),
                &mut field.data_type,
                arrow.data_type(),
            )?;
            Ok(field)
        })
        .collect::<Result<Vec<_>>>()?;
    StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))
}

fn preserve_type_metadata(
    current: Option<&crate::spec::DataType>,
    target: &mut crate::spec::DataType,
    arrow: &datafusion::arrow::datatypes::DataType,
) -> Result<()> {
    use datafusion::arrow::datatypes::DataType as ArrowType;

    use crate::spec::{DataType, StructType};
    match (target, arrow) {
        (DataType::Struct(target), ArrowType::Struct(fields)) => {
            let empty =
                StructType::try_new(vec![]).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let current = match current {
                Some(DataType::Struct(value)) => value.as_ref(),
                _ => &empty,
            };
            **target = preserve_schema_metadata(current, target, fields)?;
        }
        (DataType::Array(target), ArrowType::List(element) | ArrowType::LargeList(element)) => {
            let current = match current {
                Some(DataType::Array(value)) => Some(value.element_type()),
                _ => None,
            };
            preserve_type_metadata(current, &mut target.element_type, element.data_type())?;
        }
        (DataType::Map(target), ArrowType::Map(entries, _)) => {
            let ArrowType::Struct(fields) = entries.data_type() else {
                return plan_err!("Invalid map schema");
            };
            let (key, value) = match current {
                Some(DataType::Map(value)) => (Some(value.key_type()), Some(value.value_type())),
                _ => (None, None),
            };
            preserve_type_metadata(key, &mut target.key_type, fields[0].data_type())?;
            preserve_type_metadata(value, &mut target.value_type, fields[1].data_type())?;
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::prelude::SessionContext;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use url::Url;

    use super::*;
    use crate::spec::{DataType, Metadata, Protocol, SaveMode, StructField, StructType};

    async fn create_memory_delta_table(
        store: Arc<dyn ObjectStore>,
        url: &Url,
        partition_columns: Vec<String>,
    ) -> Result<()> {
        let log_store = create_logstore_with_object_store(store, url.clone(), Default::default())?;
        let protocol = Protocol::new(1, 2, None, None);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("p", DataType::STRING),
            ])
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
            partition_columns,
            0,
            HashMap::new(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
            ])
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }

    #[tokio::test]
    async fn alter_clustering_none_on_non_clustered_table_is_noop() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///unclustered/").unwrap();
        create_memory_delta_table(store.clone(), &url, vec![]).await?;

        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let task_ctx = session.task_ctx();

        let catalog_updated =
            alter_clustering(&task_ctx, url.as_str(), None, vec![], false).await?;
        // A storage no-op alone cannot establish that the catalog is up to date.
        assert!(!catalog_updated);

        let log_store = create_logstore_with_object_store(store, url, Default::default())?;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(snapshot.version(), 0);
        assert_eq!(snapshot.protocol().min_writer_version(), 2);
        assert!(!crate::clustering::is_liquid_clustered(&snapshot));
        assert!(snapshot.domain_metadata().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn alter_clustering_none_on_partitioned_table_fails() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///partitioned/").unwrap();
        create_memory_delta_table(store.clone(), &url, vec!["p".to_string()]).await?;

        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory:///").unwrap(), store);
        let task_ctx = session.task_ctx();

        let err = alter_clustering(&task_ctx, url.as_str(), None, vec![], false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("partitioned"));
        Ok(())
    }

    async fn write_parquet_ids(
        store: &Arc<dyn ObjectStore>,
        table_prefix: &str,
        file_name: &str,
        values: &[Option<i64>],
        max_row_group_rows: Option<usize>,
    ) -> Result<i64> {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{
            DataType as ArrowDataType, Field, Schema as ArrowSchema,
        };
        use object_store::ObjectStoreExt;
        use object_store::path::Path as ObjectPath;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )?;
        let props = max_row_group_rows.map(|rows| {
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows))
                .build()
        });
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, props)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let size = bytes.len() as i64;
        let path = ObjectPath::from(format!("{table_prefix}/{file_name}"));
        store
            .put(&path, bytes.into())
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(size)
    }

    async fn create_identity_table_with_adds(
        store: Arc<dyn ObjectStore>,
        url: &Url,
        partition_columns: Vec<String>,
        step: i64,
        enable_dv: bool,
        adds: Vec<crate::spec::Add>,
    ) -> Result<()> {
        use crate::spec::{ColumnMetadataKey, MetadataValue, TableFeature};

        let log_store = create_logstore_with_object_store(store, url.clone(), Default::default())?;
        let mut id_field = StructField::nullable("id", DataType::LONG);
        id_field.metadata.insert(
            ColumnMetadataKey::IdentityStart.as_ref().into(),
            MetadataValue::Number(1),
        );
        id_field.metadata.insert(
            ColumnMetadataKey::IdentityStep.as_ref().into(),
            MetadataValue::Number(step),
        );
        id_field.metadata.insert(
            ColumnMetadataKey::IdentityAllowExplicitInsert
                .as_ref()
                .into(),
            MetadataValue::Boolean(true),
        );
        let mut fields = vec![id_field];
        for col in &partition_columns {
            fields.push(StructField::nullable(col, DataType::STRING));
        }
        let mut writer_features = vec![TableFeature::IdentityColumns];
        let mut reader_features = Vec::new();
        let mut config = HashMap::new();
        if enable_dv {
            reader_features.push(TableFeature::DeletionVectors);
            writer_features.push(TableFeature::DeletionVectors);
            config.insert("delta.enableDeletionVectors".into(), "true".into());
        }
        let protocol = Protocol::new(
            if enable_dv { 3 } else { 1 },
            7,
            if reader_features.is_empty() {
                None
            } else {
                Some(reader_features)
            },
            Some(writer_features),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))?,
            partition_columns,
            0,
            config,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut actions = vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
        ];
        actions.extend(adds.into_iter().map(CommitAction::Add));
        CommitBuilder::default()
            .with_actions(actions)
            .build(
                None,
                log_store,
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }

    #[tokio::test]
    async fn sync_identity_repartitions_unpartitioned_single_and_partitioned_scans() -> Result<()> {
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion::physical_plan::ExecutionPlan;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // 1. Unpartitioned table with 8 small files: raw scan has 1 FileGroup, repartitioned has 4.
        let unpart_url = Url::parse("memory:///sync_unpart/").unwrap();
        let mut unpart_adds = Vec::new();
        for i in 0..8i64 {
            let name = format!("part-{i:02}.parquet");
            let size =
                write_parquet_ids(&store, "sync_unpart", &name, &[Some(i * 10 + 1)], None).await?;
            unpart_adds.push(crate::spec::Add {
                path: name,
                size,
                modification_time: 1,
                data_change: true,
                ..Default::default()
            });
        }
        create_identity_table_with_adds(store.clone(), &unpart_url, vec![], 3, false, unpart_adds)
            .await?;

        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let log_store = create_logstore_with_object_store(
            store.clone(),
            unpart_url.clone(),
            Default::default(),
        )?;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig {
                require_files: true,
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let kernel = snapshot
            .metadata()
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let state = SessionStateBuilder::new()
            .with_config(session.copied_config())
            .with_runtime_env(session.runtime_env())
            .build();

        let raw = build_identity_scan_config(&state, &snapshot, &log_store, &kernel, "id").await?;
        assert_eq!(raw.file_groups.len(), 1);
        let repartitioned = repartition_scan_config(raw, 4, 10 * 1024 * 1024)?;
        assert_eq!(repartitioned.file_groups.len(), 4);
        assert_eq!(
            repartitioned
                .file_groups
                .iter()
                .map(|g| g.len())
                .sum::<usize>(),
            8
        );
        assert_eq!(
            collect_scan_extremum(
                DataSourceExec::from_data_source(repartitioned.clone()),
                state.task_ctx(),
                "id",
                true,
                4,
            )
            .await?,
            Some(71)
        );
        assert_eq!(
            collect_scan_extremum(
                DataSourceExec::from_data_source(repartitioned),
                state.task_ctx(),
                "id",
                false,
                4,
            )
            .await?,
            Some(1)
        );

        // 2. Single unpartitioned multi-row-group file with small min_size: byte-range split into 4.
        let single_url = Url::parse("memory:///sync_single/").unwrap();
        let vals: Vec<Option<i64>> = (0..256).map(Some).collect();
        let size = write_parquet_ids(&store, "sync_single", "big.parquet", &vals, Some(64)).await?;
        create_identity_table_with_adds(
            store.clone(),
            &single_url,
            vec![],
            1,
            false,
            vec![crate::spec::Add {
                path: "big.parquet".into(),
                size,
                modification_time: 1,
                data_change: true,
                ..Default::default()
            }],
        )
        .await?;
        let single_log = create_logstore_with_object_store(
            store.clone(),
            single_url.clone(),
            Default::default(),
        )?;
        let single_snap = DeltaSnapshot::try_new(
            single_log.as_ref(),
            DeltaSnapshotConfig {
                require_files: true,
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let single_kernel = single_snap
            .metadata()
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let raw_single =
            build_identity_scan_config(&state, &single_snap, &single_log, &single_kernel, "id")
                .await?;
        assert_eq!(raw_single.file_groups.len(), 1);
        let split_single = repartition_scan_config(raw_single, 4, 1)?;
        assert_eq!(split_single.file_groups.len(), 4);
        assert!(
            split_single
                .file_groups
                .iter()
                .all(|g| g.iter().all(|f| f.range.is_some()))
        );
        assert_eq!(
            collect_scan_extremum(
                DataSourceExec::from_data_source(split_single.clone()),
                state.task_ctx(),
                "id",
                true,
                4,
            )
            .await?,
            Some(255)
        );
        assert_eq!(
            collect_scan_extremum(
                DataSourceExec::from_data_source(split_single),
                state.task_ctx(),
                "id",
                false,
                4,
            )
            .await?,
            Some(0)
        );

        // 3. Partitioned table with 8 partitions coalesced to target_partitions = 3.
        let part_url = Url::parse("memory:///sync_part/").unwrap();
        let mut part_adds = Vec::new();
        for i in 0..8i64 {
            let name = format!("p=v{i}/part-{i:02}.parquet");
            let size =
                write_parquet_ids(&store, "sync_part", &name, &[Some(100 + i)], None).await?;
            part_adds.push(crate::spec::Add {
                path: name,
                partition_values: HashMap::from([("p".into(), Some(format!("v{i}")))]),
                size,
                modification_time: 1,
                data_change: true,
                ..Default::default()
            });
        }
        create_identity_table_with_adds(
            store.clone(),
            &part_url,
            vec!["p".into()],
            1,
            false,
            part_adds,
        )
        .await?;
        let part_log =
            create_logstore_with_object_store(store, part_url.clone(), Default::default())?;
        let part_snap = DeltaSnapshot::try_new(
            part_log.as_ref(),
            DeltaSnapshotConfig {
                require_files: true,
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let part_kernel = part_snap
            .metadata()
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let raw_part =
            build_identity_scan_config(&state, &part_snap, &part_log, &part_kernel, "id").await?;
        assert_eq!(raw_part.file_groups.len(), 8);
        let coalesced_part = repartition_scan_config(raw_part, 3, 10 * 1024 * 1024)?;
        assert_eq!(coalesced_part.file_groups.len(), 3);
        let part_exec: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(coalesced_part);
        assert_eq!(
            collect_scan_extremum(part_exec, state.task_ctx(), "id", true, 3).await?,
            Some(107)
        );
        Ok(())
    }

    #[tokio::test]
    async fn sync_identity_byte_split_scan_preserves_deletion_vectors() -> Result<()> {
        use datafusion::prelude::SessionConfig;

        use crate::deletion_vector::DeletionVectorBitmap;
        use crate::deletion_vector::z85::z85_encode_padded;
        use crate::spec::{
            ColumnMetadataKey, DeletionVectorDescriptor, MetadataValue, StorageType,
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///sync_dv_split/").unwrap();
        let vals: Vec<Option<i64>> = (0..256).map(Some).collect();
        let size =
            write_parquet_ids(&store, "sync_dv_split", "data.parquet", &vals, Some(64)).await?;

        // Delete lowest rows 0..5 and highest rows 250..256 so active range is 5..=249.
        let bitmap = DeletionVectorBitmap::from_row_indices((0..5).chain(250..256));
        let dv_bytes = bitmap
            .serialize()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let descriptor = DeletionVectorDescriptor {
            storage_type: StorageType::Inline,
            path_or_inline_dv: z85_encode_padded(&dv_bytes)
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            offset: None,
            size_in_bytes: dv_bytes.len() as i32,
            cardinality: bitmap.len() as i64,
        };
        create_identity_table_with_adds(
            store.clone(),
            &url,
            vec![],
            2,
            true,
            vec![crate::spec::Add {
                path: "data.parquet".into(),
                size,
                modification_time: 1,
                data_change: true,
                stats: Some(r#"{"numRecords":256}"#.into()),
                deletion_vector: Some(descriptor),
                ..Default::default()
            }],
        )
        .await?;

        let mut cfg = SessionConfig::new().with_target_partitions(4);
        cfg.options_mut().optimizer.repartition_file_min_size = 1;
        let session = SessionContext::new_with_config(cfg);
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let task_ctx = session.task_ctx();

        sync_identity(&task_ctx, url.as_str(), None, &["id".to_string()], false).await?;

        let log_store = create_logstore_with_object_store(store, url, Default::default())?;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let schema = snapshot
            .metadata()
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let field = schema.field("id").unwrap();
        // Active max is 249 (250..255 deleted by DV); start=1, step=2 -> 249 is already aligned.
        assert_eq!(
            field
                .metadata
                .get(ColumnMetadataKey::IdentityHighWaterMark.as_ref()),
            Some(&MetadataValue::Number(249))
        );
        Ok(())
    }

    #[derive(Debug)]
    struct GatedPartitionExec {
        schema: datafusion::arrow::datatypes::SchemaRef,
        properties: Arc<datafusion::physical_plan::PlanProperties>,
        partitions: Vec<Result<Vec<Vec<Option<i64>>>>>,
        wave_barrier: Option<(usize, Arc<tokio::sync::Barrier>)>,
        active: Arc<std::sync::atomic::AtomicUsize>,
        peak: Arc<std::sync::atomic::AtomicUsize>,
        started: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Arc<std::sync::atomic::AtomicUsize>,
        stall_partition: Option<usize>,
    }

    impl GatedPartitionExec {
        fn new(
            partitions: Vec<Result<Vec<Vec<Option<i64>>>>>,
            wave_barrier: Option<(usize, Arc<tokio::sync::Barrier>)>,
            stall_partition: Option<usize>,
        ) -> Self {
            use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
            use datafusion::physical_expr::EquivalenceProperties;
            use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
            use datafusion::physical_plan::{Partitioning, PlanProperties};

            let schema = Arc::new(Schema::new(vec![Field::new(
                "id",
                ArrowDataType::Int64,
                true,
            )]));
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(partitions.len()),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                schema,
                properties,
                partitions,
                wave_barrier,
                active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                peak: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                started: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                dropped: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                stall_partition,
            }
        }
    }

    impl datafusion::physical_plan::DisplayAs for GatedPartitionExec {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "GatedPartitionExec")
        }
    }

    impl datafusion::physical_plan::ExecutionPlan for GatedPartitionExec {
        fn name(&self) -> &str {
            "GatedPartitionExec"
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
        ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            Ok(self)
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            )
                -> Result<datafusion_common::tree_node::TreeNodeRecursion>,
        ) -> Result<datafusion_common::tree_node::TreeNodeRecursion> {
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        }

        fn execute(
            &self,
            partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<datafusion::physical_plan::SendableRecordBatchStream> {
            use std::sync::atomic::Ordering;

            use datafusion::arrow::array::{Int64Array, RecordBatch};
            use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
            use futures::StreamExt;

            struct DropCounter(Arc<std::sync::atomic::AtomicUsize>);
            impl Drop for DropCounter {
                fn drop(&mut self) {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
            }

            let schema = Arc::clone(&self.schema);
            let active = Arc::clone(&self.active);
            let peak = Arc::clone(&self.peak);
            let started = Arc::clone(&self.started);
            let dropped = Arc::clone(&self.dropped);
            let barrier = self
                .wave_barrier
                .as_ref()
                .filter(|(limit, _)| partition < *limit)
                .map(|(_, b)| Arc::clone(b));
            let should_stall = self.stall_partition == Some(partition);
            let spec = match &self.partitions[partition] {
                Ok(batches) => Ok(batches.clone()),
                Err(e) => Err(DataFusionError::Execution(e.to_string())),
            };

            let stream = futures::stream::once(async move {
                let _drop_guard = DropCounter(dropped);
                started.fetch_add(1, Ordering::SeqCst);
                let prev = active.fetch_add(1, Ordering::SeqCst);
                peak.fetch_max(prev + 1, Ordering::SeqCst);

                if let Some(barrier) = barrier {
                    barrier.wait().await;
                }
                if should_stall {
                    futures::future::pending::<()>().await;
                }

                let batches = match spec {
                    Ok(batches) => batches
                        .into_iter()
                        .map(|vals| {
                            RecordBatch::try_new(
                                Arc::clone(&schema),
                                vec![Arc::new(Int64Array::from(vals))],
                            )
                            .map_err(DataFusionError::from)
                        })
                        .collect::<Vec<_>>(),
                    Err(err) => vec![Err(err)],
                };

                active.fetch_sub(1, Ordering::SeqCst);
                futures::stream::iter(batches)
            })
            .flatten();

            Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn collect_scan_extremum_runs_partitions_with_bounded_concurrency() -> Result<()> {
        use std::sync::atomic::Ordering;

        let make_plan = || {
            Arc::new(GatedPartitionExec::new(
                vec![
                    Ok(vec![vec![], vec![None, None]]),
                    Ok(vec![vec![Some(10), None, Some(42)]]),
                    Ok(vec![vec![Some(-5), Some(i64::MIN)]]),
                    Ok(vec![vec![Some(100), Some(i64::MAX)]]),
                    Ok(vec![vec![None]]),
                    Ok(vec![vec![Some(0), Some(7)]]),
                ],
                Some((3, Arc::new(tokio::sync::Barrier::new(3)))),
                None,
            ))
        };

        let session = SessionContext::new();
        let task_ctx = session.task_ctx();

        // Barrier of 3 proves partitions 0..3 execute concurrently (serial execution would deadlock),
        // while peak active concurrency must never exceed max_concurrency = 3.
        let plan_max = make_plan();
        let max_val = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            collect_scan_extremum(
                Arc::clone(&plan_max) as Arc<dyn datafusion::physical_plan::ExecutionPlan>,
                Arc::clone(&task_ctx),
                "id",
                true,
                3,
            ),
        )
        .await
        .unwrap()?;
        assert_eq!(max_val, Some(i64::MAX));
        assert_eq!(plan_max.peak.load(Ordering::SeqCst), 3);
        assert_eq!(plan_max.started.load(Ordering::SeqCst), 6);

        let plan_min = make_plan();
        let min_val = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            collect_scan_extremum(
                Arc::clone(&plan_min) as Arc<dyn datafusion::physical_plan::ExecutionPlan>,
                task_ctx,
                "id",
                false,
                3,
            ),
        )
        .await
        .unwrap()?;
        assert_eq!(min_val, Some(i64::MIN));
        assert_eq!(plan_min.peak.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn collect_scan_extremum_propagates_error_and_cancels_remaining_partitions() -> Result<()>
    {
        use std::sync::atomic::Ordering;

        let plan = Arc::new(GatedPartitionExec::new(
            vec![
                Ok(vec![vec![Some(1)]]),
                Err(DataFusionError::Execution("synthetic scan failure".into())),
                Ok(vec![vec![Some(2)]]),
                Ok(vec![vec![Some(3)]]),
                Ok(vec![vec![Some(4)]]),
            ],
            None,
            Some(0), // partition 0 stalls forever unless cancelled on sibling error
        ));

        let session = SessionContext::new();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            collect_scan_extremum(
                Arc::clone(&plan) as Arc<dyn datafusion::physical_plan::ExecutionPlan>,
                session.task_ctx(),
                "id",
                true,
                2,
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(err.to_string().contains("synthetic scan failure"));

        // Wait briefly for aborted tasks to run drop guards.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            plan.dropped.load(Ordering::SeqCst),
            plan.started.load(Ordering::SeqCst)
        );
        Ok(())
    }

    #[tokio::test]
    async fn post_commit_sync_error_adds_context_while_unchanged_retry_stays_separate() -> Result<()>
    {
        use std::sync::Mutex;

        use sail_catalog::error::{CatalogObject, CatalogResult};
        use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
        use sail_catalog::provider::{
            AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
            CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
        };
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableStatus,
        };
        use sail_common_datafusion::error::{CommonErrorCause, PythonErrorCauseExtractor};

        struct NoPythonError;
        impl PythonErrorCauseExtractor for NoPythonError {
            fn extract(
                _: &(dyn std::error::Error + 'static),
            ) -> Option<sail_common_datafusion::error::PythonErrorCause> {
                None
            }
        }

        struct FailingSyncProvider {
            next_error: Mutex<Option<CatalogError>>,
            seen_table_uri: Mutex<Option<String>>,
        }

        #[async_trait::async_trait]
        impl CatalogProvider for FailingSyncProvider {
            fn get_name(&self) -> &str {
                "unity"
            }

            async fn create_database(
                &self,
                _database: &Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn list_databases(
                &self,
                _prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unimplemented!()
            }

            async fn drop_database(
                &self,
                _database: &Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn create_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_table(
                &self,
                _database: &Namespace,
                _table: &str,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn alter_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn create_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_view(
                &self,
                _database: &Namespace,
                _view: &str,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn sync_delta_table_metadata(
                &self,
                _database: &Namespace,
                _table: &str,
                sync: DeltaCatalogMetadataSync,
            ) -> CatalogResult<bool> {
                *self.seen_table_uri.lock().unwrap() = sync.table_uri;
                Err(self.next_error.lock().unwrap().take().unwrap())
            }
        }

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///post_commit_sync_ctx/").unwrap();
        create_memory_delta_table(store.clone(), &url, vec![]).await?;

        let provider = Arc::new(FailingSyncProvider {
            next_error: Mutex::new(None),
            seen_table_uri: Mutex::new(None),
        });
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([(
                    "unity".to_string(),
                    provider.clone() as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "unity".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        let mut config = datafusion::prelude::SessionConfig::new();
        config.set_extension(manager);
        let session = SessionContext::new_with_config(config);
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let task_ctx = session.task_ctx();

        let lakehouse = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec!["unity".into(), "default".into(), "events".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Alter,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogRegistered {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::StorageDiscovery,
                commit: CommitAuthority::Filesystem,
            },
            ScanAuthority::ClientLakeSource,
        );

        // 1. Post-commit table-not-found error must include post-commit context and preserve cause.
        let log_store =
            create_logstore_with_object_store(store.clone(), url.clone(), Default::default())?;
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        let new_meta = snapshot
            .metadata()
            .clone()
            .with_description(Some("updated".to_string()));
        *provider.next_error.lock().unwrap() = Some(CatalogError::NotFound(
            CatalogObject::Table,
            "unity.default.events".to_string(),
        ));
        let err = commit(
            task_ctx.as_ref(),
            Some(&lakehouse),
            snapshot,
            Arc::clone(&log_store),
            vec![CommitAction::Metadata(new_meta)],
            DeltaOperation::SetTableProperties {
                properties: HashMap::from([("comment".to_string(), "updated".to_string())]),
            },
        )
        .await
        .unwrap_err();
        let cause = CommonErrorCause::new::<NoPythonError>(&err).to_string();
        assert!(
            cause.contains("Delta log commit succeeded at version 1")
                && cause.contains("Table not found: unity.default.events"),
            "{cause}"
        );
        assert_eq!(
            provider.seen_table_uri.lock().unwrap().as_deref(),
            Some(url.as_str())
        );

        // 2. Post-commit API discovery error must also include post-commit context.
        let snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        assert_eq!(snapshot.version(), 1);
        let new_meta = snapshot
            .metadata()
            .clone()
            .with_description(Some("updated2".to_string()));
        *provider.next_error.lock().unwrap() = Some(CatalogError::External(
            "Failed to get the Delta API configuration of catalog main from Unity Catalog: 503"
                .to_string(),
        ));
        let err = commit(
            task_ctx.as_ref(),
            Some(&lakehouse),
            snapshot,
            Arc::clone(&log_store),
            vec![CommitAction::Metadata(new_meta)],
            DeltaOperation::SetTableProperties {
                properties: HashMap::from([("comment".to_string(), "updated2".to_string())]),
            },
        )
        .await
        .unwrap_err();
        let cause = CommonErrorCause::new::<NoPythonError>(&err).to_string();
        assert!(
            cause.contains("Delta log commit succeeded at version 2")
                && cause.contains("Failed to get the Delta API configuration"),
            "{cause}"
        );

        // 3. Unchanged retry did not create a new commit and must not add post-commit context.
        let table = open_table(task_ctx.as_ref(), url.as_str(), Some(&lakehouse)).await?;
        assert_eq!(table.snapshot().unwrap().version(), 2);
        *provider.next_error.lock().unwrap() = Some(CatalogError::NotFound(
            CatalogObject::Table,
            "unity.default.events".to_string(),
        ));
        let err = sync_unchanged_table(task_ctx.as_ref(), Some(&lakehouse), &table)
            .await
            .unwrap_err();
        let cause = CommonErrorCause::new::<NoPythonError>(&err).to_string();
        assert!(
            !cause.contains("Delta log commit succeeded")
                && cause.contains("Table not found: unity.default.events"),
            "{cause}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit_sync_uses_rebased_domains_and_finalized_actions_without_post_snapshot()
    -> Result<()> {
        use std::fmt;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, Ordering};

        use futures::stream::BoxStream;
        use object_store::path::Path as ObjectPath;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
            PutOptions, PutPayload, PutResult,
        };
        use sail_catalog::error::CatalogResult;
        use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
        use sail_catalog::provider::{
            AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableOptions,
            CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
        };
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus,
            LakehouseFormat, LakehouseOperation, MetadataPointerAuthority, ScanAuthority,
            TableStatus,
        };

        use crate::spec::{CLUSTERING_DOMAIN_NAME, DomainMetadata, TableFeature};

        #[derive(Debug)]
        struct FailPostCommitReadStore {
            inner: Arc<InMemory>,
            fail_path_suffix: Mutex<Option<String>>,
            triggered: AtomicBool,
        }

        impl fmt::Display for FailPostCommitReadStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "FailPostCommitReadStore")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for FailPostCommitReadStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &ObjectPath,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                if let Some(suffix) = self.fail_path_suffix.lock().unwrap().as_deref()
                    && location.as_ref().ends_with(suffix)
                {
                    self.triggered.store(true, Ordering::SeqCst);
                    return Err(object_store::Error::Generic {
                        store: "FailPostCommitReadStore",
                        source: "simulated post-commit read failure".into(),
                    });
                }
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        struct RecordingSyncProvider {
            syncs: Mutex<Vec<DeltaCatalogMetadataSync>>,
        }

        #[async_trait::async_trait]
        impl CatalogProvider for RecordingSyncProvider {
            fn get_name(&self) -> &str {
                "unity"
            }

            async fn create_database(
                &self,
                _database: &Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn get_database(&self, _database: &Namespace) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn list_databases(
                &self,
                _prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unimplemented!()
            }

            async fn drop_database(
                &self,
                _database: &Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn create_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_table(
                &self,
                _database: &Namespace,
                _table: &str,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn alter_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn create_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_view(
                &self,
                _database: &Namespace,
                _view: &str,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn sync_delta_table_metadata(
                &self,
                _database: &Namespace,
                _table: &str,
                sync: DeltaCatalogMetadataSync,
            ) -> CatalogResult<bool> {
                self.syncs.lock().unwrap().push(sync);
                Ok(true)
            }
        }

        let store = Arc::new(FailPostCommitReadStore {
            inner: Arc::new(InMemory::new()),
            fail_path_suffix: Mutex::new(None),
            triggered: AtomicBool::new(false),
        });
        let provider = Arc::new(RecordingSyncProvider {
            syncs: Mutex::new(vec![]),
        });
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: HashMap::from([(
                    "unity".to_string(),
                    provider.clone() as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "unity".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        let mut config = datafusion::prelude::SessionConfig::new();
        config.set_extension(manager);
        let session = SessionContext::new_with_config(config);
        session.register_object_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let task_ctx = session.task_ctx();

        // 1. Rebase over concurrent CLUSTER BY: property ALTER starting from v0 rebases onto v1
        //    and must carry v1's updated clustering domain in `base_domain_metadata`.
        let rebase_url = Url::parse("memory:///rebase_cluster/").unwrap();
        let rebase_log_store = create_logstore_with_object_store(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            rebase_url.clone(),
            Default::default(),
        )?;
        let protocol = Protocol::new(
            3,
            7,
            Some(vec![]),
            Some(vec![TableFeature::DomainMetadata, TableFeature::Clustering]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([
                StructField::nullable("id", DataType::LONG),
                StructField::nullable("p", DataType::STRING),
            ])
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
            vec![],
            0,
            HashMap::new(),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        CommitBuilder::default()
            .with_actions(vec![
                CommitAction::Protocol(protocol.clone()),
                CommitAction::Metadata(metadata.clone()),
                CommitAction::DomainMetadata(DomainMetadata {
                    domain: CLUSTERING_DOMAIN_NAME.to_string(),
                    configuration: r#"{"clusteringColumns":[["id"]]}"#.to_string(),
                    removed: false,
                }),
            ])
            .build(
                None,
                Arc::clone(&rebase_log_store),
                DeltaOperation::Create {
                    mode: SaveMode::ErrorIfExists,
                    location: rebase_url.to_string(),
                    protocol: Box::new(protocol),
                    metadata: Box::new(metadata),
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let stale_v0 = Arc::new(
            DeltaSnapshot::try_new(
                rebase_log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        // Concurrent CLUSTER BY commits v1 with clusteringColumns = [["p"]].
        CommitBuilder::default()
            .with_actions(vec![CommitAction::DomainMetadata(DomainMetadata {
                domain: CLUSTERING_DOMAIN_NAME.to_string(),
                configuration: r#"{"clusteringColumns":[["p"]]}"#.to_string(),
                removed: false,
            })])
            .build(
                Some(Arc::clone(&stale_v0)),
                Arc::clone(&rebase_log_store),
                DeltaOperation::ClusterBy {
                    old_clustering_columns: vec!["id".to_string()],
                    new_clustering_columns: vec!["p".to_string()],
                },
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let lakehouse = |url: &Url| {
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("unity".to_string()),
                vec!["unity".into(), "default".into(), "events".into()],
                CatalogTableIdentity {
                    table_id: Some("00000000-0000-0000-0000-000000000001".to_string()),
                    table_uri: Some(url.to_string()),
                },
                LakehouseOperation::Alter,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogRegistered {
                    lifecycle: TableLifecycle::External,
                    pointer: MetadataPointerAuthority::StorageDiscovery,
                    commit: CommitAuthority::Filesystem,
                },
                ScanAuthority::ClientLakeSource,
            )
        };
        let mut updated_config = stale_v0.metadata().configuration().clone();
        updated_config.insert("custom.k".to_string(), "v".to_string());
        let updated_meta = stale_v0
            .metadata()
            .clone()
            .with_configuration(updated_config);
        commit(
            task_ctx.as_ref(),
            Some(&lakehouse(&rebase_url)),
            stale_v0,
            Arc::clone(&rebase_log_store),
            vec![CommitAction::Metadata(updated_meta)],
            DeltaOperation::SetTableProperties {
                properties: HashMap::from([("custom.k".to_string(), "v".to_string())]),
            },
        )
        .await?;

        let rebase_sync = provider.syncs.lock().unwrap().pop().unwrap();
        assert_eq!(rebase_sync.version, 2);
        let clustering = rebase_sync
            .delta_log
            .base_domain_metadata
            .iter()
            .find(|d| d.domain == CLUSTERING_DOMAIN_NAME)
            .unwrap();
        assert_eq!(clustering.configuration, r#"{"clusteringColumns":[["p"]]}"#);

        // 2. Enabling inCommitTimestamps when post-commit snapshot loading fails must still
        //    send finalized enablement properties (version + timestamp) to catalog sync.
        let ict_url = Url::parse("memory:///ict_no_post_snapshot/").unwrap();
        create_memory_delta_table(Arc::clone(&store) as Arc<dyn ObjectStore>, &ict_url, vec![])
            .await?;
        let ict_log_store = create_logstore_with_object_store(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            ict_url.clone(),
            Default::default(),
        )?;
        let ict_v0 = Arc::new(
            DeltaSnapshot::try_new(
                ict_log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        let ict_protocol = Protocol::new(1, 7, None, Some(vec![TableFeature::InCommitTimestamp]));
        let mut ict_config = ict_v0.metadata().configuration().clone();
        ict_config.insert(
            "delta.enableInCommitTimestamps".to_string(),
            "true".to_string(),
        );
        let ict_meta = ict_v0.metadata().clone().with_configuration(ict_config);
        *store.fail_path_suffix.lock().unwrap() =
            Some("ict_no_post_snapshot/_delta_log/00000000000000000001.json".to_string());
        commit(
            task_ctx.as_ref(),
            Some(&lakehouse(&ict_url)),
            ict_v0,
            Arc::clone(&ict_log_store),
            vec![
                CommitAction::Protocol(ict_protocol),
                CommitAction::Metadata(ict_meta),
            ],
            DeltaOperation::SetTableProperties {
                properties: HashMap::from([(
                    "delta.enableInCommitTimestamps".to_string(),
                    "true".to_string(),
                )]),
            },
        )
        .await?;
        assert!(store.triggered.load(Ordering::SeqCst));
        let ict_sync = provider.syncs.lock().unwrap().pop().unwrap();
        assert_eq!(ict_sync.version, 1);
        let synced_config = &ict_sync.delta_log.metadata.as_ref().unwrap().configuration;
        assert_eq!(
            synced_config
                .get("delta.inCommitTimestampEnablementVersion")
                .map(String::as_str),
            Some("1")
        );
        assert!(
            synced_config.contains_key("delta.inCommitTimestampEnablementTimestamp"),
            "{synced_config:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn metadata_history_latest_metadata_commit_batches_across_data_commits() -> Result<()> {
        use object_store::ObjectStoreExt;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("memory:///batched_history/").unwrap();
        create_memory_delta_table(Arc::clone(&store), &url, vec![]).await?;
        let log_store =
            create_logstore_with_object_store(Arc::clone(&store), url.clone(), Default::default())?;

        // v1: data-only commit, v2: metadata change, v3..=22: 20 data-only commits (> 16 batch).
        let mut snapshot = Arc::new(
            DeltaSnapshot::try_new(
                log_store.as_ref(),
                DeltaSnapshotConfig::default(),
                None,
                None,
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        for v in 1..=22i64 {
            let actions = if v == 2 {
                vec![CommitAction::Metadata(
                    snapshot
                        .metadata()
                        .clone()
                        .with_description(Some("changed".to_string())),
                )]
            } else {
                vec![CommitAction::Add(crate::spec::Add {
                    path: format!("part-{v:02}.parquet"),
                    size: 16,
                    modification_time: v,
                    data_change: true,
                    ..Default::default()
                })]
            };
            let finalized = CommitBuilder::default()
                .with_actions(actions)
                .build(
                    Some(Arc::clone(&snapshot)),
                    Arc::clone(&log_store),
                    DeltaOperation::Write {
                        mode: SaveMode::Append,
                        partition_by: None,
                        predicate: None,
                        overwrite_scope: None,
                    },
                )
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            snapshot = finalized.snapshot.unwrap();
        }
        // Delete v0 and v1 to verify a batch spanning v2 and missing v1 still returns v2.
        for deleted in [0, 1] {
            let full_path = object_store::path::Path::from(format!(
                "batched_history/{}",
                crate::spec::commit_path(deleted)
            ));
            store
                .delete(&full_path)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        let history = MetadataHistory(Arc::clone(&log_store));
        assert_eq!(history.latest_metadata_commit(3, 22).await?, None);
        let found = history.latest_metadata_commit(1, 22).await?;
        assert_eq!(found.map(|(v, _)| v), Some(2));
        Ok(())
    }
}
