// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::schema::{
    DependentMutation, delta_col_eq, validate_no_dependent_expressions,
    validate_no_duplicate_fields_arrow, validate_no_duplicate_fields_delta,
    validate_unmapped_delta_names,
};
use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::{CommitAction, DeltaOperation, validate_void_placement};
use crate::table::{
    DeltaTable, create_logstore_with_object_store, is_catalog_managed_commit, open_catalog_table,
    open_table_error, resolved_delta_catalog_context,
};
use crate::transaction::{CommitBuilder, CommitProperties};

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
    validate_no_duplicate_fields_arrow(requested)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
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
    let mut updated_partitions = snapshot.metadata().partition_columns().clone();
    for partition in &mut updated_partitions {
        let Some(matched) = fields.iter().find(|f| {
            f.name() == partition || (!case_sensitive && delta_col_eq(f.name(), partition))
        }) else {
            return plan_err!("Cannot drop a partition column");
        };
        *partition = matched.name().clone();
    }
    for drop_path in &drops {
        validate_no_dependent_expressions(
            &current,
            snapshot.metadata().configuration(),
            drop_path,
            DependentMutation::Drop,
            &drops,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    }
    let updated = Schema::new(fields);
    let updated_struct = StructType::try_from(&updated)?;
    validate_no_duplicate_fields_delta(&updated_struct)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    validate_void_placement(&updated_struct).map_err(|e| DataFusionError::Plan(e.to_string()))?;
    if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        validate_unmapped_delta_names(&updated_struct)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    }
    let candidate = preserve_schema_metadata(&current, &updated_struct, updated.fields())?;
    crate::clustering::validate_clustering_columns_present(&snapshot, &candidate)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let type_changes = collect_type_changes(&current, &candidate)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    for (struct_path, change) in &type_changes {
        let full_path = [struct_path.as_slice(), change.field_path.as_slice()].concat();
        validate_no_dependent_expressions(
            &current,
            snapshot.metadata().configuration(),
            &full_path,
            DependentMutation::ReplaceColumnsTypeChange,
            &drops,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    }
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
    metadata = metadata.with_partition_columns(updated_partitions);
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
            partition_by: None,
            removed_properties: vec![],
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
    use sail_common_datafusion::variant::is_variant_storage_field;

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
            return plan_err!(
                "Cannot change nullable column to non-nullable: '{}'",
                path.join(".")
            );
        }
        let old_var = is_variant_storage_field(old.as_ref());
        let new_var = is_variant_storage_field(new.as_ref());
        if old_var != new_var {
            return plan_err!("Cannot change the structure of column '{}'", path.join("."));
        }
        let ty = if old_var {
            old.data_type().clone()
        } else {
            replace_delta_type(
                old.data_type(),
                new.data_type(),
                path,
                mapping,
                case_sensitive,
                drops,
            )?
        };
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
        (DataType::Dictionary(_, old_val), _) => {
            replace_delta_type(old_val, target, path, mapping, case_sensitive, drops)
        }
        (_, DataType::Dictionary(_, new_val)) => {
            replace_delta_type(current, new_val, path, mapping, case_sensitive, drops)
        }
        (DataType::Struct(old), DataType::Struct(new)) => {
            let matches = |left: &str, right: &str| {
                left == right || (!case_sensitive && delta_col_eq(left, right))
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
                        let candidate_new = sail_common_datafusion::variant::with_variant_extension_if_marked_storage(
                            new.as_ref().clone(),
                        );
                        reject_required_added_field(&candidate_new)?;
                        Ok(Arc::new(candidate_new))
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Struct(fields.into()))
        }
        (
            DataType::List(old)
            | DataType::LargeList(old)
            | DataType::FixedSizeList(old, _)
            | DataType::ListView(old)
            | DataType::LargeListView(old),
            DataType::List(new)
            | DataType::LargeList(new)
            | DataType::FixedSizeList(new, _)
            | DataType::ListView(new)
            | DataType::LargeListView(new),
        ) => {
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
            let ([old_k, old_v], [new_k, new_v]) = (old_fields.as_ref(), new_fields.as_ref())
            else {
                return plan_err!("Invalid map schema");
            };
            let fields = [(0usize, old_k, new_k), (1usize, old_v, new_v)]
                .into_iter()
                .map(|(idx, old_entry, new_entry)| {
                    let mut nested = path.to_vec();
                    nested.push(if idx == 0 { "key" } else { "value" }.into());
                    field(
                        old_entry,
                        new_entry,
                        &nested,
                        mapping,
                        case_sensitive,
                        drops,
                        true,
                    )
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
    let co_dropped_paths: Vec<Vec<String>> = changes
        .iter()
        .filter_map(|c| match c {
            ColumnChange::Drop { path, .. } => Some(path.clone()),
            _ => None,
        })
        .collect();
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
        if let ColumnChange::Add {
            path,
            data_type,
            nullable,
            metadata,
            ..
        } = change
        {
            let raw_field = datafusion::arrow::datatypes::Field::new(
                path.last().map(String::as_str).unwrap_or(""),
                data_type.clone(),
                *nullable,
            )
            .with_metadata(
                metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<std::collections::HashMap<_, _>>(),
            );
            let added_field =
                sail_common_datafusion::variant::with_variant_extension_if_marked_storage(
                    raw_field,
                );
            validate_no_duplicate_fields_arrow(&Schema::new(vec![added_field.clone()]))
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            reject_required_added_field(&added_field)?;
        }
        if matches!(
            change,
            ColumnChange::Rename { .. } | ColumnChange::Drop { .. }
        ) {
            if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
                return plan_err!("Delta RENAME/DROP COLUMN requires column mapping");
            }
            let mutation = match change {
                ColumnChange::Drop { .. } => DependentMutation::Drop,
                _ => DependentMutation::Rename,
            };
            validate_no_dependent_expressions(
                &current,
                snapshot.metadata().configuration(),
                change.path(),
                mutation,
                &co_dropped_paths,
            )
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            if let [name] = change.path()
                && let Some(index) = partitions
                    .iter()
                    .position(|p| p == name || (!case_sensitive && delta_col_eq(p, name)))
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
    validate_no_duplicate_fields_arrow(&updated)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let updated_struct = StructType::try_from(&updated)?;
    validate_no_duplicate_fields_delta(&updated_struct)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    validate_void_placement(&updated_struct).map_err(|e| DataFusionError::Plan(e.to_string()))?;
    if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        validate_unmapped_delta_names(&updated_struct)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    }
    let (candidate, metadata) = crate::schema::manager::evolve_schema(
        &current,
        &updated_struct,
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
            partition_by: None,
            removed_properties: vec![],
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
                    .all(|(a, b)| a == b || (!case_sensitive && delta_col_eq(a, b)))
            {
                return true;
            }
            match change {
                ColumnChange::Rename { name, .. } => {
                    if let Some(slot) = column.get_mut(path.len().saturating_sub(1)) {
                        *slot = name.clone();
                        changed = true;
                    }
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
    use sail_common_datafusion::variant::is_variant_storage_field;

    let mut ty = DataType::Struct(fields.clone());
    for (i, name) in path.iter().enumerate() {
        while let DataType::Dictionary(_, inner) = ty {
            ty = (*inner).clone();
        }
        ty = match ty {
            DataType::Struct(fields) => {
                let Some(field) = fields.iter().find(|f| delta_col_eq(f.name(), name)) else {
                    return false;
                };
                if is_variant_storage_field(field.as_ref()) {
                    return false;
                }
                field.data_type().clone()
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
                if delta_col_eq(name, "element") =>
            {
                if i + 1 == path.len() {
                    return true;
                }
                if is_variant_storage_field(field.as_ref()) {
                    return false;
                }
                field.data_type().clone()
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return false;
                };
                let [k_field, v_field] = fields.as_ref() else {
                    return false;
                };
                let target_entry = if delta_col_eq(name, "key") {
                    k_field
                } else if delta_col_eq(name, "value") {
                    v_field
                } else {
                    return false;
                };
                if i + 1 == path.len() {
                    return true;
                }
                if is_variant_storage_field(target_entry.as_ref()) {
                    return false;
                }
                target_entry.data_type().clone()
            }
            _ => return false,
        };
    }
    false
}

fn reject_required_added_field(field: &datafusion::arrow::datatypes::Field) -> Result<()> {
    if !field.is_nullable() {
        return plan_err!("Cannot add a required column to an existing Delta table");
    }
    reject_required_children_of_field(field)
}

fn reject_required_children_of_field(field: &datafusion::arrow::datatypes::Field) -> Result<()> {
    use datafusion::arrow::datatypes::DataType;
    use sail_common_datafusion::variant::is_variant_storage_field;

    if is_variant_storage_field(field) {
        return Ok(());
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            for child in fields {
                reject_required_added_field(child.as_ref())?;
            }
        }
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => {
            reject_required_added_field(elem.as_ref())?;
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return plan_err!("Invalid map schema");
            };
            let [key_field, val_field] = kv.as_ref() else {
                return plan_err!("Invalid map schema");
            };
            reject_required_children_of_field(key_field.as_ref())?;
            reject_required_added_field(val_field.as_ref())?;
        }
        DataType::Dictionary(_, val) => {
            let synth = field.clone().with_data_type((**val).clone());
            reject_required_children_of_field(&synth)?;
        }
        DataType::RunEndEncoded(_, _) | DataType::Union(_, _) => {
            return plan_err!("Invalid data type for Delta Lake: {}", field.data_type());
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
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => nested(field.data_type()),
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

async fn open_table_with_files<C>(
    ctx: &C,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    require_files: bool,
) -> Result<DeltaTable>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let url = if lakehouse.is_some() {
        crate::lake_source::parse_location_to_url(path)?
    } else {
        sail_data_source::resolve_table_url(path.to_string())?
    };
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
    crate::table::ensure_not_upgrading_to_catalog_managed(Some(snapshot.as_ref()), &actions)?;
    let session_config = ctx.session_config();
    let commit_properties = CommitProperties::from_session_config(&session_config)?;
    let Some(lakehouse) = resolved_delta_catalog_context(lakehouse)
        .filter(|_| is_catalog_managed_commit(Some(snapshot.as_ref()), &actions))
    else {
        return CommitBuilder::from(commit_properties)
            .with_actions(actions)
            .build(Some(snapshot), log_store, operation)
            .await
            .map(|_| false)
            .map_err(|error| DataFusionError::External(Box::new(error)));
    };
    let Some(table) = DeltaCatalogManagedTable::from_context(lakehouse) else {
        return plan_err!("Missing catalog table identity for catalog-managed Delta commit");
    };
    // The coordinator deletes the staged file when the catalog rejects the commit. An
    // uncertain catalog response must retain the staged file for reconciliation.
    DeltaCatalogCommitCoordinator::new(ctx, lakehouse)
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
                    delta_col_eq(old.name(), field.name())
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
            if !sail_common_datafusion::variant::is_variant_storage_field(arrow.as_ref()) {
                preserve_type_metadata(
                    old.map(|f| f.data_type()),
                    &mut field.data_type,
                    arrow.data_type(),
                )?;
            }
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
        (DataType::Variant(_), _) => {}
        (target, ArrowType::Dictionary(_, val)) => {
            preserve_type_metadata(current, target, val)?;
        }
        (DataType::Struct(target), ArrowType::Struct(fields)) => {
            let empty =
                StructType::try_new(vec![]).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let current = match current {
                Some(DataType::Struct(value)) => value.as_ref(),
                _ => &empty,
            };
            **target = preserve_schema_metadata(current, target, fields)?;
        }
        (
            DataType::Array(target),
            ArrowType::List(element)
            | ArrowType::LargeList(element)
            | ArrowType::FixedSizeList(element, _)
            | ArrowType::ListView(element)
            | ArrowType::LargeListView(element),
        ) => {
            if !sail_common_datafusion::variant::is_variant_storage_field(element.as_ref()) {
                let current = match current {
                    Some(DataType::Array(value)) => Some(value.element_type()),
                    _ => None,
                };
                preserve_type_metadata(current, &mut target.element_type, element.data_type())?;
            }
        }
        (DataType::Map(target), ArrowType::Map(entries, _)) => {
            let ArrowType::Struct(fields) = entries.data_type() else {
                return plan_err!("Invalid map schema");
            };
            let [k_field, v_field] = fields.as_ref() else {
                return plan_err!("Invalid map schema");
            };
            let (key, value) = match current {
                Some(DataType::Map(value)) => (Some(value.key_type()), Some(value.value_type())),
                _ => (None, None),
            };
            if !sail_common_datafusion::variant::is_variant_storage_field(k_field.as_ref()) {
                preserve_type_metadata(key, &mut target.key_type, k_field.data_type())?;
            }
            if !sail_common_datafusion::variant::is_variant_storage_field(v_field.as_ref()) {
                preserve_type_metadata(value, &mut target.value_type, v_field.data_type())?;
            }
        }
        _ => {}
    }
    Ok(())
}
