// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::variant::{is_marked_variant_storage_type, is_variant_storage_field};

use crate::catalog::coordinator::{DeltaCatalogCommitCoordinator, DeltaCatalogManagedTable};
use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::{CommitAction, DeltaOperation};
use crate::table::{
    DeltaTable, catalog_managed_commit_context, create_logstore_with_object_store,
    is_catalog_managed_commit, open_catalog_table, open_table_error,
};
use crate::transaction::{CommitBuilder, CommitProperties};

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
    if catalog_managed_commit_context(lakehouse).is_none() {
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
    if catalog_managed_commit_context(lakehouse).is_none() {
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
    let desired =
        crate::schema::protocol_for_metadata_with_base(&metadata, Some(snapshot.protocol()))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let desired = crate::lake_source::avoid_stable_type_widening_auto_upgrade_for_preview_tables(
        snapshot.protocol(),
        &desired,
        metadata.configuration(),
    );
    let protocol = snapshot.protocol().merge_upgrade_requirements(&desired);
    let mut actions = Vec::new();
    if &protocol != snapshot.protocol() {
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
        let old_is_variant = is_variant_storage_field(old.as_ref());
        let new_is_variant = is_variant_storage_field(new.as_ref());
        let ty = if old_is_variant || new_is_variant {
            if old_is_variant && new_is_variant {
                old.data_type().clone()
            } else {
                return plan_err!("Cannot change the structure of column '{}'", path.join("."));
            }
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
    let old_is_variant = is_marked_variant_storage_type(current);
    let new_is_variant = is_marked_variant_storage_type(target);
    if old_is_variant || new_is_variant {
        return if old_is_variant && new_is_variant {
            Ok(current.clone())
        } else {
            plan_err!("Cannot change the structure of column '{}'", path.join("."))
        };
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
                        if !is_variant_storage_field(new.as_ref()) {
                            reject_nested_required_fields(new.data_type())?;
                        }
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
    if catalog_managed_commit_context(lakehouse).is_none() {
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
        if let ColumnChange::Add {
            data_type,
            metadata,
            ..
        } = change
        {
            let field = datafusion::arrow::datatypes::Field::new("", data_type.clone(), true)
                .with_metadata(
                    metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<datafusion::arrow::datatypes::Metadata>(),
                );
            if !is_variant_storage_field(&field) {
                reject_nested_required_fields(data_type)?;
            }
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
    let desired =
        crate::schema::protocol_for_metadata_with_base(&metadata, Some(snapshot.protocol()))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let desired = crate::lake_source::avoid_stable_type_widening_auto_upgrade_for_preview_tables(
        snapshot.protocol(),
        &desired,
        metadata.configuration(),
    );
    let protocol = snapshot.protocol().merge_upgrade_requirements(&desired);
    let mut actions = Vec::new();
    if &protocol != snapshot.protocol() {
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
                if name.eq_ignore_ascii_case("element") =>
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
                let Some(entry) = fields.get(index) else {
                    return false;
                };
                if is_variant_storage_field(entry.as_ref()) {
                    return false;
                }
                entry.data_type().clone()
            }
            _ => return false,
        };
    }
    false
}

fn reject_nested_required_fields(ty: &datafusion::arrow::datatypes::DataType) -> Result<()> {
    use datafusion::arrow::datatypes::DataType;

    if is_marked_variant_storage_type(ty) {
        return Ok(());
    }
    match ty {
        DataType::Struct(fields) => {
            for field in fields {
                if !field.is_nullable() {
                    return plan_err!("Cannot add a required column to an existing Delta table");
                }
                if !is_variant_storage_field(field.as_ref()) {
                    reject_nested_required_fields(field.data_type())?;
                }
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => {
            if !is_variant_storage_field(field.as_ref()) {
                reject_nested_required_fields(field.data_type())?;
            }
        }
        DataType::Map(field, _) => {
            if let DataType::Struct(fields) = field.data_type() {
                for field in fields {
                    if !is_variant_storage_field(field.as_ref()) {
                        reject_nested_required_fields(field.data_type())?;
                    }
                }
            }
        }
        DataType::Dictionary(_, value) => reject_nested_required_fields(value)?,
        _ => {}
    }
    Ok(())
}

fn validate_unmapped_names(fields: &datafusion::arrow::datatypes::Fields) -> Result<()> {
    use datafusion::arrow::datatypes::DataType;
    fn nested(ty: &DataType) -> Result<()> {
        if is_marked_variant_storage_type(ty) {
            return Ok(());
        }
        match ty {
            DataType::Struct(fields) => validate_unmapped_names(fields),
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => {
                if !is_variant_storage_field(field.as_ref()) {
                    nested(field.data_type())?;
                }
                Ok(())
            }
            DataType::Dictionary(_, value) => nested(value),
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
        if !is_variant_storage_field(field.as_ref()) {
            nested(field.data_type())?;
        }
    }
    Ok(())
}

pub(crate) async fn open_table(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
) -> Result<DeltaTable> {
    open_table_with_config(ctx, path, lakehouse, false).await
}

/// Opens the table with the files of its snapshot.
pub(crate) async fn open_table_with_files(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
) -> Result<DeltaTable> {
    open_table_with_config(ctx, path, lakehouse, true).await
}

async fn open_table_with_config(
    ctx: &TaskContext,
    path: &str,
    lakehouse: Option<&LakehouseExecutionContext>,
    require_files: bool,
) -> Result<DeltaTable> {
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
pub(crate) async fn commit(
    ctx: &TaskContext,
    lakehouse: Option<&LakehouseExecutionContext>,
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    actions: Vec<CommitAction>,
    operation: DeltaOperation,
) -> Result<bool> {
    let commit_properties = CommitProperties::from_session_config(ctx.session_config())?;
    let Some(lakehouse) = catalog_managed_commit_context(lakehouse)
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
        return plan_err!("Missing Unity Catalog identity for managed Delta ALTER TABLE");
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
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field};
    use parquet_variant_compute::VariantType;
    use sail_common_datafusion::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

    use super::reject_nested_required_fields;

    fn variant_storage_type() -> DataType {
        DataType::Struct(
            vec![
                Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
                variant_metadata_field(DataType::Binary, false),
            ]
            .into(),
        )
    }

    fn variant_field(name: &str, nullable: bool) -> Field {
        Field::new(name, variant_storage_type(), nullable).with_extension_type(VariantType)
    }

    #[test]
    fn reject_nested_required_fields_covers_arrow_list_and_dictionary_types()
    -> datafusion_common::Result<()> {
        let required_struct =
            DataType::Struct(vec![Field::new("req", DataType::Int32, false)].into());
        let required_variant_struct = DataType::Struct(vec![variant_field("v", false)].into());
        let ordinary_binary_struct = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );

        for bad_elem in [
            required_struct,
            required_variant_struct,
            ordinary_binary_struct,
        ] {
            let elem = Arc::new(Field::new("item", bad_elem.clone(), true));
            for container in [
                DataType::FixedSizeList(elem.clone(), 2),
                DataType::ListView(elem.clone()),
                DataType::LargeListView(elem),
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(bad_elem)),
            ] {
                assert!(
                    reject_nested_required_fields(&container).is_err(),
                    "expected rejection for {container:?}"
                );
            }
        }

        let variant_elem = Arc::new(variant_field("item", true));
        for container in [
            DataType::FixedSizeList(variant_elem.clone(), 2),
            DataType::ListView(variant_elem.clone()),
            DataType::LargeListView(variant_elem),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(variant_storage_type())),
        ] {
            reject_nested_required_fields(&container)?;
        }
        Ok(())
    }
}
