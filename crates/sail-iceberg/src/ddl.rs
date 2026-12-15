// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, not_impl_err, plan_err};
use sail_catalog::lakehouse::{
    LakehouseCapability, PublishIcebergTableMode, PublishIcebergTableRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common_datafusion::catalog::{CommitAuthority, LakehouseExecutionContext, TableKind};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceAlterTableOperation;

use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::datasource::type_converter::arrow_field_to_iceberg;
use crate::io::StoreContext;
use crate::lake_source::{IcebergLakeSource, metadata_location_from_properties};
use crate::operations::metadata_commit::{
    MetadataFileCommit, MetadataFileStyle, MetadataWriteOutcome, PreviousMetadataFile,
    previous_metadata_log_entry, validate_catalog_write_location,
};
use crate::spec::{
    FormatVersion, Literal, NestedField, PrimitiveType, Schema, TableMetadata, Type,
};
use crate::table::metadata_loader::{
    load_registered_metadata, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};

pub(crate) async fn alter_catalog_table(
    ctx: &TaskContext,
    path: &str,
    operation: &LakeSourceAlterTableOperation,
    context: &LakehouseExecutionContext,
) -> Result<()> {
    if context.commit != CommitAuthority::IcebergMetadataLocationCas {
        return not_impl_err!(
            "ALTER TABLE is not yet supported for this Iceberg catalog commit protocol"
        );
    }
    let manager = ctx.extension::<CatalogManager>()?;
    let status = manager
        .get_table(context.catalog_table())
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let TableKind::Table { properties, .. } = status.kind else {
        return plan_err!("ALTER TABLE requires an Iceberg table");
    };
    let previous = metadata_location_from_properties(&properties).ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-authoritative Iceberg table has no metadata location".to_string(),
        )
    })?;
    let table_url = IcebergLakeSource::parse_table_url(vec![path.to_string()]).await?;
    let runtime = ctx.runtime_env();
    let store = runtime.object_store_registry.get_store(&table_url)?;
    // Read exactly the committed pointer. Directory listings may contain failed commits.
    let previous_path = metadata_location_to_object_path_string(&previous)?;
    let bytes = load_registered_metadata(&runtime, &store, Some(&previous), &previous_path).await?;
    let mut metadata = TableMetadata::from_json(&bytes)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let previous_entry = previous_metadata_log_entry(
        &table_url,
        PreviousMetadataFile::CatalogLocation(&previous),
        metadata.last_updated_ms,
    )?;
    apply_catalog_operation(&table_url, &mut metadata, operation)?;
    let use_iceberg_display = manager
        .has_lakehouse_capability(
            context.catalog_table(),
            LakehouseCapability::IcebergTableDisplay,
        )
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let display = use_iceberg_display
        .then(|| crate::catalog_support::table_display(&metadata))
        .transpose()?;
    let changes = (!use_iceberg_display)
        .then(|| catalog_alter_options(operation))
        .transpose()?;
    metadata.metadata_log.push(previous_entry);
    metadata.last_updated_ms = crate::utils::timestamp::monotonic_timestamp_ms();
    let version = metadata_file_version_from_path(&previous).unwrap_or(0) + 1;
    // Resolve a relative metadata directory from the new root on the move
    // commit itself. The store above belongs to the previous location.
    let table_url = if matches!(operation, LakeSourceAlterTableOperation::SetLocation { .. })
        && metadata.properties.contains_key("write.metadata.path")
    {
        let destination =
            IcebergLakeSource::parse_table_url(vec![metadata.location.clone()]).await?;
        if !crate::physical_plan::write_location::same_store(&destination, &table_url) {
            return plan_err!(
                "Moving an Iceberg table with write.metadata.path requires the same object store"
            );
        }
        destination
    } else {
        table_url
    };
    let store_ctx = StoreContext::new(store, &table_url)?;
    let publication =
        MetadataFileCommit::prepare(&table_url, &metadata, version, MetadataFileStyle::Unique)?;
    if publication.write_replacement(&store_ctx).await? != MetadataWriteOutcome::Written {
        return plan_err!(
            "Iceberg metadata file already exists at {}",
            publication.location()
        );
    }
    let next = publication.location().to_string();
    // Leave the file on an ambiguous failure: the catalog may already have published it.
    if let Some(display) = display {
        manager
            .publish_iceberg_table(
                context.catalog_table(),
                PublishIcebergTableRequest {
                    mode: PublishIcebergTableMode::Update {
                        expected_metadata_location: Some(previous),
                    },
                    metadata_location: next,
                    display,
                },
            )
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))
    } else {
        IcebergCatalogCommitCoordinator::new(ctx, context.catalog_table())
            .update_metadata_location_with_alter(
                &properties,
                &previous,
                &next,
                changes.unwrap_or_default(),
            )
            .await
    }
}

fn apply_catalog_operation(
    table_url: &url::Url,
    metadata: &mut TableMetadata,
    operation: &LakeSourceAlterTableOperation,
) -> Result<()> {
    // Check the refreshed root before UNSET can remove the custom path.
    let had_custom_path = metadata.properties.contains_key("write.metadata.path");
    validate_catalog_write_location(table_url, metadata)?;
    apply_operation(metadata, operation)?;
    if !had_custom_path && metadata.properties.contains_key("write.metadata.path") {
        validate_catalog_write_location(table_url, metadata)?;
    }
    Ok(())
}

fn catalog_alter_options(
    operation: &LakeSourceAlterTableOperation,
) -> Result<Vec<AlterTableOptions>> {
    Ok(match operation {
        LakeSourceAlterTableOperation::AlterSnapshotReference { operation } => {
            vec![AlterTableOptions::AlterSnapshotReference {
                operation: operation.clone(),
            }]
        }
        LakeSourceAlterTableOperation::AlterIdentifierFields { names, drop } => {
            vec![AlterTableOptions::AlterIdentifierFields {
                names: names.clone(),
                drop: *drop,
            }]
        }
        LakeSourceAlterTableOperation::AlterPartitionSpec { add, drop } => {
            vec![AlterTableOptions::AlterPartitionSpec {
                add: add.clone(),
                drop: drop.clone(),
            }]
        }
        LakeSourceAlterTableOperation::SetPartitioning { partition_by } => {
            vec![AlterTableOptions::SetPartitioning {
                partition_by: partition_by.clone(),
            }]
        }
        LakeSourceAlterTableOperation::SetWriteOrder {
            order,
            distribution,
            case_sensitive,
        } => vec![AlterTableOptions::SetWriteOrder {
            order: order.clone(),
            distribution: distribution.clone(),
            case_sensitive: *case_sensitive,
        }],
        LakeSourceAlterTableOperation::SetLocation { location } => {
            vec![AlterTableOptions::SetLocation {
                location: location.clone(),
            }]
        }
        LakeSourceAlterTableOperation::ReplaceColumns {
            schema,
            case_sensitive,
        } => {
            vec![AlterTableOptions::ReplaceColumns {
                fields: schema.fields().clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::AlterColumns {
            changes,
            case_sensitive,
        } => {
            vec![AlterTableOptions::AlterColumns {
                changes: changes.clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::SetTableProperties { changes, .. } => {
            let mut properties = Vec::new();
            let mut keys = Vec::new();
            for (key, value) in changes {
                match value {
                    Some(value) => properties.push((key.clone(), value.clone())),
                    None => keys.push(key.clone()),
                }
            }
            vec![
                AlterTableOptions::SetTableProperties { properties },
                AlterTableOptions::UnsetTableProperties {
                    keys,
                    // Existence was checked against the committed format metadata.
                    if_exists: true,
                },
            ]
        }
        LakeSourceAlterTableOperation::AlterColumnType {
            column_path,
            data_type,
            metadata,
            case_sensitive,
        } => {
            vec![AlterTableOptions::AlterColumnType {
                name: column_path.clone(),
                data_type: data_type.clone(),
                metadata: metadata.clone(),
                case_sensitive: *case_sensitive,
            }]
        }
        LakeSourceAlterTableOperation::AlterColumnDefault {
            column_path,
            default,
        } => {
            vec![AlterTableOptions::AlterColumnDefault {
                name: column_path.clone(),
                default: default.clone(),
            }]
        }
        LakeSourceAlterTableOperation::AddCheckConstraint { .. }
        | LakeSourceAlterTableOperation::DropCheckConstraint { .. } => {
            return not_impl_err!("CHECK constraints for Iceberg tables");
        }
        LakeSourceAlterTableOperation::ClusterBy { .. } => {
            return not_impl_err!("CLUSTER BY for Iceberg tables");
        }
    })
}

pub(crate) fn apply_operation(
    metadata: &mut TableMetadata,
    operation: &LakeSourceAlterTableOperation,
) -> Result<()> {
    match operation {
        LakeSourceAlterTableOperation::AlterSnapshotReference { .. } => {
            datafusion_common::internal_err!("Snapshot references require the snapshot commit path")
        }
        LakeSourceAlterTableOperation::AlterIdentifierFields { names, drop } => {
            alter_identifier_fields(metadata, names, *drop)
        }
        LakeSourceAlterTableOperation::AlterPartitionSpec { add, drop } => {
            alter_partition_spec(metadata, add.as_ref(), drop.as_ref())
        }
        LakeSourceAlterTableOperation::SetPartitioning { partition_by } => {
            let schema = metadata
                .current_schema()
                .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
            let spec = crate::lake_source::create_table_partition_spec(schema, partition_by)?
                .assign_ids(metadata)
                .map_err(DataFusionError::Plan)?;
            commit_partition_spec(metadata, spec);
            Ok(())
        }
        LakeSourceAlterTableOperation::SetWriteOrder {
            order,
            distribution,
            case_sensitive,
        } => set_write_order(metadata, order, distribution.as_deref(), *case_sensitive),
        LakeSourceAlterTableOperation::SetLocation { location } => {
            if location.trim().is_empty() {
                return plan_err!("Table location cannot be empty");
            }
            metadata.location = location.trim_end_matches('/').to_string();
            Ok(())
        }
        LakeSourceAlterTableOperation::ReplaceColumns { schema, .. } => {
            if schema.fields().iter().any(|field| !field.is_nullable()) {
                return plan_err!("Cannot add a required column to an existing Iceberg table");
            }
            commit_schema(metadata, schema)
        }
        LakeSourceAlterTableOperation::AlterColumns {
            changes,
            case_sensitive,
        } => alter_columns(metadata, changes, *case_sensitive),
        LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
            for (key, _) in changes {
                if (key != "format-version"
                    && crate::properties::is_reserved_iceberg_table_property(key))
                    || key.eq_ignore_ascii_case("table_type")
                    || key.eq_ignore_ascii_case("EXTERNAL")
                    || key.starts_with("spark.sql.")
                {
                    return plan_err!(
                        "Cannot alter reserved property '{key}' on catalog-managed Iceberg tables"
                    );
                }
            }
            crate::properties::apply_table_property_changes(metadata, changes, *if_exists)
        }
        LakeSourceAlterTableOperation::AlterColumnType {
            column_path,
            data_type,
            metadata: target_metadata,
            case_sensitive,
        } => {
            // Type identity belongs to the target; IDs, docs and defaults stay on
            // the existing Iceberg field and must not supply a stale UUID marker.
            let target_field =
                datafusion::arrow::datatypes::Field::new("", data_type.clone(), true)
                    .with_metadata(
                        target_metadata
                            .iter()
                            .cloned()
                            .collect::<datafusion::arrow::datatypes::Metadata>(),
                    );
            let target = *arrow_field_to_iceberg(&target_field)?.field_type;
            update_column(metadata, column_path, *case_sensitive, |field| {
                let allowed = *field.field_type == target
                    || matches!(
                        (field.field_type.as_ref(), &target),
                        (
                            Type::Primitive(PrimitiveType::Int),
                            Type::Primitive(PrimitiveType::Long)
                        ) | (
                            Type::Primitive(PrimitiveType::Float),
                            Type::Primitive(PrimitiveType::Double)
                        )
                    );
                let decimal = matches!((field.field_type.as_ref(), &target),
                    (Type::Primitive(PrimitiveType::Decimal { precision: p1, scale: s1 }),
                     Type::Primitive(PrimitiveType::Decimal { precision: p2, scale: s2 })) if p2 >= p1 && s1 == s2);
                if !allowed && !decimal {
                    return plan_err!(
                        "Cannot change Iceberg column '{}' from {} to {}",
                        field.name,
                        field.field_type,
                        target
                    );
                }
                if let Type::Primitive(target) = &target {
                    for default in [&mut field.initial_default, &mut field.write_default]
                        .into_iter()
                        .flatten()
                    {
                        if let Literal::Primitive(value) = default {
                            *value = target
                                .promote_literal(value)
                                .ok_or_else(|| {
                                    DataFusionError::Plan(format!(
                                        "Cannot promote Iceberg default to {target}"
                                    ))
                                })?
                                .into_owned();
                        }
                    }
                }
                *field.field_type = target;
                Ok(())
            })
        }
        LakeSourceAlterTableOperation::AlterColumnDefault {
            column_path,
            default,
        } => {
            if metadata.format_version < FormatVersion::V3 {
                return plan_err!("Iceberg column defaults require format-version=3");
            }
            update_column(metadata, column_path, false, |field| {
                field.write_default = default
                    .as_deref()
                    .map(|default| parse_default(default, field))
                    .transpose()?;
                Ok(())
            })
        }
        LakeSourceAlterTableOperation::AddCheckConstraint { .. }
        | LakeSourceAlterTableOperation::DropCheckConstraint { .. } => {
            not_impl_err!("CHECK constraints for Iceberg tables")
        }
        LakeSourceAlterTableOperation::ClusterBy { .. } => {
            not_impl_err!("CLUSTER BY for Iceberg tables")
        }
    }
}

/// Build protocol updates without accessing storage; REST catalogs publish their own metadata.
pub fn catalog_alter_updates(
    metadata: &TableMetadata,
    operation: &LakeSourceAlterTableOperation,
) -> Result<(
    Vec<crate::spec::TableRequirement>,
    Vec<crate::spec::catalog::TableUpdate>,
)> {
    use crate::spec::catalog::{TableRequirement, TableUpdate};
    let mut updated = metadata.clone();
    apply_operation(&mut updated, operation)?;
    let mut requirements = Vec::new();
    if let Some(uuid) = metadata.table_uuid {
        requirements.push(TableRequirement::UuidMatch { uuid });
    }
    let mut updates = Vec::new();
    if updated.location != metadata.location {
        updates.push(TableUpdate::SetLocation {
            location: updated.location.clone(),
        });
    }
    if updated.format_version != metadata.format_version {
        updates.push(TableUpdate::UpgradeFormatVersion {
            format_version: updated.format_version,
        });
    }
    if updated.current_schema_id != metadata.current_schema_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::LastAssignedFieldIdMatch {
            last_assigned_field_id: metadata.last_column_id,
        });
        let schema = updated
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
        if let Some(existing) = metadata.schemas.iter().find(|existing| {
            existing.as_struct() == schema.as_struct()
                && existing
                    .identifier_field_ids()
                    .collect::<std::collections::HashSet<_>>()
                    == schema
                        .identifier_field_ids()
                        .collect::<std::collections::HashSet<_>>()
        }) {
            updates.push(TableUpdate::SetCurrentSchema {
                schema_id: existing.schema_id(),
            });
        } else {
            updates.push(TableUpdate::AddSchema {
                schema: Box::new(schema.clone()),
            });
            updates.push(TableUpdate::SetCurrentSchema { schema_id: -1 });
        }
    }
    if updated.default_spec_id != metadata.default_spec_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_spec_id,
        });
        requirements.push(TableRequirement::LastAssignedPartitionIdMatch {
            last_assigned_partition_id: metadata.last_partition_id,
        });
        let spec = updated
            .default_partition_spec()
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg partition spec".into()))?;
        let spec_id = if metadata
            .partition_specs
            .iter()
            .any(|old| old.spec_id() == spec.spec_id())
        {
            spec.spec_id()
        } else {
            updates.push(TableUpdate::AddSpec { spec: spec.into() });
            -1
        };
        updates.push(TableUpdate::SetDefaultSpec { spec_id });
    }
    if updated.default_sort_order_id != metadata.default_sort_order_id {
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id,
        });
        requirements.push(TableRequirement::DefaultSortOrderIdMatch {
            default_sort_order_id: i64::from(metadata.default_sort_order_id.unwrap_or(0)),
        });
        let order = updated
            .sort_orders
            .iter()
            .find(|order| Some(order.order_id as i32) == updated.default_sort_order_id)
            .ok_or_else(|| DataFusionError::Plan("Missing Iceberg sort order".into()))?;
        let sort_order_id = if metadata
            .sort_orders
            .iter()
            .any(|old| old.order_id == order.order_id)
        {
            order.order_id
        } else {
            updates.push(TableUpdate::AddSortOrder {
                sort_order: order.clone(),
            });
            -1
        };
        updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id });
    }
    let properties = updated
        .properties
        .iter()
        .filter(|(key, value)| metadata.properties.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    if !properties.is_empty() {
        updates.push(TableUpdate::SetProperties {
            updates: properties,
        });
    }
    let removals = metadata
        .properties
        .keys()
        .filter(|key| !updated.properties.contains_key(*key))
        .cloned()
        .collect::<Vec<_>>();
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    Ok((requirements, updates))
}

fn update_column(
    metadata: &mut TableMetadata,
    path: &[String],
    case_sensitive: bool,
    update: impl FnOnce(&mut NestedField) -> Result<()>,
) -> Result<()> {
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".to_string()))?;
    let mut fields = current.fields().to_vec();
    update_nested_field(&mut fields, path, case_sensitive, update)?;
    let schema_id = metadata
        .schemas
        .iter()
        .map(Schema::schema_id)
        .max()
        .unwrap_or(0)
        + 1;
    let schema = Schema::builder()
        .with_schema_id(schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(DataFusionError::Plan)?;
    metadata.schemas.push(schema);
    metadata.current_schema_id = schema_id;
    Ok(())
}

fn parse_default(expression: &str, field: &NestedField) -> Result<Literal> {
    let literal = Literal::try_from_str(expression, &field.field_type)
        .map_err(DataFusionError::Plan)?
        .unwrap_or(Literal::Null);
    if field.required && matches!(literal, Literal::Null) {
        return plan_err!(
            "Required Iceberg column '{}' cannot default to null",
            field.name
        );
    }
    Ok(literal)
}

fn commit_partition_spec(metadata: &mut TableMetadata, spec: crate::spec::PartitionSpec) {
    metadata.default_spec_id = spec.spec_id();
    metadata.last_partition_id = metadata
        .last_partition_id
        .max(spec.last_assigned_field_id());
    if !metadata
        .partition_specs
        .iter()
        .any(|old| old.spec_id() == spec.spec_id())
    {
        metadata.partition_specs.push(spec);
    }
}

fn alter_partition_spec(
    metadata: &mut TableMetadata,
    add: Option<&(
        sail_common_datafusion::catalog::CatalogPartitionField,
        Option<String>,
    )>,
    drop: Option<&sail_common_datafusion::catalog::CatalogPartitionField>,
) -> Result<()> {
    use crate::spec::{PartitionField, PartitionSpec, Transform};
    use crate::utils::partition_transform::{
        iceberg_transform_from_partition_field, partition_field_name,
    };
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut fields = metadata
        .default_partition_spec()
        .map(|spec| spec.fields().to_vec())
        .unwrap_or_default();
    if fields.iter().any(|field| !field.source_ids.is_empty()) {
        return not_impl_err!("Evolution of multi-source partition specs");
    }
    // V1 tombstones are retained by assign_ids when constructing the next spec.
    fields.retain(|field| field.transform != Transform::Void);
    if let Some(drop) = drop {
        let source = schema.field_id_by_name(&drop.column);
        let transform = iceberg_transform_from_partition_field(drop);
        let index = fields
            .iter()
            .position(|field| match source {
                Some(source) => field.source_id == source && field.transform == transform,
                None => transform == Transform::Identity && field.name == drop.column,
            })
            .ok_or_else(|| {
                DataFusionError::Plan(format!("Partition field '{}' does not exist", drop.column))
            })?;
        fields.remove(index);
    }
    if let Some((add, name)) = add {
        let source = schema.field_by_name(&add.column).ok_or_else(|| {
            DataFusionError::Plan(format!("Partition source '{}' does not exist", add.column))
        })?;
        if !matches!(source.field_type.as_ref(), Type::Primitive(_))
            || schema.field_path_by_id(source.id).is_none()
        {
            return plan_err!("Cannot partition by non-primitive column '{}'", add.column);
        }
        let transform = iceberg_transform_from_partition_field(add);
        if matches!(transform, Transform::Bucket(0) | Transform::Truncate(0)) {
            return plan_err!("Bucket count and truncate width must be positive");
        }
        transform
            .result_type(&source.field_type)
            .map_err(DataFusionError::Plan)?;
        let name = name.clone().unwrap_or_else(|| partition_field_name(add));
        if name.is_empty() {
            return plan_err!("Partition field name cannot be empty");
        }
        if fields.iter().any(|field| {
            field.name == name || (field.source_id == source.id && field.transform == transform)
        }) {
            return plan_err!("Duplicate partition field '{name}'");
        }
        if let Some(named) = schema.field_by_name(&name)
            && (named.id != source.id || transform != Transform::Identity)
        {
            return plan_err!("Partition field name '{name}' conflicts with a schema field");
        }
        fields.push(PartitionField::new(source.id, 0, name, transform));
    }
    let mut builder = PartitionSpec::builder();
    for field in fields {
        builder =
            builder.add_field_with_id(field.source_id, field.field_id, field.name, field.transform);
    }
    let spec = builder
        .build()
        .assign_ids(metadata)
        .map_err(DataFusionError::Plan)?;
    commit_partition_spec(metadata, spec);
    Ok(())
}

fn set_write_order(
    metadata: &mut TableMetadata,
    requested: &[sail_common_datafusion::catalog::CatalogSortField],
    distribution: Option<&str>,
    case_sensitive: bool,
) -> Result<()> {
    use crate::spec::{NullOrder, SortDirection, SortField, SortOrder};
    use crate::utils::partition_transform::iceberg_transform_from_partition_field;
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let fields = requested
        .iter()
        .map(|field| {
            let source = if case_sensitive {
                schema.field_by_name(&field.field.column)
            } else {
                schema
                    .field_by_name_case_insensitive(&field.field.column)
                    .map_err(DataFusionError::Plan)?
            }
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Sort column '{}' does not exist",
                    field.field.column
                ))
            })?;
            if !matches!(source.field_type.as_ref(), Type::Primitive(_))
                || schema.field_path_by_id(source.id).is_none()
            {
                return plan_err!(
                    "Cannot sort by non-primitive column '{}'",
                    field.field.column
                );
            }
            let transform = iceberg_transform_from_partition_field(&field.field);
            if matches!(
                transform,
                crate::spec::Transform::Bucket(0) | crate::spec::Transform::Truncate(0)
            ) {
                return plan_err!("Bucket count and truncate width must be positive");
            }
            transform
                .result_type(&source.field_type)
                .map_err(DataFusionError::Plan)?;
            Ok(SortField {
                source_id: source.id,
                source_ids: vec![],
                transform,
                direction: if field.ascending {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                },
                null_order: if field.nulls_first {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let order_id = if let Some(order) = metadata
        .sort_orders
        .iter()
        .find(|order| order.fields == fields)
    {
        order.order_id
    } else {
        let order_id = if fields.is_empty() {
            0
        } else {
            metadata
                .sort_orders
                .iter()
                .map(|order| order.order_id)
                .max()
                .unwrap_or(0)
                + 1
        };
        metadata.sort_orders.push(SortOrder { order_id, fields });
        order_id
    };
    metadata.default_sort_order_id = Some(
        order_id
            .try_into()
            .map_err(|_| DataFusionError::Plan("Iceberg sort order ID overflow".into()))?,
    );
    if let Some(distribution) = distribution {
        metadata
            .properties
            .insert("write.distribution-mode".into(), distribution.into());
    }
    Ok(())
}

fn alter_identifier_fields(
    metadata: &mut TableMetadata,
    names: &[Vec<String>],
    drop: bool,
) -> Result<()> {
    use std::collections::HashSet;
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut ids = if drop {
        current.identifier_field_ids().collect::<HashSet<_>>()
    } else {
        HashSet::new()
    };
    for name in names {
        let name = name.join(".");
        let field = current.field_by_name(&name).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Identifier field '{name}' not found in current schema"
            ))
        })?;
        if drop {
            if !ids.remove(&field.id) {
                return plan_err!("'{name}' is not an identifier field");
            }
        } else {
            ids.insert(field.id);
        }
    }
    // Reuse the native schema validator: identifiers must be required primitive
    // fields, outside lists/maps, with required struct ancestors, excluding floats.
    let schema = Schema::builder()
        .with_schema_id(
            metadata
                .schemas
                .iter()
                .map(Schema::schema_id)
                .max()
                .unwrap_or(0)
                + 1,
        )
        .with_fields(current.fields().to_vec())
        .with_identifier_field_ids(ids.iter().copied())
        .build()
        .map_err(DataFusionError::Plan)?;
    if let Some(existing) = metadata.schemas.iter().find(|existing| {
        existing.as_struct() == schema.as_struct()
            && existing.identifier_field_ids().collect::<HashSet<_>>() == ids
    }) {
        metadata.current_schema_id = existing.schema_id();
    } else {
        metadata.current_schema_id = schema.schema_id();
        metadata.schemas.push(schema);
    }
    Ok(())
}

fn alter_columns(
    metadata: &mut TableMetadata,
    changes: &[sail_common::spec::ColumnChange<datafusion::arrow::datatypes::DataType>],
    case_sensitive: bool,
) -> Result<()> {
    use crate::datasource::type_converter::iceberg_schema_to_arrow;
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let arrow = iceberg_schema_to_arrow(current)?;
    let updated =
        sail_common_datafusion::column_change::alter_schema(&arrow, changes, case_sensitive)?;
    commit_schema(metadata, &updated)
}

fn commit_schema(
    metadata: &mut TableMetadata,
    updated: &datafusion::arrow::datatypes::Schema,
) -> Result<()> {
    use crate::datasource::type_converter::arrow_field_to_iceberg;
    let current = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let mut last_id = metadata.last_column_id;
    let fields = updated
        .fields()
        .iter()
        .map(|field| {
            let mut field = arrow_field_to_iceberg(field)?;
            assign_new_ids(&mut field, &mut last_id, current);
            Ok(Arc::new(field))
        })
        .collect::<Result<Vec<_>>>()?;
    let schema_id = metadata
        .schemas
        .iter()
        .map(Schema::schema_id)
        .max()
        .unwrap_or(0)
        + 1;
    let schema = Schema::builder()
        .with_schema_id(schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(DataFusionError::Plan)?;
    for spec in &metadata.partition_specs {
        for field in spec.fields() {
            let source = schema.field_by_id(field.source_id);
            if spec.spec_id() == metadata.default_spec_id
                && field.transform != crate::spec::Transform::Void
                && source.is_none()
            {
                return plan_err!("Cannot drop a column used by the current partition spec");
            }
            // Readers bind historical specs against the current schema too.
            // A spec whose source was dropped may retain its old name.
            if source.is_some()
                && let Some(named) = schema.field_by_name(&field.name)
                && named.id != field.source_id
            {
                return plan_err!(
                    "Partition field name '{}' conflicts with a different schema field",
                    field.name
                );
            }
        }
    }
    for order in &metadata.sort_orders {
        if Some(order.order_id) == metadata.default_sort_order_id.map(i64::from) {
            for field in &order.fields {
                if field.transform != crate::spec::Transform::Void
                    && schema.field_by_id(field.source_id).is_none()
                {
                    return plan_err!("Cannot drop a column used by the current sort order");
                }
            }
        }
    }
    let column_property_prefixes = [
        "write.metadata.metrics.column.",
        "write.parquet.bloom-filter-enabled.column.",
        "write.parquet.stats-enabled.column.",
    ];
    metadata.properties = metadata
        .properties
        .iter()
        .filter_map(|(key, value)| {
            for prefix in column_property_prefixes {
                if let Some(name) = key.strip_prefix(prefix)
                    && let Some(id) = current.field_id_by_name(name)
                {
                    return schema
                        .name_by_field_id(id)
                        .map(|name| (format!("{prefix}{name}"), value.clone()));
                }
            }
            Some((key.clone(), value.clone()))
        })
        .collect();
    if let Some(mapping) = metadata
        .properties
        .get(crate::spec::DEFAULT_SCHEMA_NAME_MAPPING)
    {
        let mapping: crate::spec::NameMapping = serde_json::from_str(mapping)
            .map_err(|e| DataFusionError::Plan(format!("Invalid Iceberg name mapping: {e}")))?;
        mapping.field_names().map_err(DataFusionError::Plan)?;
        let mapping = crate::spec::NameMapping::new(update_name_mapping(
            mapping.fields().iter(),
            schema.fields(),
        ));
        metadata.properties.insert(
            crate::spec::DEFAULT_SCHEMA_NAME_MAPPING.into(),
            serde_json::to_string(&mapping).map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
    }
    metadata.schemas.push(schema);
    metadata.current_schema_id = schema_id;
    metadata.last_column_id = last_id;
    Ok(())
}

fn update_name_mapping<'a>(
    mapping: impl Iterator<Item = &'a crate::spec::MappedField>,
    fields: &[Arc<NestedField>],
) -> Vec<crate::spec::MappedField> {
    use crate::spec::MappedField;
    let mut result = Vec::new();
    for mapped in mapping {
        let field = fields.iter().find(|f| Some(f.id) == mapped.field_id());
        // Keep historical aliases unless another field has claimed the name.
        let mut names = mapped
            .names()
            .iter()
            .filter(|name| {
                !fields
                    .iter()
                    .any(|f| &f.name == *name && Some(f.id) != mapped.field_id())
            })
            .cloned()
            .collect::<Vec<_>>();
        let nested = if let Some(field) = field {
            if !names.contains(&field.name) {
                names.push(field.name.clone());
            }
            update_name_mapping(
                mapped.fields().iter().map(Arc::as_ref),
                &nested_fields(&field.field_type),
            )
        } else {
            mapped.fields().iter().map(|f| f.as_ref().clone()).collect()
        };
        result.push(MappedField::new(mapped.field_id(), names, nested));
    }
    for field in fields {
        if !result
            .iter()
            .any(|mapped| mapped.field_id() == Some(field.id))
        {
            result.push(MappedField::new(
                Some(field.id),
                vec![field.name.clone()],
                update_name_mapping(std::iter::empty(), &nested_fields(&field.field_type)),
            ));
        }
    }
    result
}

fn nested_fields(ty: &Type) -> Vec<Arc<NestedField>> {
    match ty {
        Type::Struct(value) => value.fields().to_vec(),
        Type::List(value) => vec![value.element_field.clone()],
        Type::Map(value) => vec![value.key_field.clone(), value.value_field.clone()],
        _ => vec![],
    }
}

fn assign_new_ids(field: &mut NestedField, last_id: &mut i32, current: &Schema) {
    // Column DDL does not change existing primitive types. Preserve format-specific
    // annotations that Arrow cannot represent (for example geometry CRS).
    if let Some(old) = current.field_by_id(field.id)
        && matches!(old.field_type.as_ref(), Type::Primitive(_))
    {
        field.field_type = old.field_type.clone();
    }
    if field.id == 0 {
        *last_id += 1;
        field.id = *last_id;
    }
    match field.field_type.as_mut() {
        Type::Struct(value) => {
            let mut fields = value.fields().to_vec();
            for field in &mut fields {
                assign_new_ids(Arc::make_mut(field), last_id, current);
            }
            *value = crate::spec::StructType::new(fields);
        }
        Type::List(value) => {
            assign_new_ids(Arc::make_mut(&mut value.element_field), last_id, current)
        }
        Type::Map(value) => {
            assign_new_ids(Arc::make_mut(&mut value.key_field), last_id, current);
            assign_new_ids(Arc::make_mut(&mut value.value_field), last_id, current);
        }
        _ => {}
    }
}

fn update_nested_field(
    fields: &mut [Arc<NestedField>],
    path: &[String],
    case_sensitive: bool,
    update: impl FnOnce(&mut NestedField) -> Result<()>,
) -> Result<()> {
    let Some((name, rest)) = path.split_first() else {
        return plan_err!("Column name must not be empty");
    };
    let field = fields
        .iter_mut()
        .find(|field| {
            field.name == *name || (!case_sensitive && field.name.eq_ignore_ascii_case(name))
        })
        .ok_or_else(|| DataFusionError::Plan(format!("Column '{name}' does not exist")))?;
    let field = Arc::make_mut(field);
    if rest.is_empty() {
        return update(field);
    }
    match field.field_type.as_mut() {
        Type::Struct(value) => {
            let mut fields = value.fields().to_vec();
            update_nested_field(&mut fields, rest, case_sensitive, update)?;
            *value = crate::spec::StructType::new(fields);
            Ok(())
        }
        Type::List(value) if rest[0].eq_ignore_ascii_case("element") => update_nested_field(
            std::slice::from_mut(&mut value.element_field),
            rest,
            case_sensitive,
            update,
        ),
        Type::Map(value) if rest[0].eq_ignore_ascii_case("key") => update_nested_field(
            std::slice::from_mut(&mut value.key_field),
            rest,
            case_sensitive,
            update,
        ),
        Type::Map(value) if rest[0].eq_ignore_ascii_case("value") => update_nested_field(
            std::slice::from_mut(&mut value.value_field),
            rest,
            case_sensitive,
            update,
        ),
        _ => plan_err!("Column '{}' is not a nested field", path.join(".")),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;
    use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY};

    use super::*;

    #[test]
    fn unset_metadata_path_checks_the_original_root()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2, "location": "s3://bucket/new", "last-updated-ms": 1,
            "last-column-id": 0, "current-schema-id": 0,
            "schemas": [{"schema-id": 0, "type": "struct", "fields": []}],
            "properties": {"write.metadata.path": "custom"}
        }))?;
        let unset = LakeSourceAlterTableOperation::SetTableProperties {
            changes: vec![("write.metadata.path".into(), None)],
            if_exists: false,
        };
        let old = url::Url::parse("s3://bucket/old/")?;
        assert!(
            matches!(apply_catalog_operation(&old, &mut metadata, &unset),
            Err(DataFusionError::Plan(message)) if message.contains("table location changed"))
        );
        apply_catalog_operation(&url::Url::parse("s3://bucket/new/")?, &mut metadata, &unset)?;
        assert!(!metadata.properties.contains_key("write.metadata.path"));
        Ok(())
    }

    #[test]
    fn alter_uuid_type_uses_target_metadata() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        for source_uuid in [false, true] {
            for target_uuid in [false, true] {
                let mut field = serde_json::json!({
                    "id": 7, "name": "u", "required": true,
                    "type": if source_uuid { "uuid" } else { "fixed[16]" },
                    "doc": "retained"
                });
                if source_uuid {
                    field["initial-default"] = "00000000-0000-0000-0000-000000000001".into();
                    field["write-default"] = "00000000-0000-0000-0000-000000000002".into();
                }
                let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
                    "format-version": 3, "location": "file:///uuid", "last-updated-ms": 1,
                    "last-column-id": 7, "current-schema-id": 0,
                    "schemas": [{"schema-id": 0, "type": "struct", "fields": [field]}]
                }))?;
                let before = serde_json::to_value(&metadata)?;
                let operation = LakeSourceAlterTableOperation::AlterColumnType {
                    column_path: vec!["u".into()],
                    data_type: DataType::FixedSizeBinary(16),
                    metadata: if target_uuid {
                        vec![(UUID_METADATA_KEY.into(), UUID_EXTENSION_NAME.into())]
                    } else {
                        vec![]
                    },
                    case_sensitive: true,
                };
                let options = catalog_alter_options(&operation)?;
                let operation = LakeSourceAlterTableOperation::from(&options[0]);
                let result = apply_operation(&mut metadata, &operation);
                if source_uuid == target_uuid {
                    result?;
                    let schema = metadata.current_schema().ok_or("missing schema")?;
                    assert_eq!(
                        serde_json::to_value(schema)?["fields"],
                        before["schemas"][0]["fields"]
                    );
                } else {
                    assert!(result.is_err());
                    assert_eq!(serde_json::to_value(&metadata)?, before);
                }
            }
        }
        Ok(())
    }

    async fn setup_catalog_alter_fixture(
        fault: crate::io::test_store::PutFault,
    ) -> std::result::Result<
        (
            url::Url,
            String,
            Arc<crate::io::test_store::TestStore>,
            Arc<CatalogManager>,
            Arc<TaskContext>,
            LakehouseExecutionContext,
        ),
        Box<dyn std::error::Error>,
    > {
        use std::collections::HashMap;

        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::ObjectStoreExt;
        use sail_catalog::manager::CatalogManagerOptions;
        use sail_catalog::provider::{
            CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
            Namespace,
        };
        use sail_catalog_memory::MemoryCatalogProvider;
        use sail_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY;
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, LakehouseAuthority, LakehouseFormat,
            LakehouseOperation, ScanAuthority,
        };

        let url = url::Url::parse("memory:///ddl-412-test/")?;
        let mut test_store =
            crate::io::test_store::TestStore::new(Arc::new(object_store::memory::InMemory::new()));
        test_store.fault = Some(("00002-".into(), fault));
        let test_store = Arc::new(test_store);
        let store_ctx = StoreContext::new(test_store.inner.clone(), &url)?;
        let initial_file = "metadata/00001-initial.metadata.json";
        let initial_location = url.join(initial_file)?.to_string();
        let initial_metadata = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: url.as_str().trim_end_matches('/').to_string(),
            last_sequence_number: 0,
            last_updated_ms: 1,
            last_column_id: 1,
            schemas: vec![
                Schema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    ))])
                    .build()?,
            ],
            current_schema_id: 0,
            partition_specs: vec![crate::spec::PartitionSpec::unpartitioned_spec()],
            default_spec_id: 0,
            last_partition_id: crate::spec::PartitionSpec::unpartitioned_spec()
                .last_assigned_field_id(),
            properties: HashMap::new(),
            current_snapshot_id: None,
            next_row_id: None,
            encryption_keys: vec![],
            snapshots: vec![],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
        };
        store_ctx
            .prefixed
            .put(
                &object_store::path::Path::from(initial_file),
                bytes::Bytes::from(initial_metadata.to_json()?).into(),
            )
            .await?;

        let namespace = Namespace::try_from(vec!["default".to_string()])?;
        let provider = Arc::new(MemoryCatalogProvider::new(
            "memory".into(),
            namespace.clone(),
            None,
        ));
        provider
            .create_table(
                &namespace,
                "items",
                CreateTableOptions {
                    columns: vec![CreateTableColumnOptions {
                        metadata: Default::default(),
                        name: "id".into(),
                        data_type: DataType::Int64,
                        nullable: false,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                    }],
                    comment: None,
                    constraints: vec![],
                    location: Some(url.to_string()),
                    format: "iceberg".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: vec![
                        ("table_type".into(), "ICEBERG".into()),
                        (
                            METADATA_LOCATION_UNDERSCORE_KEY.into(),
                            initial_location.clone(),
                        ),
                    ],
                    is_external: true,
                    is_write_precondition: false,
                },
            )
            .await?;
        let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: HashMap::from([("memory".into(), provider as Arc<dyn CatalogProvider>)]),
            default_catalog: "memory".into(),
            default_database: vec!["default".into()],
            global_temporary_database: vec!["global_temp".into()],
        })?);
        let session = SessionContext::new_with_config(
            SessionConfig::new().with_extension(Arc::clone(&manager)),
        );
        session
            .runtime_env()
            .register_object_store(&url, test_store.clone());
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("memory".into()),
            vec!["memory".into(), "default".into(), "items".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(url.to_string()),
            },
            LakehouseOperation::Alter,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        );
        context.commit = CommitAuthority::IcebergMetadataLocationCas;
        Ok((
            url,
            initial_location,
            test_store,
            manager,
            session.task_ctx(),
            context,
        ))
    }

    #[tokio::test]
    async fn alter_catalog_table_reconciles_put_then_already_exists_without_deleting()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let (url, initial_location, test_store, manager, task_ctx, context) =
            setup_catalog_alter_fixture(crate::io::test_store::PutFault::PutThenAlreadyExists)
                .await?;

        alter_catalog_table(
            &task_ctx,
            url.as_str(),
            &LakeSourceAlterTableOperation::SetTableProperties {
                changes: vec![("custom.prop".into(), Some("updated".into()))],
                if_exists: false,
            },
            &context,
        )
        .await?;

        assert!(
            test_store
                .deletes
                .lock()
                .map_err(|e| e.to_string())?
                .is_empty()
        );
        let status = manager.get_table(context.catalog_table()).await?;
        let TableKind::Table { properties, .. } = status.kind else {
            return Err("expected catalog table".into());
        };
        let next_location = metadata_location_from_properties(&properties)
            .ok_or("missing updated metadata location")?;
        assert_ne!(next_location, initial_location);
        assert!(next_location.contains("metadata/00002-"));

        let next_path = metadata_location_to_object_path_string(&next_location)?;
        let bytes = load_metadata_file_bytes(&test_store.inner, &next_path).await?;
        let updated = TableMetadata::from_json(&bytes)?;
        assert_eq!(
            updated.properties.get("custom.prop").map(String::as_str),
            Some("updated")
        );
        Ok(())
    }

    #[tokio::test]
    async fn alter_catalog_table_unreadable_put_does_not_delete_or_advance_catalog()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let (url, initial_location, test_store, manager, task_ctx, context) =
            setup_catalog_alter_fixture(crate::io::test_store::PutFault::LostAckUnreadable).await?;

        let result = alter_catalog_table(
            &task_ctx,
            url.as_str(),
            &LakeSourceAlterTableOperation::SetTableProperties {
                changes: vec![("custom.prop".into(), Some("updated".into()))],
                if_exists: false,
            },
            &context,
        )
        .await;
        assert!(result.is_err());
        assert!(
            test_store
                .deletes
                .lock()
                .map_err(|e| e.to_string())?
                .is_empty()
        );
        let status = manager.get_table(context.catalog_table()).await?;
        let TableKind::Table { properties, .. } = status.kind else {
            return Err("expected catalog table".into());
        };
        assert_eq!(
            metadata_location_from_properties(&properties),
            Some(initial_location)
        );
        Ok(())
    }
}
