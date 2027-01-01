// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{Field, Schema};
use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use datafusion_common::{Result as DataFusionResult, not_impl_err, plan_err};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, LakehouseExecutionContext, LakehouseOperation, TableColumnStatus,
    TableKind, TableStatus,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, RowLevelTarget, SourceInfo,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{LakeRelationResolution, LakeRelationWrite};
use sail_common_datafusion::lakesource::LakeSource;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::services::command::write::merge::clause::merge_catalog_default_metadata;

pub(crate) type InferredLakeMetadata = (
    Vec<TableColumnStatus>,
    Vec<CatalogPartitionField>,
    Vec<(String, String)>,
);

#[derive(Clone)]
pub(crate) struct ResolvedWriteTarget {
    pub lake_source: Arc<dyn LakeSource>,
    pub source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub schema: Arc<Schema>,
    pub live_properties: Vec<(String, String)>,
    pub evolved_merge_fields: Option<Result<Vec<Field>, String>>,
}

pub(crate) async fn resolve_row_level_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
    catalog_state: Option<&mut crate::operation::CatalogLookupState>,
) -> PlanServiceResult<ResolvedWriteTarget> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let manager = context.extension::<CatalogManager>()?;
    let snapshot_pins = catalog_state
        .as_deref()
        .and_then(|s| s.existing_lake_snapshot_pins());
    let fqn_result = manager.resolve_fully_qualified_object_name(table_parts);
    let primary_lookup = match fqn_result {
        Ok(fqn_vec) => {
            if let Some(cached) = catalog_state.as_deref().and_then(|s| {
                s.get_cached(&fqn_vec, true)
                    .or_else(|| s.get_cached(&fqn_vec, false))
            }) && let Some(resolved) = cached.1.clone()
            {
                Ok(((cached.0.clone(), resolved), fqn_vec))
            } else {
                match manager
                    .get_lakehouse_table(
                        &fqn_vec,
                        ResolveLakehouseTableRequest {
                            catalog_table: fqn_vec.clone(),
                            operation: LakehouseOperation::Write,
                            requested_format: None,
                            options: Vec::new(),
                        },
                    )
                    .await
                {
                    Ok((status, resolved)) => {
                        if let Some(state) = catalog_state {
                            state.insert_cached(
                                fqn_vec.clone(),
                                (status.clone(), Some(resolved.clone())),
                                true,
                            );
                            state.insert_cached(
                                fqn_vec.clone(),
                                (status.clone(), Some(resolved.clone())),
                                false,
                            );
                        }
                        Ok(((status, resolved), fqn_vec))
                    }
                    Err(err) => Err(err),
                }
            }
        }
        Err(err) => Err(err),
    };

    if matches!(
        &primary_lookup,
        Err(CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::InvalidNamespace(_))
    ) && let [format_part, path_part] = table_parts
    {
        let format = format_part.to_ascii_lowercase();
        if let Ok(lake_source) = registry.get_lake_source(&format) {
            let location = path_part.clone();
            let probe_info = SourceInfo {
                paths: vec![location.clone()],
                lakehouse_table: None,
                schema: None,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options: vec![],
                read_case_sensitive: config.case_sensitive,
                snapshot_pins: snapshot_pins.clone(),
            };
            let metadata = lake_source
                .infer_metadata(&context.state(), probe_info)
                .await?;
            let source_info = SourceInfo {
                paths: vec![location.clone()],
                lakehouse_table: None,
                schema: Some(metadata.schema.as_ref().clone()),
                constraints: Default::default(),
                partition_by: metadata
                    .partition_by
                    .clone()
                    .map(|fields| fields.into_iter().map(|f| f.column).collect())
                    .unwrap_or_default(),
                bucket_by: None,
                sort_order: vec![],
                options: vec![OptionLayer::TablePropertyList {
                    items: metadata.properties.clone(),
                }],
                read_case_sensitive: config.case_sensitive,
                snapshot_pins: snapshot_pins.clone(),
            };
            let target = RowLevelTarget {
                table_name: table_parts.to_vec(),
                format,
                location,
                partition_by: source_info.partition_by.clone(),
                options: source_info.options.clone(),
                lakehouse_table: None,
            };
            return Ok(ResolvedWriteTarget {
                lake_source,
                source_info,
                target,
                schema: metadata.schema,
                live_properties: metadata.properties,
                evolved_merge_fields: None,
            });
        }
    }

    let ((status, resolved), effective_fqn, lake_relation_options) = match primary_lookup {
        Ok((found, fqn)) => (found, fqn, Vec::new()),
        Err(
            error @ (CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::InvalidNamespace(_)),
        ) => {
            let Some((candidate_name, base_parts)) = table_parts.split_last() else {
                return Err(error.into());
            };
            if base_parts.is_empty() {
                return Err(error.into());
            }
            let base_fqn = manager.resolve_fully_qualified_object_name(base_parts)?;
            let base_lookup = match manager
                .get_lakehouse_table(
                    &base_fqn,
                    ResolveLakehouseTableRequest {
                        catalog_table: base_fqn.clone(),
                        operation: LakehouseOperation::Write,
                        requested_format: None,
                        options: Vec::new(),
                    },
                )
                .await
            {
                Ok(found) => found,
                Err(
                    CatalogError::NotFound(_, _)
                    | CatalogError::NotSupported(_)
                    | CatalogError::InvalidNamespace(_)
                    | CatalogError::InvalidArgument(_),
                ) => return Err(error.into()),
                Err(base_error) => return Err(base_error.into()),
            };
            let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                return Err(error.into());
            };
            let Some(lake_source) = registry.get_lake_source_if_supported(format.as_str())? else {
                return Err(error.into());
            };
            let Some(relation_provider) = lake_source.relation_provider() else {
                return Err(error.into());
            };
            match relation_provider.resolve_relation(candidate_name) {
                LakeRelationResolution::Unrecognized => return Err(error.into()),
                LakeRelationResolution::Unsupported { reason } => {
                    return Err(PlanServiceError::Unsupported(reason));
                }
                LakeRelationResolution::Supported(relation) => match relation.write() {
                    LakeRelationWrite::Disallowed { reason } => {
                        return Err(PlanServiceError::InvalidInput(reason.clone()));
                    }
                    LakeRelationWrite::Options(opts) => (base_lookup, base_fqn, opts.clone()),
                },
            }
        }
        Err(error) => return Err(error.into()),
    };
    let TableKind::Table {
        columns,
        location,
        format,
        partition_by,
        sort_by,
        bucket_by,
        properties,
        ..
    } = status.kind
    else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Target '{}' is not a table",
            table_parts.join(".")
        )));
    };
    let format = format.to_ascii_lowercase();
    let lake_source = registry.get_lake_source(&format)?;
    let location = location.ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("Table '{}' has no location", table_parts.join(".")))
    })?;
    let catalog_table = resolved.execution.catalog_table.clone();
    let lakehouse_table = begin_table_access_and_install_credentials(
        context,
        &catalog_table,
        None,
        resolved.execution,
        TableAccessPurpose::DataWrite,
        resolved.initial_credentials,
    )
    .await?;
    let catalog_schema = Arc::new(Schema::new(
        columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
    ));
    let partition_cols: Vec<String> = partition_by.into_iter().map(|p| p.column).collect();
    let catalog_properties = properties.clone();
    let mut options = vec![OptionLayer::TablePropertyList { items: properties }];
    if !lake_relation_options.is_empty() {
        options.push(OptionLayer::OptionList {
            items: lake_relation_options,
        });
    }
    let probe_info = SourceInfo {
        paths: vec![location.clone()],
        lakehouse_table: Some(lakehouse_table.clone()),
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: options.clone(),
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: snapshot_pins.clone(),
    };
    let (schema, live_properties, effective_partition_cols) = match lake_source
        .infer_metadata(&context.state(), probe_info)
        .await
    {
        Ok(metadata) => {
            let parts = metadata
                .partition_by
                .map(|fields| fields.into_iter().map(|f| f.column).collect::<Vec<_>>())
                .filter(|v| !v.is_empty())
                .unwrap_or(partition_cols);
            let merged_schema = merge_catalog_default_metadata(
                &metadata.schema,
                &catalog_schema,
                config.case_sensitive,
            );
            (merged_schema, metadata.properties, parts)
        }
        Err(_) => (catalog_schema, catalog_properties, partition_cols),
    };
    let source_info = SourceInfo {
        paths: vec![location.clone()],
        lakehouse_table: Some(lakehouse_table.clone()),
        schema: None,
        constraints: Default::default(),
        partition_by: effective_partition_cols.clone(),
        bucket_by: bucket_by.map(Into::into),
        sort_order: sort_by.into_iter().map(Into::into).collect(),
        options: options.clone(),
        read_case_sensitive: config.case_sensitive,
        snapshot_pins,
    };
    let target = RowLevelTarget {
        table_name: effective_fqn,
        format,
        location,
        partition_by: effective_partition_cols,
        options,
        lakehouse_table: Some(lakehouse_table),
    };
    Ok(ResolvedWriteTarget {
        lake_source,
        source_info,
        target,
        schema,
        live_properties,
        evolved_merge_fields: None,
    })
}

pub(crate) enum WritableTargetLookup {
    Found {
        status: Box<TableStatus>,
        effective_parts: Vec<String>,
        options: Vec<(String, String)>,
    },
    NotFound(CatalogError),
}

pub(crate) async fn find_writable_table_or_lake_relation(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    allow_view: bool,
) -> PlanServiceResult<WritableTargetLookup> {
    let primary = if allow_view {
        manager.get_table_or_view(table_parts).await
    } else {
        manager.get_table(table_parts).await
    };
    match primary {
        Ok(status) => Ok(WritableTargetLookup::Found {
            status: Box::new(status),
            effective_parts: table_parts.to_vec(),
            options: Vec::new(),
        }),
        Err(
            error @ (CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::InvalidNamespace(_)),
        ) => {
            let Some((candidate_name, base_parts)) = table_parts.split_last() else {
                return Ok(WritableTargetLookup::NotFound(error));
            };
            if base_parts.is_empty() {
                return Ok(WritableTargetLookup::NotFound(error));
            }
            let base_status = match manager.get_table(base_parts).await {
                Ok(status) => status,
                Err(
                    CatalogError::NotFound(_, _)
                    | CatalogError::NotSupported(_)
                    | CatalogError::InvalidNamespace(_)
                    | CatalogError::InvalidArgument(_),
                ) => return Ok(WritableTargetLookup::NotFound(error)),
                Err(base_error) => return Err(base_error.into()),
            };
            let TableKind::Table { format, .. } = &base_status.kind else {
                return Ok(WritableTargetLookup::NotFound(error));
            };
            let registry = session_ctx.extension::<DataSourceRegistry>()?;
            let Some(lake_source) = registry.get_lake_source_if_supported(format.as_str())? else {
                return Ok(WritableTargetLookup::NotFound(error));
            };
            let Some(relation_provider) = lake_source.relation_provider() else {
                return Ok(WritableTargetLookup::NotFound(error));
            };
            match relation_provider.resolve_relation(candidate_name) {
                LakeRelationResolution::Unrecognized => Ok(WritableTargetLookup::NotFound(error)),
                LakeRelationResolution::Unsupported { reason } => {
                    Err(PlanServiceError::Unsupported(reason))
                }
                LakeRelationResolution::Supported(relation) => match relation.write() {
                    LakeRelationWrite::Disallowed { reason } => {
                        Err(PlanServiceError::InvalidInput(reason.clone()))
                    }
                    LakeRelationWrite::Options(opts) => Ok(WritableTargetLookup::Found {
                        status: Box::new(base_status),
                        effective_parts: base_parts.to_vec(),
                        options: opts.clone(),
                    }),
                },
            }
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) async fn resolve_writable_table_or_lake_relation(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    allow_view: bool,
) -> DataFusionResult<(TableStatus, Vec<String>, Vec<(String, String)>)> {
    match find_writable_table_or_lake_relation(session_ctx, manager, table_parts, allow_view).await
    {
        Ok(WritableTargetLookup::Found {
            status,
            effective_parts,
            options,
        }) => Ok((*status, effective_parts, options)),
        Ok(WritableTargetLookup::NotFound(error)) => plan_err!("{error}"),
        Err(PlanServiceError::Unsupported(reason)) => not_impl_err!("{reason}"),
        Err(error) => plan_err!("{error}"),
    }
}

pub(crate) async fn resolve_write_lakehouse_table(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
) -> PlanServiceResult<Option<LakehouseExecutionContext>> {
    let fqn = match manager.resolve_fully_qualified_object_name(table_parts) {
        Ok(fqn) => fqn,
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::InvalidNamespace(_)
            | CatalogError::InvalidArgument(_),
        ) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let request = ResolveLakehouseTableRequest {
        catalog_table: fqn.clone(),
        operation: LakehouseOperation::Write,
        requested_format: None,
        options: Vec::new(),
    };
    let (_, resolved) = match manager.get_lakehouse_table(&fqn, request).await {
        Ok(res) => res,
        Err(err @ CatalogError::NotSupported(_)) => return Err(err.into()),
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::InvalidNamespace(_)
            | CatalogError::InvalidArgument(_),
        ) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let catalog_table = resolved.execution.catalog_table.clone();
    let ctx = begin_table_access_and_install_credentials(
        session_ctx,
        &catalog_table,
        None,
        resolved.execution,
        TableAccessPurpose::DataWrite,
        resolved.initial_credentials,
    )
    .await?;
    Ok(Some(ctx))
}

pub(crate) async fn infer_lake_path_metadata(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    path: &str,
) -> Option<InferredLakeMetadata> {
    infer_lake_path_metadata_with_ctx(session_ctx, state, config, format, path, None, &[]).await
}

pub(crate) async fn infer_lake_path_metadata_with_ctx(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    path: &str,
    lakehouse_table: Option<LakehouseExecutionContext>,
    table_props: &[(String, String)],
) -> Option<InferredLakeMetadata> {
    infer_lake_path_metadata_pinned(
        session_ctx,
        state,
        config,
        format,
        path,
        lakehouse_table,
        table_props,
        None,
    )
    .await
}

pub(crate) async fn infer_lake_path_metadata_pinned(
    session_ctx: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    path: &str,
    lakehouse_table: Option<LakehouseExecutionContext>,
    table_props: &[(String, String)],
    snapshot_pins: Option<Arc<sail_common_datafusion::datasource::LakeSnapshotPins>>,
) -> Option<InferredLakeMetadata> {
    let registry = session_ctx.extension::<DataSourceRegistry>().ok()?;
    let lake_source = registry.get_lake_source(format).ok()?;
    let options = if table_props.is_empty() {
        Vec::new()
    } else {
        vec![OptionLayer::TablePropertyList {
            items: table_props.to_vec(),
        }]
    };
    let metadata = lake_source
        .infer_metadata(
            state,
            SourceInfo {
                paths: vec![path.to_string()],
                lakehouse_table,
                schema: None,
                constraints: Default::default(),
                partition_by: vec![],
                bucket_by: None,
                sort_order: vec![],
                options,
                read_case_sensitive: config.case_sensitive,
                snapshot_pins,
            },
        )
        .await
        .ok()?;
    let partition_by = metadata.partition_by.unwrap_or_default();
    let columns: Vec<TableColumnStatus> = metadata
        .schema
        .fields()
        .iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(field);
            let is_partition = partition_by.iter().any(|p| {
                if config.case_sensitive {
                    p.column == field.name().as_str()
                } else {
                    spark_case_insensitive_name_eq(&p.column, field.name())
                }
            });
            TableColumnStatus {
                metadata: field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: None,
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                is_partition,
                is_bucket: false,
                is_cluster: false,
            }
        })
        .collect();
    Some((columns, partition_by, metadata.properties))
}

pub(crate) fn merge_refreshed_target_columns(
    mut refreshed: Vec<TableColumnStatus>,
    existing: &[TableColumnStatus],
    case_sensitive: bool,
) -> Vec<TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    for col in &mut refreshed {
        if col.default.is_none()
            && let Some(prev) = existing.iter().find(|e| names_equal(&e.name, &col.name))
        {
            col.default = prev.default.clone();
        }
    }
    refreshed
}

pub(crate) async fn find_insert_target_columns(
    session_ctx: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
) -> PlanServiceResult<Vec<TableColumnStatus>> {
    let state = session_ctx.state();
    if let [format_part, path_part] = table_parts {
        let format = format_part.to_ascii_lowercase();
        if let Some((cols, _, _)) =
            infer_lake_path_metadata(session_ctx, &state, config, &format, path_part).await
        {
            return Ok(cols);
        }
    }
    let Ok(manager) = session_ctx.extension::<CatalogManager>() else {
        return Ok(Vec::new());
    };
    let WritableTargetLookup::Found {
        status,
        effective_parts: effective_table_parts,
        ..
    } = find_writable_table_or_lake_relation(session_ctx, manager.as_ref(), table_parts, true)
        .await?
    else {
        return Ok(Vec::new());
    };
    match status.kind {
        TableKind::Table {
            columns,
            location,
            format,
            properties,
            ..
        } => {
            if let Some(loc) = location {
                let lakehouse_table = resolve_write_lakehouse_table(
                    session_ctx,
                    manager.as_ref(),
                    &effective_table_parts,
                )
                .await?;
                if let Some((refreshed, _, _)) = infer_lake_path_metadata_with_ctx(
                    session_ctx,
                    &state,
                    config,
                    &format.to_ascii_lowercase(),
                    &loc,
                    lakehouse_table,
                    &properties,
                )
                .await
                    && !refreshed.is_empty()
                {
                    return Ok(merge_refreshed_target_columns(
                        refreshed,
                        &columns,
                        config.case_sensitive,
                    ));
                }
            }
            Ok(columns)
        }
        TableKind::TemporaryView {
            columns, source, ..
        }
        | TableKind::GlobalTemporaryView {
            columns, source, ..
        } => {
            if let Some(src) = source
                && let Some(path) = src
                    .options
                    .iter()
                    .rev()
                    .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                    .map(|(_, v)| v.as_str())
                && let Some((refreshed, _, _)) = infer_lake_path_metadata(
                    session_ctx,
                    &state,
                    config,
                    &src.format.to_ascii_lowercase(),
                    path,
                )
                .await
                && !refreshed.is_empty()
            {
                return Ok(merge_refreshed_target_columns(
                    refreshed,
                    &columns,
                    config.case_sensitive,
                ));
            }
            Ok(columns)
        }
        _ => Ok(Vec::new()),
    }
}
