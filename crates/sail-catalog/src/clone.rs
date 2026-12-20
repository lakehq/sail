// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::TaskContext;
use sail_common::spec::CreateTableMode;
use sail_common_datafusion::catalog::delta::{DeltaCatalogManaged, is_delta_coordinated_property};
use sail_common_datafusion::catalog::{
    LakehouseOperation, TableAccessCleanupGuard, TableKind, TableStatus,
};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::error::CommitStateUnknownError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{CloneMetrics, LakeSourceCloneOptions};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::command::CloneTarget;
use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{CreateTableOptions, StageTableOptions};
use crate::storage_credentials::{
    install_replacement_storage_credentials, install_table_storage_credentials,
};

async fn resolve_source(
    ctx: &TaskContext,
    manager: &CatalogManager,
    source: &[String],
) -> CatalogResult<String> {
    if let Some(path) = manager.delta_table_path(source).await? {
        return Ok(path.to_string());
    }
    let status = manager.get_table(source).await?;
    let location = table_location(&status.kind)?.0.to_string();
    let resolved = manager
        .resolve_lakehouse_table_status(source, &status, LakehouseOperation::Read)
        .await?;
    if resolved
        .execution
        .delta
        .as_ref()
        .is_some_and(|state| state.catalog_managed == DeltaCatalogManaged::Yes)
    {
        return Err(CatalogError::NotSupported(
            "SHALLOW CLONE of catalog-coordinated Delta tables".into(),
        ));
    }
    install_table_storage_credentials(ctx, source, &resolved, resolved.initial_credentials.clone())
        .await?;
    Ok(location)
}

fn table_location(kind: &TableKind) -> CatalogResult<(&str, bool)> {
    match kind {
        TableKind::Table {
            format,
            location: Some(location),
            is_external,
            properties,
            ..
        } if format.eq_ignore_ascii_case("delta") => {
            if properties
                .iter()
                .any(|(key, _)| is_delta_coordinated_property(key))
            {
                return Err(CatalogError::NotSupported(
                    "SHALLOW CLONE of catalog-coordinated Delta tables".into(),
                ));
            }
            Ok((location, *is_external))
        }
        _ => Err(CatalogError::NotSupported(
            "SHALLOW CLONE requires Delta tables".into(),
        )),
    }
}

impl StageTableOptions {
    /// Resolve inherited clone options from the same catalog entry as the staged generation.
    pub fn resolve(self, existing: Option<&TableStatus>) -> CatalogResult<CreateTableOptions> {
        let (default_location, location, mode, is_external) = match self {
            Self::Definition(options) => return Ok(options),
            Self::IcebergMigration { .. } => {
                return Err(CatalogError::NotSupported(
                    "Iceberg migration staging".into(),
                ));
            }
            Self::DeltaConvert { .. } => {
                return Err(CatalogError::NotSupported(
                    "Delta conversion staging".into(),
                ));
            }
            Self::ShallowClone {
                default_location,
                location,
                mode,
                is_external,
            } => (default_location, location, mode, is_external),
        };
        let (destination, external) = if let Some(status) = existing {
            let (old_location, external) = table_location(&status.kind)?;
            if location.as_deref().is_some_and(|path| path != old_location) {
                return Err(CatalogError::NotSupported(
                    "relocating a Delta table during SHALLOW CLONE".into(),
                ));
            }
            (old_location.to_string(), external)
        } else {
            let external = is_external || location.is_some();
            (location.unwrap_or(default_location), external)
        };
        Ok(CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some(destination),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode,
            properties: vec![],
            is_external: external,
            is_write_precondition: false,
        })
    }
}

pub(crate) async fn clone_table(
    ctx: &TaskContext,
    manager: &CatalogManager,
    target: CloneTarget,
    source: Vec<String>,
    options: LakeSourceCloneOptions,
    location: Option<String>,
    mode: CreateTableMode,
    is_external: bool,
) -> CatalogResult<Option<CloneMetrics>> {
    let mut access_cleanups = TableAccessCleanupGuard::default();
    let (replacement, destination, storage_mode) = match target {
        CloneTarget::Path(path) => {
            if location.is_some() {
                return Err(CatalogError::InvalidArgument(
                    "LOCATION cannot be combined with a path clone target".into(),
                ));
            }
            (None, path, mode)
        }
        CloneTarget::Table {
            name,
            default_location,
        } => {
            let existing = match manager.get_table_or_view(&name).await {
                Ok(_) if mode.ignore_if_exists() => return Ok(None),
                Ok(_) if !mode.is_replace() => {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        name.join("."),
                    ));
                }
                Ok(status) => {
                    table_location(&status.kind)?;
                    true
                }
                Err(e @ CatalogError::NotFound(_, _)) if mode.replace_requires_existing() => {
                    return Err(e);
                }
                Err(CatalogError::NotFound(_, _)) => false,
                Err(error) => return Err(error),
            };
            let inferred_location = location.is_none();
            let Some(mut staged) = manager
                .stage_table_replacement_in_time_zone(
                    &name,
                    StageTableOptions::ShallowClone {
                        default_location,
                        location,
                        mode: if existing {
                            CreateTableMode::Replace
                        } else {
                            CreateTableMode::Create
                        },
                        is_external,
                    },
                    session_spark_time_zone(ctx.session_config().options()),
                )
                .await?
            else {
                return Err(CatalogError::UnsupportedCapability(
                    "atomic table replacement".to_string(),
                ));
            };
            let cleanup = install_replacement_storage_credentials(ctx, &name, &mut staged).await?;
            access_cleanups.extend(cleanup);
            let replacement = staged.replacement;
            // An inferred directory may still belong to a renamed managed table.
            let storage_mode = if !replacement.existing && inferred_location {
                CreateTableMode::Create
            } else {
                mode
            };
            let destination = replacement.location.clone();
            (Some(replacement), destination, storage_mode)
        }
    };
    let lake = ctx
        .extension::<DataSourceRegistry>()?
        .get_lake_source("delta")?;
    let source_location = async {
        resolve_source(ctx, manager, &source)
            .await
            .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))
    };
    let prepared = lake
        .prepare_shallow_clone(
            ctx,
            Box::pin(source_location),
            &destination,
            storage_mode,
            options,
        )
        .await?;
    let publish = Box::pin(async move {
        prepared.publish.await.map_err(|error| {
            let mut cause: &(dyn std::error::Error + 'static) = &error;
            loop {
                if cause.is::<CommitStateUnknownError>() {
                    return CatalogError::CommitStateUnknown(error.to_string().into());
                }
                match cause.source() {
                    Some(source) => cause = source,
                    None => return CatalogError::from(error),
                }
            }
        })
    });
    let Some(mut replacement) = replacement else {
        publish.await?;
        prepared.post_commit.await;
        return Ok(prepared.metrics);
    };
    let metadata = prepared.metadata;
    replacement.columns = metadata
        .schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
                field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            )
        })
        .collect();
    replacement.partition_by = metadata.partition_by.unwrap_or_default();
    replacement.properties = metadata.properties;
    manager
        .publish_table_replacement(replacement, publish)
        .await?;
    prepared.post_commit.await;
    access_cleanups.run_now();
    Ok(prepared.metrics)
}
